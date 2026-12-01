"""Checkpointed public-preview fallback and persistent Telethon listener.

Only aggregate outcomes are logged. Scheduled runs enqueue before AI extraction,
so failed parsing remains durable independently of channel history checkpoints.
"""
import asyncio
import logging
import os
from datetime import datetime, timezone, timedelta
from uuid import uuid4
from zoneinfo import ZoneInfo

import prefilter
import telegram_scraper as scraper
from telethon import events

LOG = logging.getLogger('telegram_sync')

BAGHDAD = ZoneInfo('Asia/Baghdad')
CONTROL_DEFAULTS = {'sync_enabled': True, 'schedule_enabled': False,
                    'active_start_hour': 8, 'active_end_hour': 23}
SCHEMA_MISSING_CODES = {'42P01', '42703', 'PGRST202', 'PGRST204', 'PGRST205'}

# Maximum age for a sync lease before it is considered stale and reclaimable.
LEASE_STALE_SECONDS = 420  # a lease that expired 7+ minutes ago (any lease length) is stale

# Default Groq model for fallback extraction
GROQ_MODEL_DEFAULT = "openai/gpt-oss-120b"

# Run timing. One scheduled run scrapes (<= SCRAPE_SECONDS), then drains in
# multiple passes for up to TELEGRAM_DRAIN_SECONDS (same env var as
# telegram_pipeline.DRAIN_SECONDS). RUN_SLACK_SECONDS lets a pass started just
# before the deadline finish (a pass always fits in the 300s claim lease).
# The sync-control lease outlives the whole run; the workflow's
# timeout-minutes (15) outlives the lease.
SCRAPE_SECONDS = 100
RUN_SLACK_SECONDS = 120
SYNC_LEASE_SECONDS = (SCRAPE_SECONDS + int(os.getenv('TELEGRAM_DRAIN_SECONDS', '540'))
                      + RUN_SLACK_SECONDS + 60)


def utcnow():
    return datetime.now(timezone.utc)


def load_sync_control(db):
    """Read the master switch; pre-migration deployments keep legacy behavior."""
    try:
        result = db.table('telegram_sync_control').select(
            ','.join(CONTROL_DEFAULTS)).eq('id', 1).limit(1).execute()
        row = result.data[0] if result.data else {}
        return {**CONTROL_DEFAULTS, **{k: row[k] for k in CONTROL_DEFAULTS if k in row}}
    except Exception as exc:
        code = str(getattr(exc, 'code', ''))
        if code in SCHEMA_MISSING_CODES or 'sync_enabled' in str(exc).lower():
            return dict(CONTROL_DEFAULTS)
        # A control-read failure must never silently override an admin OFF switch.
        LOG.warning('Telegram sync control unavailable; skipping (%s)', type(exc).__name__)
        return {**CONTROL_DEFAULTS, 'sync_enabled': False}


def baghdad_hour(now=None):
    return (now or utcnow()).astimezone(BAGHDAD).hour


def within_active_window(start, end, hour):
    try:
        start, end = int(start), int(end)
    except (TypeError, ValueError):
        start, end = CONTROL_DEFAULTS['active_start_hour'], CONTROL_DEFAULTS['active_end_hour']
    return start <= hour <= end if start <= end else hour >= start or hour <= end


def sync_gate_reason(control, now=None, force=False):
    """Force skips only the schedule; the master switch always wins.

    A stale lease (past LEASE_STALE_SECONDS) is treated as not held so a
    crashed sync cannot permanently block new runs.
    """
    if control.get('sync_enabled') is False:
        return 'skipped_disabled'
    if force or not control.get('schedule_enabled'):
        return None
    # Stale lease recovery: if the lease has expired, allow a new claim.
    lease_until = control.get('lease_until')
    if lease_until:
        try:
            lease_time = datetime.fromisoformat(str(lease_until).replace('Z', '+00:00'))
            if lease_time <= utcnow() - timedelta(seconds=LEASE_STALE_SECONDS):
                return None  # lease is stale; proceed and let claim_telegram_sync re-arm
        except (ValueError, AttributeError):
            pass  # malformed lease; fall through to schedule check
    hour = baghdad_hour(now)
    return None if within_active_window(control.get('active_start_hour'),
                                        control.get('active_end_hour'), hour) else 'skipped_outside_schedule'


def skipped_summary(reason):
    return {'status': reason, 'channels': 0, 'completed': 0, 'queued': 0, 'error': None}


CURSOR_COLUMN = 'last_processed_message_id'


def cursor_value(value):
    """Treat an absent or legacy checkpoint value as no cursor."""
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def missing_cursor_column(exc):
    code = str(getattr(exc, 'code', ''))
    return code in {'42703', 'PGRST204'} or CURSOR_COLUMN in str(exc).lower()


async def load_checkpoint(db, key):
    """Read the DB cursor, tolerating deployments before the manual migration."""
    table = lambda: db.table('telegram_sync_checkpoints')
    try:
        result = await asyncio.to_thread(lambda: table().select(
            f'last_success_at,counts,{CURSOR_COLUMN}').eq('channel', key).limit(1).execute())
        row = result.data[0] if result.data else {}
        return row, True
    except Exception as exc:
        if not missing_cursor_column(exc):
            raise
    result = await asyncio.to_thread(lambda: table().select(
        'last_success_at,counts').eq('channel', key).limit(1).execute())
    row = result.data[0] if result.data else {}
    return row, False


def checkpoint_cursor(row, has_column):
    value = row.get(CURSOR_COLUMN) if has_column else None
    if value is None:
        value = (row.get('counts') or {}).get(CURSOR_COLUMN)
    return cursor_value(value)


async def store_changed_posts(db, posts, chat_id, source, storage):
    from telegram_pipeline import enqueue_post, retry_io
    counts = {'inserted': 0, 'updated': 0, 'unchanged': 0, 'filtered': 0, 'queued': 0}
    for post in posts:
        if not prefilter.is_job_candidate(post.raw_text or ''):
            counts['filtered'] += 1
            continue
        # The RPC is idempotent on message_key and queues changed posts again.
        receipt = await retry_io(lambda: enqueue_post(db,post,chat_id,source))
        if receipt['state']=='complete':
            counts['unchanged'] += 1
        else:
            counts['queued'] += 1
    return counts


async def sync_public_channel(db, channel, storage):
    key = str(channel).strip().lower().lstrip('@')
    state, has_column = await load_checkpoint(db, key)
    previous = state.get('last_success_at')
    after_id = checkpoint_cursor(state, has_column)
    previous_at = None
    if isinstance(previous, str):
        try:
            previous_at = datetime.fromisoformat(previous.replace('Z', '+00:00'))
        except ValueError:
            previous_at = None
    # Only a channel without a stored cursor needs a time-based backfill.
    # Once a cursor exists, fetching is strictly newer-message-only.
    since = None
    if after_id is None:
        since = (min(previous_at - timedelta(hours=1), utcnow() - timedelta(days=1))
                 if previous_at else utcnow() - timedelta(days=3))
    started = utcnow().isoformat()
    # Never advance a checkpoint on incomplete history, HTTP or database failures.
    for attempt in range(3):
        try:
            chat_id, source, posts = await scraper.fetch_public_posts(
                channel, None, since, max_pages=200, fresh=True, after_id=after_id)
            counts = await store_changed_posts(db, posts, chat_id, source, storage)
            counts.update(fetched=len(posts),newest_source_post_at=max((p.date.isoformat() for p in posts),default=None))
            new_cursor = max([after_id or 0] + [post.id for post in posts]) or None
            counts[CURSOR_COLUMN] = new_cursor
            checkpoint = {'channel': key, 'last_success_at': started, 'counts': counts}
            if has_column:
                checkpoint[CURSOR_COLUMN] = new_cursor
            await asyncio.to_thread(lambda: db.table('telegram_sync_checkpoints').upsert(checkpoint, on_conflict='channel').execute())
            return {'status': 'complete', **counts}
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning('Channel sync attempt failed (%s)', type(exc).__name__)
            if attempt == 2:
                return {'status': 'failed', 'error_type': type(exc).__name__}
            await asyncio.sleep(2 ** attempt)


async def scheduled_sync(db, owner, channels, force=False):
    reason = await asyncio.to_thread(lambda: sync_gate_reason(load_sync_control(db), force=force))
    if reason:
        # No lease claim, fetch, checkpoint write or Gemini call on a skip.
        # Record the skip reason as last_error so operators can see why syncs
        # are not running (disabled, outside schedule, or stale lease).
        if owner:
            await asyncio.to_thread(lambda: db.table('telegram_sync_control').update(
                {'lease_owner': None, 'lease_until': None, 'last_error': reason,
                 'last_summary': skipped_summary(reason)}).eq('id', 1).eq('lease_owner', owner).execute())
        return skipped_summary(reason)
    from telegram_pipeline import (drain_inbox_passes, reconcile_missing_jobs, cleanup_stuck_retries,
                                   BATCH_SIZE, DRAIN_SECONDS)
    gemini = None
    outcomes, pipeline = [], {}
    error = None
    try:
        storage = await asyncio.to_thread(scraper.check_database_schema, db)
        if not scraper.is_native(storage):
            raise ValueError('Scheduled ingestion requires marketplace schema')
        try:
            gemini = scraper.genai.Client(api_key=scraper.required('GEMINI_API_KEY'),
                http_options=scraper.types.HttpOptions(timeout=30000))
        except Exception as exc:
            LOG.warning('Gemini unavailable; extraction will retry (%s)',type(exc).__name__)
        gate = asyncio.Semaphore(3)
        async def sync(channel):
            async with gate:
                return await sync_public_channel(db,channel,storage)
        # Scrape (<=100s) + cleanup/reconcile + multi-pass drain (DRAIN_SECONDS),
        # plus slack for the last pass to finish. SYNC_LEASE covers all of it.
        async with asyncio.timeout(SCRAPE_SECONDS + DRAIN_SECONDS + RUN_SLACK_SECONDS):
            # Persist all fetched messages before spending the remaining budget on AI.
            # Channel failures must never prevent draining the existing pending backlog.
            scrape_error = None
            try:
                async with asyncio.timeout(SCRAPE_SECONDS):
                    outcomes = await asyncio.gather(*(sync(c) for c in channels))
            except TimeoutError:
                scrape_error = error = 'fetch_timeout'
            except Exception as exc:
                scrape_error = error = type(exc).__name__
                LOG.warning('Channel scrape failed (%s); draining pending backlog anyway', scrape_error)
            # Always drain the pending inbox even when the scrape found zero new
            # posts or failed entirely; backlogged pending rows must not starve.
            try:
                # Park exhausted retry rows in a terminal state so retry backlogs
                # never require manual intervention.
                cleanup_stuck_retries(db)
            except Exception as exc:
                LOG.warning('Retry cleanup unavailable (%s)', type(exc).__name__)
            # Reconcile complete receipts whose published jobs left the public
            # table and re-queue them once so they republish on this drain.
            try:
                await reconcile_missing_jobs(db)
            except Exception as exc:
                LOG.warning('Reconciliation unavailable (%s)', type(exc).__name__)
            try:
                pipeline = await drain_inbox_passes(gemini,db,storage,limit=BATCH_SIZE,budget_seconds=90,
                    groq_api_key=os.environ.get("GROQ_API_KEY"),
                    groq_model=os.environ.get("GROQ_MODEL", GROQ_MODEL_DEFAULT),
                    owner=owner)
            except TimeoutError:
                error = error or 'drain_timeout'
                pipeline = pipeline or {'processed':0,'jobs':0,'retrying':0,'failed':0,
                                        'deferred':0,'review_held':0,'filtered':0,
                                        'batched':0,'batch_error':None}
        error = error or ('channel_failure' if any(o['status']=='failed' for o in outcomes) else None)
        if pipeline.get('failed'):
            error = 'inbox_write_failure'
    except Exception as exc:
        error = type(exc).__name__
    finally:
        if gemini:
            await gemini.aio.aclose()
            gemini.close()
    summary = {'channels':len(channels),'completed':sum(o['status']=='complete' for o in outcomes),
        'queued':sum(o.get('queued',0) for o in outcomes),**pipeline,'error':error}
    state = {'lease_owner':None,'lease_until':None,'last_error':error,'last_summary':summary}
    if not error:
        state['last_success_at']=utcnow().isoformat()
    await asyncio.to_thread(lambda:db.table('telegram_sync_control').update(state).eq('id',1).eq('lease_owner',owner).execute())
    LOG.info('Telegram sync complete: %s',summary)
    return summary


async def drain_backlog(db, channels, force=False):
    """Drain the pending inbox without claiming the sync lease.

    Safe to run concurrently with a lease-holding scrape: it only processes
    existing pending/retry rows, never fetches new channel history. Used when
    another process holds the lease so the backlog never starves.
    """
    reason = await asyncio.to_thread(lambda: sync_gate_reason(load_sync_control(db), force=force))
    if reason:
        return skipped_summary(reason)
    from telegram_pipeline import drain_inbox_passes, BATCH_SIZE, DRAIN_SECONDS
    gemini = None
    pipeline = {}
    error = None
    try:
        storage = await asyncio.to_thread(scraper.check_database_schema, db)
        if not scraper.is_native(storage):
            raise ValueError('Scheduled ingestion requires marketplace schema')
        try:
            gemini = scraper.genai.Client(api_key=scraper.required('GEMINI_API_KEY'),
                http_options=scraper.types.HttpOptions(timeout=30000))
        except Exception as exc:
            LOG.warning('Gemini unavailable; extraction will retry (%s)', type(exc).__name__)
        try:
            async with asyncio.timeout(DRAIN_SECONDS + RUN_SLACK_SECONDS):
                pipeline = await drain_inbox_passes(gemini, db, storage, limit=BATCH_SIZE, budget_seconds=90,
                    groq_api_key=os.environ.get("GROQ_API_KEY"),
                    groq_model=os.environ.get("GROQ_MODEL", GROQ_MODEL_DEFAULT),
                    owner=str(uuid4()))
        except TimeoutError:
            error = 'drain_timeout'
            pipeline = pipeline or {'processed': 0, 'jobs': 0, 'retrying': 0, 'failed': 0,
                                    'deferred': 0, 'review_held': 0, 'filtered': 0,
                                    'batched': 0, 'batch_error': None}
    finally:
        if gemini:
            await gemini.aio.aclose()
            gemini.close()
    summary = {'channels': len(channels), 'completed': 0, 'queued': 0, **pipeline,
               'error': error or ('inbox_write_failure' if pipeline.get('failed') else None)}
    LOG.info('Telegram backlog drain complete: %s', summary)
    return summary


async def listen(client, gemini, db, channels, storage, parser='hybrid', catchup_interval=60):
    """Register before catch-up; atomic source receipts serialize competing commits."""
    entities = [await client.get_entity(c) for c in channels]
    sources = {e.id: (getattr(e, 'username', None) or str(e.id)) for e in entities}
    gate = asyncio.Semaphore(3)

    async def ingest(post, chat_id, source):
        async with gate:
            for attempt in range(3):
                try:
                    await scraper.ingest_message(gemini, db, post, chat_id, source, False, storage, parser)
                    return True
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.warning('Live ingestion retry (%s)', type(exc).__name__)
                    if attempt < 2:
                        await asyncio.sleep(2 ** attempt)
                    # ingest_message already persisted failed writes to the outbox.
            return False

    async def on_message(event):
        chat = await event.get_chat()
        await ingest(event.message, chat.id, sources[chat.id])

    new_event, edit_event = events.NewMessage(chats=entities), events.MessageEdited(chats=entities)
    client.add_event_handler(on_message, new_event)
    client.add_event_handler(on_message, edit_event)

    async def catchup():
        while True:
            try:
                await asyncio.to_thread(scraper.replay_outbox, db, storage)
                from telegram_pipeline import drain_inbox
                await drain_inbox(gemini,db,storage)
                # Checkpoints also cover reconnects/outages beyond the last 100 posts.
                for entity in entities:
                    key = sources[entity.id]
                    state, has_column = await load_checkpoint(db, key.lower())
                    after_id = checkpoint_cursor(state, has_column)
                    previous = state.get('last_success_at')
                    since = None
                    if after_id is None:
                        since = (datetime.fromisoformat(previous.replace('Z', '+00:00')) - timedelta(hours=1)
                                 if isinstance(previous, str) else utcnow() - timedelta(days=3))
                    started = utcnow().isoformat()
                    posts = []
                    async for post in client.iter_messages(entity, limit=None):
                        if after_id is not None and post.id <= after_id:
                            break
                        if since and post.date < since:
                            break
                        posts.append(post)
                    for post in reversed(posts):
                        if not await ingest(post, entity.id, key):
                            raise RuntimeError("Catch-up remains incomplete")
                    # Failed live writes remain in the durable local outbox; replay
                    # above and on the next cycle continues independently of history.
                    new_cursor = max([after_id or 0] + [post.id for post in posts]) or None
                    checkpoint = {'channel': key.lower(), 'last_success_at': started,
                                  'counts': {CURSOR_COLUMN: new_cursor}}
                    if has_column:
                        checkpoint[CURSOR_COLUMN] = new_cursor
                    await asyncio.to_thread(lambda: db.table('telegram_sync_checkpoints').upsert(checkpoint, on_conflict='channel').execute())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning('Listener catch-up failed (%s)', type(exc).__name__)
            await asyncio.sleep(catchup_interval)

    task = None
    try:
        await client.catch_up()
        task = asyncio.create_task(catchup())
        LOG.info('Telegram listener active for %d monitored channels', len(entities))
        await client.run_until_disconnected()
        raise ConnectionError('Telegram listener disconnected')
    finally:
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        client.remove_event_handler(on_message, new_event)
        client.remove_event_handler(on_message, edit_event)


def main() -> int:
    """GitHub Actions entry point: one batched sync, never the per-message CLI."""
    from uuid import uuid4
    from supabase import create_client
    from supabase.lib.client_options import SyncClientOptions
    from telegram_scraper import channels_from_env, required

    db = create_client(required('SUPABASE_URL'), required('SUPABASE_SERVICE_ROLE_KEY'),
                       options=SyncClientOptions(postgrest_client_timeout=20))
    reason = sync_gate_reason(load_sync_control(db))
    if reason:
        print(skipped_summary(reason))
        return 0
    channels = channels_from_env()
    owner = str(uuid4())
    now = utcnow().isoformat()
    claimed = db.table('telegram_sync_control').update({
        'lease_owner': owner, 'lease_until': (utcnow() + timedelta(seconds=SYNC_LEASE_SECONDS)).isoformat(),
    }).eq('id', 1).or_(f'lease_until.is.null,lease_until.lt.{now}').execute().data
    if not claimed:
        # Lease is held by another process: still drain the pending backlog
        # without scraping new channel history. Only the scrape needs the lease.
        summary = asyncio.run(drain_backlog(db, channels, force=True))
        print(summary)
        return 1 if summary.get('error') else 0
    summary = asyncio.run(scheduled_sync(db, owner, channels))
    print(summary)
    return 1 if summary.get('error') else 0


if __name__ == '__main__':
    raise SystemExit(main())
