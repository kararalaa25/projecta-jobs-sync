"""Durable message inbox, grounded multi-job extraction and atomic publication.

The inbox is service-role only. Both cron and Telethon use this module; local
outboxes are a secondary recovery aid, never the source of serverless durability.
"""
import asyncio
import contextvars
import json
import logging
import os
import re
import traceback
from difflib import SequenceMatcher
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid4, uuid5

import telegram_scraper as scraper

LOG = logging.getLogger('telegram_pipeline')
PARSER_VERSION = 4
BATCH_SIZE = 15
BATCH_MAX_AGE = timedelta(hours=2)
MAX_ATTEMPTS = int(os.getenv('TELEGRAM_MAX_ATTEMPTS', '8'))
FUTURE_DUE = '9999-12-31T23:59:59+00:00'
RETRY_SLOT_CAP = 5
CLAIM_LEASE_SECONDS = 300

# Per-item timeout so a single slow Gemini extraction cannot block the semaphore
# or exhaust the drain budget. It must exceed the internal provider chain
# (_parse_schema 45s for Gemini + 15s Groq fallback ~60s) so a slow Gemini call
# is allowed to fall through to Groq and then deterministic parsing instead of
# being cancelled into a TimeoutError retry loop.
ITEM_TIMEOUT_SECONDS = 70
DEDUP_WINDOW = timedelta(days=7)
DEDUP_SCAN_LIMIT = 500
MAX_SPLIT_OFFERS = 20


def retry_due(attempts, now=None):
    """Bounded exponential backoff matching the commit RPC (max 6h)."""
    seconds = min(21600, 300 * 2 ** min(int(attempts), 6))
    return ((now or datetime.now(timezone.utc)) + timedelta(seconds=seconds)).isoformat()


def _queued_at(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    try:
        return datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None


def batch_due(rows, now=None):
    """Publish at 15 queued posts or when the oldest queue item is 2h old.

    Live schema mapping: queued_at is observed_at, processed is state='complete'.
    """
    if not rows:
        return False, 0
    now = now or datetime.now(timezone.utc)
    stamps = [stamp for stamp in (_queued_at(row.get('observed_at')) for row in rows) if stamp]
    age = max(0, int((now - min(stamps)).total_seconds())) if stamps else 0
    return len(rows) >= BATCH_SIZE or age >= BATCH_MAX_AGE.total_seconds(), age


def find_duplicates(candidates, prior_rows, now=None):
    """Oldest wins across channels: normalized text, with a coarse role/place/contact key."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - DEDUP_WINDOW
    keys = {row['message_key'] for row in candidates}
    seen = {}  # signature hash -> [(message_key, normalized text)]

    def signatures(row):
        text = row['raw_text']
        return (scraper.dedup_hash(text), scraper.coarse_dedup_hash(text)), scraper.content_signature(text)

    def index(rows):
        for row in sorted(rows, key=lambda item: str(item.get('observed_at') or '')):
            observed = _queued_at(row.get('observed_at'))
            if observed is None or observed < cutoff:
                continue
            hashes, text = signatures(row)
            for value in hashes:
                if value:
                    seen.setdefault(value, []).append((row['message_key'], text))

    index([row for row in prior_rows
           if row.get('state') == 'complete' and row.get('message_key') not in keys])
    duplicates = {}
    for row in sorted(candidates, key=lambda item: str(item.get('observed_at') or '')):
        hashes, text = signatures(row)
        original = None
        for value in hashes:
            for other_key, other_text in seen.get(value, []):
                # A shared phone and city alone must not collapse distinct offers.
                if other_key != row['message_key'] and SequenceMatcher(
                        None, text, other_text).ratio() >= 0.85:
                    original = other_key
                    break
            if original:
                break
        if original:
            duplicates[row['message_key']] = f'duplicate:of:{original}'
            continue
        for value in hashes:
            if value:
                seen.setdefault(value, []).append((row['message_key'], text))
    return duplicates

DIAGNOSTIC_PREFIX = 'failed:'
DIAGNOSTIC_STAGES = frozenset({'parse','records','fallback','hold','deletion','commit'})
_STAGE = contextvars.ContextVar('telegram_ingestion_stage', default='unknown')


async def retry_io(call, attempts=3):
    """Retry transient I/O only; cancellation and permanent data errors propagate."""
    for attempt in range(attempts):
        try:
            return await asyncio.to_thread(call)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = str(getattr(exc, 'code', ''))
            transient = isinstance(exc, (OSError, TimeoutError, scraper.httpx.TransportError)) or code in {'429','500','502','503','504','40001','40P01','57014'} or code.startswith('08')
            if not transient or attempt == attempts - 1:
                raise
            await asyncio.sleep(2 ** attempt)


def enqueue_post(db, post, chat_id, channel):
    """One RPC makes receipt creation/edit ordering atomic across workers."""
    now = datetime.now(timezone.utc).isoformat()
    return db.rpc('enqueue_telegram_message', {'p_message': {
        'message_key': scraper.message_key(chat_id, channel, post.id),
        'chat_id': chat_id, 'channel': channel.lower().lstrip('@'),
        'message_id': post.id, 'raw_text': post.raw_text or '',
        'posted_at': post.date.isoformat(),
        'observed_at': getattr(post, 'observed_at', now),
        'source_hash': scraper.text_hash(post.raw_text or ''),
    }, 'p_parser_version': PARSER_VERSION}).execute().data


def claim_inbox(db, owner, limit=BATCH_SIZE, retry_limit=RETRY_SLOT_CAP, lease_seconds=CLAIM_LEASE_SECONDS):
    """Atomically claim pending and retry ingestion receipts via the claim RPC.

    Uses FOR UPDATE SKIP LOCKED so concurrent workers never claim the same row.
    Returns the claimed receipt rows, each carrying claim_token, lease_owner,
    and lease_until. The caller is responsible for releasing claims on rows it
    will not process.
    """
    lease_seconds = max(1, min(int(lease_seconds), 3600))
    limit = max(0, min(int(limit), 100))
    retry_limit = max(0, min(int(retry_limit), 20))
    result = db.rpc('claim_telegram_inbox', {
        'p_owner': owner,
        'p_limit': limit,
        'p_retry_limit': retry_limit,
        'p_lease_seconds': lease_seconds,
    }).execute()
    return result.data or []


def release_claims(db, rows, owner):
    """Clear claim fields only for rows whose claim belongs to this worker.

    A release must never clear a claim that another worker has acquired.
    Each row is updated only where claim_token matches the row's own token,
    which is the token this worker received when it claimed the row.
    """
    for row in rows or []:
        token = row.get('claim_token')
        if not token:
            continue
        db.table('telegram_ingestion_messages').update({
            'claim_token': None,
            'lease_owner': None,
            'lease_until': None,
            'updated_at': datetime.now(timezone.utc).isoformat(),
        }).eq('message_key', row['message_key']).eq('claim_token', token).execute()


def fallback_post(text):
    """Conservative splitting of explicit numbered job sections during AI outages.

    Responsibility/qualification bullets are not offers. Multi-job digest posts
    are split on digest separators (e.g. "❍✦ —— DNAIRAQ™") so each sub-listing is
    extracted independently: a malformed item is logged and skipped without
    failing the whole message or dropping its siblings.
    """
    jobs, shared = [], []
    for item in scraper.split_digest_items(text):
        try:
            item_jobs, item_shared = _fallback_item(item)
            jobs.extend(item_jobs)
            shared.extend(item_shared)
        except Exception:
            LOG.warning('Digest item skipped; continuing with remaining items')
    parsed = scraper.ParsedPost(jobs=jobs, shared_context=shared)
    kept, ambiguous = scraper.validate_shared_context(text, parsed.jobs, parsed.shared_context)
    parsed.shared_context = kept
    if ambiguous:
        scraper.add_review_reason(parsed, 'ambiguous_shared_contact')
    return parsed


def _fallback_item(text):
    """Extract jobs + shared context from a single digest item (no re-splitting)."""
    starts = [start for start, _ in scraper.explicit_job_sections(text)]
    end = len(text)
    shared = [text[:starts[0]].strip()] if len(starts) > 1 and text[:starts[0]].strip() else []
    if len(starts) > 1:
        for marker in re.finditer(r"(?im)^[^\S\n]*(?:للتقديم|للتواصل|التقديم|التواصل|apply|contact)[^\n]*(?:لجميع|لكل|جميع|لكافة|كافة|\ball\b)[^\n]*", text):
            if marker.start() > starts[-1]:
                end = marker.start()
                shared.append(text[end:].strip())
                break
    if len(starts) > 1 and end == len(text):
        lines = text[starts[-1]:].splitlines()
        for offset, line in enumerate(lines[1:], start=1):
            stripped = line.strip()
            if not stripped or scraper.hiring_marker_present(stripped) or scraper.classify_roles(stripped):
                continue
            contacts = scraper.extract_contacts(stripped)
            if any(contacts.values()):
                cut = starts[-1] + sum(len(part) + 1 for part in lines[:offset])
                if cut < len(text):
                    end = cut
                    shared.append(text[end:].strip())
                break
    sections = [text[a:b].strip() for a,b in zip(starts, starts[1:] + [end])] if len(starts) > 1 else [text.strip()]
    jobs = []
    for section in sections:
        job = scraper.regex_job(section)
        if job is None and len(starts) > 1 and scraper.raw_job_allowed(text):
            job = scraper.regex_job('مطلوب للعمل\n' + section)
        if job:
            jobs.append(scraper.ExtractedJob(**job.model_dump(), source_text=section))
    return jobs, shared


def job_records(parsed, message, chat_id, channel, storage, fallback=False):
    """Scope contacts, classification and locations to one offer + common context."""
    records, seen = [], set()
    offer_keys = set()  # dedup identical role+city+salary offers within one message
    channel = str(channel).strip().lstrip('@').lower()
    common = '\n'.join(parsed.shared_context)
    common_contacts = scraper.extract_contacts(common)
    ordered = sorted(parsed.jobs, key=lambda j: (message.raw_text.find(j.source_text), j.role_category or "", j.title or ""))
    local_contacts = [scraper.extract_contacts(job.source_text.strip()) for job in ordered]
    # A "shared" value that also appears as one section's local contact is not
    # shared at all; inheriting it would leak one role's contact to its siblings.
    local_values = {key: {item[key] for item in local_contacts if item.get(key)} for key in common_contacts}
    shared_contacts = {key: (value if value and value not in local_values[key] else None)
                       for key, value in common_contacts.items()}
    for job, local in zip(ordered, local_contacts):
        if not job.is_job_offer or job.disposition in ('marketplace_item', 'ignore'):
            continue
        section = job.source_text.strip()
        contacts = {key: local[key] or shared_contacts[key] for key in local}
        roles = scraper.classify_roles(job.title or '') or scraper.classify_roles(section)
        role_categories = list(dict.fromkeys(r for r in [*roles, job.role_category] if r))
        title = (job.title or next((line.strip() for line in section.splitlines() if line.strip()), 'فرصة عمل')).strip()[:200]
        if len(role_categories) != 1 or not job.title or not job.title.strip():
            scraper.add_review_reason(parsed, 'unknown_specialty')
        places = scraper.locations(section) or scraper.locations(common)
        default_city = places[0] if places else (job.city if job.city in [g['id'] for g in scraper.GOVERNORATES] else '')
        # One LLM job may bundle several roles/cities; publish each as its own offer.
        count = min(MAX_SPLIT_OFFERS, max(len(role_categories), len(places), 1))
        for offset in range(count):
            role = role_categories[offset % len(role_categories)] if role_categories else ''
            city = places[offset % len(places)] if places else default_city
            lines = [line.strip() for line in section.splitlines()
                     if line.strip() and role in scraper.classify_roles(line)]
            part = lines[0] if lines else section
            scope = part + ('\n' + common if common else '')
            part_contacts = scraper.extract_contacts(part) if part != section else contacts
            part_contacts = {key: part_contacts[key] or contacts[key] for key in contacts}
            part_places = scraper.locations(part) or ([city] if city else [])
            variant_title = part[:200] if count > 1 and lines else title
            description = part + ('\n\n' + common if common else '')
            # Don't multiply identical extractions, but keep same-role distinct offers.
            fingerprint = (part,role,city,job.company_name,job.salary_text,job.employment_type)
            if fingerprint in seen:
                continue
            seen.add(fingerprint)
            index = len(records)
            base = scraper.native_id(chat_id,channel,message.id)
            identity = base if index==0 else str(uuid5(NAMESPACE_URL,f'projecta-jobs:telegram:{scraper.message_key(chat_id,channel,message.id)}:job:{index+1}'))
            schedule = scraper.employment_type(part) or scraper.employment_type(common) or job.employment_type
            native_schedule = scraper.native_employment(schedule)
            salary = job.salary_text if job.salary_text and job.salary_text in scope else scraper.salary_text(part) or scraper.salary_text(common)
            # Skip near-duplicate offers: same role, city and salary within one
            # message so a single post does not emit identical offer cards.
            if role and (role, city, salary) in offer_keys:
                continue
            offer_keys.add((role, city, salary))
            meta = {'phone':part_contacts['contact_phone'],'whatsapp':part_contacts['contact_whatsapp'],'telegram':part_contacts['contact_telegram'],
                    'company_name':job.company_name if job.company_name and job.company_name in scope else None,'source_url':scraper.telegram_source_url(chat_id,channel,message.id),
                    'telegram_message_id':scraper.message_key(chat_id,channel,message.id),'source_message_key':scraper.message_key(chat_id,channel,message.id),
                    'source_text_hash':scraper.text_hash(message.raw_text),'source_posted_at':message.date.isoformat(),
                    'role_category':role,'role_categories':[role] if role else [],'governorate':city or None,'governorates':part_places,
                    'employment_type':schedule,'parsing_status':'retry' if fallback else 'parsed','parser_version':PARSER_VERSION,'job_index':index+1,
                    'classification':getattr(parsed,'classification',None),'disposition':job.disposition,
                    'needs_review':bool(getattr(parsed,'needs_review',False) or fallback),
                    'review_reasons':list(getattr(parsed,'review_reasons',[]) or [])}
            records.append({'id':identity,'title':variant_title,'description':description,'role_category':role,
                            'location_city':city or '', 'salary_range':salary,'employment_type':native_schedule,
                            'source':'telegram','created_at':message.date.isoformat(),'contact_info':json.dumps(meta,ensure_ascii=False),
                            **scraper.native_contact_fields(part_contacts,storage)})
    return records


PENDING_RPC = 'commit_telegram_jobs_initial_status'
REVIEW_PREFIX = 'review:'
EXHAUSTED_PREFIX = 'exhausted:'


def retry_state(receipt, error):
    """Cap retries; exhausted rows are parked far in the future, never hot-looped."""
    attempts = int(receipt.get('attempts') or 0) + 1
    if attempts >= MAX_ATTEMPTS:
        return attempts, FUTURE_DUE, (EXHAUSTED_PREFIX + error)[:100]
    return attempts, retry_due(attempts), error[:100]


async def reconcile_missing_jobs(db):
    """Re-queue complete receipts whose published job_ids left the public jobs table.

    A receipt whose job_ids are no longer present in job_offers is re-queued once
    (state=pending) so the next drain republishes it. Runs once per scheduled sync.

    Rows with an active claim are skipped so a worker in the middle of publishing
    is not disturbed.
    """
    rows = await retry_io(lambda: db.table('telegram_ingestion_messages')
        .select('message_key,job_ids').eq('state', 'complete')
        .is_('claim_token', None).execute())
    requeued = []
    for row in rows.data or []:
        ids = row.get('job_ids') or []
        if not ids:
            continue
        present = await retry_io(lambda: db.table('job_offers').select('id')
            .in_('id', ids).execute())
        present_ids = {r['id'] for r in (present.data or [])}
        if any(job_id not in present_ids for job_id in ids):
            requeued.append(row['message_key'])
    for key in requeued:
        await retry_io(lambda: db.table('telegram_ingestion_messages').update({
            'state': 'pending', 'error_type': None, 'error_message': None,
            'attempts': 0, 'next_attempt_at': datetime.now(timezone.utc).isoformat(),
            'updated_at': datetime.now(timezone.utc).isoformat(),
        }).eq('message_key', key).is_('claim_token', None).execute())
    return requeued


def set_stage(stage):
    """Mark the processing stage for a possible later failure diagnostic."""
    if stage in DIAGNOSTIC_STAGES:
        _STAGE.set(stage)


async def record_failed_receipt(db, receipt, exc, claim_token=None):
    """Attach sanitized stage/category to a failed receipt, without interrupting ingestion.

    When claim_token is provided, the update is scoped to that token so a stale
    worker cannot modify a receipt another worker has claimed.
    """
    try:
        if str(receipt.get('error_type') or '').startswith(REVIEW_PREFIX):
            return None  # Never rewrite a moderation hold.
        stage = _STAGE.get()
        if stage not in DIAGNOSTIC_STAGES:
            stage = 'unknown'
        error = f'{DIAGNOSTIC_PREFIX}{stage}:{scraper.validation_detail(exc)}'
        attempts, due, value = retry_state(receipt, error)
        now = datetime.now(timezone.utc).isoformat()
        error_message = f'{type(exc).__name__}: {exc}'[:1000]

        def write():
            q = (db.table('telegram_ingestion_messages').update({
                'error_type': value, 'error_message': error_message,
                'attempts': attempts, 'next_attempt_at': due, 'updated_at': now,
            }).eq('message_key', receipt['message_key']).neq('state', 'complete').or_(
                'error_type.is.null,error_type.not.like.review:%'))
            if claim_token is not None:
                q = q.eq('claim_token', claim_token)
            return q.execute()

        result = await asyncio.to_thread(write)  # A failing DB must not block other receipts.
        if claim_token is not None and not result.data:
            # No row matched: the claim was already lost. Do not retry or
            # increment attempts for a receipt this worker no longer owns.
            LOG.warning('Claim lost on failure update for %s', receipt.get('message_key'))
        return value
    except Exception as diag_exc:
        LOG.warning('Failure diagnostic unavailable (%s)', type(diag_exc).__name__)
        return None


def pending_rpc_unavailable(exc):
    """True only for a missing/unsupported additive RPC, never for data errors."""
    code = str(getattr(exc, 'code', ''))
    message = str(exc).lower()
    return (code in {'PGRST202', '42883'} or PENDING_RPC in message
            or ('function' in message and 'does not exist' in message))


def commit_jobs(db, receipt, records, retry=False, error=None, *, initial_status=None,
                claim_token=None):
    """Route uncertain records to the pending RPC; never downgrade to active.

    claim_token is passed to the publication RPC which validates it after
    acquiring the row lock. A stale worker whose claim was lost gets a
    claim_lost outcome and makes no changes.
    """
    params = {'p_message_key':receipt['message_key'],
        'p_source_hash':receipt['source_hash'],'p_records':records,'p_parser_version':PARSER_VERSION,
        'p_retry':retry,'p_error_type':error,
        'p_legacy_id':scraper.native_id(receipt['chat_id'],receipt['channel'],receipt['message_id']),
        'p_claim_token':claim_token}
    if initial_status == 'pending':
        params['p_initial_status'] = 'pending'
        return db.rpc(PENDING_RPC, params).execute().data
    return db.rpc('commit_telegram_jobs', params).execute().data


def published_source_hashes(db, receipt):
    """Read only the hash metadata of previously published children."""
    ids = receipt.get('job_ids') or []
    if not ids:
        return set()
    try:
        rows = db.table('job_offers').select('contact_info').in_('id', ids).execute().data or []
    except Exception:
        return set()
    hashes = set()
    for row in rows:
        try:
            value = json.loads(row.get('contact_info') or '{}').get('source_text_hash')
        except (ValueError, TypeError, AttributeError):
            continue
        if value:
            hashes.add(value)
    return hashes


def hold_receipt(db, receipt, reason, claim_token=None):
    """Park a receipt for review, with backoff, without touching published work.

    When claim_token is provided, the update is scoped to that token so a stale
    worker cannot hold a receipt another worker has claimed. Returns None when
    no row matches (stale worker).
    """
    if receipt.get('state') == 'complete' or receipt.get('job_ids'):
        return None
    attempts, due, error = retry_state(receipt, REVIEW_PREFIX + reason)
    now = datetime.now(timezone.utc).isoformat()
    q = (db.table('telegram_ingestion_messages').update({
        'state':'retry','error_type':error,'attempts':attempts,
        'next_attempt_at':due,'updated_at':now,
    }).eq('message_key',receipt['message_key']).neq('state','complete'))
    if claim_token is not None:
        q = q.eq('claim_token', claim_token)
    result = q.execute().data
    if claim_token is not None and not result:
        # No row matched: claim was already lost. Return None so the caller
        # knows this worker no longer owns the receipt.
        return None
    return result


def cleanup_stuck_retries(db):
    """Promote exhausted retry rows to a terminal dead-letter state.

    Rows with attempts >= MAX_ATTEMPTS or error_type like 'exhausted:%' have been
    retried to exhaustion and must never be selected again. A row parked at
    FUTURE_DUE is not retried by the queue reader, but this makes the terminal
    state explicit so retry backlogs never require manual intervention.

    Both state='retry' and state='pending' rows are reclaimed: record_failed_receipt
    leaves state as 'pending' while incrementing attempts, so exhausted pending
    rows would otherwise be filtered out by drain_inbox forever (lt attempts,
    lte next_attempt_at) and never reach dead_letter.
    """
    now = datetime.now(timezone.utc).isoformat()
    try:
        result = db.table('telegram_ingestion_messages').update({
            'state': 'dead_letter', 'error_type': 'exhausted:max_attempts',
            'next_attempt_at': FUTURE_DUE, 'updated_at': now,
        }).eq('state', 'retry').is_('claim_token', None).or_(
            'attempts.gte.%d,error_type.like.exhausted:%%' % MAX_ATTEMPTS
        ).execute()
        # Reclaim exhausted pending rows too: they carry FUTURE_DUE / attempts >=
        # MAX_ATTEMPTS and are invisible to the queue reader, so they must be
        # parked explicitly instead of stalling the backlog forever.
        pending_result = db.table('telegram_ingestion_messages').update({
            'state': 'dead_letter', 'error_type': 'exhausted:max_attempts',
            'next_attempt_at': FUTURE_DUE, 'updated_at': now,
        }).eq('state', 'pending').is_('claim_token', None).or_(
            'attempts.gte.%d,error_type.like.exhausted:%%' % MAX_ATTEMPTS
        ).execute()
        return result
    except Exception as exc:
        LOG.warning('Retry cleanup unavailable (%s)', type(exc).__name__)
        return None


def deletion_decision(db, receipt, text, records):
    """Return 'delete' only for a verified whole-post closure, else 'hold'."""
    prior = receipt.get('job_ids') or []
    if not prior or records:
        return 'normal'
    if scraper.hiring_marker_present(text) or scraper.explicit_job_sections(text):
        return 'hold'
    if not scraper.explicit_closure(text):
        return 'hold'
    hashes = published_source_hashes(db, receipt)
    if not hashes or receipt.get('source_hash') in hashes:
        return 'hold'  # unchanged text is a reclassification, not a publisher edit
    if len(prior) > 1 and not scraper.all_positions_signal(text):
        return 'hold'  # one closed vacancy must not remove its siblings
    return 'delete'


async def process_receipt(gemini, db, receipt, storage, parser='hybrid', *,
                          parsed=None, prefiltered=False, batch_failure=None, duplicate=None,
                          claim_token=None,
                          groq_api_key: str | None = None, groq_model: str | None = None):
    if receipt.get('state') == 'complete':
        return {'outcome':'unchanged','jobs':0,'retry':False,'filtered':False}
    if duplicate:
        set_stage('commit')
        result = await retry_io(lambda:commit_jobs(db,receipt,[],False,duplicate,
                                                   claim_token=claim_token))
        return {'outcome':result,'jobs':0,'retry':False,'duplicate':True,'filtered':False}
    set_stage('parse')
    message = SimpleNamespace(id=receipt['message_id'],raw_text=receipt['raw_text'],
                              date=_queued_at(receipt.get('posted_at')) or datetime.now(timezone.utc))
    text = message.raw_text
    records, fallback, error = [], False, None
    classification, needs_review, review_reasons = None, False, []
    prior_ids = receipt.get('job_ids') or []

    def held(reason):
        set_stage('hold')
        hold_receipt(db, receipt, reason, claim_token=claim_token)
        return {'outcome':'held','jobs':0,'retry':True,'held':True,'reason':reason}

    def use_fallback(reason):
        nonlocal fallback, error, parsed, records, needs_review, review_reasons
        fallback, error = True, reason
        set_stage('fallback')
        parsed = fallback_post(text)
        records = job_records(parsed,message,receipt['chat_id'],receipt['channel'],storage,True)
        # Keep the original readable while AI is unavailable; publish it now.
        if not records and scraper.raw_job_allowed(text):
            records=[scraper.raw_record(message,receipt['chat_id'],receipt['channel'],storage)]
        needs_review = True
        review_reasons = list(getattr(parsed,'review_reasons',[]) or [])
        LOG.warning('AI extraction unavailable; publishing fallback (%s)',error)

    # The local gate and a failed batch both avoid any per-message provider call.
    if prefiltered or not scraper.ingestion_allowed(text):
        parsed = scraper.ParsedPost(jobs=[])
    elif batch_failure:
        use_fallback(batch_failure)
    elif text.strip():
        try:
            if parsed is None:
                if parser=='regex':
                    parsed = fallback_post(text)
                    fallback = True  # Explicit regex mode still leaves AI enrichment pending.
                else:
                    parsed = await scraper.parse_jobs(gemini, text, groq_api_key=groq_api_key, groq_model=groq_model)
            set_stage('records')
            # Missing role, city or salary is a review flag, never a failed post.
            records = job_records(parsed,message,receipt['chat_id'],receipt['channel'],storage,fallback)
            if any(j.is_job_offer for j in parsed.jobs) and not records:
                scraper.add_review_reason(parsed, 'no_grounded_offerings')
            classification = getattr(parsed,'classification',None)
            needs_review = bool(getattr(parsed,'needs_review',False))
            review_reasons = list(getattr(parsed,'review_reasons',[]) or [])
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            use_fallback(f"{type(exc).__name__}: {exc}")
            LOG.warning('process_receipt failed for message_key=%s: %s: %s', receipt.get('message_key'), type(exc).__name__, exc)
            LOG.debug('Traceback:\n%s', traceback.format_exc())
            await record_failed_receipt(db, receipt, exc, claim_token=claim_token)

    if prior_ids and records and len(records) < len(prior_ids):
        return held('partial_group_change')
    set_stage('deletion')
    if prior_ids and not records and deletion_decision(db, receipt, text, records) == 'hold':
        return held('nonoffer_reclassification')
    if not records:
        # Non-job / agency / distributor solicitations and posts with no
        # grounded offering are filtered out cleanly: they publish nothing and
        # are never routed into a retry loop.
        if not scraper.ingestion_allowed(text):
            set_stage('commit')
            result = await retry_io(lambda:commit_jobs(db,receipt,[],False,'filtered:non_job',
                                                       claim_token=claim_token))
            return {'outcome':result,'jobs':0,'retry':False,'filtered':True,
                    'needs_review':False,'review_reasons':[]}
        if needs_review:
            # Genuine review-held items go to a dedicated non-retrying state.
            set_stage('commit')
            reason = ('review:' + ';'.join(review_reasons or ['review_required']))[:100]
            result = await retry_io(lambda:commit_jobs(db,receipt,[],False,reason,
                                                       claim_token=claim_token))
            return {'outcome':result,'jobs':0,'retry':False,'needs_review':True,
                    'review_reasons':review_reasons,'filtered':False}

    needs_pending = bool(needs_review or classification == 'mixed' or fallback)
    set_stage('commit')
    try:
        # Publish in this run; uncertain records are inserted as pending, not retried.
        result = await retry_io(lambda:commit_jobs(db,receipt,records,False,error,
            initial_status='pending' if needs_pending else None,
            claim_token=claim_token))
    except Exception as exc:
        if needs_pending and pending_rpc_unavailable(exc):
            # Fail closed: the old RPC must never publish uncertain jobs as active.
            return held('pending_rpc_unavailable')
        raise
    return {'outcome':result,'jobs':len(records) if result not in {'unchanged','superseded','held'} else 0,
            'retry':fallback,'needs_review':needs_review,'review_reasons':review_reasons,
            'classification':classification,'filtered':prefiltered or not scraper.ingestion_allowed(text)}


async def ingest_native_message(gemini, db, message, chat_id, channel, dry_run=False, storage='native', parser='hybrid'):
    if not message.raw_text or not message.raw_text.strip():
        return 'empty'
    if dry_run:
        try:
            parsed = fallback_post(message.raw_text) if parser=='regex' else await scraper.parse_jobs(gemini,message.raw_text)
            return 'would_upsert' if job_records(parsed,message,chat_id,channel,storage,parser=='regex') else 'not_job'
        except Exception:
            return 'would_upsert_raw' if scraper.raw_job_allowed(message.raw_text) else 'not_job' 
    try:
        receipt = await retry_io(lambda:enqueue_post(db,message,chat_id,channel))
    except Exception:
        # Persistent workers have a private disk outbox as a second recovery path.
        # Cron does not advance its source checkpoint when enqueueing fails.
        await asyncio.to_thread(scraper.queue_record,scraper.raw_record(message,chat_id,channel,storage),storage)
        raise
    due = _queued_at(receipt.get('next_attempt_at'))
    if receipt['state']=='complete' or (due and due > datetime.now(timezone.utc)):
        return 'unchanged'
    result = await process_receipt(gemini,db,receipt,storage,parser)
    return 'upserted_raw' if result['retry'] else ('upserted' if result['jobs'] else 'not_job')


def review_held(receipt):
    return str(receipt.get('error_type') or '').startswith(REVIEW_PREFIX)


async def drain_inbox(gemini, db, storage, limit=BATCH_SIZE, budget_seconds=60,
                      groq_api_key: str | None = None, groq_model: str | None = None,
                      owner: str | None = None):
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat()
    if owner is None:
        owner = str(uuid4())
    # One global queue across all channels: never group or cap by channel.
    # Atomically claim pending and retry receipts via FOR UPDATE SKIP LOCKED.
    rows = await retry_io(lambda: claim_inbox(db, owner,
        limit=limit, retry_limit=RETRY_SLOT_CAP, lease_seconds=CLAIM_LEASE_SECONDS))
    held_count = sum(review_held(row) for row in rows)
    candidates = [row for row in rows if not review_held(row)]
    due, oldest_age = batch_due(candidates, now_dt)
    if not due:
        # Below threshold: release all claims so other workers can reclaim.
        release_claims(db, rows, owner)
        LOG.info('Inbox below threshold: queued=%d oldest_age_seconds=%d',len(candidates),oldest_age)
        return {'status':'below_threshold','queued':len(candidates),'oldest_age_seconds':oldest_age,
                'processed':0,'jobs':0,'retrying':0,'failed':0,'deferred':0,
                'review_held':held_count,'filtered':0,'batched':0,'batch_error':None,'duplicates':0}

    # Skip cross-channel reposts before any provider call; the oldest wins.
    prior = await retry_io(lambda:db.table('telegram_ingestion_messages')
        .select('message_key,raw_text,observed_at,channel')
        .in_('state',['complete']).order('observed_at',desc=True)
        .limit(DEDUP_SCAN_LIMIT).execute())
    duplicates = find_duplicates(candidates, prior.data, now_dt)
    active = [row for row in candidates if row['message_key'] not in duplicates]

    # Deterministic local filtering happens before any provider call. Filtered
    # receipts still commit an empty group so edited offers are removed safely.
    filtered = [not scraper.ingestion_allowed(row['raw_text']) for row in active]
    parseable = [index for index, is_filtered in enumerate(filtered) if not is_filtered]
    selected, oversized, batch_chars = [], [], 0
    for index in parseable:
        size = len(active[index]['raw_text'])
        # A single post too large for the batch still gets a deterministic
        # fallback; it must not be deferred forever by the size guard.
        if size > scraper.BATCH_MAX_CHARS:
            oversized.append(index)
            continue
        if (len(selected) >= scraper.BATCH_MAX_POSTS
                or batch_chars + size > scraper.BATCH_MAX_CHARS):
            break
        selected.append(index)
        batch_chars += size
    deferred_limit = len(parseable) - len(selected) - len(oversized)

    parsed_results, batch_errors, batch_failure = {}, {}, None
    if selected:
        try:
            parsed_results, batch_errors = await scraper.parse_jobs_batch(
                gemini, [active[index]['raw_text'] for index in selected])
        except Exception as exc:
            batch_failure = type(exc).__name__

    gate=asyncio.Semaphore(3)
    async def process(receipt, *, parsed=None, is_filtered=False, failure=None, duplicate=None,
                      claim_token=None,
                      groq_api_key: str | None = None, groq_model: str | None = None):
        async with gate:
            token = _STAGE.set('unknown')
            try:
                return await asyncio.wait_for(
                    process_receipt(gemini,db,receipt,storage,parsed=parsed,
                        prefiltered=is_filtered,batch_failure=failure,duplicate=duplicate,
                        claim_token=claim_token,
                        groq_api_key=groq_api_key, groq_model=groq_model),
                    timeout=ITEM_TIMEOUT_SECONDS)
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                stage = _STAGE.get()
                if stage not in DIAGNOSTIC_STAGES:
                    stage = 'unknown'
                LOG.warning('Inbox item timed out after %ss (stage=%s)',ITEM_TIMEOUT_SECONDS,stage)
                await record_failed_receipt(db,receipt,TimeoutError(
                    f'item extraction timed out after {ITEM_TIMEOUT_SECONDS}s'),
                    claim_token=claim_token)
                return {'outcome':'failed','jobs':0,'retry':True}
            except Exception as exc:
                stage = _STAGE.get()
                if stage not in DIAGNOSTIC_STAGES:
                    stage = 'unknown'
                LOG.warning('Inbox write remains pending (stage=%s, %s)',stage,type(exc).__name__)
                await record_failed_receipt(db,receipt,exc, claim_token=claim_token)
                return {'outcome':'failed','jobs':0,'retry':True}
            finally:
                _STAGE.reset(token)

    tasks=[]
    for index, receipt in enumerate(active):
        if filtered[index]:
            tasks.append(asyncio.create_task(process(receipt, is_filtered=True,
                claim_token=receipt.get('claim_token'),
                groq_api_key=groq_api_key, groq_model=groq_model)))
    for order, index in enumerate(selected):
        failure = batch_errors.get(order) or batch_failure
        if failure is None and order not in parsed_results:
            failure = 'MissingBatchResult'
        tasks.append(asyncio.create_task(process(active[index],
            parsed=parsed_results.get(order), failure=failure,
            claim_token=active[index].get('claim_token'),
            groq_api_key=groq_api_key, groq_model=groq_model)))
    for index in oversized:
        tasks.append(asyncio.create_task(process(active[index],
            failure='InputExceedsBatchLimit',
            claim_token=active[index].get('claim_token'),
            groq_api_key=groq_api_key, groq_model=groq_model)))
    for receipt in candidates:
        if receipt['message_key'] in duplicates:
            tasks.append(asyncio.create_task(process(receipt,
                duplicate=duplicates[receipt['message_key']],
                claim_token=receipt.get('claim_token'),
                groq_api_key=groq_api_key, groq_model=groq_model)))
    done,pending_tasks=set(),set()
    try:
        if tasks:
            done,pending_tasks=await asyncio.wait(tasks,timeout=budget_seconds)
        outcomes=[task.result() for task in done]
    finally:
        # Leave unfinished receipts durable and due for the next run. A normal
        # backlog is not a failed sync and must not exhaust the function deadline.
        for task in tasks:
            if not task.done():task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        # Release any claims still held on rows the RPC did not clear (failure
        # and hold paths update the receipt without going through commit_jobs).
        release_claims(db, rows, owner)
    return {'processed':len(outcomes),'jobs':sum(o['jobs'] for o in outcomes),
            'retrying':sum(o['retry'] for o in outcomes),'failed':sum(o['outcome']=='failed' for o in outcomes),
            'deferred':len(pending_tasks)+deferred_limit,'review_held':held_count+sum(o.get('held',False) for o in outcomes),
            'filtered':sum(o.get('filtered',False) for o in outcomes),
            'batched':len(selected),'batch_error':batch_failure,'batch_errors':len(batch_errors),
            'duplicates':len(duplicates)}
