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
from iraq_taxonomy import normalize

LOG = logging.getLogger('telegram_pipeline')
PARSER_VERSION = 4
BATCH_SIZE = 15
BATCH_MAX_AGE = timedelta(hours=2)
MAX_ATTEMPTS = int(os.getenv('TELEGRAM_MAX_ATTEMPTS', '8'))
FUTURE_DUE = '9999-12-31T23:59:59+00:00'
RETRY_SLOT_CAP = 5

# Lease duration for claim_token-based inbox claiming. Must exceed the worst-case
# drain budget (budget_seconds=90) plus per-item timeouts so a healthy worker
# never loses ownership mid-processing. Expired claims are re-claimable.
CLAIM_LEASE_SECONDS = 300

# Multi-pass draining: one scheduled run keeps draining fresh batches until the
# queue is below threshold, a pass makes no progress, or the run's drain budget
# is spent. A pass is started only with at least DRAIN_PASS_MIN_SECONDS left.
DRAIN_SECONDS = int(os.getenv('TELEGRAM_DRAIN_SECONDS', '540'))
DRAIN_PASS_MIN_SECONDS = 200
EXTRACTION_MIN_SECONDS = 30
# After Gemini fails a whole batch in a run, later passes give it this much
# time instead of the full budget (it is still tried every pass), so an
# overloaded or rate-limited Gemini does not cap throughput.
GEMINI_RETRY_BUDGET_SECONDS = 45
DRAIN_MAX_PASSES = int(os.getenv('TELEGRAM_DRAIN_MAX_PASSES', '40'))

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

    # A receipt waiting for an AI retry already has its jobs, so it counts as an
    # original; one discarded as a duplicate never does.
    index([row for row in prior_rows
           if (row.get('state') == 'complete' or (row.get('state') == 'retry' and row.get('job_ids')))
           and not str(row.get('error_type') or '').startswith('duplicate:')
           and row.get('message_key') not in keys])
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
        # Never discard a receipt that already has jobs: its empty commit would
        # remove them.
        if original and not row.get('job_ids'):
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


# Admin-saved "remember this rule" aliases (ingestion_alias_rules), loaded per drain.
ALIAS_RULES: list[dict] = []
EMAIL_RE = re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}')
APPLY_LINK_RE = re.compile(r'(?:https?://)?(?:forms\.gle|docs\.google\.com/forms|forms\.office\.com|tally\.so/r|forms\.app|form\.jotform\.com)/\S+', re.I)


# Specialist doctors file under General Physicians. The title must BE a doctor:
# a procedure ("ليزر") or "driver for a doctor" is not a physician role.
DOCTOR_TITLE_RE = re.compile(
    r'^\W*(?:مطلوب\s+)?(?:طبيب|دكتور)|\b(?:doctor|physician|surgeon|internist|ophthalmologist|dermatologist|'
    r'gyna?ecologist|cardiologist|neurologist|urologist|radiologist|pa?ediatrician|orthopa?edic)\b', re.I)
NOT_PHYSICIAN_RE = re.compile(r'بيطر|مساعد|معاون|سائق|سكرتير|veterin|assistant|driver|secretary', re.I)
# A contact recovered from outside an offer must read as "apply here", not as a sale or course.
APPLY_CUE_RE = re.compile(r'تواصل|تقديم|اتصال|مراسل|السير[ةه]|واتس|الرقم|apply|contact|\bcv\b|send|whats', re.I)
UNRELATED_RE = re.compile(r'للبيع|للإيجار|للايجار|كورس|دورة تدريبية|إجازة|اجازة|أبحث عن|ابحث عن|for sale|for rent|course', re.I)


def role_fallback(title):
    """A role for a title the taxonomy missed: a saved admin rule, or a plain doctor title."""
    doctor = bool(DOCTOR_TITLE_RE.search(title)) and not NOT_PHYSICIAN_RE.search(title)
    alias = alias_value('role', title)
    if alias == 'General Physicians' and not doctor:
        alias = None
    return alias or ('General Physicians' if doctor else None)


def alias_value(kind, text):
    value = normalize(text)
    return next((rule['normalized_value'] for rule in ALIAS_RULES
                 if rule['kind'] == kind and normalize(rule['alias_pattern']) in value), None)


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
    # The post's only phone/email/link is everyone's when one offer exists, or
    # when it sits outside every offer (a shared header or footer).
    def sole(pattern, text):
        found = list(dict.fromkeys(m.group() for m in pattern.finditer(text)))
        if len(found) != 1:
            return None
        value = found[0]
        if any(value in job.source_text.translate(scraper.ARABIC_DIGITS) for job in ordered):
            return value if len(ordered) == 1 else None
        # Outside every offer: judge its own line plus the one above it.
        lines = [line for line in text.splitlines() if line.strip()]
        at = next((i for i, line in enumerate(lines) if value.strip() in line), None)
        if at is None:
            return None
        around = '\n'.join(lines[max(0, at - 1):at + 1])
        return value if APPLY_CUE_RE.search(around) and not UNRELATED_RE.search(around) else None
    digits = message.raw_text.translate(scraper.ARABIC_DIGITS)
    phone = sole(scraper.PHONE_PATTERN, digits)
    # Only the number: other handles in the post may belong to someone else.
    sole_phone = {**scraper.extract_contacts(phone), 'contact_telegram': None} if phone else None
    sole_email, sole_link = sole(EMAIL_RE, message.raw_text), sole(APPLY_LINK_RE, message.raw_text)
    digest = scraper.split_digest_items(message.raw_text)
    for job, local in zip(ordered, local_contacts):
        if not job.is_job_offer or job.disposition in ('marketplace_item', 'ignore'):
            continue
        section = job.source_text.strip()
        contacts = {key: local[key] or shared_contacts[key] for key in local}
        single = len(ordered) == 1
        if not any(contacts.values()) and sole_phone:
            contacts = sole_phone
        # One digest section listing many places keeps its only number on all of them.
        if not any(contacts.values()) and len(digest) > 1:
            own = next((item for item in digest if section in item), '').translate(scraper.ARABIC_DIGITS)
            numbers = list(dict.fromkeys(m.group() for m in scraper.PHONE_PATTERN.finditer(own)))
            if len(numbers) == 1:
                contacts = {**scraper.extract_contacts(numbers[0]), 'contact_telegram': None}
        roles = scraper.classify_roles(job.title or '') or scraper.classify_roles(section)
        role_categories = list(dict.fromkeys(r for r in [*roles, job.role_category] if r))
        if not role_categories:
            alias = role_fallback(job.title or '')
            role_categories = [alias] if alias else []
        title = (job.title or next((line.strip() for line in section.splitlines() if line.strip()), 'فرصة عمل')).strip()[:200]
        if len(role_categories) != 1 or not job.title or not job.title.strip():
            scraper.add_review_reason(parsed, 'unknown_specialty')
        places = scraper.locations(section) or scraper.locations(common)
        if not places:
            alias = alias_value('city', section + '\n' + common)
            places = [alias] if alias else []
        post_places = scraper.locations(message.raw_text)
        location_conflict = bool(post_places and job.city and job.city not in post_places
                                 and job.city in [g['id'] for g in scraper.GOVERNORATES])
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
            email, link = EMAIL_RE.search(description), APPLY_LINK_RE.search(description)
            email = email.group() if email else sole_email
            link = link.group() if link else sole_link
            missing = [value for value in (email, link) if value and value not in description]
            if missing:
                description += '\n\nللتقديم: ' + ' '.join(missing)
            # Don't multiply identical extractions, but keep same-role distinct offers.
            fingerprint = (part,role,city,job.company_name,job.salary_text,job.employment_type,part_contacts['contact_phone'],part_contacts['contact_telegram'])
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
            offer = (role, city, salary, part_contacts['contact_phone'], part_contacts['contact_telegram'])
            if role and offer in offer_keys:
                continue
            offer_keys.add(offer)
            meta = {'phone':part_contacts['contact_phone'],'whatsapp':part_contacts['contact_whatsapp'],'telegram':part_contacts['contact_telegram'],
                    'company_name':job.company_name if job.company_name and job.company_name in scope else None,'source_url':scraper.telegram_source_url(chat_id,channel,message.id),
                    'telegram_message_id':scraper.message_key(chat_id,channel,message.id),'source_message_key':scraper.message_key(chat_id,channel,message.id),
                    'source_text_hash':scraper.text_hash(message.raw_text),'source_posted_at':message.date.isoformat(),
                    'role_category':role,'role_categories':[role] if role else [],'governorate':city or None,'governorates':part_places,
                    'employment_type':schedule,'parsing_status':'retry' if fallback else 'parsed','parser_version':PARSER_VERSION,'job_index':index+1,
                    'classification':getattr(parsed,'classification',None),'disposition':job.disposition,
                    'needs_review':bool(getattr(parsed,'needs_review',False) or fallback),
                    'email':email,'apply_link':link,'location_conflict':location_conflict,
                    'own_contact':any(local.values()),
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


# Commit RPC results that publish nothing. 'claim_lost' means another worker owns
# (or already finished) the receipt; the mismatch/invalid values are returned by
# earlier or interim RPC versions. None of them may be counted as published jobs.
NON_PUBLISHING_OUTCOMES = frozenset({
    'unchanged', 'superseded', 'held', 'claim_lost', 'not_found',
    'hash_mismatch', 'source_hash_mismatch', 'parser_version_mismatch',
    'invalid_json', 'invalid_telegram_source', 'invalid_initial_status',
})


def rpc_outcome(result):
    """Normalize a commit RPC result (text, {'outcome': ...} or [{...}]) to its outcome."""
    if isinstance(result, list):
        result = result[0] if result else None
    if isinstance(result, dict):
        return result.get('outcome')
    return result


def pg_timestamp(moment):
    """UTC timestamp for PostgREST filters, with 'Z' instead of '+00:00'."""
    return moment.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


def lease_expired(row, now_dt):
    """True when a row has no lease or its lease has expired. Unparseable -> False (fail safe)."""
    value = row.get('lease_until')
    if not value:
        return True
    try:
        until = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except ValueError:
        return False
    if until.tzinfo is None:
        until = until.replace(tzinfo=timezone.utc)
    return until < now_dt


async def reconcile_missing_jobs(db):
    """Re-queue complete receipts whose published job_ids left the public jobs table.

    A receipt whose job_ids are no longer present in job_offers is re-queued once
    (state=pending) so the next drain republishes it. Runs once per scheduled sync.
    """
    # Rows under a live lease are skipped; released rows and rows whose lease
    # expired (abandoned claims) are eligible. The DB re-checks the lease
    # atomically in the UPDATE filter below.
    now_dt = datetime.now(timezone.utc)
    rows = await retry_io(lambda: db.table('telegram_ingestion_messages')
        .select('message_key,job_ids,lease_until').eq('state', 'complete').execute())
    eligible = [
        row for row in (rows.data or [])
        if (row.get('job_ids') or []) and lease_expired(row, now_dt)
    ]
    all_ids = list(dict.fromkeys(job_id for row in eligible for job_id in row['job_ids']))
    present_ids = set()
    for start in range(0, len(all_ids), 100):
        chunk = all_ids[start:start + 100]
        present = await retry_io(lambda chunk=chunk: db.table('job_offers').select('id')
            .in_('id', chunk).execute())
        present_ids.update(r['id'] for r in (present.data or []))
    candidates = [
        row for row in eligible
        if any(job_id not in present_ids for job_id in row['job_ids'])
    ]
    requeued = []
    for row in candidates:
        def write(row=row):
            now = datetime.now(timezone.utc).isoformat()
            q = (db.table('telegram_ingestion_messages').update({
                'state': 'pending', 'error_type': None, 'error_message': None,
                'attempts': 0, 'next_attempt_at': now, 'updated_at': now,
                # Clear any abandoned claim; a stale holder then gets 'claim_lost'.
                'lease_owner': None, 'lease_until': None, 'claim_token': None,
            }).eq('message_key', row['message_key']).eq('state', 'complete'))
            if row.get('lease_until'):
                q = q.lt('lease_until', pg_timestamp(now_dt))
            else:
                q = q.is_('lease_until', None)
            return q.execute()
        await retry_io(write)
        requeued.append(row['message_key'])
    return requeued


def set_stage(stage):
    """Mark the processing stage for a possible later failure diagnostic."""
    if stage in DIAGNOSTIC_STAGES:
        _STAGE.set(stage)


async def record_failed_receipt(db, receipt, exc, claim_token: str | None = None,
                                release_claim: bool = True):
    """Attach sanitized stage/category to a failed receipt, without interrupting ingestion.

    release_claim=False keeps the lease: used when processing continues after the
    failure (fallback publish in process_receipt), so the same worker can still
    commit with its token. The commit RPC releases the lease when it finishes.

    The update is gated on claim_token so a stale worker cannot increment
    attempts or change retry scheduling on a receipt it no longer owns. Without a
    claim_token nothing is written: the receipt stays pending and is retried
    when a worker claims it.
    """
    if not claim_token:
        LOG.warning('Failure not recorded for %s: no claim_token', receipt.get('message_key'))
        return None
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

        values = {
            'error_type': value, 'error_message': error_message,
            'next_attempt_at': due, 'updated_at': now,
        }
        if release_claim:
            # Without a release the commit RPC follows and counts this attempt.
            values['attempts'] = attempts
            # Release the claim on terminal failure: the receipt stays pending with
            # a future next_attempt_at, so another worker can claim it when due.
            values.update({'lease_owner': None, 'lease_until': None, 'claim_token': None})

        def write():
            q = (db.table('telegram_ingestion_messages').update(values)
                .eq('message_key', receipt['message_key']).neq('state', 'complete')
                .eq('claim_token', claim_token))
            return q.or_(
                'error_type.is.null,error_type.not.like.review:%').execute()

        await asyncio.to_thread(write)  # A failing DB must not block other receipts.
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
                claim_token: str | None = None):
    """Route uncertain records to the pending RPC; never downgrade to active.

    All publication RPCs now require p_claim_token. A stale worker whose claim
    was lost cannot publish, replace job records, or change receipt state.
    """
    params = {'p_message_key':receipt['message_key'],
        'p_source_hash':receipt['source_hash'],'p_records':records,'p_parser_version':PARSER_VERSION,
        'p_retry':retry,'p_error_type':error,
        'p_legacy_id':scraper.native_id(receipt['chat_id'],receipt['channel'],receipt['message_id']),
        'p_claim_token': claim_token}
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


def published_ai_group_unchanged(db, receipt):
    """True when the receipt's published group contains live AI-extracted jobs
    and the post text has not been edited since they were published.

    Only AI output (contact_info.parsing_status == 'parsed') is worth protecting
    from a fallback rewrite; fallback ('retry') and raw ('unparsed') jobs are
    rewritten as before. Edited = a live job records a different source hash.
    False when no prior job is live (e.g. deleted, so reconcile republishes).
    A failed read counts as protected so live jobs are never overwritten blind.
    """
    ids = receipt.get('job_ids') or []
    if not ids:
        return False
    try:
        rows = db.table('job_offers').select('id,contact_info').in_('id', ids).execute().data or []
    except Exception:
        return True
    ai_parsed, hashes = False, set()
    for row in rows:
        try:
            info = json.loads(row.get('contact_info') or '{}')
        except (ValueError, TypeError):
            continue
        if not isinstance(info, dict):
            continue
        ai_parsed = ai_parsed or info.get('parsing_status') == 'parsed'
        if info.get('source_text_hash'):
            hashes.add(info['source_text_hash'])
    if not ai_parsed:
        return False
    return not hashes or receipt.get('source_hash') in hashes


def hold_receipt(db, receipt, reason, claim_token: str | None = None):
    """Park a receipt in the non-retrying review hold, without touching published work.

    The receipt moves to state='retry' with error_type 'review:<reason>'.
    claim_telegram_inbox never claims review:% rows, so a held receipt stops
    taking drain slots until an operator (or an edit, which re-enqueues it as
    pending) releases it. Only the receipt row is written: its job_ids and the
    already-published job_offers rows are left exactly as they are, so a
    receipt that already has published jobs is parked too instead of being
    re-claimed on every run.

    The update is gated on claim_token so a stale worker cannot move a receipt
    it no longer owns into the review hold.
    """
    if receipt.get('state') == 'complete':
        return None
    if not claim_token:
        LOG.warning('Hold not recorded for %s: no claim_token', receipt.get('message_key'))
        return None
    attempts, due, error = retry_state(receipt, REVIEW_PREFIX + reason)
    now = datetime.now(timezone.utc).isoformat()
    q = (db.table('telegram_ingestion_messages').update({
        'state':'retry','error_type':error,'attempts':attempts,
        'next_attempt_at':due,'updated_at':now,
        # Release the claim: the receipt moves to retry with a future
        # next_attempt_at, so another worker can claim it when due.
        'lease_owner': None, 'lease_until': None, 'claim_token': None,
    }).eq('message_key',receipt['message_key']).neq('state','complete')
        .eq('claim_token', claim_token))
    result = q.execute().data
    # Return None if no rows were updated (stale worker doesn't own this receipt).
    return result[0] if result else None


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
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat()
    exhausted = 'attempts.gte.%d,error_type.like.exhausted:%%' % MAX_ATTEMPTS
    values = {
        'state': 'dead_letter', 'error_type': 'exhausted:max_attempts',
        'next_attempt_at': FUTURE_DUE, 'updated_at': now,
        # Clear any abandoned claim; a stale holder then gets 'claim_lost'.
        'lease_owner': None, 'lease_until': None, 'claim_token': None,
    }
    # A row under a live lease is never touched. Eligible: released rows
    # (lease_until IS NULL) and abandoned claims (lease_until < now). These are
    # two separate UPDATEs so each request carries exactly one or_() filter.
    lease_filters = (
        lambda q: q.is_('lease_until', None),
        lambda q: q.lt('lease_until', pg_timestamp(now_dt)),
    )
    try:
        result = None
        # Reclaim exhausted pending rows too: they carry FUTURE_DUE / attempts >=
        # MAX_ATTEMPTS and are invisible to the queue reader, so they must be
        # parked explicitly instead of stalling the backlog forever.
        for state in ('retry', 'pending'):
            for lease_free in lease_filters:
                query = db.table('telegram_ingestion_messages').update(values).eq('state', state)
                outcome = lease_free(query).or_(exhausted).execute()
                if result is None:
                    result = outcome
        return result
    except Exception as exc:
        LOG.warning('Retry cleanup unavailable (%s)', type(exc).__name__)
        return None


# Review flags are recorded per POST, but most only make a sibling or a
# dropped fragment uncertain. A record from such a post is published when it
# stands on its own; HARD flags keep the whole post pending for a moderator.
HARD_REVIEW_REASONS = frozenset({
    'classification_conflict',     # model contradicted itself about what the post is
    'multi_section_excerpt',       # one record may merge two separate offers
    'incomplete_numbered_offers',  # numbered offers were missed
    'ambiguous_shared_contact',    # the shared contact may belong to another role
    'no_grounded_offerings',
})


def record_initial_status(record, review_reasons, classification, fallback):
    """'active' or 'pending' (the admin Urgent queue) for one extracted record.

    Publishes only an AI-read job offer with a title, a canonical role and a way
    to apply, with no HARD review flag and no conflicting location. A post that
    names no location at all still publishes. Regex/raw fallback output waits
    for the AI retry.
    """
    if fallback:
        return 'pending'
    try:
        meta = json.loads(record.get('contact_info') or '{}')
    except (TypeError, ValueError):
        return 'pending'
    if not isinstance(meta, dict) or meta.get('parsing_status') != 'parsed' or meta.get('location_conflict'):
        return 'pending'
    hard = set(review_reasons or []) & HARD_REVIEW_REASONS
    if meta.get('own_contact'):
        hard.discard('ambiguous_shared_contact')  # It does not rely on the shared one.
    if hard:
        return 'pending'
    # A flagged or mixed post must also say outright that this entry is a vacancy.
    if (review_reasons or classification == 'mixed') and meta.get('disposition') != 'job_offer':
        return 'pending'
    if not (record.get('title') or '').strip() or not (record.get('role_category') or '').strip():
        return 'pending'
    contact = any(record.get(k) for k in ('contact_phone', 'contact_whatsapp', 'contact_telegram')) \
        or any(meta.get(k) for k in ('phone', 'whatsapp', 'telegram', 'email', 'apply_link'))
    return 'active' if contact else 'pending'


def prior_jobs_public(db, receipt):
    """True when any previously published job of this receipt is live (active).

    Spam and non-job edits may retire never-public jobs, but not live ones.
    A failed read counts as public, so live jobs are never removed blind.
    """
    ids = receipt.get('job_ids') or []
    if not ids:
        return False
    try:
        rows = db.table('job_offers').select('status').in_('id', ids).execute().data or []
    except Exception:
        return True
    return any(row.get('status') == 'active' for row in rows)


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
                          groq_api_key: str | None = None, groq_model: str | None = None,
                          claim_token: str | None = None):
    if receipt.get('state') == 'complete':
        return {'outcome':'unchanged','jobs':0,'retry':False,'filtered':False}
    if duplicate:
        set_stage('commit')
        result = await retry_io(lambda:commit_jobs(db,receipt,[],False,duplicate,claim_token=claim_token))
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
        LOG.info('Receipt %s held for review: %s', receipt.get('message_key'), reason)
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

    # Batch path: Gemini -> Groq -> local fallback. When the batch extraction
    # failed for this post, try Groq on it before the deterministic parser.
    used_groq = False
    if (batch_failure and groq_api_key and parsed is None and not prefiltered
            and text.strip() and scraper.ingestion_allowed(text)):
        set_stage('parse')
        groq_parsed = await scraper.parse_jobs_with_groq_guarded(text, groq_api_key, groq_model)
        if groq_parsed is not None:
            parsed, batch_failure, used_groq = groq_parsed, None, True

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
            # Keep the claim: the fallback records below are committed by this
            # same worker with this token. If that commit fails, drain_inbox's
            # failure handler records it and releases the claim.
            await record_failed_receipt(db, receipt, exc, claim_token=claim_token,
                                        release_claim=False)

    if fallback and error and prior_ids and await asyncio.to_thread(published_ai_group_unchanged, db, receipt):
        # AI extraction is unavailable (error is set; explicit regex mode is not)
        # and this receipt's live group holds AI-extracted jobs and its text is
        # unchanged (a re-queue, not an edit). Edited posts, deleted groups and
        # groups that only hold fallback/raw jobs still take the fallback path.
        # The deterministic fallback reuses the same job ids, so
        # committing it would overwrite AI-extracted live jobs with fallback
        # text (or park the group when it yields fewer jobs). Instead defer:
        # p_retry=true keeps job_ids and every published row untouched, moves
        # the receipt to retry with backoff (bounded retry slots, so fresh
        # posts keep priority) and releases the claim. It is re-extracted when
        # AI is back; after MAX_ATTEMPTS it is dead-lettered with its jobs
        # still published.
        set_stage('commit')
        reason = ('deferred:ai_unavailable:' + str(error or 'fallback'))[:100]
        result = await retry_io(lambda:commit_jobs(db,receipt,[],True,reason,claim_token=claim_token))
        return {'outcome':result,'jobs':0,'retry':True,'deferred_published':True,'filtered':False}
    # Jobs waiting for review count like live ones: a re-read never retires them.
    if prior_ids and records and len(records) < len(prior_ids):
        return held('partial_group_change')
    set_stage('deletion')
    if (prior_ids and not records and deletion_decision(db, receipt, text, records) == 'hold'
            and (scraper.ingestion_allowed(text)
                 or await asyncio.to_thread(prior_jobs_public, db, receipt))):
        return held('nonoffer_reclassification')
    # AI failed: keep the receipt in the retry queue so a later AI pass can
    # publish it. A retry commit does not rewrite existing rows, so a post with
    # rows that is 'pending' again (edited or deleted rows) commits now instead.
    retry_ai = bool(fallback and error) and (not prior_ids or receipt.get('state') == 'retry')
    if not records:
        # Non-job / agency / distributor solicitations and posts with no
        # grounded offering are filtered out cleanly: they publish nothing and
        # are never routed into a retry loop.
        if not scraper.ingestion_allowed(text):
            set_stage('commit')
            result = await retry_io(lambda:commit_jobs(db,receipt,[],False,'filtered:non_job',claim_token=claim_token))
            return {'outcome':result,'jobs':0,'retry':False,'filtered':True,
                    'needs_review':False,'review_reasons':[]}
        entries = parsed.jobs if parsed else []
        if (needs_review and not prior_ids and not retry_ai
                and 'ungrounded_excerpt' in review_reasons and classification != 'marketplace_item'
                and (not entries or any(job.is_job_offer for job in entries))
                and scraper.hiring_marker_present(text) and scraper.raw_job_allowed(text)):
            # Looks like a real vacancy the AI could not ground: show it to a person.
            records = [scraper.raw_record(message,receipt['chat_id'],receipt['channel'],storage)]
        elif needs_review:
            # Genuine review-held items go to a dedicated non-retrying state.
            set_stage('commit')
            reason = ('review:' + ';'.join(review_reasons or ['review_required']))[:100]
            result = await retry_io(lambda:commit_jobs(db,receipt,[],retry_ai,
                error if retry_ai else reason,claim_token=claim_token))
            return {'outcome':result,'jobs':0,'retry':retry_ai,'needs_review':True,
                    'review_reasons':review_reasons,'filtered':False}

    for record in records:
        record['initial_status'] = record_initial_status(record, review_reasons, classification, fallback)
    needs_pending = any(r['initial_status'] != 'active' for r in records) or (fallback and not records)
    set_stage('commit')
    try:
        # needs_review also takes the per-record RPC: only it can promote an earlier
        # pending job when the clean re-extraction still carries a soft flag.
        result = await retry_io(lambda:commit_jobs(db,receipt,records,retry_ai,error,
            initial_status='pending' if needs_pending or needs_review else None, claim_token=claim_token))
    except Exception as exc:
        if needs_pending and pending_rpc_unavailable(exc):
            # Fail closed: the old RPC must never publish uncertain jobs as active.
            return held('pending_rpc_unavailable')
        raise
    outcome = rpc_outcome(result)
    published = outcome not in NON_PUBLISHING_OUTCOMES
    if outcome == 'claim_lost':
        LOG.warning('Commit skipped for %s: claim lost to another worker', receipt.get('message_key'))
    return {'outcome':result,'jobs':len(records) if published else 0,
            'retry':fallback and outcome != 'claim_lost','claim_lost':outcome == 'claim_lost','groq':used_groq,'needs_review':needs_review,'review_reasons':review_reasons,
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


async def claim_inbox(db, owner, limit, retry_limit, lease_seconds):
    """Atomically claim pending/retry receipts via the claim_telegram_inbox RPC.

    The RPC uses FOR UPDATE SKIP LOCKED, assigns a UUID claim_token, and returns
    only the rows this worker now owns. Returns a list of row dicts including
    claim_token, or [] if nothing could be claimed.
    """
    try:
        result = await retry_io(lambda: db.rpc('claim_telegram_inbox', {
            'p_owner': owner,
            'p_limit': limit,
            'p_retry_limit': retry_limit,
            'p_lease_seconds': lease_seconds,
        }).execute())
        return result.data or []
    except Exception as exc:
        LOG.warning('Inbox claim unavailable (%s)', type(exc).__name__)
        return []


async def release_claims(db, rows):
    """Release claim_token/lease_owner/lease_until on rows that will not be processed.

    Clears claims owned by the current worker so other workers can claim them.
    Safe to call on rows that are already unclaimed or complete.
    """
    for row in rows:
        token = row.get('claim_token')
        if not token:
            continue
        mk = row.get('message_key')
        try:
            await retry_io(lambda r=row: db.table('telegram_ingestion_messages').update({
                'lease_owner': None,
                'lease_until': None,
                'claim_token': None,
            }).eq('message_key', r['message_key']).eq('claim_token', token).execute())
        except Exception as exc:
            LOG.warning('Claim release failed for %s (%s)', mk, type(exc).__name__)


async def drain_inbox(gemini, db, storage, limit=BATCH_SIZE, budget_seconds=60,
                      groq_api_key: str | None = None, groq_model: str | None = None,
                      owner: str | None = None, extraction_seconds: float | None = None):
    if owner is None:
        owner = str(uuid4())
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat()
    # One global queue across all channels: never group or cap by channel.
    # Fresh pending posts go first; legacy retries take only a bounded slot count.
    # Rows are claimed atomically via claim_telegram_inbox (FOR UPDATE SKIP LOCKED)
    # so two workers never select the same receipt.
    claimed = await claim_inbox(db, owner, limit, RETRY_SLOT_CAP, CLAIM_LEASE_SECONDS)

    rows, seen_keys = [], set()
    for row in claimed:
        if row['message_key'] not in seen_keys:
            seen_keys.add(row['message_key'])
            rows.append(row)

    held_count = sum(review_held(row) for row in rows)
    candidates = [row for row in rows if not review_held(row)]

    due, oldest_age = batch_due(candidates, now_dt)
    if not due:
        # Below threshold: release all claims so other workers can claim them.
        await release_claims(db, rows)
        LOG.info('Inbox below threshold: queued=%d oldest_age_seconds=%d', len(candidates), oldest_age)
        return {'status': 'below_threshold', 'queued': len(candidates), 'oldest_age_seconds': oldest_age,
                'processed': 0, 'jobs': 0, 'retrying': 0, 'failed': 0, 'deferred': 0,
                'review_held': held_count, 'filtered': 0, 'batched': 0, 'batch_error': None, 'duplicates': 0}

    try:
        rules = await retry_io(lambda: db.table('ingestion_alias_rules')
            .select('kind,alias_pattern,normalized_value').execute())
        ALIAS_RULES[:] = [rule for rule in rules.data or []
                          if {'kind', 'alias_pattern', 'normalized_value'} <= rule.keys()]
    except Exception as exc:
        LOG.warning('Alias rules unavailable (%s)', type(exc).__name__)

    # Skip cross-channel reposts before any provider call; the oldest wins.
    prior = await retry_io(lambda: db.table('telegram_ingestion_messages')
        .select('message_key,raw_text,observed_at,channel,state,job_ids,error_type')
        .in_('state', ['complete', 'retry']).order('observed_at', desc=True)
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

    # Release claims on parseable rows that were deferred (not selected for
    # this batch) so they can be claimed by the next run. Oversized rows are
    # still processed (with a deterministic fallback), so their claims are
    # released atomically during processing.
    deferred_rows = [active[index] for index in parseable if index not in selected and index not in oversized]
    if deferred_rows:
        await release_claims(db, deferred_rows)

    parsed_results, batch_errors, batch_failure = {}, {}, None
    if selected:
        # Bound extraction (including the timeout split into smaller calls) so
        # extraction + the processing budget always fit inside the claim lease.
        # On overrun the batch fails over to the deterministic fallback.
        extraction_budget = max(EXTRACTION_MIN_SECONDS, CLAIM_LEASE_SECONDS - budget_seconds - 60)
        if extraction_seconds is not None:
            extraction_budget = min(extraction_budget, extraction_seconds)
        try:
            async with asyncio.timeout(extraction_budget):
                parsed_results, batch_errors = await scraper.parse_jobs_batch(
                    gemini, [active[index]['raw_text'] for index in selected])
        except Exception as exc:
            batch_failure = type(exc).__name__

    gate=asyncio.Semaphore(3)
    async def process(receipt, *, parsed=None, is_filtered=False, failure=None, duplicate=None,
                      groq_api_key: str | None = None, groq_model: str | None = None):
        claim_token = receipt.get('claim_token')
        async with gate:
            token = _STAGE.set('unknown')
            try:
                return await asyncio.wait_for(
                    process_receipt(gemini,db,receipt,storage,parsed=parsed,
                        prefiltered=is_filtered,batch_failure=failure,duplicate=duplicate,
                        groq_api_key=groq_api_key, groq_model=groq_model,
                        claim_token=claim_token),
                    timeout=ITEM_TIMEOUT_SECONDS)
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                stage = _STAGE.get()
                if stage not in DIAGNOSTIC_STAGES:
                    stage = 'unknown'
                LOG.warning('Inbox item timed out after %ss (stage=%s)',ITEM_TIMEOUT_SECONDS,stage)
                await record_failed_receipt(db,receipt,TimeoutError(
                    f'item extraction timed out after {ITEM_TIMEOUT_SECONDS}s'), claim_token=claim_token)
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
                groq_api_key=groq_api_key, groq_model=groq_model)))
    for order, index in enumerate(selected):
        failure = batch_errors.get(order) or batch_failure
        if failure is None and order not in parsed_results:
            failure = 'MissingBatchResult'
        tasks.append(asyncio.create_task(process(active[index],
            parsed=parsed_results.get(order), failure=failure,
            groq_api_key=groq_api_key, groq_model=groq_model)))
    for index in oversized:
        tasks.append(asyncio.create_task(process(active[index],
            failure='InputExceedsBatchLimit',
            groq_api_key=groq_api_key, groq_model=groq_model)))
    for receipt in candidates:
        if receipt['message_key'] in duplicates:
            tasks.append(asyncio.create_task(process(receipt,
                duplicate=duplicates[receipt['message_key']],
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
    return {'processed':len(outcomes),'jobs':sum(o['jobs'] for o in outcomes),
            'retrying':sum(o['retry'] for o in outcomes),'failed':sum(o['outcome']=='failed' for o in outcomes),
            'deferred':len(pending_tasks)+deferred_limit,'review_held':held_count+sum(o.get('held',False) for o in outcomes),
            'filtered':sum(o.get('filtered',False) for o in outcomes),
            'batched':len(selected),'batch_error':batch_failure,'batch_errors':len(batch_errors),
            'duplicates':len(duplicates),'groq':sum(bool(o.get('groq')) for o in outcomes)}


_SUMMED_KEYS = ('processed', 'jobs', 'retrying', 'failed', 'deferred', 'review_held',
                'filtered', 'batched', 'batch_errors', 'duplicates', 'groq')


async def drain_inbox_passes(gemini, db, storage, *, deadline=None, limit=BATCH_SIZE,
                             budget_seconds=60, groq_api_key: str | None = None,
                             groq_model: str | None = None, owner: str | None = None,
                             max_passes: int | None = None):
    """Drain fresh batches until the backlog is below threshold or time runs out.

    Each pass is a normal drain_inbox call: it claims its own rows (new claim
    tokens and leases), processes them within the lease, and releases or
    commits every claim before the next pass starts. Stops when:
      - a pass reports below_threshold (nothing worth a batch is due),
      - a pass processed nothing or only failures (no progress; avoid hammering
        a failing database or provider),
      - fewer than DRAIN_PASS_MIN_SECONDS remain before the deadline, or
      - max_passes is reached.
    The first pass always runs, exactly like the previous single-pass drain.
    """
    loop = asyncio.get_running_loop()
    if deadline is None:
        deadline = loop.time() + DRAIN_SECONDS
    max_passes = DRAIN_MAX_PASSES if max_passes is None else max_passes
    totals, passes, extraction_seconds = {}, 0, None
    while True:
        result = await drain_inbox(gemini, db, storage, limit=limit, budget_seconds=budget_seconds,
                                   groq_api_key=groq_api_key, groq_model=groq_model, owner=owner,
                                   extraction_seconds=extraction_seconds)
        passes += 1
        # Whole-batch Gemini failure: give it a short window on later passes
        # (still tried every pass); restore the full budget once it works.
        if result.get('batched'):
            extraction_seconds = GEMINI_RETRY_BUDGET_SECONDS if result.get('batch_error') else None
        for key, value in result.items():
            if key in _SUMMED_KEYS:
                totals[key] = totals.get(key, 0) + (value or 0)
            elif key == 'batch_error':
                totals[key] = value or totals.get(key)
            else:
                totals[key] = value  # status / queued / oldest_age_seconds: last pass wins
        processed = result.get('processed', 0) or 0
        if result.get('status') == 'below_threshold':
            break
        if processed == 0 or processed <= (result.get('failed', 0) or 0):
            break
        if passes >= max_passes:
            break
        remaining = deadline - loop.time()
        if remaining < DRAIN_PASS_MIN_SECONDS:
            break
        LOG.info('Drain pass %d done (processed=%d, jobs=%d); %.0fs left, starting next pass',
                 passes, processed, result.get('jobs', 0) or 0, remaining)
    totals['passes'] = passes
    return totals
