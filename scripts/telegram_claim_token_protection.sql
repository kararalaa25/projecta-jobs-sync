-- ============================================================================
-- Telegram ingestion: claim_token-based concurrency protection
-- ============================================================================
--
-- Purpose
--   Only the worker that atomically claimed a receipt through
--   claim_telegram_inbox may publish jobs or change that receipt. A stale
--   worker (claim lost, expired and re-claimed, or never claimed) cannot
--   publish, replace or delete job records, change receipt state, increment
--   attempts, change retry scheduling, or release another worker's claim.
--
-- Provenance
--   commit_telegram_jobs                -> migration 20261101003445
--   commit_telegram_jobs_initial_status -> migration 20261117000000
--   Both bodies are carried over line for line. The only changes are marked
--   "CHANGE:" below:
--     1. Required p_claim_token uuid parameter (no default).
--     2. Claim check immediately after the FOR UPDATE row lock; mismatch
--        returns 'claim_lost' with no writes.
--     3. Lease fields (claim_token, lease_owner, lease_until) released on
--        every non-exception exit: 'superseded', 'unchanged', 'retry',
--        'complete'. The final UPDATE is also gated on the token.
--     4. Source check uses IS DISTINCT FROM, so a record with a missing
--        "source" is rejected (the original "<>" let NULL through). The
--        worker always sends source='telegram'.
--   Exceptions ('Invalid extracted jobs', 'Invalid extracted source',
--   'Invalid initial status') abort the whole transaction exactly as before:
--   nothing is written and the claim is left for the worker's
--   record_failed_receipt (token-gated) or for lease expiry.
--
--   claim_telegram_inbox -> previously existed only in the live database. Its
--   live query is carried over unchanged, plus p_lease_seconds validation.
--
-- Security
--   Restored to the original model: SECURITY INVOKER, search_path = '',
--   schema-qualified names, EXECUTE for service_role only.
--
-- Compatibility
--   The worker must send p_claim_token. The committed worker on main does
--   NOT; this migration and the matching Python change must ship together.
--
-- Atomicity
--   Everything runs in one transaction. Concurrent RPC callers block on the
--   catalog change and then see only the new definitions.
--
-- Apply: as postgres / service_role, only after review and approval.
-- ============================================================================

BEGIN;

-- ----------------------------------------------------------------------------
-- 0. Drop every existing signature, including the old 7/8-parameter
--    versions with no claim token (bypass) and the broken live 8/9-parameter
--    versions. Recreated below.
-- ----------------------------------------------------------------------------
DROP FUNCTION IF EXISTS public.commit_telegram_jobs(
    text, text, jsonb, integer, boolean, text, uuid);
DROP FUNCTION IF EXISTS public.commit_telegram_jobs(
    text, text, jsonb, integer, boolean, text, uuid, uuid);
DROP FUNCTION IF EXISTS public.commit_telegram_jobs_initial_status(
    text, text, jsonb, integer, boolean, text, uuid, text);
DROP FUNCTION IF EXISTS public.commit_telegram_jobs_initial_status(
    text, text, jsonb, integer, boolean, text, uuid, text, uuid);

-- ----------------------------------------------------------------------------
-- 1. claim_telegram_inbox: version-controlled, with lease bounds
-- ----------------------------------------------------------------------------
-- Same selection, ordering, caps and SKIP LOCKED behaviour as the live
-- function. Every claim mints a fresh token, so a stale worker's token can
-- never match again.
-- CHANGE: p_lease_seconds must be between 30 and 1800 (the worker uses 300).
-- A NULL lease would make the row immediately re-claimable mid-processing.
-- Note: the attempts < 8 cap mirrors TELEGRAM_MAX_ATTEMPTS's default of 8.
DROP FUNCTION IF EXISTS public.claim_telegram_inbox(text, integer, integer, integer);

CREATE FUNCTION public.claim_telegram_inbox(
    p_owner text,
    p_limit integer DEFAULT 15,
    p_retry_limit integer DEFAULT 5,
    p_lease_seconds integer DEFAULT 300)
RETURNS SETOF public.telegram_ingestion_messages
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = ''
AS $$
BEGIN
    IF p_lease_seconds IS NULL OR p_lease_seconds < 30 OR p_lease_seconds > 1800 THEN
        RAISE EXCEPTION 'Invalid lease seconds: % (allowed 30..1800)', p_lease_seconds
            USING ERRCODE = '22023';
    END IF;
    IF p_owner IS NULL OR btrim(p_owner) = '' THEN
        RAISE EXCEPTION 'Lease owner is required' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH pending_claim AS (
        SELECT t.message_key
        FROM public.telegram_ingestion_messages AS t
        WHERE t.state = 'pending'
          AND t.next_attempt_at <= pg_catalog.now()
          AND t.attempts < 8
          AND (t.lease_until IS NULL OR t.lease_until < pg_catalog.now())
          AND (t.error_type IS NULL OR t.error_type NOT LIKE 'review:%')
        ORDER BY t.observed_at
        LIMIT LEAST(GREATEST(p_limit, 0), 100)
        FOR UPDATE SKIP LOCKED
    ),
    retry_claim AS (
        SELECT t.message_key
        FROM public.telegram_ingestion_messages AS t
        WHERE t.state = 'retry'
          AND t.next_attempt_at <= pg_catalog.now()
          AND t.attempts < 8
          AND (t.lease_until IS NULL OR t.lease_until < pg_catalog.now())
          AND (t.error_type IS NULL OR t.error_type NOT LIKE 'review:%')
        ORDER BY t.observed_at
        LIMIT LEAST(GREATEST(p_retry_limit, 0), 20)
        FOR UPDATE SKIP LOCKED
    ),
    claimed AS (
        SELECT message_key FROM pending_claim
        UNION ALL
        SELECT message_key FROM retry_claim
    )
    UPDATE public.telegram_ingestion_messages AS m
    SET lease_owner = p_owner,
        lease_until = pg_catalog.now() + pg_catalog.make_interval(secs => p_lease_seconds),
        claim_token = pg_catalog.gen_random_uuid(),
        updated_at  = pg_catalog.now()
    FROM claimed
    WHERE m.message_key = claimed.message_key
    RETURNING m.*;
END
$$;

-- ----------------------------------------------------------------------------
-- 2. commit_telegram_jobs (original 20261101003445 + claim token)
-- ----------------------------------------------------------------------------
CREATE FUNCTION public.commit_telegram_jobs(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text,
    p_legacy_id uuid,
    p_claim_token uuid)                         -- CHANGE: required, no default
RETURNS text
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = ''
AS $$
declare r public.telegram_ingestion_messages; item jsonb; ids uuid[] := '{}'; previous_ids uuid[];
begin
  select * into strict r from public.telegram_ingestion_messages where message_key=p_message_key for update;

  -- CHANGE: post-lock ownership check. No writes of any kind when it fails.
  if p_claim_token is null or r.claim_token is distinct from p_claim_token then
    return 'claim_lost';
  end if;

  if r.source_hash<>p_source_hash or r.parser_version>p_parser_version then
    -- CHANGE: release our claim so the newer source/parser can be picked up.
    update public.telegram_ingestion_messages
      set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'superseded';
  end if;
  if r.state='complete' and r.parser_version=p_parser_version then
    -- CHANGE: release our claim.
    update public.telegram_ingestion_messages
      set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'unchanged';
  end if;
  if jsonb_typeof(p_records)<>'array' or jsonb_array_length(p_records)>100 then
    raise exception 'Invalid extracted jobs';
  end if;
  -- A failed enrichment must not replace already published, successfully split jobs.
  if not p_retry or cardinality(r.job_ids)=0 then
    for item in select value from jsonb_array_elements(p_records) loop
      -- CHANGE: IS DISTINCT FROM (was <>) so a missing source is rejected.
      if item->>'source' is distinct from 'telegram' or
         (item->>'contact_info')::jsonb->>'telegram_message_id' is distinct from p_message_key then
        raise exception 'Invalid extracted source';
      end if;
      ids := array_append(ids,(item->>'id')::uuid);
      insert into public.job_offers(id,title,description,role_category,location_city,salary_range,
        employment_type,source,created_at,contact_info,contact_phone,contact_telegram,contact_whatsapp)
      values((item->>'id')::uuid,item->>'title',item->>'description',item->>'role_category',
        coalesce(item->>'location_city',''),item->>'salary_range',item->>'employment_type','telegram',
        (item->>'created_at')::timestamptz,item->>'contact_info',item->>'contact_phone',item->>'contact_telegram',item->>'contact_whatsapp')
      on conflict(id) do update set title=excluded.title,description=excluded.description,
        role_category=excluded.role_category,location_city=excluded.location_city,salary_range=excluded.salary_range,
        employment_type=excluded.employment_type,contact_info=excluded.contact_info,
        contact_phone=excluded.contact_phone,contact_telegram=excluded.contact_telegram,contact_whatsapp=excluded.contact_whatsapp
      where public.job_offers.source='telegram';
    end loop;
    previous_ids := array_append(r.job_ids,p_legacy_id);
    delete from public.job_offers where id=any(previous_ids) and not(id=any(ids)) and source='telegram';
  else
    ids := r.job_ids;
  end if;
  update public.telegram_ingestion_messages set parser_version=p_parser_version,
    state=case when p_retry then 'retry' else 'complete' end,attempts=attempts+1,
    next_attempt_at=now()+make_interval(secs=>least(21600,300*power(2,least(attempts,6)))::integer),
    job_ids=ids,error_type=left(p_error_type,100),updated_at=now(),
    claim_token=null,lease_owner=null,lease_until=null      -- CHANGE: release lease
    where message_key=p_message_key
      and claim_token=p_claim_token;                        -- CHANGE: token-gated
  return case when p_retry then 'retry' else 'complete' end;
end $$;

-- ----------------------------------------------------------------------------
-- 3. commit_telegram_jobs_initial_status (original 20261117000000 + claim token)
-- ----------------------------------------------------------------------------
-- CHANGE: p_initial_status loses its SQL DEFAULT, because a parameter without
-- a default (p_claim_token) cannot follow one with a default. The body still
-- maps NULL/'' to 'pending', and the worker always sends 'pending' explicitly
-- (PostgREST matches by name).
-- Status is written only on INSERT, never in ON CONFLICT DO UPDATE, as before.
CREATE FUNCTION public.commit_telegram_jobs_initial_status(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text,
    p_legacy_id uuid, p_initial_status text,
    p_claim_token uuid)                         -- CHANGE: required, no default
RETURNS text
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = ''
AS $$
declare r public.telegram_ingestion_messages; item jsonb; ids uuid[] := '{}'; previous_ids uuid[];
  allowed_status text;
begin
  allowed_status := coalesce(nullif(btrim(p_initial_status),''),'pending');
  if allowed_status not in ('active','pending','rejected','archived') then
    raise exception 'Invalid initial status';
  end if;
  select * into strict r from public.telegram_ingestion_messages where message_key=p_message_key for update;

  -- CHANGE: post-lock ownership check. No writes of any kind when it fails.
  if p_claim_token is null or r.claim_token is distinct from p_claim_token then
    return 'claim_lost';
  end if;

  if r.source_hash<>p_source_hash or r.parser_version>p_parser_version then
    -- CHANGE: release our claim.
    update public.telegram_ingestion_messages
      set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'superseded';
  end if;
  if r.state='complete' and r.parser_version=p_parser_version then
    -- CHANGE: release our claim.
    update public.telegram_ingestion_messages
      set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'unchanged';
  end if;
  if jsonb_typeof(p_records)<>'array' or jsonb_array_length(p_records)>100 then
    raise exception 'Invalid extracted jobs';
  end if;
  -- A failed enrichment must not replace already published, successfully split jobs.
  if not p_retry or cardinality(r.job_ids)=0 then
    for item in select value from jsonb_array_elements(p_records) loop
      -- CHANGE: IS DISTINCT FROM (was <>) so a missing source is rejected.
      if item->>'source' is distinct from 'telegram' or
         (item->>'contact_info')::jsonb->>'telegram_message_id' is distinct from p_message_key then
        raise exception 'Invalid extracted source';
      end if;
      ids := array_append(ids,(item->>'id')::uuid);
      insert into public.job_offers(id,title,description,role_category,location_city,salary_range,
        employment_type,source,created_at,contact_info,contact_phone,contact_telegram,contact_whatsapp,status)
      values((item->>'id')::uuid,item->>'title',item->>'description',item->>'role_category',
        coalesce(item->>'location_city',''),item->>'salary_range',item->>'employment_type','telegram',
        (item->>'created_at')::timestamptz,item->>'contact_info',item->>'contact_phone',item->>'contact_telegram',item->>'contact_whatsapp',allowed_status)
      on conflict(id) do update set title=excluded.title,description=excluded.description,
        role_category=excluded.role_category,location_city=excluded.location_city,salary_range=excluded.salary_range,
        employment_type=excluded.employment_type,contact_info=excluded.contact_info,
        contact_phone=excluded.contact_phone,contact_telegram=excluded.contact_telegram,contact_whatsapp=excluded.contact_whatsapp
      where public.job_offers.source='telegram';
    end loop;
    previous_ids := array_append(r.job_ids,p_legacy_id);
    delete from public.job_offers where id=any(previous_ids) and not(id=any(ids)) and source='telegram';
  else
    ids := r.job_ids;
  end if;
  update public.telegram_ingestion_messages set parser_version=p_parser_version,
    state=case when p_retry then 'retry' else 'complete' end,attempts=attempts+1,
    next_attempt_at=now()+make_interval(secs=>least(21600,300*power(2,least(attempts,6)))::integer),
    job_ids=ids,error_type=left(p_error_type,100),updated_at=now(),
    claim_token=null,lease_owner=null,lease_until=null      -- CHANGE: release lease
    where message_key=p_message_key
      and claim_token=p_claim_token;                        -- CHANGE: token-gated
  return case when p_retry then 'retry' else 'complete' end;
end $$;

-- ----------------------------------------------------------------------------
-- 4. Privileges: service_role only (as in the original migrations)
-- ----------------------------------------------------------------------------
REVOKE ALL ON FUNCTION public.claim_telegram_inbox(text, integer, integer, integer)
    FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.commit_telegram_jobs(
    text, text, jsonb, integer, boolean, text, uuid, uuid)
    FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.commit_telegram_jobs_initial_status(
    text, text, jsonb, integer, boolean, text, uuid, text, uuid)
    FROM PUBLIC, anon, authenticated;

GRANT EXECUTE ON FUNCTION public.claim_telegram_inbox(text, integer, integer, integer)
    TO service_role;
GRANT EXECUTE ON FUNCTION public.commit_telegram_jobs(
    text, text, jsonb, integer, boolean, text, uuid, uuid)
    TO service_role;
GRANT EXECUTE ON FUNCTION public.commit_telegram_jobs_initial_status(
    text, text, jsonb, integer, boolean, text, uuid, text, uuid)
    TO service_role;

NOTIFY pgrst, 'reload schema';

COMMIT;

-- ============================================================================
-- 5. Post-apply verification (read-only; run manually)
-- ============================================================================
-- a) Exactly one signature per function, all INVOKER with search_path='':
--   SELECT p.proname, pg_get_function_identity_arguments(p.oid), p.prosecdef, p.proconfig
--   FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
--   WHERE n.nspname = 'public'
--     AND p.proname IN ('claim_telegram_inbox','commit_telegram_jobs',
--                       'commit_telegram_jobs_initial_status');
--   Expected: 3 rows; prosecdef = false; proconfig = {search_path=""}.
--
-- b) No bypass signatures remain (expect 0 rows):
--   SELECT p.oid::regprocedure FROM pg_proc p
--   WHERE p.proname IN ('commit_telegram_jobs','commit_telegram_jobs_initial_status')
--     AND NOT ('uuid'::regtype = p.proargtypes[p.pronargs - 1]);
--
-- c) Privileges (expect service_role only):
--   SELECT p.proname, r.rolname, has_function_privilege(r.oid, p.oid, 'EXECUTE')
--   FROM pg_proc p CROSS JOIN pg_roles r
--   WHERE p.proname IN ('claim_telegram_inbox','commit_telegram_jobs',
--                       'commit_telegram_jobs_initial_status')
--     AND r.rolname IN ('anon','authenticated','service_role');
-- ============================================================================
