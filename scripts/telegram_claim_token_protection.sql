-- ============================================================================
-- scripts/telegram_claim_token_protection.sql
--
-- Claim-token protection for Telegram ingestion publication RPCs.
-- Run as service_role in Supabase SQL Editor.
-- Verify column names against your live schema before executing.
--
-- What this does:
--   1. Revokes PUBLIC/anon/authenticated execute on the old RPCs.
--   2. Drops the old 7-param and 8-param publication RPCs (no bypass path).
--   3. Creates new claim-token-protected RPCs (8-param and 9-param).
--   4. Grants EXECUTE to service_role only.
--   5. Secures claim_telegram_inbox (service_role only).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Revoke public execution on existing publication RPCs (if present)
-- ----------------------------------------------------------------------------
REVOKE ALL ON FUNCTION public.commit_telegram_jobs(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text, p_legacy_id uuid
) FROM PUBLIC, anon, authenticated;

REVOKE ALL ON FUNCTION public.commit_telegram_jobs_initial_status(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text, p_legacy_id uuid,
    p_initial_status text
) FROM PUBLIC, anon, authenticated;

-- ----------------------------------------------------------------------------
-- 2. Drop the old publication RPCs so no 7-param/8-param bypass remains.
--    (CREATE OR REPLACE with a different parameter list creates an overload,
--     not a replacement, so we must drop explicitly.)
-- ----------------------------------------------------------------------------
DROP FUNCTION IF EXISTS public.commit_telegram_jobs(
    text, text, jsonb, integer, boolean, text, uuid
);

DROP FUNCTION IF EXISTS public.commit_telegram_jobs_initial_status(
    text, text, jsonb, integer, boolean, text, uuid, text
);

-- ----------------------------------------------------------------------------
-- 3. Create claim-token-protected commit_telegram_jobs (8 params -> 9 params)
--
-- Returns text: 'complete' | 'retry' | 'dead_letter' | 'claim_lost'
--               | 'source_hash_mismatch' | 'parser_version_mismatch'
--               | 'invalid_json' | 'invalid_telegram_source'
-- ----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.commit_telegram_jobs(
    p_message_key text,
    p_source_hash text,
    p_records jsonb,
    p_parser_version integer,
    p_retry boolean,
    p_error_type text,
    p_legacy_id uuid,
    p_claim_token uuid
)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path TO 'public'
AS $function$
DECLARE
    v_receipt record;
    v_job_ids text[];
    v_error_type text := p_error_type;
    v_error_message text;
    v_attempts integer;
    v_next_attempt_at timestamptz;
    v_state text;
    v_claim_ok boolean;
    v_record jsonb;
    v_outcome text;
BEGIN
    -- 1. Lock the receipt row. FOR UPDATE ensures only one transaction at a time.
    SELECT *
    INTO v_receipt
    FROM public.telegram_ingestion_messages
    WHERE message_key = p_message_key
    FOR UPDATE;

    -- 2. Validate the claim token BEFORE any publication logic.
    v_claim_ok := (v_receipt.claim_token IS NOT NULL
                   AND v_receipt.claim_token = p_claim_token);

    IF NOT v_claim_ok THEN
        RETURN 'claim_lost';
    END IF;

    -- 3. Source hash protection.
    IF v_receipt.source_hash IS DISTINCT FROM p_source_hash THEN
        RETURN 'source_hash_mismatch';
    END IF;

    -- 4. Parser version protection.
    IF v_receipt.parser_version IS DISTINCT FROM p_parser_version THEN
        RETURN 'parser_version_mismatch';
    END IF;

    -- 5. JSON validity of the records payload.
    IF p_records IS NOT NULL AND jsonb_typeof(p_records) = 'object' THEN
        NULL;
    ELSIF p_records IS NULL OR jsonb_typeof(p_records) = 'array' THEN
        NULL;
    ELSE
        RETURN 'invalid_json';
    END IF;

    -- 6. Validate Telegram source information.
    IF v_receipt.chat_id IS NULL OR v_receipt.channel IS NULL OR v_receipt.message_id IS NULL THEN
        RETURN 'invalid_telegram_source';
    END IF;

    -- 7. Insert or update job_offers for each extracted record.
    --    Column names match the live job_offers schema:
    --    id, title, description, role_category, location_city, salary_range,
    --    employment_type, source, created_at, contact_info, contact_phone,
    --    contact_telegram, contact_whatsapp, telegram_message_key,
    --    split_index, status, renewed_at
    v_job_ids := '{}'::text[];

    IF p_records IS NOT NULL AND jsonb_typeof(p_records) = 'array' THEN
        FOREACH v_record SLICE 1 IN ARRAY (p_records::jsonb[])
        LOOP
            INSERT INTO public.job_offers (
                id, title, description, role_category, location_city, salary_range,
                employment_type, source, created_at, contact_info,
                contact_phone, contact_telegram, contact_whatsapp,
                telegram_message_key, split_index, status
            )
            VALUES (
                COALESCE(v_record->>'id', gen_random_uuid())::uuid,
                v_record->>'title',
                v_record->>'description',
                v_record->>'role_category',
                v_record->>'location_city',
                v_record->>'salary_range',
                v_record->>'employment_type',
                'telegram',
                v_record->>'created_at',
                v_record->>'contact_info',
                v_record->>'contact_phone',
                v_record->>'contact_telegram',
                v_record->>'contact_whatsapp',
                p_message_key,
                (v_record->>'job_index')::integer,
                COALESCE(v_record->>'status', v_state)
            )
            ON CONFLICT (id) DO UPDATE SET
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                role_category = EXCLUDED.role_category,
                location_city = EXCLUDED.location_city,
                salary_range = EXCLUDED.salary_range,
                employment_type = EXCLUDED.employment_type,
                contact_info = EXCLUDED.contact_info,
                contact_phone = EXCLUDED.contact_phone,
                contact_telegram = EXCLUDED.contact_telegram,
                contact_whatsapp = EXCLUDED.contact_whatsapp,
                split_index = EXCLUDED.split_index,
                status = EXCLUDED.status,
                renewed_at = NOW();

            v_job_ids := array_append(v_job_ids, COALESCE(v_record->>'id', gen_random_uuid()));
        END LOOP;
    END IF;

    -- 8. Remove obsolete Telegram job records from previous splits.
    IF v_receipt.job_ids IS NOT NULL AND array_length(v_receipt.job_ids, 1) > 0 THEN
        DELETE FROM public.job_offers
        WHERE id = ANY(v_receipt.job_ids)
          AND id <> ALL(v_job_ids)
          AND source = 'telegram';
    END IF;

    -- 9. Update receipt state, job_ids, error fields, attempts, next_attempt_at.
    v_attempts := COALESCE(v_receipt.attempts, 0);

    IF p_error_type IS NOT NULL AND p_error_type <> '' THEN
        v_state := 'retry';
        v_attempts := v_attempts + 1;
        v_error_type := p_error_type;
        v_error_message := p_error_type;
        IF v_attempts >= 8 THEN
            v_next_attempt_at := ('9999-12-31 23:59:59+00')::timestamptz;
            v_state := 'dead_letter';
            v_error_type := 'exhausted:max_attempts';
        ELSE
            v_next_attempt_at := NOW() + (300 * (2 ^ LEAST(v_attempts, 6))) * INTERVAL '1 second';
            IF v_next_attempt_at > NOW() + INTERVAL '6 hours' THEN
                v_next_attempt_at := NOW() + INTERVAL '6 hours';
            END IF;
        END IF;
        v_outcome := v_state;
    ELSE
        v_state := 'complete';
        v_error_type := NULL;
        v_error_message := NULL;
        v_next_attempt_at := NULL;
        v_outcome := 'complete';
    END IF;

    UPDATE public.telegram_ingestion_messages
    SET
        state = v_state,
        job_ids = v_job_ids,
        error_type = v_error_type,
        error_message = v_error_message,
        attempts = v_attempts,
        next_attempt_at = v_next_attempt_at,
        updated_at = NOW(),
        claim_token = NULL,
        lease_owner = NULL,
        lease_until = NULL
    WHERE message_key = p_message_key
      AND claim_token = p_claim_token;

    RETURN v_outcome;

EXCEPTION
    WHEN OTHERS THEN
        UPDATE public.telegram_ingestion_messages
        SET claim_token = NULL, lease_owner = NULL, lease_until = NULL,
            updated_at = NOW()
        WHERE message_key = p_message_key
          AND claim_token = p_claim_token;
        RAISE;
END;
$function$;

-- ----------------------------------------------------------------------------
-- 4. Create claim-token-protected commit_telegram_jobs_initial_status
--    (8 params -> 9 params, adds initial_status validation)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.commit_telegram_jobs_initial_status(
    p_message_key text,
    p_source_hash text,
    p_records jsonb,
    p_parser_version integer,
    p_retry boolean,
    p_error_type text,
    p_legacy_id uuid,
    p_initial_status text,
    p_claim_token uuid
)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path TO 'public'
AS $function$
DECLARE
    v_receipt record;
    v_job_ids text[];
    v_error_type text := p_error_type;
    v_error_message text;
    v_attempts integer;
    v_next_attempt_at timestamptz;
    v_state text;
    v_claim_ok boolean;
    v_record jsonb;
    v_outcome text;
BEGIN
    -- 1. Lock the receipt row.
    SELECT *
    INTO v_receipt
    FROM public.telegram_ingestion_messages
    WHERE message_key = p_message_key
    FOR UPDATE;

    -- 2. Validate the claim token BEFORE any publication logic.
    v_claim_ok := (v_receipt.claim_token IS NOT NULL
                   AND v_receipt.claim_token = p_claim_token);

    IF NOT v_claim_ok THEN
        RETURN 'claim_lost';
    END IF;

    -- 3. Source hash protection.
    IF v_receipt.source_hash IS DISTINCT FROM p_source_hash THEN
        RETURN 'source_hash_mismatch';
    END IF;

    -- 4. Parser version protection.
    IF v_receipt.parser_version IS DISTINCT FROM p_parser_version THEN
        RETURN 'parser_version_mismatch';
    END IF;

    -- 5. JSON validity.
    IF p_records IS NOT NULL AND jsonb_typeof(p_records) = 'object' THEN
        NULL;
    ELSIF p_records IS NULL OR jsonb_typeof(p_records) = 'array' THEN
        NULL;
    ELSE
        RETURN 'invalid_json';
    END IF;

    -- 6. Validate Telegram source information.
    IF v_receipt.chat_id IS NULL OR v_receipt.channel IS NULL OR v_receipt.message_id IS NULL THEN
        RETURN 'invalid_telegram_source';
    END IF;

    -- 7. Validate initial status is one of the allowed values.
    IF p_initial_status IS NOT NULL AND p_initial_status <> ''
       AND p_initial_status NOT IN ('active', 'pending', 'rejected', 'archived') THEN
        RETURN 'invalid_initial_status';
    END IF;

    -- 8. Insert or update job_offers for each extracted record.
    v_job_ids := '{}'::text[];

    IF p_records IS NOT NULL AND jsonb_typeof(p_records) = 'array' THEN
        FOREACH v_record SLICE 1 IN ARRAY (p_records::jsonb[])
        LOOP
            INSERT INTO public.job_offers (
                id, title, description, role_category, location_city, salary_range,
                employment_type, source, created_at, contact_info,
                contact_phone, contact_telegram, contact_whatsapp,
                telegram_message_key, split_index, status
            )
            VALUES (
                COALESCE(v_record->>'id', gen_random_uuid())::uuid,
                v_record->>'title',
                v_record->>'description',
                v_record->>'role_category',
                v_record->>'location_city',
                v_record->>'salary_range',
                v_record->>'employment_type',
                'telegram',
                v_record->>'created_at',
                v_record->>'contact_info',
                v_record->>'contact_phone',
                v_record->>'contact_telegram',
                v_record->>'contact_whatsapp',
                p_message_key,
                (v_record->>'job_index')::integer,
                COALESCE(v_record->>'status', v_state)
            )
            ON CONFLICT (id) DO UPDATE SET
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                role_category = EXCLUDED.role_category,
                location_city = EXCLUDED.location_city,
                salary_range = EXCLUDED.salary_range,
                employment_type = EXCLUDED.employment_type,
                contact_info = EXCLUDED.contact_info,
                contact_phone = EXCLUDED.contact_phone,
                contact_telegram = EXCLUDED.contact_telegram,
                contact_whatsapp = EXCLUDED.contact_whatsapp,
                split_index = EXCLUDED.split_index,
                status = EXCLUDED.status,
                renewed_at = NOW();

            v_job_ids := array_append(v_job_ids, COALESCE(v_record->>'id', gen_random_uuid()));
        END LOOP;
    END IF;

    -- 9. Remove obsolete Telegram job records from previous splits.
    IF v_receipt.job_ids IS NOT NULL AND array_length(v_receipt.job_ids, 1) > 0 THEN
        DELETE FROM public.job_offers
        WHERE id = ANY(v_receipt.job_ids)
          AND id <> ALL(v_job_ids)
          AND source = 'telegram';
    END IF;

    -- 10. Update receipt state, job_ids, error fields, attempts, next_attempt_at.
    v_attempts := COALESCE(v_receipt.attempts, 0);

    IF p_error_type IS NOT NULL AND p_error_type <> '' THEN
        v_state := 'retry';
        v_attempts := v_attempts + 1;
        v_error_type := p_error_type;
        v_error_message := p_error_type;
        IF v_attempts >= 8 THEN
            v_next_attempt_at := ('9999-12-31 23:59:59+00')::timestamptz;
            v_state := 'dead_letter';
            v_error_type := 'exhausted:max_attempts';
        ELSE
            v_next_attempt_at := NOW() + (300 * (2 ^ LEAST(v_attempts, 6))) * INTERVAL '1 second';
            IF v_next_attempt_at > NOW() + INTERVAL '6 hours' THEN
                v_next_attempt_at := NOW() + INTERVAL '6 hours';
            END IF;
        END IF;
        v_outcome := v_state;
    ELSE
        v_state := 'complete';
        v_error_type := NULL;
        v_error_message := NULL;
        v_next_attempt_at := NULL;
        v_outcome := 'complete';
    END IF;

    UPDATE public.telegram_ingestion_messages
    SET
        state = v_state,
        job_ids = v_job_ids,
        error_type = v_error_type,
        error_message = v_error_message,
        attempts = v_attempts,
        next_attempt_at = v_next_attempt_at,
        updated_at = NOW(),
        claim_token = NULL,
        lease_owner = NULL,
        lease_until = NULL
    WHERE message_key = p_message_key
      AND claim_token = p_claim_token;

    RETURN v_outcome;

EXCEPTION
    WHEN OTHERS THEN
        UPDATE public.telegram_ingestion_messages
        SET claim_token = NULL, lease_owner = NULL, lease_until = NULL,
            updated_at = NOW()
        WHERE message_key = p_message_key
          AND claim_token = p_claim_token;
        RAISE;
END;
$function$;

-- ----------------------------------------------------------------------------
-- 5. Revoke public execution on the new RPCs, grant to service_role only
-- ----------------------------------------------------------------------------
REVOKE ALL ON FUNCTION public.commit_telegram_jobs(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text, p_legacy_id uuid,
    p_claim_token uuid
) FROM PUBLIC, anon, authenticated;

REVOKE ALL ON FUNCTION public.commit_telegram_jobs_initial_status(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text, p_legacy_id uuid,
    p_initial_status text, p_claim_token uuid
) FROM PUBLIC, anon, authenticated;

GRANT EXECUTE ON FUNCTION public.commit_telegram_jobs(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text, p_legacy_id uuid,
    p_claim_token uuid
) TO service_role;

GRANT EXECUTE ON FUNCTION public.commit_telegram_jobs_initial_status(
    p_message_key text, p_source_hash text, p_records jsonb,
    p_parser_version integer, p_retry boolean, p_error_type text, p_legacy_id uuid,
    p_initial_status text, p_claim_token uuid
) TO service_role;

-- ----------------------------------------------------------------------------
-- 6. Secure claim_telegram_inbox (service_role only)
-- ----------------------------------------------------------------------------
REVOKE ALL ON FUNCTION public.claim_telegram_inbox(
    p_owner text, p_limit integer, p_retry_limit integer, p_lease_seconds integer
) FROM PUBLIC, anon, authenticated;

GRANT EXECUTE ON FUNCTION public.claim_telegram_inbox(
    p_owner text, p_limit integer, p_retry_limit integer, p_lease_seconds integer
) TO service_role;
