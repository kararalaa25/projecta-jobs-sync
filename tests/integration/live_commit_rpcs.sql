-- Copy of the production commit RPCs (read from pg_proc, 2026-12-11): they add
-- pending -> active promotion and per-record initial_status, which the older
-- scripts/telegram_claim_token_protection.sql does not have.
create schema if not exists private;
grant usage on schema private to service_role;
create or replace function private.safe_jsonb(p text) returns jsonb language plpgsql immutable set search_path='' as $$
begin return coalesce(p::jsonb,'{}'::jsonb); exception when others then return '{}'::jsonb; end $$;
alter table public.job_offers add column if not exists archive_reason text;

create or replace function public.commit_telegram_jobs(p_message_key text,p_source_hash text,p_records jsonb,p_parser_version integer,p_retry boolean,p_error_type text,p_legacy_id uuid,p_claim_token uuid)
returns text language plpgsql set search_path='' as $$
declare r public.telegram_ingestion_messages; item jsonb; ids uuid[] := '{}'; previous_ids uuid[];
begin
  select * into strict r from public.telegram_ingestion_messages where message_key=p_message_key for update;
  if p_claim_token is null or r.claim_token is distinct from p_claim_token then return 'claim_lost'; end if;
  if r.source_hash<>p_source_hash or r.parser_version>p_parser_version then
    update public.telegram_ingestion_messages set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'superseded';
  end if;
  if r.state='complete' and r.parser_version=p_parser_version then
    update public.telegram_ingestion_messages set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'unchanged';
  end if;
  if jsonb_typeof(p_records)<>'array' or jsonb_array_length(p_records)>100 then raise exception 'Invalid extracted jobs'; end if;
  if not p_retry or cardinality(r.job_ids)=0 then
    for item in select value from jsonb_array_elements(p_records) loop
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
        contact_phone=excluded.contact_phone,contact_telegram=excluded.contact_telegram,contact_whatsapp=excluded.contact_whatsapp,
        status=case
          when public.job_offers.status='pending' and not p_retry
           and private.safe_jsonb(excluded.contact_info)->>'parsing_status'='parsed'
           and coalesce(private.safe_jsonb(excluded.contact_info)->>'needs_review','false')<>'true'
           and (private.safe_jsonb(public.job_offers.contact_info)->>'parsing_status' is distinct from 'parsed'
                or private.safe_jsonb(public.job_offers.contact_info)->>'needs_review'='true')
          then 'active' else public.job_offers.status end
      where public.job_offers.source='telegram';
    end loop;
    previous_ids := array_append(r.job_ids,p_legacy_id);
    update public.job_offers set status='archived', archive_reason='superseded_unpublished'
      where id=any(previous_ids) and not(id=any(ids)) and source='telegram' and status='pending';
    delete from public.job_offers where id=any(previous_ids) and not(id=any(ids)) and source='telegram' and status<>'archived';
  else
    ids := r.job_ids;
  end if;
  update public.telegram_ingestion_messages set parser_version=p_parser_version,
    state=case when p_retry then 'retry' else 'complete' end,attempts=attempts+1,
    next_attempt_at=now()+make_interval(secs=>least(21600,300*power(2,least(attempts,6)))::integer),
    job_ids=ids,error_type=left(p_error_type,100),updated_at=now(),claim_token=null,lease_owner=null,lease_until=null
    where message_key=p_message_key and claim_token=p_claim_token;
  return case when p_retry then 'retry' else 'complete' end;
end $$;

create or replace function public.commit_telegram_jobs_initial_status(p_message_key text,p_source_hash text,p_records jsonb,p_parser_version integer,p_retry boolean,p_error_type text,p_legacy_id uuid,p_initial_status text,p_claim_token uuid)
returns text language plpgsql set search_path='' as $$
declare r public.telegram_ingestion_messages; item jsonb; ids uuid[] := '{}'; previous_ids uuid[];
  allowed_status text; row_status text;
begin
  allowed_status := coalesce(nullif(btrim(p_initial_status),''),'pending');
  if allowed_status not in ('active','pending','rejected','archived') then raise exception 'Invalid initial status'; end if;
  select * into strict r from public.telegram_ingestion_messages where message_key=p_message_key for update;
  if p_claim_token is null or r.claim_token is distinct from p_claim_token then return 'claim_lost'; end if;
  if r.source_hash<>p_source_hash or r.parser_version>p_parser_version then
    update public.telegram_ingestion_messages set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'superseded';
  end if;
  if r.state='complete' and r.parser_version=p_parser_version then
    update public.telegram_ingestion_messages set claim_token=null,lease_owner=null,lease_until=null,updated_at=now()
      where message_key=p_message_key and claim_token=p_claim_token;
    return 'unchanged';
  end if;
  if jsonb_typeof(p_records)<>'array' or jsonb_array_length(p_records)>100 then raise exception 'Invalid extracted jobs'; end if;
  if not p_retry or cardinality(r.job_ids)=0 then
    for item in select value from jsonb_array_elements(p_records) loop
      if item->>'source' is distinct from 'telegram' or
         (item->>'contact_info')::jsonb->>'telegram_message_id' is distinct from p_message_key then
        raise exception 'Invalid extracted source';
      end if;
      row_status := coalesce(nullif(btrim(item->>'initial_status'),''), allowed_status);
      if item ? 'initial_status' and row_status not in ('active','pending') then raise exception 'Invalid record status'; end if;
      ids := array_append(ids,(item->>'id')::uuid);
      insert into public.job_offers(id,title,description,role_category,location_city,salary_range,
        employment_type,source,created_at,contact_info,contact_phone,contact_telegram,contact_whatsapp,status)
      values((item->>'id')::uuid,item->>'title',item->>'description',item->>'role_category',
        coalesce(item->>'location_city',''),item->>'salary_range',item->>'employment_type','telegram',
        (item->>'created_at')::timestamptz,item->>'contact_info',item->>'contact_phone',item->>'contact_telegram',item->>'contact_whatsapp',row_status)
      on conflict(id) do update set title=excluded.title,description=excluded.description,
        role_category=excluded.role_category,location_city=excluded.location_city,salary_range=excluded.salary_range,
        employment_type=excluded.employment_type,contact_info=excluded.contact_info,
        contact_phone=excluded.contact_phone,contact_telegram=excluded.contact_telegram,contact_whatsapp=excluded.contact_whatsapp,
        status=case
          when public.job_offers.status='pending' and excluded.status='active' and not p_retry
           and (private.safe_jsonb(public.job_offers.contact_info)->>'parsing_status' is distinct from 'parsed'
                or private.safe_jsonb(public.job_offers.contact_info)->>'needs_review'='true')
          then 'active' else public.job_offers.status end
      where public.job_offers.source='telegram';
    end loop;
    previous_ids := array_append(r.job_ids,p_legacy_id);
    update public.job_offers set status='archived', archive_reason='superseded_unpublished'
      where id=any(previous_ids) and not(id=any(ids)) and source='telegram' and status='pending';
    delete from public.job_offers where id=any(previous_ids) and not(id=any(ids)) and source='telegram' and status<>'archived';
  else
    ids := r.job_ids;
  end if;
  update public.telegram_ingestion_messages set parser_version=p_parser_version,
    state=case when p_retry then 'retry' else 'complete' end,attempts=attempts+1,
    next_attempt_at=now()+make_interval(secs=>least(21600,300*power(2,least(attempts,6)))::integer),
    job_ids=ids,error_type=left(p_error_type,100),updated_at=now(),claim_token=null,lease_owner=null,lease_until=null
    where message_key=p_message_key and claim_token=p_claim_token;
  return case when p_retry then 'retry' else 'complete' end;
end $$;
