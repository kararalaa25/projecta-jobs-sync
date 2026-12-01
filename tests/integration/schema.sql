-- Production-like schema (columns/constraints/indexes copied from the read-only
-- inspection of aqptjxmcclstxzpazbur done earlier). Triggers NOT replicated.
do $$ begin create role anon nologin; exception when duplicate_object then null; end $$;
do $$ begin create role authenticated nologin; exception when duplicate_object then null; end $$;
do $$ begin create role service_role nologin bypassrls; exception when duplicate_object then null; end $$;
alter role service_role bypassrls;

create table public.job_offers (
  id uuid primary key default gen_random_uuid(),
  publisher_id uuid, title text not null, role_category text not null,
  employment_type text default 'full_time'
    constraint job_offers_employment_type_check check (employment_type in ('full_time','part_time','locum_temp')),
  location_city text not null, salary_range text, description text not null, contact_info text not null,
  source text default 'manual',
  status text default 'active'
    constraint job_offers_status_admin_check check (status in ('active','pending','rejected','archived')),
  created_at timestamptz default timezone('utc', now()),
  contact_phone text, contact_telegram text, contact_whatsapp text,
  telegram_message_key text, source_post_url text,
  split_index integer not null default 1 constraint job_offers_split_index_check check (split_index between 1 and 999),
  specialty_tags text[] not null default '{}', publisher_verified boolean not null default false,
  renewed_at timestamptz, expires_at timestamptz not null default (now() + interval '30 days'),
  archive_reason text, organization_id uuid);
create index job_offers_message_group_idx on public.job_offers (telegram_message_key) where telegram_message_key is not null;
create index job_offers_status_created_idx on public.job_offers (status, created_at desc, id desc);

create table public.telegram_ingestion_messages (
  message_key text primary key, chat_id bigint not null, channel text not null, message_id bigint not null,
  raw_text text not null, posted_at timestamptz not null, observed_at timestamptz not null,
  source_hash text not null, parser_version integer not null default 0,
  state text not null default 'pending'
    constraint telegram_ingestion_messages_state_check check (state in ('pending','retry','complete','dead_letter')),
  attempts integer not null default 0, next_attempt_at timestamptz not null default now(),
  job_ids uuid[] not null default '{}', error_type text, updated_at timestamptz not null default now(),
  status text not null default 'queued', queued_at timestamptz not null default now(),
  processed_at timestamptz, error_message text, lease_owner text, lease_until timestamptz, claim_token uuid);
create index telegram_ingestion_due on public.telegram_ingestion_messages (state, next_attempt_at, posted_at desc) where state <> 'complete';
create index idx_telegram_inbox_claimable on public.telegram_ingestion_messages (state, next_attempt_at, observed_at);
create index idx_telegram_inbox_active_lease on public.telegram_ingestion_messages (lease_until) where lease_owner is not null;

alter table public.job_offers enable row level security;
alter table public.telegram_ingestion_messages enable row level security;
revoke all on public.telegram_ingestion_messages, public.job_offers from public, anon, authenticated;
grant select, insert, update, delete on public.telegram_ingestion_messages, public.job_offers to service_role;
grant usage on schema public to service_role;

-- enqueue_telegram_message: verbatim from migration 20261101003445
create function public.enqueue_telegram_message(p_message jsonb,p_parser_version integer)
returns jsonb language plpgsql security invoker set search_path='' as $$
declare r public.telegram_ingestion_messages;
begin
  insert into public.telegram_ingestion_messages(message_key,chat_id,channel,message_id,raw_text,posted_at,observed_at,source_hash)
  values(p_message->>'message_key',(p_message->>'chat_id')::bigint,p_message->>'channel',
    (p_message->>'message_id')::bigint,p_message->>'raw_text',(p_message->>'posted_at')::timestamptz,
    (p_message->>'observed_at')::timestamptz,p_message->>'source_hash')
  on conflict(message_key) do nothing;
  select * into strict r from public.telegram_ingestion_messages
    where message_key=p_message->>'message_key' for update;
  if r.source_hash <> p_message->>'source_hash' and r.observed_at <= (p_message->>'observed_at')::timestamptz then
    update public.telegram_ingestion_messages set raw_text=p_message->>'raw_text',source_hash=p_message->>'source_hash',
      observed_at=(p_message->>'observed_at')::timestamptz,state='pending',attempts=0,next_attempt_at=now(),error_type=null,updated_at=now()
      where message_key=r.message_key returning * into r;
  elsif r.source_hash=p_message->>'source_hash' then
    update public.telegram_ingestion_messages set
      observed_at=greatest(observed_at,(p_message->>'observed_at')::timestamptz),
      state=case when parser_version<p_parser_version and state='complete' then 'pending' else state end,
      next_attempt_at=case when parser_version<p_parser_version and state='complete' then now() else next_attempt_at end
      where message_key=r.message_key returning * into r;
  end if;
  return to_jsonb(r);
end $$;
revoke all on function public.enqueue_telegram_message(jsonb,integer) from public,anon,authenticated;
grant execute on function public.enqueue_telegram_message(jsonb,integer) to service_role;

-- Pre-migration production state: old bypass signatures + broken live versions
create function public.commit_telegram_jobs(text,text,jsonb,integer,boolean,text,uuid) returns text language sql as $$select 'old7'$$;
create function public.commit_telegram_jobs(text,text,jsonb,integer,boolean,text,uuid,uuid) returns text language sql security definer as $$select 'broken8'$$;
create function public.commit_telegram_jobs_initial_status(text,text,jsonb,integer,boolean,text,uuid,text) returns text language sql as $$select 'old8'$$;
create function public.commit_telegram_jobs_initial_status(text,text,jsonb,integer,boolean,text,uuid,text,uuid) returns text language sql security definer as $$select 'broken9'$$;
create function public.claim_telegram_inbox(p_owner text, p_limit integer default 15, p_retry_limit integer default 5, p_lease_seconds integer default 300)
 returns setof public.telegram_ingestion_messages language sql security definer set search_path=public as $$select * from public.telegram_ingestion_messages limit 0$$;
grant execute on all functions in schema public to anon, authenticated, service_role;
