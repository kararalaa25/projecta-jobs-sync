#!/bin/bash
# Real-PostgreSQL concurrency checks for the claim/commit RPCs, using parallel
# psql sessions. LOCAL throwaway server only (creates/drops databases).
# Connection from PGHOST / PGPORT / PGUSER. Run from the repo root:
#   PGHOST=/tmp PGPORT=5432 PGUSER=postgres bash tests/integration/sql_concurrency.sh
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
MIGRATION="${MIGRATION_SQL:-$HERE/../../scripts/telegram_claim_token_protection.sql}"
P="psql -X -q -At -v ON_ERROR_STOP=1"
WORK="$(mktemp -d)"
FAIL=0
check() { if [ "$2" = "$3" ]; then echo "PASS $1 ($2)"; else echo "FAIL $1: got '$2' expected '$3'"; FAIL=1; fi; }
$P -d postgres -c "drop database if exists e2e_sql_tmpl" -c "create database e2e_sql_tmpl" >/dev/null
$P -d e2e_sql_tmpl -f "$HERE/schema.sql" >/dev/null
$P -d e2e_sql_tmpl -f "$MIGRATION" >/dev/null
DB=e2e_sql
fresh() { $P -d postgres -c "drop database if exists $DB" -c "create database $DB template e2e_sql_tmpl" >/dev/null; }
seed() { $P -d $DB -c "set role service_role; insert into public.telegram_ingestion_messages(message_key,chat_id,channel,message_id,raw_text,posted_at,observed_at,source_hash,parser_version)
 select 'k:'||i, 1, 'ch', i, 't', now()-interval '3 hours', now()-make_interval(secs=>100000-i), 'h'||i, 3 from generate_series(1,$1) i" ; }
REC='[{"id":"11111111-1111-1111-1111-111111111111","title":"T","description":"D","role_category":"nurse","location_city":"Baghdad","employment_type":"full_time","source":"telegram","created_at":"2026-12-01T00:00:00Z","contact_info":"{\"telegram_message_id\":\"k:1\"}"}]'

# S1: 8 parallel claimers over 400 rows: every row claimed exactly once.
fresh; seed 400
for w in 1 2 3 4 5 6 7 8; do
  ( for n in $(seq 1 40); do $P -d $DB -c "set role service_role; select message_key||' '||claim_token from public.claim_telegram_inbox('w$w',15,5,300)"; done > "$WORK/s1_$w" ) &
done; wait
cat "$WORK"/s1_* | sort > "$WORK/pairs"
check "S1 rows claimed" "$(wc -l < "$WORK/pairs" | tr -d ' ')" 400
check "S1 duplicate claims" "$(awk '{print $1}' "$WORK/pairs" | uniq -d | wc -l | tr -d ' ')" 0
$P -d $DB -c "select message_key||' '||claim_token from public.telegram_ingestion_messages" | sort > "$WORK/db"
check "S1 DB token == claimer token" "$(cmp -s "$WORK/pairs" "$WORK/db" && echo same || echo differ)" same

# S2: same receipt + same valid token committed by two sessions at once.
fresh; seed 1
TOK=$($P -d $DB -c "set role service_role; select claim_token from public.claim_telegram_inbox('w',15,5,300)")
CALL="select public.commit_telegram_jobs('k:1','h1','$REC'::jsonb,4,false,null,null,'$TOK')"
# Capture A's full output (a pipe that closes early would kill psql before COMMIT).
( $P -d $DB -c "set role service_role" -c "begin" -c "$CALL" -c "select pg_sleep(2)" -c "commit" > "$WORK/s2a" ) &
sleep 0.5
$P -d $DB -c "set role service_role; $CALL" > "$WORK/s2b"; wait
check "S2 first commit" "$(head -1 "$WORK/s2a")" complete
check "S2 concurrent duplicate commit" "$(cat "$WORK/s2b")" claim_lost
check "S2 job rows" "$($P -d $DB -c "select count(*) from public.job_offers")" 1

# S3: a row locked by an in-flight commit is skipped by claims, without blocking.
fresh; seed 5
$P -d $DB -c "update public.telegram_ingestion_messages set lease_until=now()-interval '1 second', claim_token=gen_random_uuid() where message_key='k:1'" >/dev/null
( $P -d $DB -c "set role service_role" -c "begin" -c "select 1 from public.telegram_ingestion_messages where message_key='k:1' for update" -c "select pg_sleep(3)" -c "commit" >/dev/null ) &
sleep 0.5
START=$(date +%s%N)
GOT=$($P -d $DB -c "set role service_role; select string_agg(message_key, ',' order by message_key) from public.claim_telegram_inbox('w2',15,5,300)")
MS=$(( ($(date +%s%N) - START) / 1000000 )); wait
check "S3 locked row skipped" "$GOT" "k:2,k:3,k:4,k:5"
check "S3 claim did not block (<1000ms)" "$([ $MS -lt 1000 ] && echo yes || echo "no:${MS}ms")" yes

# S4: 5 stale commits race 1 valid commit after a lease takeover.
fresh; seed 1
OLD=$($P -d $DB -c "set role service_role; select claim_token from public.claim_telegram_inbox('A',15,5,300)")
$P -d $DB -c "update public.telegram_ingestion_messages set lease_until=now()-interval '1 second'" >/dev/null
NEW=$($P -d $DB -c "set role service_role; select claim_token from public.claim_telegram_inbox('B',15,5,300)")
for i in 1 2 3 4 5; do ( $P -d $DB -c "set role service_role; select public.commit_telegram_jobs('k:1','h1','$REC'::jsonb,4,false,null,null,'$OLD')" >> "$WORK/s4old" ) & done
( $P -d $DB -c "set role service_role; select public.commit_telegram_jobs('k:1','h1','$REC'::jsonb,4,false,null,null,'$NEW')" > "$WORK/s4new" ) &
wait
check "S4 stale commits" "$(sort -u "$WORK/s4old")" claim_lost
check "S4 valid commit" "$(cat "$WORK/s4new")" complete
check "S4 job rows" "$($P -d $DB -c "select count(*) from public.job_offers")" 1
check "S4 receipt" "$($P -d $DB -c "select state||':'||attempts from public.telegram_ingestion_messages")" "complete:1"

$P -d postgres -c "drop database if exists $DB" -c "drop database if exists e2e_sql_tmpl" >/dev/null
rm -rf "$WORK"
exit $FAIL
