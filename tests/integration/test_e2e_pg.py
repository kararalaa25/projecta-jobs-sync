"""Real-PostgreSQL integration tests for the claim-token migration + pipeline.

Runs the real telegram_pipeline / telegram_scraper code against a LOCAL, throwaway
PostgreSQL database built from tests/integration/schema.sql (production-like
tables; Supabase triggers not replicated) + scripts/telegram_claim_token_protection.sql.
AI providers are stubbed: the batch call times out -> deterministic local fallback.
Database access goes through tests/integration/pgbridge.py (psql), not PostgREST.

Never point this at Supabase: it drops and creates databases.

Run from the repo root:
    E2E_PG=1 PGHOST=/tmp PGPORT=5432 PGUSER=postgres python -m pytest tests/integration -q
Requires `psql` and a superuser on a local server (it creates roles and databases).
"""
import asyncio
import json
import os
import subprocess
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pgbridge
import telegram_pipeline as pipeline
import telegram_scraper as scraper

if os.environ.get('E2E_PG') != '1':
    raise unittest.SkipTest('set E2E_PG=1 (local PostgreSQL only) to run integration tests')

HERE = os.path.dirname(os.path.abspath(__file__))
MIGRATION = os.environ.get('MIGRATION_SQL') or os.path.join(
    HERE, '..', '..', 'scripts', 'telegram_claim_token_protection.sql')
PSQL = pgbridge.PSQL

ROLES = ['صيدلي', 'طبيب أسنان', 'ممرض', 'محاسب', 'مهندس مدني', 'مبرمج', 'سائق', 'مدرس رياضيات',
         'فني مختبر', 'موظف استقبال', 'مصمم جرافيك', 'كهربائي', 'طباخ', 'حارس أمني', 'مندوب مبيعات',
         'أخصائي تغذية', 'مترجم', 'فني أشعة', 'مدير مشروع', 'كاتب محتوى', 'نجار', 'خياط', 'معالج طبيعي',
         'مساعد إداري', 'فني تبريد', 'مصور', 'محامي', 'مهندس برمجيات', 'صيدلانية', 'مشرف مخزن']
CITIES = ['بغداد', 'البصرة', 'أربيل', 'النجف', 'كربلاء', 'الموصل', 'الحلة', 'السليمانية', 'دهوك', 'الناصرية']
NON_JOB = 'للبيع شقة في البصرة بمبلغ 50000 دولار'


def job_text(i):
    return ('مطلوب %s للعمل في %s براتب جيد ودوام كامل، للتقديم اتصل 0790%07d'
            % (ROLES[i % len(ROLES)], CITIES[i % len(CITIES)], 1000000 + i * 7919))


def psql(db, sql):
    out = subprocess.run(PSQL + ['-d', db], input=sql, capture_output=True, text=True)
    if out.returncode:
        raise RuntimeError(out.stderr)
    return out.stdout.strip()


def fresh_db(name):
    psql('postgres', 'drop database if exists %s; create database %s template e2e_tmpl;' % (name, name))
    return pgbridge.PgDB(name)


def post(i, text, minutes_ago=180):
    when = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    return SimpleNamespace(id=i, raw_text=text, date=when, observed_at=when.isoformat())


def enqueue(db, posts, channel='chan_a', chat_id=-1001):
    return [pipeline.enqueue_post(db, p, chat_id, channel) for p in posts]


def rows(db):
    data = db.run("select coalesce(json_agg(t order by message_key), '[]') from public.telegram_ingestion_messages t")
    return {r['message_key']: r for r in data}


def jobs(db):
    return db.run("select coalesce(json_agg(j), '[]') from public.job_offers j")


AI_DOWN = patch.object(scraper, 'parse_jobs_batch', new=AsyncMock(side_effect=TimeoutError()))


async def drain_until_idle(db, owner, max_runs=8):
    results = []
    for _ in range(max_runs):
        r = await pipeline.drain_inbox(object(), db, 'native', owner=owner)
        results.append(r)
        if r.get('status') == 'below_threshold' or not r.get('processed'):
            break
    return results


def setUpModule():
    psql('postgres', 'drop database if exists e2e_tmpl; create database e2e_tmpl;')
    psql('e2e_tmpl', open(os.path.join(HERE, 'schema.sql')).read())
    psql('e2e_tmpl', open(MIGRATION).read())


class A_MigrationState(unittest.TestCase):
    def test_signatures_security_privileges(self):
        db = fresh_db('e2e_a')
        out = psql('e2e_a', """
          select string_agg(p.oid::regprocedure::text || '|' || p.prosecdef || '|' || array_to_string(p.proconfig, ','), E'\\n' order by 1)
          from pg_proc p join pg_namespace n on n.oid=p.pronamespace
          where n.nspname='public' and p.proname in ('claim_telegram_inbox','commit_telegram_jobs','commit_telegram_jobs_initial_status')""")
        self.assertEqual(out.splitlines(), [
            'claim_telegram_inbox(text,integer,integer,integer)|false|search_path=""',
            'commit_telegram_jobs(text,text,jsonb,integer,boolean,text,uuid,uuid)|false|search_path=""',
            'commit_telegram_jobs_initial_status(text,text,jsonb,integer,boolean,text,uuid,text,uuid)|false|search_path=""',
        ])
        privs = psql('e2e_a', """
          select string_agg(p.proname||':'||r.rolname||':'||has_function_privilege(r.oid,p.oid,'EXECUTE'), ',' order by 1)
          from pg_proc p join pg_namespace n on n.oid=p.pronamespace cross join pg_roles r
          where n.nspname='public' and p.proname in ('claim_telegram_inbox','commit_telegram_jobs','commit_telegram_jobs_initial_status')
            and r.rolname in ('anon','authenticated')""")
        self.assertNotIn('true', privs)


class B_EndToEndDrain(unittest.TestCase):
    """Real enqueue_post -> drain_inbox -> commit RPC -> job_offers, AI down."""

    def setUp(self):
        self.db = fresh_db('e2e_b')
        posts = [post(i, job_text(i)) for i in range(1, 13)]
        posts.append(post(13, NON_JOB))
        enqueue(self.db, posts, 'chan_a', -1001)
        # Cross-channel repost of post 1, observed later in another channel.
        enqueue(self.db, [post(1, job_text(1), minutes_ago=170)], 'chan_b', -1002)
        with AI_DOWN:
            self.results = asyncio.run(drain_until_idle(self.db, 'worker-b'))

    def test_backlog_fully_processed_and_published_once(self):
        state = rows(self.db)
        published = jobs(self.db)
        self.assertEqual(len(state), 14)
        # AI-down offers stay queued; the non-job and the duplicate are done.
        self.assertEqual(Counter(r['state'] for r in state.values()), {'retry': 12, 'complete': 2})
        self.assertTrue(all(r['claim_token'] is None and r['lease_owner'] is None and r['lease_until'] is None
                            for r in state.values()))
        # Every published job is referenced by exactly one receipt, and vice versa.
        referenced = [j for r in state.values() for j in r['job_ids']]
        self.assertEqual(len(referenced), len(set(referenced)))
        self.assertEqual(sorted(referenced), sorted(j['id'] for j in published))
        self.assertGreaterEqual(len(published), 12)
        # Fallback output is uncertain -> must be inserted as pending, never active.
        self.assertEqual({j['status'] for j in published}, {'pending'})
        self.assertEqual({j['source'] for j in published}, {'telegram'})
        self.assertEqual(sum(r['jobs'] for r in self.results), len(published))

    def test_non_job_and_cross_channel_duplicate(self):
        state = rows(self.db)
        non_job = [r for r in state.values() if r['raw_text'] == NON_JOB][0]
        self.assertEqual(non_job['error_type'], 'filtered:non_job')
        self.assertEqual(non_job['job_ids'], [])
        dup = [r for r in state.values() if r['channel'] == 'chan_b'][0]
        self.assertTrue(str(dup['error_type']).startswith('duplicate'), dup['error_type'])
        self.assertEqual(dup['job_ids'], [])

    def test_second_run_and_reenqueue_are_idempotent(self):
        before_jobs = sorted((j['id'], j['title'], j['status']) for j in jobs(self.db))
        before_rows = {k: (r['state'], r['job_ids']) for k, r in rows(self.db).items()}
        enqueue(self.db, [post(i, job_text(i)) for i in range(1, 13)], 'chan_a', -1001)
        with AI_DOWN:
            again = asyncio.run(drain_until_idle(self.db, 'worker-b2'))
        self.assertEqual(sum(r.get('jobs', 0) for r in again), 0)
        self.assertEqual(sorted((j['id'], j['title'], j['status']) for j in jobs(self.db)), before_jobs)
        self.assertEqual({k: (r['state'], r['job_ids']) for k, r in rows(self.db).items()}, before_rows)

    def test_edit_replaces_jobs_without_orphans(self):
        key = scraper.message_key(-1001, 'chan_a', 5)
        old_ids = rows(self.db)[key]['job_ids']
        edited = job_text(5) + '\n2) مطلوب ' + ROLES[20] + ' في ' + CITIES[3] + ' للتقديم اتصل 07801112233'
        enqueue(self.db, [post(5, edited, minutes_ago=150)], 'chan_a', -1001)
        self.assertEqual(rows(self.db)[key]['state'], 'pending')
        with AI_DOWN:
            asyncio.run(drain_until_idle(self.db, 'worker-edit'))
        r = rows(self.db)[key]
        self.assertEqual(r['state'], 'complete')
        group = [j['id'] for j in jobs(self.db) if j['telegram_message_key'] == key
                 or key in (j['contact_info'] or '')]
        self.assertEqual(sorted(group), sorted(r['job_ids']))
        for gone in set(old_ids) - set(r['job_ids']):
            self.assertNotIn(gone, [j['id'] for j in jobs(self.db)])


class C_ConcurrentDrains(unittest.TestCase):
    def test_two_workers_never_publish_the_same_receipt(self):
        db = fresh_db('e2e_c')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 31)], 'chan_a', -1001)
        commits = []
        real_commit = pipeline.commit_jobs

        def spy(db_, receipt, records, *a, **k):
            outcome = real_commit(db_, receipt, records, *a, **k)
            commits.append((receipt['message_key'], pipeline.rpc_outcome(outcome), k.get('claim_token')))
            return outcome

        async def both():
            return await asyncio.gather(drain_until_idle(db, 'worker-A'), drain_until_idle(db, 'worker-B'))

        with AI_DOWN, patch.object(pipeline, 'commit_jobs', new=spy):
            res_a, res_b = asyncio.run(both())
            # Drain whatever the two concurrent runs deferred.
            asyncio.run(drain_until_idle(db, 'worker-C'))
        completes = Counter(k for k, outcome, _ in commits if outcome == 'retry')
        self.assertTrue(completes, 'no commits happened')
        self.assertEqual(max(completes.values()), 1, completes.most_common(3))
        state = rows(db)
        self.assertEqual(len(state), 30)
        self.assertTrue(all(r['state'] == 'retry' and r['claim_token'] is None for r in state.values()),
                        Counter(r['state'] for r in state.values()))
        published = jobs(db)
        referenced = [j for r in state.values() for j in r['job_ids']]
        self.assertEqual(sorted(referenced), sorted(j['id'] for j in published))
        self.assertEqual(len(published), len({j['id'] for j in published}))
        both_workers = {c[2] for c in commits}
        self.assertGreater(len(both_workers), 1)  # several claim tokens were in play
        self.claim_owners = (res_a, res_b)


class D_StaleWorker(unittest.TestCase):
    def setUp(self):
        self.db = fresh_db('e2e_d')
        enqueue(self.db, [post(1, job_text(1))], 'chan_a', -1001)
        # Worker A claims, then stalls past its lease.
        claimed = asyncio.run(pipeline.claim_inbox(self.db, 'worker-A', 15, 5, 300))
        self.assertEqual(len(claimed), 1)
        self.stale = claimed[0]
        self.db.run("update public.telegram_ingestion_messages set lease_until = now() - interval '1 second'")
        with AI_DOWN:
            asyncio.run(drain_until_idle(self.db, 'worker-B'))
        self.after_b = (rows(self.db), sorted(j['id'] for j in jobs(self.db)))

    def test_new_owner_completed_it(self):
        r = list(self.after_b[0].values())[0]
        self.assertEqual(r['state'], 'retry')
        self.assertTrue(r['job_ids'])

    def test_stale_commit_is_claim_lost_and_changes_nothing(self):
        result = asyncio.run(pipeline.process_receipt(
            None, self.db, self.stale, 'native', batch_failure='TimeoutError',
            claim_token=self.stale['claim_token']))
        self.assertEqual(pipeline.rpc_outcome(result['outcome']), 'claim_lost')
        self.assertEqual(result['jobs'], 0)
        self.assertEqual((rows(self.db), sorted(j['id'] for j in jobs(self.db))), self.after_b)

    def test_stale_failure_and_hold_writes_change_nothing(self):
        stale = dict(self.stale, state='pending', job_ids=[])
        asyncio.run(pipeline.record_failed_receipt(self.db, stale, ValueError('late'),
                                                   claim_token=stale['claim_token']))
        self.assertIsNone(pipeline.hold_receipt(self.db, stale, 'late', claim_token=stale['claim_token']))
        self.assertEqual((rows(self.db), sorted(j['id'] for j in jobs(self.db))), self.after_b)

    def test_no_token_writes_nothing(self):
        stale = dict(self.stale, state='pending', job_ids=[])
        asyncio.run(pipeline.record_failed_receipt(self.db, stale, ValueError('x')))
        self.assertIsNone(pipeline.hold_receipt(self.db, stale, 'x'))
        self.assertEqual(rows(self.db), self.after_b[0])


class E_ReplayAfterLostResponse(unittest.TestCase):
    def test_retried_commit_with_same_token_does_not_duplicate(self):
        db = fresh_db('e2e_e')
        enqueue(db, [post(1, job_text(1))], 'chan_a', -1001)
        receipt = asyncio.run(pipeline.claim_inbox(db, 'worker-A', 15, 5, 300))[0]
        first = asyncio.run(pipeline.process_receipt(None, db, receipt, 'native', batch_failure='TimeoutError',
                                                     claim_token=receipt['claim_token']))
        snapshot = (rows(db), sorted(j['id'] for j in jobs(db)))
        second = asyncio.run(pipeline.process_receipt(None, db, receipt, 'native', batch_failure='TimeoutError',
                                                      claim_token=receipt['claim_token']))
        self.assertEqual(pipeline.rpc_outcome(first['outcome']), 'retry')
        self.assertGreater(first['jobs'], 0)
        self.assertEqual(pipeline.rpc_outcome(second['outcome']), 'claim_lost')
        self.assertEqual(second['jobs'], 0)
        self.assertEqual((rows(db), sorted(j['id'] for j in jobs(db))), snapshot)


class F_CleanupReconcileRealRows(unittest.TestCase):
    def test_cleanup_respects_live_leases(self):
        db = fresh_db('e2e_f1')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 6)], 'chan_a', -1001)
        k = lambda i: scraper.message_key(-1001, 'chan_a', i)
        db.run("""
          update public.telegram_ingestion_messages set state='retry', attempts=8, claim_token=gen_random_uuid(),
            lease_owner='live', lease_until=now()+interval '4 minutes' where message_key=%s;
          update public.telegram_ingestion_messages set state='pending', attempts=8, claim_token=gen_random_uuid(),
            lease_owner='dead', lease_until=now()-interval '1 minute' where message_key=%s;
          update public.telegram_ingestion_messages set state='retry', attempts=9 where message_key=%s;
          update public.telegram_ingestion_messages set state='pending', attempts=0, error_type='exhausted:ValueError' where message_key=%s;
          select 1""" % tuple(pgbridge.lit(k(i)) for i in (1, 2, 3, 4)))
        pipeline.cleanup_stuck_retries(db)
        s = rows(db)
        self.assertEqual((s[k(1)]['state'], s[k(1)]['lease_owner']), ('retry', 'live'))
        self.assertEqual(s[k(2)]['state'], 'dead_letter')
        self.assertIsNone(s[k(2)]['claim_token'])
        self.assertEqual(s[k(3)]['state'], 'dead_letter')
        self.assertEqual(s[k(4)]['state'], 'dead_letter')
        self.assertEqual(s[k(5)]['state'], 'pending')

    def test_reconcile_respects_live_leases(self):
        db = fresh_db('e2e_f2')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 4)], 'chan_a', -1001)
        with AI_DOWN:
            asyncio.run(drain_until_idle(db, 'w'))
        k = lambda i: scraper.message_key(-1001, 'chan_a', i)
        db.run("update public.telegram_ingestion_messages set state='complete'; select 1")
        # Jobs of 1 and 2 disappear (e.g. admin deleted them); 2 is under a live lease.
        db.run("""
          delete from public.job_offers where id in (select unnest(job_ids) from public.telegram_ingestion_messages where message_key in (%s, %s));
          update public.telegram_ingestion_messages set claim_token=gen_random_uuid(), lease_owner='live',
            lease_until=now()+interval '4 minutes' where message_key=%s;
          select 1""" % (pgbridge.lit(k(1)), pgbridge.lit(k(2)), pgbridge.lit(k(2))))
        requeued = asyncio.run(pipeline.reconcile_missing_jobs(db))
        self.assertEqual(requeued, [k(1)])
        s = rows(db)
        self.assertEqual((s[k(1)]['state'], s[k(1)]['attempts']), ('pending', 0))
        self.assertEqual((s[k(2)]['state'], s[k(2)]['lease_owner']), ('complete', 'live'))
        self.assertEqual(s[k(3)]['state'], 'complete')
        with AI_DOWN:
            asyncio.run(drain_until_idle(db, 'w2'))
        s = rows(db)
        self.assertEqual(s[k(1)]['state'], 'complete')
        present = {j['id'] for j in jobs(db)}
        self.assertTrue(set(s[k(1)]['job_ids']) <= present and s[k(1)]['job_ids'])


class G_ClaimRules(unittest.TestCase):
    def test_review_held_and_dead_letter_never_claimed_and_lease_bounds(self):
        db = fresh_db('e2e_g')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 4)], 'chan_a', -1001)
        k = lambda i: scraper.message_key(-1001, 'chan_a', i)
        db.run("""update public.telegram_ingestion_messages set state='retry', error_type='review:x' where message_key=%s;
                  update public.telegram_ingestion_messages set state='dead_letter' where message_key=%s; select 1"""
               % (pgbridge.lit(k(1)), pgbridge.lit(k(2))))
        bad = asyncio.run(pipeline.claim_inbox(db, 'w', 15, 5, 5))  # lease below bound -> RPC error -> []
        self.assertEqual(bad, [])
        got = asyncio.run(pipeline.claim_inbox(db, 'w', 15, 5, 300))
        self.assertEqual([r['message_key'] for r in got], [k(3)])


class H_ExceptionFallbackKeepsClaim(unittest.TestCase):
    """Regression: a per-message exception must not lose the fallback publish.

    Before the fix, record_failed_receipt released the claim and the fallback
    commit that follows returned 'claim_lost': 0 jobs published, receipt left
    pending with backoff, eventually dead-lettered.
    """

    def assert_published_and_released(self, db, key):
        r = rows(db)[key]
        self.assertEqual(r['state'], 'retry')
        self.assertTrue(r['job_ids'])
        self.assertIsNone(r['claim_token'])
        self.assertIsNone(r['lease_owner'])
        self.assertIsNone(r['lease_until'])
        published = jobs(db)
        self.assertEqual(sorted(r['job_ids']), sorted(j['id'] for j in published))
        self.assertEqual({j['status'] for j in published}, {'pending'})  # fallback is uncertain
        return r

    def test_process_receipt_exception_still_publishes_fallback(self):
        db = fresh_db('e2e_h1')
        enqueue(db, [post(1, job_text(1))], 'chan_a', -1001)
        receipt = asyncio.run(pipeline.claim_inbox(db, 'w', 15, 5, 300))[0]
        broken = SimpleNamespace(jobs=None)  # makes job_records raise
        result = asyncio.run(pipeline.process_receipt(None, db, receipt, 'native', parsed=broken,
                                                      claim_token=receipt['claim_token']))
        self.assertEqual(pipeline.rpc_outcome(result['outcome']), 'retry')
        self.assertGreater(result['jobs'], 0)
        r = self.assert_published_and_released(db, receipt['message_key'])
        # The commit records the fallback reason; the receipt waits for an AI retry.
        self.assertTrue(str(r['error_type']).startswith('AttributeError:'), r['error_type'])

    def test_drain_exception_still_publishes_fallback(self):
        db = fresh_db('e2e_h2')
        enqueue(db, [post(1, job_text(1))], 'chan_a', -1001)
        key = scraper.message_key(-1001, 'chan_a', 1)
        broken_batch = AsyncMock(return_value=({0: SimpleNamespace(jobs=None)}, {}))
        with patch.object(scraper, 'parse_jobs_batch', new=broken_batch):
            results = asyncio.run(drain_until_idle(db, 'w'))
        self.assertTrue(broken_batch.await_count)
        self.assertGreater(sum(r.get('jobs', 0) for r in results), 0)
        self.assert_published_and_released(db, key)

    def test_failed_fallback_commit_releases_claim_for_retry(self):
        db = fresh_db('e2e_h3')
        enqueue(db, [post(1, job_text(1))], 'chan_a', -1001)
        key = scraper.message_key(-1001, 'chan_a', 1)
        broken_batch = AsyncMock(return_value=({0: SimpleNamespace(jobs=None)}, {}))

        def commit_fails(*a, **k):
            raise ValueError('commit rejected')

        with patch.object(scraper, 'parse_jobs_batch', new=broken_batch), \
             patch.object(pipeline, 'commit_jobs', new=commit_fails):
            asyncio.run(pipeline.drain_inbox(object(), db, 'native', owner='w'))
        r = rows(db)[key]
        self.assertEqual(r['state'], 'pending')        # nothing lost, nothing published
        self.assertEqual(jobs(db), [])
        self.assertIsNone(r['claim_token'])            # claim released for a later retry
        self.assertIsNone(r['lease_until'])
        self.assertGreaterEqual(r['attempts'], 1)
        self.assertTrue(str(r['error_type']).startswith('failed:'), r['error_type'])


class I_MultiPassDrain(unittest.TestCase):
    def test_one_call_drains_a_multi_batch_backlog(self):
        db = fresh_db('e2e_i1')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 51)], 'chan_a', -1001)
        with AI_DOWN:
            totals = asyncio.run(pipeline.drain_inbox_passes(object(), db, 'native', owner='run-1'))
        state = rows(db)
        self.assertGreaterEqual(totals['passes'], 4)           # 50 receipts / 15 per pass
        self.assertEqual(totals['processed'], 50)
        self.assertTrue(all(r['state'] == 'retry' and r['claim_token'] is None for r in state.values()),
                        Counter(r['state'] for r in state.values()))
        published = jobs(db)
        referenced = [j for r in state.values() for j in r['job_ids']]
        self.assertEqual(sorted(referenced), sorted(j['id'] for j in published))
        self.assertEqual(totals['jobs'], len(published))

    def test_two_concurrent_multi_pass_runs_never_double_publish(self):
        db = fresh_db('e2e_i2')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 61)], 'chan_a', -1001)
        commits = []
        real_commit = pipeline.commit_jobs

        def spy(db_, receipt, records, *a, **k):
            outcome = real_commit(db_, receipt, records, *a, **k)
            commits.append((receipt['message_key'], pipeline.rpc_outcome(outcome)))
            return outcome

        async def both():
            return await asyncio.gather(
                pipeline.drain_inbox_passes(object(), db, 'native', owner='A'),
                pipeline.drain_inbox_passes(object(), db, 'native', owner='B'))

        with AI_DOWN, patch.object(pipeline, 'commit_jobs', new=spy):
            a, b = asyncio.run(both())
            asyncio.run(pipeline.drain_inbox_passes(object(), db, 'native', owner='C'))
        completes = Counter(k for k, o in commits if o == 'retry')
        self.assertEqual(max(completes.values()), 1)
        state = rows(db)
        self.assertTrue(all(r['state'] == 'retry' and r['claim_token'] is None for r in state.values()))
        self.assertEqual(len(completes), 60)
        published = jobs(db)
        self.assertEqual(len(published), len({j['id'] for j in published}))


class J_ReviewHoldForPublishedReceipts(unittest.TestCase):
    def test_partial_group_change_is_parked_and_stops_taking_slots(self):
        db = fresh_db('e2e_j')
        enqueue(db, [post(1, job_text(1))], 'chan_a', -1001)
        with AI_DOWN:
            asyncio.run(drain_until_idle(db, 'w0'))
        key = scraper.message_key(-1001, 'chan_a', 1)
        published_before = sorted((j['id'], j['title'], j['status']) for j in jobs(db))
        # Simulate a published 3-job group re-queued (e.g. parser bump) whose
        # AI re-extraction now yields fewer jobs -> 'partial_group_change'.
        db.run("""
          insert into public.job_offers(id,title,description,role_category,location_city,contact_info,source,status)
          values ('aaaaaaaa-0000-0000-0000-000000000001','extra 1','d','r','c','{}','telegram','active'),
                 ('aaaaaaaa-0000-0000-0000-000000000002','extra 2','d','r','c','{}','telegram','active');
          update public.telegram_ingestion_messages
             set state='pending', parser_version=3, next_attempt_at=now(),
                 job_ids = job_ids || '{aaaaaaaa-0000-0000-0000-000000000001,aaaaaaaa-0000-0000-0000-000000000002}'::uuid[]
           where message_key=%s;
          select 1""" % pgbridge.lit(key))
        group_before = rows(db)[key]['job_ids']
        jobs_before = sorted((j['id'], j['title'], j['status']) for j in jobs(db))
        # AI is up this time and extracts only 1 job for the 3-job group.
        ai_one_job = AsyncMock(return_value=({0: pipeline.fallback_post(job_text(1))}, {}))
        with patch.object(scraper, 'parse_jobs_batch', new=ai_one_job):
            first = asyncio.run(pipeline.drain_inbox(object(), db, 'native', owner='w1'))
        r = rows(db)[key]
        self.assertEqual(first['review_held'], 1)
        self.assertEqual(r['state'], 'retry')
        self.assertEqual(r['error_type'], 'review:partial_group_change')
        self.assertIsNone(r['claim_token'])
        self.assertEqual(r['job_ids'], group_before)                      # group untouched
        self.assertEqual(sorted((j['id'], j['title'], j['status']) for j in jobs(db)), jobs_before)
        # It is never claimed again, so it no longer takes a drain slot.
        self.assertEqual(asyncio.run(pipeline.claim_inbox(db, 'w2', 15, 5, 300)), [])
        self.assertTrue(set(j[0] for j in published_before) <= set(group_before))


class K_PublishedReceiptsDeferredWhileAIDown(unittest.TestCase):
    def test_requeued_published_receipt_keeps_its_live_jobs(self):
        db = fresh_db('e2e_k')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 4)], 'chan_a', -1001)
        with AI_DOWN:
            asyncio.run(drain_until_idle(db, 'w0'))
        # Pretend these were AI-extracted and live: distinctive titles, active.
        db.run("update public.job_offers set title = 'AI: ' || title, status = 'active', "
               "contact_info = jsonb_set(contact_info::jsonb, '{parsing_status}', to_jsonb('parsed'::text))::text; "
               "update public.telegram_ingestion_messages set state='pending', parser_version=3, "
               "next_attempt_at=now(); select 1")
        live_before = sorted((j['id'], j['title'], j['status'], j['description']) for j in jobs(db))
        groups_before = {k: r['job_ids'] for k, r in rows(db).items()}
        with AI_DOWN:
            totals = asyncio.run(pipeline.drain_inbox_passes(object(), db, 'native', owner='w1'))
        self.assertEqual(totals['jobs'], 0)
        self.assertEqual(sorted((j['id'], j['title'], j['status'], j['description']) for j in jobs(db)),
                         live_before)                                   # live jobs untouched
        for key, r in rows(db).items():
            self.assertEqual(r['job_ids'], groups_before[key])
            self.assertEqual(r['state'], 'retry')
            self.assertTrue(r['error_type'].startswith('deferred:ai_unavailable:'), r['error_type'])
            self.assertIsNone(r['claim_token'])
            self.assertGreater(datetime.fromisoformat(r['next_attempt_at']), datetime.now(timezone.utc))
        # Backed off: not claimable again until due.
        self.assertEqual(asyncio.run(pipeline.claim_inbox(db, 'w2', 15, 5, 300)), [])
        # When due and AI is back, it is re-extracted and completed normally.
        db.run("update public.telegram_ingestion_messages set next_attempt_at = now() - interval '1 second'; select 1")
        async def ai_extract(client, texts):
            return {i: pipeline.fallback_post(t) for i, t in enumerate(texts)}, {}
        ai_back = AsyncMock(side_effect=ai_extract)
        with patch.object(scraper, 'parse_jobs_batch', new=ai_back):
            asyncio.run(pipeline.drain_inbox_passes(object(), db, 'native', owner='w3'))
        self.assertTrue(all(r['state'] == 'complete' for r in rows(db).values()),
                        Counter(r['state'] for r in rows(db).values()))


class L_GroqBatchFallback(unittest.TestCase):
    """Gemini batch fails -> Groq per post -> commit as AI output (real Postgres)."""

    @staticmethod
    async def groq_ok(text, api_key, model=None):
        parsed = pipeline.fallback_post(text)
        parsed.needs_review, parsed.review_reasons, parsed.classification = False, [], None
        return parsed

    def test_groq_output_is_published_active_and_marked_parsed(self):
        db = fresh_db('e2e_l1')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 21)], 'chan_a', -1001)
        groq = AsyncMock(side_effect=self.groq_ok)
        with AI_DOWN, patch.object(scraper, 'parse_jobs_with_groq_guarded', new=groq):
            totals = asyncio.run(pipeline.drain_inbox_passes(
                object(), db, 'native', owner='run', groq_api_key='gsk-test'))
        state = rows(db)
        self.assertTrue(all(r['state'] == 'complete' and r['claim_token'] is None for r in state.values()))
        self.assertEqual(totals['groq'], 20)
        published = jobs(db)
        self.assertTrue(published)
        self.assertEqual({j['status'] for j in published}, {'active'})
        self.assertEqual({json.loads(j['contact_info'])['parsing_status'] for j in published}, {'parsed'})
        referenced = [j for r in state.values() for j in r['job_ids']]
        self.assertEqual(sorted(referenced), sorted(j['id'] for j in published))

    def test_groq_rate_limited_falls_back_locally_and_still_drains(self):
        db = fresh_db('e2e_l2')
        enqueue(db, [post(i, job_text(i)) for i in range(1, 21)], 'chan_a', -1001)
        calls = []

        async def limited(text, api_key, model=None):
            calls.append(text)
            raise scraper.GroqAPIError(429, 'Groq API error: 429')

        saved = scraper._GROQ_PAUSED_UNTIL
        try:
            scraper._GROQ_PAUSED_UNTIL = 0.0
            with AI_DOWN, patch.object(scraper, 'parse_jobs_with_groq', new=limited):
                totals = asyncio.run(pipeline.drain_inbox_passes(
                    object(), db, 'native', owner='run', groq_api_key='gsk-test'))
        finally:
            scraper._GROQ_PAUSED_UNTIL = saved
        self.assertLessEqual(len(calls), 3)               # breaker stops calls (3 may be in flight)
        self.assertEqual(totals['groq'], 0)
        state = rows(db)
        self.assertTrue(all(r['state'] == 'retry' for r in state.values()))
        self.assertEqual({j['status'] for j in jobs(db)}, {'pending'})


class M_PendingFallbackPublishesWhenAIReturns(unittest.TestCase):
    """The backlog bug: an AI outage must not leave offers pending for ever."""

    def test_retry_with_working_ai_promotes_pending_to_active(self):
        db = fresh_db('e2e_m')
        psql('e2e_m', open(os.path.join(HERE, 'live_commit_rpcs.sql')).read())
        enqueue(db, [post(i, job_text(i)) for i in range(1, 4)], 'chan_a', -1001)
        with AI_DOWN:
            asyncio.run(drain_until_idle(db, 'w'))
        self.assertEqual({j['status'] for j in jobs(db)}, {'pending'})
        db.run("update public.telegram_ingestion_messages set next_attempt_at = now() - interval '1 second'; select 1")

        async def ai_extract(client, texts):
            out = {}
            for i, text in enumerate(texts):
                out[i] = pipeline.fallback_post(text)
                out[i].needs_review, out[i].review_reasons, out[i].classification = False, [], None
            return out, {}

        with patch.object(scraper, 'parse_jobs_batch', new=AsyncMock(side_effect=ai_extract)):
            asyncio.run(pipeline.drain_inbox_passes(object(), db, 'native', owner='w2'))
        self.assertEqual({j['status'] for j in jobs(db)}, {'active'})
        self.assertEqual({r['state'] for r in rows(db).values()}, {'complete'})

if __name__ == '__main__':
    unittest.main()
