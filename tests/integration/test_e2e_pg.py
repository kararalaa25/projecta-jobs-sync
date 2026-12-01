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
        self.assertTrue(all(r['state'] == 'complete' for r in state.values()), Counter(r['state'] for r in state.values()))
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
        completes = Counter(k for k, outcome, _ in commits if outcome == 'complete')
        self.assertTrue(completes, 'no commits happened')
        self.assertEqual(max(completes.values()), 1, completes.most_common(3))
        state = rows(db)
        self.assertEqual(len(state), 30)
        self.assertTrue(all(r['state'] == 'complete' and r['claim_token'] is None for r in state.values()),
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
        self.assertEqual(r['state'], 'complete')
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
        self.assertEqual(pipeline.rpc_outcome(first['outcome']), 'complete')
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
        self.assertEqual(r['state'], 'complete')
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
        self.assertEqual(pipeline.rpc_outcome(result['outcome']), 'complete')
        self.assertGreater(result['jobs'], 0)
        r = self.assert_published_and_released(db, receipt['message_key'])
        # The commit records the fallback reason; the receipt is complete, not retrying.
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


if __name__ == '__main__':
    unittest.main()
