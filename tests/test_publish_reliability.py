import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from uuid import uuid4

import telegram_pipeline as pipeline
import telegram_scraper as scraper


TEXT = ('1) مطلوب صيدلي في بغداد للتقديم اتصل 07901234567\n'
        '2) مطلوب مساعد أسنان في الكربلاء للتقديم اتصل 07901234567')


def row(key, text=TEXT, state='pending', attempts=0, channel='chan-a',
        age_minutes=1, job_ids=None):
    stamp = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
    suffix = key.rsplit(':', 1)[-1]
    return {'message_key': key, 'channel': channel, 'chat_id': -100,
            'message_id': int(suffix) if suffix.isdigit() else 1,
            'raw_text': text, 'posted_at': stamp.isoformat(),
            'observed_at': stamp.isoformat(), 'source_hash': scraper.text_hash(text),
            'state': state, 'attempts': attempts, 'job_ids': job_ids or [],
            'next_attempt_at': (stamp - timedelta(seconds=1)).isoformat(),
            'claim_token': None}


class FakeQuery:
    def __init__(self, rows):
        self.rows = rows

    def select(self, *args):
        return self

    def in_(self, column, values):
        self.rows = [row for row in self.rows if row.get(column) in values]
        return self

    def eq(self, column, value):
        self.rows = [row for row in self.rows if row.get(column) == value]
        return self

    def lte(self, column, value):
        self.rows = [row for row in self.rows if str(row.get(column, '')) <= str(value)]
        return self

    def gte(self, column, value):
        self.rows = [row for row in self.rows if str(row.get(column, '')) >= str(value)]
        return self

    def lt(self, column, value):
        self.rows = [row for row in self.rows if int(row.get(column) or 0) < value]
        return self

    def or_(self, expression):
        if 'review:%' in expression:
            self.rows = [row for row in self.rows
                         if not str(row.get('error_type') or '').startswith('review:')]
        return self

    def order(self, *args, **kwargs):
        return self

    def limit(self, count):
        self.rows = self.rows[:count]
        return self

    def execute(self):
        return SimpleNamespace(data=list(self.rows))


class FakeDB:
    def __init__(self, rows):
        self.rows = rows

    def table(self, name):
        return FakeQuery(list(self.rows))

    def rpc(self, name, params):
        if name == 'claim_telegram_inbox':
            owner = params.get('p_owner')
            limit = params.get('p_limit', 15)
            retry_limit = params.get('p_retry_limit', 5)
            eligible = [
                r for r in self.rows
                if r.get('state') in ('pending', 'retry')
                and int(r.get('attempts', 0) or 0) < 8
                and not str(r.get('error_type') or '').startswith('review:%')
            ]
            eligible.sort(key=lambda r: str(r.get('observed_at') or ''))
            pending = [r for r in eligible if r.get('state') == 'pending'][:limit]
            retries = [r for r in eligible if r.get('state') == 'retry'][:retry_limit]
            claimed = pending + retries
            token = str(uuid4())
            for r in claimed:
                r['claim_token'] = token
                r['lease_owner'] = owner
                r['lease_until'] = 'far future'
            return SimpleNamespace(data=claimed, execute=lambda: SimpleNamespace(data=claimed))
        return SimpleNamespace(data=[{'outcome': 'complete'}], execute=lambda: SimpleNamespace(data=[{'outcome': 'complete'}]))


class DuplicateTest(unittest.TestCase):
    def test_cross_channel_duplicate_is_completed_without_gemini(self):
        older = row('chan-old:1', state='complete', channel='chan-old', age_minutes=60)
        fresh = row('chan-a:2', channel='chan-a', age_minutes=130)
        commits = []

        def commit(db, receipt, records, retry=False, error=None, **kwargs):
            commits.append((receipt['message_key'], records, retry, error))
            return 'complete'

        async def run():
            with patch.object(pipeline, 'commit_jobs', new=commit), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(side_effect=AssertionError('Gemini called'))) as parse:
                result = await pipeline.drain_inbox(object(), FakeDB([older, fresh]), 'native')
            return result, parse

        result, parse = asyncio.run(run())
        self.assertEqual(result['duplicates'], 1)
        self.assertEqual(len(commits), 1)
        self.assertEqual(commits[0][0], 'chan-a:2')
        self.assertEqual(commits[0][1], [])
        self.assertFalse(commits[0][2])
        self.assertTrue(str(commits[0][3]).startswith('duplicate:'))
        self.assertEqual(parse.await_count, 0)

    def test_duplicates_inside_one_batch_keep_only_the_oldest(self):
        first = row('chan-a:3', age_minutes=140)
        second = row('chan-b:4', channel='chan-b', age_minutes=130)
        commits = []

        def commit(db, receipt, records, retry=False, error=None, **kwargs):
            commits.append((receipt['message_key'], records, retry, error))
            return 'complete'

        async def run():
            with patch.object(pipeline, 'commit_jobs', new=commit), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))) as parse:
                result = await pipeline.drain_inbox(object(), FakeDB([first, second]), 'native')
            return result, parse

        result, parse = asyncio.run(run())
        self.assertEqual(result['duplicates'], 1)
        self.assertEqual(parse.await_count, 1)
        self.assertEqual(len(parse.call_args[0][1]), 1)
        duplicate_commits = [c for c in commits if str(c[3]).startswith('duplicate:')]
        self.assertEqual([c[0] for c in duplicate_commits], ['chan-b:4'])
        self.assertFalse(any(c[2] for c in duplicate_commits))


class PublishTest(unittest.TestCase):
    def test_fallback_extraction_publishes_rows_and_stays_queued_for_ai(self):
        receipt = row('chan-a:9', age_minutes=130)
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error, kwargs))
            return 'complete'

        with patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(
                None, FakeDB([receipt]), receipt, 'native', batch_failure='ClientError[404]'))
        self.assertTrue(result['retry'])
        self.assertGreater(len(commits[0][0]), 0)
        self.assertTrue(commits[0][1])
        self.assertEqual(result['outcome'], 'complete')

    def test_gemini_timeout_still_publishes_in_same_run(self):
        receipt = row('chan-a:9', age_minutes=130)
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error))
            return 'complete'

        async def run():
            with patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(side_effect=TimeoutError())), \
                 patch.object(pipeline, 'commit_jobs', new=commit):
                return await pipeline.drain_inbox(object(), FakeDB([receipt]), 'native')

        result = asyncio.run(run())
        self.assertGreaterEqual(result['jobs'], 1)
        self.assertTrue(commits)
        self.assertTrue(all(c[1] for c in commits))

    def test_non_publishing_outcomes_count_zero_jobs(self):
        receipt = row('chan-a:9', age_minutes=130)
        for returned in ('claim_lost', [{'outcome': 'claim_lost'}], {'outcome': 'claim_lost'},
                         'parser_version_mismatch', 'source_hash_mismatch', 'superseded'):
            with self.subTest(returned=returned):
                def commit(db, rec, records, retry=False, error=None, **kwargs):
                    return returned
                with patch.object(pipeline, 'commit_jobs', new=commit):
                    result = asyncio.run(pipeline.process_receipt(
                        None, FakeDB([receipt]), receipt, 'native',
                        batch_failure='ClientError[404]', claim_token='tok-1'))
                self.assertEqual(result['jobs'], 0)

    def test_claim_lost_is_not_reported_as_retry(self):
        receipt = row('chan-a:9', age_minutes=130)
        with patch.object(pipeline, 'commit_jobs', new=lambda *a, **k: 'claim_lost'):
            result = asyncio.run(pipeline.process_receipt(
                None, FakeDB([receipt]), receipt, 'native',
                batch_failure='ClientError[404]', claim_token='tok-1'))
        self.assertEqual(result['jobs'], 0)
        self.assertFalse(result['retry'])
        self.assertTrue(result['claim_lost'])

    def test_drain_counts_claim_lost_as_zero_jobs(self):
        receipt = row('chan-a:9', age_minutes=130)

        async def run():
            with patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(side_effect=TimeoutError())), \
                 patch.object(pipeline, 'commit_jobs', new=lambda *a, **k: 'claim_lost'):
                return await pipeline.drain_inbox(object(), FakeDB([receipt]), 'native')

        result = asyncio.run(run())
        self.assertEqual(result['jobs'], 0)

    def test_completed_message_key_is_not_reprocessed(self):
        receipt = row('chan-a:9', state='complete', job_ids=['published-id'])
        with patch.object(pipeline, 'commit_jobs',
                          new=AsyncMock(side_effect=AssertionError('republished'))) as commit:
            result = asyncio.run(pipeline.process_receipt(None, FakeDB([]), receipt, 'native'))
        self.assertEqual(result['outcome'], 'unchanged')
        commit.assert_not_called()

    def test_multi_role_multi_governorate_splits_offers(self):
        parsed = scraper.ParsedPost(jobs=[scraper.ExtractedJob(
            is_job_offer=True, title='Pharmacist and dental assistant',
            role_category=None, source_text=TEXT, disposition='job_offer')])
        message = SimpleNamespace(id=9, raw_text=TEXT, date=datetime.now(timezone.utc))
        records = pipeline.job_records(parsed, message, -100, 'chan-a', 'native')
        self.assertGreaterEqual(len(records), 2)
        self.assertGreaterEqual(len({r['role_category'] for r in records}), 2)
        self.assertGreaterEqual(len({r['location_city'] for r in records}), 2)


class FairnessTest(unittest.TestCase):
    def test_fresh_pending_posts_are_not_starved_by_legacy_retries(self):
        def distinct(text, number):
            return text.replace('07901234567', f'0790{number:07d}')

        retries = [row(f'old:{i}', text=distinct(TEXT, i), state='retry',
                       attempts=2, age_minutes=3000 - i) for i in range(40)]
        fresh = [row(f'new:{i}', text=distinct(TEXT, 100 + i), age_minutes=5)
                 for i in range(3)]
        seen = []

        async def process(gemini, db, receipt, storage, **kwargs):
            seen.append(receipt['message_key'])
            return {'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False}

        async def run():
            with patch.object(pipeline, 'process_receipt', new=process), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))):
                return await pipeline.drain_inbox(object(), FakeDB(retries + fresh), 'native')

        result = asyncio.run(run())
        self.assertEqual(result['batched'], 8)
        self.assertEqual(len([key for key in seen if key.startswith('new:')]), 3)
        self.assertLessEqual(len([key for key in seen if key.startswith('old:')]), 5)


if __name__ == '__main__':
    unittest.main()
