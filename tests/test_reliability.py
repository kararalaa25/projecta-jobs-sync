import asyncio
import json
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from uuid import uuid4

import telegram_pipeline as pipeline
import telegram_scraper as scraper


TEXT = 'مطلوب صيدلي ومساعد أسنان في بغداد والكربلاء، راتب مجزي. للتقديم اتصل 07901234567'


def due_row(index, age_minutes=1, channel='chan-a', attempts=0):
    posted = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
    text = TEXT.replace('07901234567', f'0790{index:07d}')
    return {'message_key': f'{channel}:{index}', 'channel': channel, 'message_id': index,
            'chat_id': -10000000000 + index, 'raw_text': text, 'posted_at': posted.isoformat(),
            'observed_at': posted.isoformat(), 'source_hash': f'hash-{index}',
            'attempts': attempts, 'state': 'pending', 'claim_token': None}


class Query:
    def __init__(self, rows, log):
        self.data = rows
        self.log = log

    def select(self, *args):
        return self

    def in_(self, *args):
        self.log.append(('in_', args))
        return self

    def lte(self, *args):
        self.log.append(('lte', args))
        return self

    def lt(self, *args):
        self.log.append(('lt', args))
        self.data = [row for row in self.data if int(row.get('attempts') or 0) < args[1]]
        return self

    def neq(self, *args):
        self.log.append(('neq', args))
        return self

    def or_(self, *args):
        self.log.append(('or_', args))
        return self

    def order(self, *args, **kwargs):
        return self

    def is_(self, column, value):
        return self

    def limit(self, *args):
        return self

    def execute(self):
        return SimpleNamespace(data=self.data)


class DB:
    def __init__(self, rows):
        self.rows = rows
        self.log = []
        self.updates = []
        self.rpc_calls = []

    def table(self, name):
        return Query(list(self.rows), self.log)

    def rpc(self, name, params):
        self.rpc_calls.append((name, params))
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


class Update:
    def __init__(self, values, db):
        self.values = values
        self.db = db

    def eq(self, *args):
        self.db.updates.append((self.values, args))
        return self

    def is_(self, *args):
        self.db.updates.append(('is_', args))
        return self

    def lt(self, *args):
        self.db.updates.append(('lt', args))
        return self

    def neq(self, *args):
        self.db.updates.append(('neq', args))
        return self

    def or_(self, *args):
        self.db.updates.append(('or_', args))
        return self

    def execute(self):
        return SimpleNamespace(data=[self.values])


class UpdateDB:
    def __init__(self):
        self.updates = []

    def table(self, name):
        return self

    def update(self, values):
        return Update(values, self)


class CrossChannelBatchingTest(unittest.TestCase):
    def test_six_plus_five_plus_four_rows_form_one_global_batch(self):
        rows = ([due_row(i, 30 + i, 'chan-a') for i in range(6)]
                + [due_row(i, 15 + i, 'chan-b') for i in range(6, 11)]
                + [due_row(i, 1 + i, 'chan-c') for i in range(11, 15)])
        db = DB(rows)

        async def run():
            with patch.object(scraper, 'parse_jobs_batch', new=AsyncMock(return_value=({}, {}))) as parse, \
                 patch.object(pipeline, 'process_receipt', new=AsyncMock(return_value={
                     'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False})) as process:
                result = await pipeline.drain_inbox(object(), db, 'native')
            return parse, process, result

        parse, process, result = asyncio.run(run())
        self.assertEqual(result['batched'], 15)
        self.assertEqual(len(parse.call_args[0][1]), 15)
        receipts = [call.args[2] for call in process.await_args_list]
        self.assertEqual(len(receipts), 15)
        self.assertEqual({row['channel'] for row in receipts}, {'chan-a', 'chan-b', 'chan-c'})
        self.assertEqual({row['message_key'] for row in receipts}, {row['message_key'] for row in rows})
        # Claim RPC was used instead of direct SELECT + lt filter
        rpc_calls = [c for c in db.rpc_calls if c[0] == 'claim_telegram_inbox']
        self.assertEqual(len(rpc_calls), 1)
        # All rows were claimed (have claim_token)
        for r in db.rows:
            self.assertIsNotNone(r.get('claim_token'))


class RetryCapTest(unittest.TestCase):
    def test_exhausted_rows_are_filtered_out(self):
        db = DB([due_row(1, attempts=pipeline.MAX_ATTEMPTS)])
        asyncio.run(pipeline.drain_inbox(object(), db, 'native'))
        self.assertEqual(db.rows[0]['attempts'], pipeline.MAX_ATTEMPTS)

    def test_hold_at_cap_uses_far_future_backoff(self):
        db = UpdateDB()
        receipt = due_row(1, attempts=pipeline.MAX_ATTEMPTS - 1)
        pipeline.hold_receipt(db, receipt, 'review_required', claim_token='tok-1')
        values = db.updates[0][0]
        self.assertTrue(str(values['error_type']).startswith('exhausted:'))
        self.assertGreater(datetime.fromisoformat(values['next_attempt_at']),
                           datetime.now(timezone.utc) + timedelta(days=365))
        self.assertEqual(values['attempts'], pipeline.MAX_ATTEMPTS)

    def test_backoff_is_bounded_and_grows(self):
        self.assertLess(pipeline.retry_due(0), pipeline.retry_due(3))
        capped = datetime.fromisoformat(pipeline.retry_due(99))
        self.assertLessEqual((capped - datetime.now(timezone.utc)).total_seconds(), 6 * 3600 + 5)

    def test_failed_receipt_does_not_rewrite_completed_rows(self):
        db = UpdateDB()
        receipt = {**due_row(1), 'state': 'complete', 'job_ids': ['id-1']}
        pipeline.hold_receipt(db, receipt, 'review_required', claim_token='tok-1')
        self.assertEqual(db.updates, [])

    def test_hold_without_claim_token_writes_nothing(self):
        db = UpdateDB()
        self.assertIsNone(pipeline.hold_receipt(db, due_row(1), 'review_required'))
        self.assertIsNone(pipeline.hold_receipt(db, due_row(1), 'review_required', claim_token=None))
        self.assertEqual(db.updates, [])

    def test_failure_without_claim_token_writes_nothing(self):
        db = UpdateDB()
        result = asyncio.run(pipeline.record_failed_receipt(db, due_row(1), ValueError('boom')))
        self.assertIsNone(result)
        self.assertEqual(db.updates, [])

    def test_failure_releases_claim_by_default(self):
        db = UpdateDB()
        asyncio.run(pipeline.record_failed_receipt(db, due_row(1), ValueError('boom'), claim_token='tok-1'))
        values = db.updates[0][0]
        for key in ('claim_token', 'lease_owner', 'lease_until'):
            self.assertIn(key, values)
            self.assertIsNone(values[key])

    def test_failure_can_keep_claim_for_fallback_commit(self):
        # process_receipt keeps the claim so its fallback commit can still use the token.
        db = UpdateDB()
        asyncio.run(pipeline.record_failed_receipt(db, due_row(1), ValueError('boom'),
                                                   claim_token='tok-1', release_claim=False))
        values = db.updates[0][0]
        for key in ('claim_token', 'lease_owner', 'lease_until'):
            self.assertNotIn(key, values)
        self.assertNotIn('attempts', values)  # the commit RPC counts it
        eq_args = [u[1] for u in db.updates if isinstance(u[0], dict)]
        self.assertIn(('claim_token', 'tok-1'), eq_args)  # still token-gated


class CleanupStuckRetriesTest(unittest.TestCase):
    """Exhausted pending rows must be reclaimed to dead_letter, not left stuck."""

    def test_exhausted_pending_rows_promoted_to_dead_letter(self):
        db = UpdateDB()
        receipt = due_row(1, attempts=pipeline.MAX_ATTEMPTS)
        receipt['state'] = 'pending'
        receipt['next_attempt_at'] = pipeline.FUTURE_DUE
        pipeline.cleanup_stuck_retries(db)
        # Four UPDATE chains: (retry, pending) x (lease_until IS NULL, lease_until < now).
        # Each chain logs (values, eq-args), a lease filter, and its or_ filter.
        chains = [(u[0], u[1]) for u in db.updates if isinstance(u[0], dict)]
        self.assertEqual([args for _, args in chains],
                         [('state', 'retry'), ('state', 'retry'),
                          ('state', 'pending'), ('state', 'pending')])
        lease_filters = [u for u in db.updates if u[0] in ('is_', 'lt')]
        self.assertEqual([f[0] for f in lease_filters], ['is_', 'lt', 'is_', 'lt'])
        self.assertTrue(all(f[1][0] == 'lease_until' for f in lease_filters))
        self.assertEqual(len([u for u in db.updates if u[0] == 'or_']), 4)
        for values, _ in chains:
            self.assertEqual(values['state'], 'dead_letter')
            self.assertEqual(values['error_type'], 'exhausted:max_attempts')
            self.assertEqual(values['next_attempt_at'], pipeline.FUTURE_DUE)
            self.assertIsNone(values['claim_token'])
            self.assertIsNone(values['lease_owner'])
            self.assertIsNone(values['lease_until'])

    def test_fresh_pending_rows_left_untouched(self):
        db = UpdateDB()
        receipt = due_row(1, attempts=0)
        receipt['state'] = 'pending'
        pipeline.cleanup_stuck_retries(db)
        # The pending-state update chain must filter on attempts.gte.MAX_ATTEMPTS,
        # so fresh rows (attempts=0) are never selected in a real DB.
        or_expressions = [args for (_, args) in db.updates if _ == 'or_']
        self.assertTrue(any('attempts.gte' in str(expr) for expr in or_expressions))


class TimeoutFallbackTest(unittest.TestCase):
    def valid_item(self, index):
        return {'index': index, 'jobs': [], 'shared_context': [],
                'classification': 'ignore', 'needs_review': False, 'review_reasons': []}

    def test_full_batch_timeout_splits_into_fives_then_singles(self):
        async def parse(client, text, schema, prompt, max_chars=20000):
            items = json.loads(text)
            return SimpleNamespace(posts=[self.valid_item(item['index']) for item in items])

        texts = [f'post {index}' for index in range(15)]
        with patch.object(scraper, '_parse_schema', new=AsyncMock(side_effect=TimeoutError)) as failing:
            parsed, errors = asyncio.run(scraper.parse_jobs_batch(None, texts))
        self.assertEqual(failing.await_count, 1 + 3 + 15)
        self.assertEqual(errors, {index: 'TimeoutError' for index in range(15)})
        self.assertEqual(parsed, {})

        async def flaky(client, text, schema, prompt, max_chars=20000):
            if flaky.calls == 0:
                flaky.calls += 1
                raise TimeoutError()
            return await parse(client, text, schema, prompt, max_chars)

        flaky.calls = 0
        with patch.object(scraper, '_parse_schema', new=AsyncMock(side_effect=flaky)) as mixed:
            parsed, errors = asyncio.run(scraper.parse_jobs_batch(None, ['one post']))
        self.assertEqual(mixed.await_count, 2)
        self.assertEqual(set(parsed), {0})
        self.assertEqual(errors, {})


class MultiRoleValidationTest(unittest.TestCase):
    def job(self, source_text, title, roles=None):
        return scraper.ExtractedJob(is_job_offer=True, title=title, company_name=None, city=None,
                                    role_category=roles, contact_phone=None, contact_telegram=None,
                                    salary_text=None, employment_type=None, contact_whatsapp=None,
                                    disposition='job_offer', source_text=source_text)

    def test_multi_role_and_multi_city_post_does_not_raise(self):
        text = ('1) مطلوب صيدلي في بغداد للتقديم اتصل 07901234567\n'
                '2) مطلوب مساعد أسنان في الكربلاء للتقديم اتصل 07901234567')
        both = self.job(text, 'Pharmacist and dental assistant', None)
        parsed = scraper.ParsedPost(jobs=[both], shared_context=[], classification='job_offer',
                                    needs_review=False, review_reasons=[])
        result = scraper._validate_parsed_post(parsed, text)
        self.assertEqual(len(result.jobs), 1)
        self.assertTrue(result.needs_review)

    def test_conflicting_classification_is_flagged_not_raised(self):
        text = 'مطلوب صيدلي في بغداد للتقديم اتصل 07901234567، للبيع طاولة عيادات'
        job = self.job(text[:44], 'Pharmacist', 'Pharmacists')
        other = scraper.ExtractedJob(is_job_offer=False, title=None, company_name=None, city=None,
                                     role_category=None, contact_phone=None, contact_telegram=None,
                                     salary_text=None, employment_type=None, contact_whatsapp=None,
                                     disposition='marketplace_item', source_text='للبيع طاولة عيادات')
        parsed = scraper.ParsedPost(jobs=[job, other], shared_context=[], classification='job_offer',
                                    needs_review=False, review_reasons=[])
        result = scraper._validate_parsed_post(parsed, text)
        self.assertTrue(result.needs_review)
        self.assertEqual(len(result.jobs), 2)

    def test_job_records_keeps_all_roles_and_governorates(self):
        text = ('1) مطلوب صيدلي في بغداد للتقديم اتصل 07901234567\n'
                '2) مطلوب مساعد أسنان في الكربلاء للتقديم اتصل 07901234567')
        job = self.job(text, 'Pharmacist and dental assistant', None)
        parsed = scraper.ParsedPost(jobs=[job], shared_context=[], classification='job_offer')
        message = SimpleNamespace(id=7, raw_text=text,
                                  date=datetime.now(timezone.utc))
        records = pipeline.job_records(parsed, message, -1001, 'chan-a', 'native')
        self.assertEqual(len(records), 2)
        metas = [json.loads(record['contact_info']) for record in records]
        self.assertEqual({m['governorate'] for m in metas}, {'Baghdad', 'Karbala'})
        self.assertEqual({m['role_category'] for m in metas},
                         {'Pharmacists', 'Assistants & Techs'})


if __name__ == '__main__':
    unittest.main()
