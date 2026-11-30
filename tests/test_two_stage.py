import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper
import telegram_sync as sync


def queued_row(age_minutes, id):
    posted = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
    return {'message_key': f'key-{id}', 'observed_at': posted.isoformat(),
            'state': 'pending', 'attempts': 0,
            'next_attempt_at': posted.isoformat()}


class BatchTriggerTest(unittest.TestCase):
    def test_full_batch_triggers_publishing(self):
        rows = [queued_row(1, index) for index in range(15)]
        due, _ = pipeline.batch_due(rows)
        self.assertTrue(due)

    def test_old_queued_post_triggers_publishing(self):
        due, age = pipeline.batch_due([queued_row(125, 1)])
        self.assertTrue(due)
        self.assertGreaterEqual(age, 2 * 3600)

    def test_small_fresh_batch_does_not_call_gemini(self):
        due, age = pipeline.batch_due([queued_row(30, 1), queued_row(20, 2)])
        self.assertFalse(due)
        self.assertGreaterEqual(age, 20 * 60)
        self.assertLess(age, 2 * 3600)

    def test_empty_queue_does_not_trigger(self):
        self.assertEqual(pipeline.batch_due([]), (False, 0))


class BatchMappingTest(unittest.TestCase):
    def valid_item(self, index):
        return {'index': index, 'jobs': [], 'shared_context': [],
                'classification': 'ignore', 'needs_review': False, 'review_reasons': []}

    def test_malformed_item_does_not_poison_other_items(self):
        items = [self.valid_item(0), {'index': 1, 'jobs': 'not-a-list'}, self.valid_item(2)]
        texts = ['first post', 'second post', 'third post']
        parsed, errors = scraper.map_batch_items(items, texts)
        self.assertEqual(set(parsed), {0, 2})
        self.assertEqual(set(errors), {1})
        self.assertIsInstance(errors[1], str)

    def test_duplicate_and_out_of_range_indexes_are_ignored(self):
        items = [self.valid_item(0), self.valid_item(0), self.valid_item(99)]
        parsed, errors = scraper.map_batch_items(items, ['only post'])
        self.assertEqual(set(parsed), {0})
        self.assertEqual(errors, {})

    async def _parse_once(self, texts):
        envelope = SimpleNamespace(posts=[self.valid_item(index) for index in range(len(texts))])
        with patch.object(scraper, '_parse_schema', new=AsyncMock(return_value=envelope)) as parse:
            parsed, errors = await scraper.parse_jobs_batch(None, texts)
        return parse, parsed, errors

    def test_one_provider_call_for_a_full_batch(self):
        import asyncio
        texts = [f'post {index}' for index in range(15)]
        parse, parsed, errors = asyncio.run(self._parse_once(texts))
        self.assertEqual(parse.await_count, 1)
        self.assertEqual(set(parsed), set(range(15)))
        self.assertEqual(errors, {})

    def test_below_threshold_never_calls_gemini(self):
        import asyncio

        class Query:
            def __init__(self, data):
                self.data = data

            def select(self, *args):
                return self

            def in_(self, *args):
                return self

            def lte(self, *args):
                return self

            def lt(self, *args):
                return self

            def or_(self, *args):
                return self

            def is_(self, *args):
                return self

            def order(self, *args, **kwargs):
                return self

            def limit(self, *args):
                return self

            def execute(self):
                return SimpleNamespace(data=self.data)

        class DB:
            def __init__(self, rows):
                self.rows = rows

            def table(self, name):
                return Query(self.rows)

            def rpc(self, func, params):
                if func == 'claim_telegram_inbox':
                    now = datetime.now(timezone.utc).isoformat()
                    p_limit = int(params.get('p_limit', 15))
                    p_retry_limit = int(params.get('p_retry_limit', 5))
                    eligible = []
                    for r in self.rows:
                        if r.get('state') not in ('pending', 'retry'):
                            continue
                        if r.get('next_attempt_at', '') > now:
                            continue
                        if int(r.get('attempts', 0)) >= 8:
                            continue
                        if str(r.get('error_type') or '').startswith('review:'):
                            continue
                        eligible.append(r)
                    eligible.sort(key=lambda r: r.get('observed_at', ''))
                    pending = [r for r in eligible if r.get('state') == 'pending'][:p_limit]
                    retries = [r for r in eligible if r.get('state') == 'retry'][:p_retry_limit]
                    data = pending + retries
                    return SimpleNamespace(data=data, execute=lambda: SimpleNamespace(data=data))
                return SimpleNamespace(data=self.rows, execute=lambda: SimpleNamespace(data=self.rows))

        async def run():
            with patch.object(scraper, 'parse_jobs_batch', new=AsyncMock()) as parse:
                result = await pipeline.drain_inbox(object(), DB([queued_row(5, 1)]), 'native')
            return parse, result

        parse, result = asyncio.run(run())
        self.assertEqual(parse.await_count, 0)
        self.assertEqual(result['status'], 'below_threshold')
        self.assertEqual(result['queued'], 1)


class LimitRegressionTest(unittest.TestCase):
    """Regression tests for the drain_inbox batch-size / limit wiring.

    The count-based batch trigger (BATCH_SIZE=15) can only fire when a single
    run fetches at least BATCH_SIZE due rows. A default limit below BATCH_SIZE
    deadens that trigger, leaving the 2-hour age gate as the only way to start
    draining the inbox.
    """

    def _old_row(self, index, channel='chan-a', attempts=0):
        now = datetime.now(timezone.utc)
        observed = now - timedelta(minutes=130)  # beyond the 2h batch age gate
        # Distinct text per row so cross-channel dedup does not collapse them.
        text = f'مطلوب صيدلي في بغداد للتقديم اتصل 0790{index:07d}'
        return {
            'message_key': f'{channel}:{index}',
            'channel': channel,
            'message_id': index,
            'chat_id': -10000000000 + index,
            'raw_text': text,
            'posted_at': observed.isoformat(),
            'observed_at': observed.isoformat(),
            'source_hash': f'hash-{index}',
            'state': 'pending',
            'attempts': attempts,
            'error_type': None,
            'next_attempt_at': (now - timedelta(minutes=1)).isoformat(),
            'job_ids': [],
        }

    class _Query:
        """Fake Supabase query that actually enforces .limit()."""

        def __init__(self, rows):
            self.rows = list(rows)

        def select(self, *args):
            return self

        def in_(self, column, values):
            self.rows = [r for r in self.rows if r.get(column) in values]
            return self

        def lte(self, column, value):
            self.rows = [r for r in self.rows if str(r.get(column, '')) <= str(value)]
            return self

        def lt(self, column, value):
            self.rows = [r for r in self.rows if int(r.get(column) or 0) < int(value)]
            return self

        def neq(self, *args):
            return self

        def or_(self, expression):
            if 'review:%' in expression:
                self.rows = [r for r in self.rows
                             if not str(r.get('error_type') or '').startswith('review:')]
            return self

        def is_(self, *args):
            return self

        def order(self, *args, **kwargs):
            return self

        def limit(self, count):
            self.rows = self.rows[:int(count)]
            return self

        def execute(self):
            return SimpleNamespace(data=list(self.rows))

    class _DB:
        def __init__(self, rows):
            self.rows = rows

        def table(self, name):
            return LimitRegressionTest._Query(list(self.rows))

        def rpc(self, func, params):
            if func == 'claim_telegram_inbox':
                now = datetime.now(timezone.utc).isoformat()
                p_limit = int(params.get('p_limit', 15))
                p_retry_limit = int(params.get('p_retry_limit', 5))
                eligible = []
                for r in self.rows:
                    if r.get('state') not in ('pending', 'retry'):
                        continue
                    if r.get('next_attempt_at', '') > now:
                        continue
                    if int(r.get('attempts', 0)) >= 8:
                        continue
                    if str(r.get('error_type') or '').startswith('review:'):
                        continue
                    eligible.append(r)
                eligible.sort(key=lambda r: r.get('observed_at', ''))
                pending = [r for r in eligible if r.get('state') == 'pending'][:p_limit]
                retries = [r for r in eligible if r.get('state') == 'retry'][:p_retry_limit]
                data = pending + retries
                return SimpleNamespace(data=data, execute=lambda: SimpleNamespace(data=data))
            return SimpleNamespace(data=self.rows, execute=lambda: SimpleNamespace(data=self.rows))

    def _run(self, limit):
        rows = [self._old_row(i) for i in range(20)]
        seen = []

        async def fake_process(gemini, db, receipt, storage, **kwargs):
            seen.append(receipt['message_key'])
            return {'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False}

        async def run():
            with patch.object(pipeline, 'process_receipt', new=fake_process), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))) as parse:
                result = await pipeline.drain_inbox(
                    object(), self._DB(rows), 'native', limit=limit)
            return parse, result, seen

        return asyncio.run(run())

    def test_drain_inbox_fetches_at_most_limit_rows(self):
        parse, result, seen = self._run(8)
        # Only 8 of the 20 due pending rows may be fetched in one run.
        self.assertEqual(len(seen), 8)
        self.assertEqual(result['batched'], 8)
        self.assertEqual(len(parse.call_args[0][1]), 8)

    def test_drain_inbox_fetches_full_batch_at_batch_size(self):
        parse, result, seen = self._run(15)
        self.assertEqual(len(seen), 15)
        self.assertEqual(result['batched'], 15)
        self.assertEqual(len(parse.call_args[0][1]), 15)

    def test_eight_due_rows_do_not_satisfy_count_trigger(self):
        rows = [queued_row(1, index) for index in range(8)]
        due, _ = pipeline.batch_due(rows)
        self.assertFalse(due)

    def test_fifteen_due_rows_satisfy_count_trigger(self):
        rows = [queued_row(1, index) for index in range(15)]
        due, _ = pipeline.batch_due(rows)
        self.assertTrue(due)


class BacklogDrainTest(unittest.TestCase):
    """Pending backlog must drain even when a tick scrapes zero new posts.

    scheduled_sync always calls drain_inbox regardless of scrape outcome, so a
    backlog of pending rows is processed on every tick, not only when fresh
    messages arrive.
    """

    def _old_rows(self, count):
        now = datetime.now(timezone.utc)
        observed = now - timedelta(minutes=130)
        rows = []
        for index in range(count):
            text = f'مطلوب صيدلي في بغداد للتقديم اتصل 0790{index:07d}'
            rows.append({
                'message_key': f'chan-a:{index}',
                'channel': 'chan-a',
                'message_id': index,
                'chat_id': -10000000000 + index,
                'raw_text': text,
                'posted_at': observed.isoformat(),
                'observed_at': observed.isoformat(),
                'source_hash': f'hash-{index}',
                'state': 'pending',
                'attempts': 0,
                'error_type': None,
                'next_attempt_at': (now - timedelta(minutes=1)).isoformat(),
                'job_ids': [],
            })
        return rows

    class _Query:
        def __init__(self, rows):
            self.rows = list(rows)

        def select(self, *args):
            return self

        def in_(self, column, values):
            self.rows = [r for r in self.rows if r.get(column) in values]
            return self

        def lte(self, column, value):
            self.rows = [r for r in self.rows if str(r.get(column, '')) <= str(value)]
            return self

        def lt(self, column, value):
            self.rows = [r for r in self.rows if int(r.get(column) or 0) < int(value)]
            return self

        def neq(self, *args):
            return self

        def or_(self, expression):
            if 'review:%' in expression:
                self.rows = [r for r in self.rows
                             if not str(r.get('error_type') or '').startswith('review:')]
            return self

        def is_(self, *args):
            return self

        def order(self, *args, **kwargs):
            return self

        def limit(self, count):
            self.rows = self.rows[:int(count)]
            return self

        def execute(self):
            return SimpleNamespace(data=list(self.rows))

    class _DB:
        def __init__(self, rows):
            self.rows = rows

        def table(self, name):
            return BacklogDrainTest._Query(list(self.rows))

        def rpc(self, func, params):
            if func == 'claim_telegram_inbox':
                now = datetime.now(timezone.utc).isoformat()
                p_limit = int(params.get('p_limit', 15))
                p_retry_limit = int(params.get('p_retry_limit', 5))
                eligible = []
                for r in self.rows:
                    if r.get('state') not in ('pending', 'retry'):
                        continue
                    if r.get('next_attempt_at', '') > now:
                        continue
                    if int(r.get('attempts', 0)) >= 8:
                        continue
                    if str(r.get('error_type') or '').startswith('review:'):
                        continue
                    eligible.append(r)
                eligible.sort(key=lambda r: r.get('observed_at', ''))
                pending = [r for r in eligible if r.get('state') == 'pending'][:p_limit]
                retries = [r for r in eligible if r.get('state') == 'retry'][:p_retry_limit]
                data = pending + retries
                return SimpleNamespace(data=data, execute=lambda: SimpleNamespace(data=data))
            return SimpleNamespace(data=self.rows, execute=lambda: SimpleNamespace(data=self.rows))

    def test_drains_pending_backlog_with_zero_new_posts(self):
        rows = self._old_rows(15)
        seen = []

        async def fake_process(gemini, db, receipt, storage, **kwargs):
            seen.append(receipt['message_key'])
            return {'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False}

        async def run():
            with patch.object(pipeline, 'process_receipt', new=fake_process), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))) as parse:
                result = await pipeline.drain_inbox(
                    object(), self._DB(rows), 'native', limit=15)
            return parse, result, seen

        parse, result, seen = asyncio.run(run())
        # All 15 pending backlog rows are processed even though parse returned
        # no new jobs (zero-new-post tick).
        self.assertEqual(len(seen), 15)
        self.assertEqual(result['processed'], 15)
        self.assertEqual(result['batched'], 15)
        self.assertEqual(len(parse.call_args[0][1]), 15)


class DrainBacklogTest(unittest.TestCase):
    """drain_backlog must process pending rows even when the sync lease is busy."""

    def _old_rows(self, count):
        now = datetime.now(timezone.utc)
        observed = now - timedelta(minutes=130)
        rows = []
        for index in range(count):
            text = f'مطلوب صيدلي في بغداد للتقديم اتصل 0790{index:07d}'
            rows.append({
                'message_key': f'chan-a:{index}',
                'channel': 'chan-a',
                'message_id': index,
                'chat_id': -10000000000 + index,
                'raw_text': text,
                'posted_at': observed.isoformat(),
                'observed_at': observed.isoformat(),
                'source_hash': f'hash-{index}',
                'state': 'pending',
                'attempts': 0,
                'error_type': None,
                'next_attempt_at': (now - timedelta(minutes=1)).isoformat(),
                'job_ids': [],
            })
        return rows

    class _Query:
        def __init__(self, rows, table_name):
            self.rows = list(rows)
            self.table_name = table_name

        def select(self, *args):
            return self

        def in_(self, column, values):
            self.rows = [r for r in self.rows if r.get(column) in values]
            return self

        def eq(self, column, value):
            self.rows = [r for r in self.rows if r.get(column) == value]
            return self

        def lte(self, column, value):
            self.rows = [r for r in self.rows if str(r.get(column, '')) <= str(value)]
            return self

        def lt(self, column, value):
            self.rows = [r for r in self.rows if int(r.get(column) or 0) < int(value)]
            return self

        def neq(self, *args):
            return self

        def or_(self, expression):
            if 'review:%' in expression:
                self.rows = [r for r in self.rows
                             if not str(r.get('error_type') or '').startswith('review:')]
            return self

        def is_(self, *args):
            return self

        def order(self, *args, **kwargs):
            return self

        def limit(self, count):
            self.rows = self.rows[:int(count)]
            return self

        def execute(self):
            return SimpleNamespace(data=list(self.rows))

    class _DB:
        def __init__(self, rows):
            self.rows = rows
            # A control row so load_sync_control finds sync_enabled=True
            self.control_row = {'id': 1, 'sync_enabled': True,
                                'schedule_enabled': False,
                                'active_start_hour': 8, 'active_end_hour': 23}

        def table(self, name):
            if name == 'telegram_sync_control':
                return DrainBacklogTest._Query([self.control_row], name)
            return DrainBacklogTest._Query(self.rows, name)

        def rpc(self, func, params):
            if func == 'claim_telegram_inbox':
                now = datetime.now(timezone.utc).isoformat()
                p_limit = int(params.get('p_limit', 15))
                p_retry_limit = int(params.get('p_retry_limit', 5))
                eligible = []
                for r in self.rows:
                    if r.get('state') not in ('pending', 'retry'):
                        continue
                    if r.get('next_attempt_at', '') > now:
                        continue
                    if int(r.get('attempts', 0)) >= 8:
                        continue
                    if str(r.get('error_type') or '').startswith('review:'):
                        continue
                    eligible.append(r)
                eligible.sort(key=lambda r: r.get('observed_at', ''))
                pending = [r for r in eligible if r.get('state') == 'pending'][:p_limit]
                retries = [r for r in eligible if r.get('state') == 'retry'][:p_retry_limit]
                data = pending + retries
                return SimpleNamespace(data=data, execute=lambda: SimpleNamespace(data=data))
            return SimpleNamespace(data=self.rows, execute=lambda: SimpleNamespace(data=self.rows))

    def test_drain_backlog_processes_pending_without_lease(self):
        rows = self._old_rows(15)
        seen = []

        async def fake_process(gemini, db, receipt, storage, **kwargs):
            seen.append(receipt['message_key'])
            return {'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False}

        async def run():
            with patch.object(pipeline, 'process_receipt', new=fake_process), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))) as parse:
                result = await sync.drain_backlog(self._DB(rows), ['chan-a'], force=True)
            return parse, result, seen

        parse, result, seen = asyncio.run(run())
        # All 15 pending backlog rows are processed even though no lease was claimed.
        self.assertEqual(len(seen), 15)
        self.assertEqual(result['processed'], 15)
        self.assertEqual(result['batched'], 15)
        self.assertEqual(len(parse.call_args[0][1]), 15)


if __name__ == "__main__":
    unittest.main()
