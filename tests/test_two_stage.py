import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import telegram_pipeline as pipeline
import telegram_scraper as scraper
import telegram_sync as sync


def queued_row(age_minutes, id):
    posted = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
    return {
        'message_key': f'key-{id}',
        'observed_at': posted.isoformat(),
        'state': 'pending',
        'attempts': 0,
        'error_type': None,
        'next_attempt_at': posted.isoformat(),
        'job_ids': [],
        'claim_token': None,
    }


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

            def rpc(self, name, params):
                if name == 'claim_telegram_inbox':
                    token = str(uuid4())
                    for r in self.rows:
                        r['claim_token'] = token
                        r['lease_owner'] = params.get('p_owner')
                        r['lease_until'] = 'far future'
                    return SimpleNamespace(data=list(self.rows), execute=lambda: SimpleNamespace(data=list(self.rows)))
                return SimpleNamespace(data=[{'outcome': 'complete'}], execute=lambda: SimpleNamespace(data=[{'outcome': 'complete'}]))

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
            'claim_token': None,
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

        def rpc(self, name, params):
            """Fake Supabase RPC. Handles claim_telegram_inbox for drain_inbox."""
            if name == 'claim_telegram_inbox':
                owner = params.get('p_owner')
                limit = params.get('p_limit', 15)
                retry_limit = params.get('p_retry_limit', 5)
                # Select eligible rows: pending first, then retries, bounded by caps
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
            # commit_telegram_jobs / commit_telegram_jobs_initial_status are
            # mocked via process_receipt in these tests.
            return SimpleNamespace(data=[{'outcome': 'complete'}], execute=lambda: SimpleNamespace(data=[{'outcome': 'complete'}]))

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
                'claim_token': None,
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
                'claim_token': None,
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

    def test_drain_backlog_processes_pending_without_lease(self):
        rows = self._old_rows(15)
        seen = []

        async def fake_process(gemini, db, receipt, storage, **kwargs):
            seen.append(receipt['message_key'])
            return {'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False}

        async def run():
            # One pass: this fake DB never completes rows, so a second pass would
            # re-claim the same 15 (multi-pass behaviour is tested separately).
            with patch.object(pipeline, 'process_receipt', new=fake_process), \
                 patch.object(pipeline, 'DRAIN_MAX_PASSES', 1), \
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


class ClaimProtectionTest(unittest.TestCase):
    """Claim-token concurrency protection for the ingestion pipeline."""

    def _make_row(self, index, state='pending', attempts=0, claim_token=None):
        now = datetime.now(timezone.utc)
        return {
            'message_key': f'chan:{index}',
            'channel': 'chan',
            'message_id': index,
            'chat_id': -10000000000 + index,
            'raw_text': f'مطلوب صيدلي في بغداد {index}',
            'posted_at': now.isoformat(),
            'observed_at': now.isoformat(),
            'source_hash': f'hash-{index}',
            'state': state,
            'attempts': attempts,
            'error_type': None,
            'next_attempt_at': (now - timedelta(minutes=1)).isoformat(),
            'job_ids': [],
            'claim_token': claim_token,
        }

    class _ClaimTrackingDB:
        """Fake DB that records all updates for claim-token gating assertions."""

        def __init__(self, rows):
            self.rows = {r['message_key']: dict(r) for r in rows}
            self.updates = []
            self.rpc_calls = []

        def table(self, name):
            return self._Query(self)

        class _Query:
            def __init__(self, db):
                self.db = db
                self._update_values = None
                self._filtered = list(db.rows.values())

            def select(self, *args):
                return self

            def in_(self, column, values):
                self._filtered = [r for r in self._filtered
                                  if r.get(column) in values]
                return self

            def is_(self, column, value):
                if column == 'claim_token' and value is None:
                    self._filtered = [r for r in self._filtered
                                      if r.get(column) is None]
                return self

            def eq(self, column, value):
                if self._update_values is not None:
                    # This is an update chain: apply to matching rows
                    self._filtered = [r for r in self._filtered
                                      if r.get(column) == value]
                else:
                    # This is a select chain
                    self._filtered = [r for r in self._filtered
                                      if r.get(column) == value]
                return self

            def neq(self, *args):
                return self

            def or_(self, *args):
                return self

            def order(self, *args, **kwargs):
                return self

            def limit(self, count):
                self._filtered = self._filtered[:int(count)]
                return self

            def execute(self):
                if self._update_values is not None:
                    data = list(self._filtered)
                    for r in data:
                        r.update(self._update_values)
                    self._filtered = None
                    self._update_values = None
                    return SimpleNamespace(data=data)
                return SimpleNamespace(data=list(self._filtered))

            def update(self, values):
                self._update_values = dict(values)
                self._filtered = list(self.db.rows.values())
                return self

        def rpc(self, name, params):
            self.rpc_calls.append((name, params))
            if name == 'claim_telegram_inbox':
                owner = params.get('p_owner')
                limit = params.get('p_limit', 15)
                retry_limit = params.get('p_retry_limit', 5)
                eligible = [
                    r for r in self.rows.values()
                    if r.get('state') in ('pending', 'retry')
                    and int(r.get('attempts', 0) or 0) < 8
                    and not str(r.get('error_type') or '').startswith('review:%')
                    and r.get('claim_token') is None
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

    def test_successful_atomic_claiming(self):
        """Claimed rows receive a claim_token and lease fields."""
        rows = [self._make_row(i) for i in range(5)]
        db = self._ClaimTrackingDB(rows)

        async def run():
            return await pipeline.claim_inbox(db, 'worker-1', 5, 5, 300)

        claimed = asyncio.run(run())
        self.assertEqual(len(claimed), 5)
        for row in claimed:
            self.assertIsNotNone(row['claim_token'])
            self.assertEqual(row['lease_owner'], 'worker-1')

    def test_pending_and_retry_limits(self):
        """Pending capped at p_limit, retries capped at p_retry_limit."""
        rows = ([self._make_row(i, state='pending') for i in range(20)]
                + [self._make_row(i + 100, state='retry') for i in range(10)])
        db = self._ClaimTrackingDB(rows)

        async def run():
            return await pipeline.claim_inbox(db, 'worker-1', 15, 5, 300)

        claimed = asyncio.run(run())
        pending_count = sum(1 for r in claimed if r['state'] == 'pending')
        retry_count = sum(1 for r in claimed if r['state'] == 'retry')
        self.assertEqual(pending_count, 15)
        self.assertEqual(retry_count, 5)

    def test_claim_token_propagated_to_process_receipt(self):
        """Each receipt passed to process_receipt carries its claim_token."""
        rows = [self._make_row(i) for i in range(15)]
        db = self._ClaimTrackingDB(rows)

        seen_tokens = []

        async def fake_process(gemini, db_, receipt, storage, **kwargs):
            seen_tokens.append(receipt.get('claim_token'))
            return {'outcome': 'complete', 'jobs': 0, 'retry': False, 'filtered': False}

        async def run():
            with patch.object(pipeline, 'process_receipt', new=fake_process), \
                 patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))) as _:
                return await pipeline.drain_inbox(
                    object(), db, 'native', limit=15, owner='worker-1')

        asyncio.run(run())
        self.assertEqual(len(seen_tokens), 15)
        for tok in seen_tokens:
            self.assertIsNotNone(tok)

    def test_below_threshold_claims_released(self):
        """Below-threshold drain releases all claims so others can claim."""
        rows = [self._make_row(i) for i in range(3)]  # below BATCH_SIZE=15
        db = self._ClaimTrackingDB(rows)

        async def run():
            with patch.object(scraper, 'parse_jobs_batch',
                              new=AsyncMock(return_value=({}, {}))) as _:
                return await pipeline.drain_inbox(
                    object(), db, 'native', limit=15, owner='worker-1')

        result = asyncio.run(run())
        self.assertEqual(result['status'], 'below_threshold')
        # All claims should be released (claim_token cleared)
        for r in db.rows.values():
            self.assertIsNone(r.get('claim_token'))

    def test_stale_worker_cannot_record_failure(self):
        """record_failed_receipt with wrong claim_token does not update."""
        token_owner = str(uuid4())
        token_stale = str(uuid4())
        row = self._make_row(0, claim_token=token_owner)
        db = self._ClaimTrackingDB([row])

        async def run():
            return await pipeline.record_failed_receipt(
                db, row, ValueError('boom'), claim_token=token_stale)

        result = asyncio.run(run())
        # The stale token doesn't match, so the update should not modify the row
        stored = db.rows[row['message_key']]
        self.assertEqual(stored.get('attempts'), 0)
        self.assertEqual(stored.get('claim_token'), token_owner)

    def test_stale_worker_cannot_hold_receipt(self):
        """hold_receipt with wrong claim_token does not move to retry."""
        token_owner = str(uuid4())
        token_stale = str(uuid4())
        row = self._make_row(0, claim_token=token_owner)
        db = self._ClaimTrackingDB([row])

        result = pipeline.hold_receipt(db, row, 'test_reason', claim_token=token_stale)
        # hold_receipt returns None when the update doesn't match (claim_token gates it)
        self.assertIsNone(result)
        stored = db.rows[row['message_key']]
        self.assertEqual(stored.get('state'), 'pending')

    def test_valid_token_allows_failure_update(self):
        """record_failed_receipt with valid claim_token updates attempts and releases claim."""
        token = str(uuid4())
        row = self._make_row(0, claim_token=token)
        db = self._ClaimTrackingDB([row])

        async def run():
            return await pipeline.record_failed_receipt(
                db, row, ValueError('boom'), claim_token=token)

        asyncio.run(run())
        stored = db.rows[row['message_key']]
        self.assertEqual(stored.get('attempts'), 1)
        self.assertIsNone(stored.get('claim_token'))

    def test_valid_token_allows_hold(self):
        """hold_receipt with valid claim_token moves to retry and releases claim."""
        token = str(uuid4())
        row = self._make_row(0, claim_token=token)
        db = self._ClaimTrackingDB([row])

        result = pipeline.hold_receipt(db, row, 'test_reason', claim_token=token)
        self.assertIsNotNone(result)
        stored = db.rows[row['message_key']]
        self.assertEqual(stored.get('state'), 'retry')
        self.assertIsNone(stored.get('claim_token'))

    def test_batch_due_threshold_unchanged(self):
        """Existing batch threshold (15 count or 2h age) still works."""
        rows_8 = [self._make_row(i) for i in range(8)]
        rows_15 = [self._make_row(i) for i in range(15)]
        self.assertFalse(pipeline.batch_due(rows_8)[0])
        self.assertTrue(pipeline.batch_due(rows_15)[0])


if __name__ == "__main__":
    unittest.main()
