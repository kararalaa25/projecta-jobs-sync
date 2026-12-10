"""Unit tests: multi-pass draining, review hold for published receipts,
bounded batch extraction, and Gemini model candidate ordering."""
import asyncio
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper


def pass_result(processed=15, jobs=5, failed=0, status=None):
    result = {'processed': processed, 'jobs': jobs, 'retrying': 0, 'failed': failed,
              'deferred': 0, 'review_held': 0, 'filtered': 0, 'batched': processed,
              'batch_error': None, 'batch_errors': 0, 'duplicates': 0}
    if status:
        result.update(status=status, queued=0, oldest_age_seconds=0)
    return result


class MultiPassDrainTest(unittest.TestCase):
    def run_passes(self, results, **kwargs):
        drain = AsyncMock(side_effect=results)

        async def go():
            with patch.object(pipeline, 'drain_inbox', new=drain):
                deadline = asyncio.get_running_loop().time() + kwargs.pop('seconds', 3600)
                return await pipeline.drain_inbox_passes(object(), object(), 'native',
                                                         deadline=deadline, **kwargs)
        return asyncio.run(go()), drain

    def test_drains_until_below_threshold_and_sums_totals(self):
        totals, drain = self.run_passes([pass_result(), pass_result(), pass_result(5, 2),
                                         pass_result(0, 0, status='below_threshold')])
        self.assertEqual(drain.await_count, 4)
        self.assertEqual(totals['passes'], 4)
        self.assertEqual(totals['processed'], 35)
        self.assertEqual(totals['jobs'], 12)
        self.assertEqual(totals['status'], 'below_threshold')

    def test_stops_when_a_pass_makes_no_progress(self):
        totals, drain = self.run_passes([pass_result(15, 0, failed=15), pass_result()])
        self.assertEqual(drain.await_count, 1)
        totals, drain = self.run_passes([pass_result(0, 0), pass_result()])
        self.assertEqual(drain.await_count, 1)

    def test_no_new_pass_without_enough_time_left(self):
        # First pass always runs; the second needs DRAIN_PASS_MIN_SECONDS left.
        totals, drain = self.run_passes([pass_result(), pass_result()],
                                        seconds=pipeline.DRAIN_PASS_MIN_SECONDS - 1)
        self.assertEqual(drain.await_count, 1)
        self.assertEqual(totals['passes'], 1)

    def test_max_passes_is_respected(self):
        totals, drain = self.run_passes([pass_result()] * 10, max_passes=3)
        self.assertEqual(drain.await_count, 3)

    def test_each_pass_uses_the_same_owner_and_limits(self):
        totals, drain = self.run_passes([pass_result(), pass_result(0, 0, status='below_threshold')],
                                        owner='run-1', limit=15, budget_seconds=90)
        for call in drain.await_args_list:
            self.assertEqual(call.kwargs['owner'], 'run-1')
            self.assertEqual(call.kwargs['limit'], 15)
            self.assertEqual(call.kwargs['budget_seconds'], 90)


class Update:
    def __init__(self, values, log):
        self.values, self.log = values, log

    def eq(self, *args):
        self.log.append(('eq', args))
        return self

    def neq(self, *args):
        self.log.append(('neq', args))
        return self

    def execute(self):
        return SimpleNamespace(data=[self.values])


class UpdateDB:
    def __init__(self):
        self.log, self.values = [], []

    def table(self, name):
        self.log.append(('table', name))
        return self

    def update(self, values):
        self.values.append(values)
        return Update(values, self.log)


class ReviewHoldTest(unittest.TestCase):
    def receipt(self, **extra):
        return {'message_key': 'chan:1', 'state': 'pending', 'attempts': 1,
                'job_ids': ['11111111-1111-1111-1111-111111111111'], **extra}

    def test_receipt_with_published_jobs_is_parked_for_review(self):
        db = UpdateDB()
        held = pipeline.hold_receipt(db, self.receipt(), 'partial_group_change', claim_token='tok')
        self.assertIsNotNone(held)
        values = db.values[0]
        self.assertEqual(values['state'], 'retry')
        self.assertEqual(values['error_type'], 'review:partial_group_change')
        self.assertNotIn('job_ids', values)         # published group untouched
        self.assertIsNone(values['claim_token'])    # claim released
        self.assertIn(('eq', ('claim_token', 'tok')), db.log)
        self.assertEqual([t for t in db.log if t[0] == 'table'], [('table', 'telegram_ingestion_messages')])

    def test_complete_receipt_and_missing_token_still_write_nothing(self):
        db = UpdateDB()
        self.assertIsNone(pipeline.hold_receipt(db, self.receipt(state='complete'), 'x', claim_token='tok'))
        self.assertIsNone(pipeline.hold_receipt(db, self.receipt(), 'x'))
        self.assertEqual(db.values, [])


class DeferPublishedWhenAIUnavailableTest(unittest.TestCase):
    def receipt(self, job_ids):
        stamp = datetime.now(timezone.utc) - timedelta(hours=3)
        return {'message_key': 'chan:7', 'channel': 'chan', 'chat_id': -100, 'message_id': 7,
                'raw_text': 'مطلوب صيدلي في بغداد للتقديم اتصل 07901234567\n'
                            'مطلوب طبيب أسنان في البصرة للتقديم اتصل 07907654321',
                'posted_at': stamp.isoformat(), 'observed_at': stamp.isoformat(),
                'source_hash': 'h', 'state': 'pending', 'attempts': 0, 'job_ids': job_ids}

    @staticmethod
    def live_jobs_db(rows):
        """job_offers stub: select('id,contact_info').in_('id', ids).execute()."""
        query = SimpleNamespace(execute=lambda: SimpleNamespace(data=rows))
        return SimpleNamespace(table=lambda name: SimpleNamespace(
            select=lambda *a: SimpleNamespace(in_=lambda *a: query)))

    def run_receipt(self, receipt, db=None):
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append({'records': records, 'retry': retry, 'error': error, **kwargs})
            return 'retry' if retry else 'complete'

        db = db or self.live_jobs_db([])
        with patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(
                None, db, receipt, 'native', batch_failure='TimeoutError', claim_token='tok'))
        return result, commits

    def live(self, source_hash, parsing_status='parsed'):
        info = {'parsing_status': parsing_status}
        if source_hash:
            info['source_text_hash'] = source_hash
        info = json.dumps(info)
        return self.live_jobs_db([{'id': '11111111-1111-1111-1111-111111111111', 'contact_info': info}])

    def test_published_receipt_is_deferred_not_overwritten(self):
        result, commits = self.run_receipt(self.receipt(['11111111-1111-1111-1111-111111111111']),
                                           db=self.live('h'))
        self.assertEqual(len(commits), 1)
        self.assertEqual(commits[0]['records'], [])          # no fallback records written
        self.assertTrue(commits[0]['retry'])                 # RPC keeps job_ids and published rows
        self.assertTrue(commits[0]['error'].startswith('deferred:ai_unavailable:'))
        self.assertEqual(commits[0]['claim_token'], 'tok')
        self.assertEqual(result['jobs'], 0)
        self.assertTrue(result['deferred_published'])

    def test_ai_jobs_without_stored_hash_are_also_protected(self):
        result, commits = self.run_receipt(self.receipt(['11111111-1111-1111-1111-111111111111']),
                                           db=self.live(None))
        self.assertTrue(commits[0]['retry'])
        self.assertEqual(commits[0]['records'], [])

    def test_edited_post_still_takes_the_fallback_path(self):
        result, commits = self.run_receipt(self.receipt(['11111111-1111-1111-1111-111111111111']),
                                           db=self.live('old-hash'))
        self.assertFalse(result.get('deferred_published', False))
        self.assertTrue(commits and all(not c['retry'] for c in commits))

    def test_fallback_or_raw_groups_are_rewritten_as_before(self):
        for status in ('retry', 'unparsed'):
            with self.subTest(status=status):
                receipt = {**self.receipt(['11111111-1111-1111-1111-111111111111']), 'state': 'retry'}
                result, commits = self.run_receipt(receipt, db=self.live('h', parsing_status=status))
                self.assertFalse(result.get('deferred_published', False))
                self.assertTrue(commits and all(c['retry'] for c in commits))

    def test_deleted_group_still_republishes(self):
        result, commits = self.run_receipt(self.receipt(['11111111-1111-1111-1111-111111111111']),
                                           db=self.live_jobs_db([]))
        self.assertFalse(result.get('deferred_published', False))

    def test_unpublished_receipt_still_publishes_fallback(self):
        result, commits = self.run_receipt(self.receipt([]))
        self.assertEqual(len(commits), 1)
        self.assertGreater(len(commits[0]['records']), 0)
        self.assertTrue(commits[0]['retry'])                  # AI gets another try
        self.assertEqual(commits[0]['initial_status'], 'pending')
        self.assertGreater(result['jobs'], 0)

    def test_raw_rows_without_a_stored_hash_keep_retrying(self):
        receipt = {**self.receipt(['11111111-1111-1111-1111-111111111111']), 'state': 'retry'}
        result, commits = self.run_receipt(receipt, db=self.live(None, parsing_status='unparsed'))
        self.assertTrue(commits[0]['retry'])

    def test_retried_post_is_never_discarded_as_its_reposts_duplicate(self):
        now = datetime.now(timezone.utc).isoformat()
        text = self.receipt([])['raw_text']
        base = {'raw_text': text, 'observed_at': now}
        waiting = {**base, 'message_key': 'a:1', 'state': 'retry', 'job_ids': ['x']}
        dropped = {**base, 'message_key': 'b:2', 'state': 'complete', 'job_ids': [],
                   'error_type': 'duplicate:of:a:1'}
        self.assertEqual(pipeline.find_duplicates([waiting], [dropped]), {})
        repost = {**base, 'message_key': 'c:3', 'state': 'pending', 'job_ids': []}
        self.assertEqual(pipeline.find_duplicates([repost], [waiting]), {'c:3': 'duplicate:of:a:1'})

    def test_ai_failure_with_nothing_extracted_is_retried_not_dropped(self):
        receipt = self.receipt([])
        receipt['raw_text'] = 'مطلوب للعمل، للتقديم اتصل 07901234567'
        with patch.object(scraper, 'raw_job_allowed', return_value=False), \
             patch.object(pipeline, 'fallback_post', return_value=scraper.ParsedPost(jobs=[])):
            result, commits = self.run_receipt(receipt)
        self.assertEqual((commits[0]['records'], commits[0]['retry'], commits[0]['error']),
                         ([], True, 'TimeoutError'))


class BoundedExtractionTest(unittest.TestCase):
    def test_hanging_batch_extraction_fails_over_within_budget(self):
        rows = [{'message_key': f'c:{i}', 'channel': 'c', 'chat_id': -1, 'message_id': i,
                 'raw_text': 'مطلوب صيدلي في بغداد للتقديم اتصل 0790123456%d' % i,
                 'posted_at': (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat(),
                 'observed_at': (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat(),
                 'source_hash': f'h{i}', 'state': 'pending', 'attempts': 0, 'job_ids': [],
                 'claim_token': f'tok-{i}'} for i in range(3)]
        failures = []

        async def fake_process(gemini, db, receipt, storage, **kwargs):
            failures.append(kwargs.get('batch_failure'))
            return {'outcome': 'complete', 'jobs': 1, 'retry': True, 'filtered': False}

        async def hang(*args, **kwargs):
            await asyncio.sleep(3600)

        db = SimpleNamespace(rpc=lambda name, params: SimpleNamespace(
            execute=lambda: SimpleNamespace(data=rows)),
            table=lambda name: SimpleNamespace(select=lambda *a: SimpleNamespace(
                in_=lambda *a: SimpleNamespace(order=lambda *a, **k: SimpleNamespace(
                    limit=lambda *a: SimpleNamespace(execute=lambda: SimpleNamespace(data=[])))))))

        async def go():
            with patch.object(pipeline, 'EXTRACTION_MIN_SECONDS', 0.2), \
                 patch.object(pipeline, 'CLAIM_LEASE_SECONDS', 0), \
                 patch.object(pipeline, 'process_receipt', new=fake_process), \
                 patch.object(scraper, 'parse_jobs_batch', new=hang):
                start = asyncio.get_running_loop().time()
                result = await pipeline.drain_inbox(object(), db, 'native', owner='w')
                return result, asyncio.get_running_loop().time() - start

        result, elapsed = asyncio.run(go())
        self.assertLess(elapsed, 5)
        self.assertEqual(result['batch_error'], 'TimeoutError')
        self.assertEqual(len(failures), 3)


class ModelCandidateOrderTest(unittest.TestCase):
    def test_stable_codes_first_then_listed_without_duplicates(self):
        listed = ['models/gemini-2.5-flash', 'models/gemini-3.6-flash', 'models/gemini-flash-latest']
        with patch.dict(os.environ, {'TELEGRAM_GEMINI_MODEL': ''}), \
             patch.object(scraper, '_DEAD_MODELS', {'models/gemini-2.5-flash'}), \
             patch.object(scraper, '_WORKING_MODEL', None):
            names = scraper.model_candidates(listed)
        self.assertEqual(names[:3], list(scraper.FALLBACK_MODELS))
        self.assertNotIn('models/gemini-3.6-flash', names)   # same model as 'gemini-3.6-flash'
        self.assertNotIn('models/gemini-2.5-flash', names)   # known 404
        self.assertIn('models/gemini-flash-latest', names)
        self.assertNotIn('gemini-1.5-flash', names)
        self.assertNotIn('gemini-2.5-flash', scraper.FALLBACK_MODELS)

    def test_pinned_and_working_model_lead(self):
        with patch.dict(os.environ, {'TELEGRAM_GEMINI_MODEL': 'gemini-3.8-flash'}), \
             patch.object(scraper, '_DEAD_MODELS', set()), \
             patch.object(scraper, '_WORKING_MODEL', 'gemini-3.5-flash-lite'):
            names = scraper.model_candidates([])
        self.assertEqual(names[:2], ['gemini-3.8-flash', 'gemini-3.5-flash-lite'])
        self.assertEqual(len(names), len(set(names)))


if __name__ == '__main__':
    unittest.main()
