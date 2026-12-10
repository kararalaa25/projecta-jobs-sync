"""Unit tests: Gemini -> Groq -> local fallback on the batch path, Groq circuit
breaker, and the shorter Gemini window after a whole-batch failure."""
import asyncio
import json
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper

TEXT = ('مطلوب صيدلي في بغداد للتقديم اتصل 07901234567\n'
        'مطلوب طبيب أسنان في البصرة للتقديم اتصل 07907654321')


def receipt(job_ids=None):
    stamp = datetime.now(timezone.utc) - timedelta(hours=3)
    return {'message_key': 'chan:9', 'channel': 'chan', 'chat_id': -100, 'message_id': 9,
            'raw_text': TEXT, 'posted_at': stamp.isoformat(), 'observed_at': stamp.isoformat(),
            'source_hash': scraper.text_hash(TEXT), 'state': 'pending', 'attempts': 0,
            'job_ids': job_ids or []}


def confident(text=TEXT):
    parsed = pipeline.fallback_post(text)
    parsed.needs_review, parsed.review_reasons, parsed.classification = False, [], None
    return parsed


class GroqBatchFallbackTest(unittest.TestCase):
    def run_receipt(self, groq_result, groq_api_key='gsk-test', failure='TimeoutError'):
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append({'records': records, 'retry': retry, 'error': error, **kwargs})
            return 'complete'

        groq = AsyncMock(return_value=groq_result)
        with patch.object(pipeline, 'commit_jobs', new=commit), \
             patch.object(scraper, 'parse_jobs_with_groq_guarded', new=groq):
            result = asyncio.run(pipeline.process_receipt(
                None, object(), receipt(), 'native', batch_failure=failure, claim_token='tok',
                groq_api_key=groq_api_key, groq_model='openai/gpt-oss-120b'))
        return result, commits, groq

    def test_groq_result_is_published_as_ai_output(self):
        result, commits, groq = self.run_receipt(confident())
        groq.assert_awaited_once()
        self.assertEqual(groq.await_args.args, (TEXT, 'gsk-test', 'openai/gpt-oss-120b'))
        self.assertTrue(result['groq'])
        self.assertFalse(result['retry'])
        self.assertIsNone(commits[0]['initial_status'])          # confident AI output -> active
        self.assertIsNone(commits[0]['error'])
        infos = [json.loads(r['contact_info']) for r in commits[0]['records']]
        self.assertTrue(infos and all(i['parsing_status'] == 'parsed' for i in infos))

    def test_groq_review_flag_still_routes_to_pending(self):
        parsed = confident()
        parsed.needs_review, parsed.review_reasons = True, ['missing_city']
        result, commits, groq = self.run_receipt(parsed)
        if commits[0]['records']:
            self.assertEqual(commits[0]['initial_status'], 'pending')
        self.assertFalse(commits[0]['retry'])                     # AI answered; a person decides

    def test_groq_failure_falls_back_to_local_parser(self):
        result, commits, groq = self.run_receipt(None)
        groq.assert_awaited_once()
        self.assertFalse(result['groq'])
        self.assertTrue(result['retry'])                          # local fallback
        self.assertEqual(commits[0]['initial_status'], 'pending')
        infos = [json.loads(r['contact_info']) for r in commits[0]['records']]
        self.assertTrue(all(i['parsing_status'] == 'retry' for i in infos))

    def test_no_groq_key_keeps_previous_behaviour(self):
        result, commits, groq = self.run_receipt(confident(), groq_api_key=None)
        groq.assert_not_awaited()
        self.assertEqual(commits[0]['initial_status'], 'pending')

    def test_groq_not_called_without_a_batch_failure(self):
        commits = []
        groq = AsyncMock(return_value=confident())
        with patch.object(pipeline, 'commit_jobs', new=lambda *a, **k: commits.append(k) or 'complete'), \
             patch.object(scraper, 'parse_jobs_with_groq_guarded', new=groq):
            asyncio.run(pipeline.process_receipt(None, object(), receipt(), 'native',
                                                 parsed=confident(), claim_token='tok',
                                                 groq_api_key='gsk-test'))
        groq.assert_not_awaited()


class GroqCircuitBreakerTest(unittest.TestCase):
    def setUp(self):
        self._saved = scraper._GROQ_PAUSED_UNTIL
        scraper._GROQ_PAUSED_UNTIL = 0.0

    def tearDown(self):
        scraper._GROQ_PAUSED_UNTIL = self._saved

    def call(self, side_effect):
        groq = AsyncMock(side_effect=side_effect)
        with patch.object(scraper, 'parse_jobs_with_groq', new=groq):
            first = asyncio.run(scraper.parse_jobs_with_groq_guarded(TEXT, 'k'))
            second = asyncio.run(scraper.parse_jobs_with_groq_guarded(TEXT, 'k'))
        return first, second, groq

    def test_rate_limit_pauses_groq(self):
        first, second, groq = self.call(scraper.GroqAPIError(429, 'Groq API error: 429'))
        self.assertIsNone(first)
        self.assertIsNone(second)
        self.assertEqual(groq.await_count, 1)                     # second call skipped

    def test_auth_error_disables_groq(self):
        first, second, groq = self.call(scraper.GroqAPIError(401, 'Groq API error: 401'))
        self.assertEqual(groq.await_count, 1)
        self.assertEqual(scraper._GROQ_PAUSED_UNTIL, float('inf'))

    def test_transient_error_does_not_pause(self):
        first, second, groq = self.call(TimeoutError())
        self.assertIsNone(first)
        self.assertEqual(groq.await_count, 2)

    def test_success_and_missing_key(self):
        ok = confident()
        first, second, groq = self.call([ok, ok])
        self.assertIs(first, ok)
        self.assertIsNone(asyncio.run(scraper.parse_jobs_with_groq_guarded(TEXT, None)))

    def test_groq_api_error_is_still_a_value_error(self):
        self.assertIsInstance(scraper.GroqAPIError(500, 'x'), ValueError)


class ShortGeminiWindowTest(unittest.TestCase):
    def test_later_passes_use_short_window_after_batch_failure(self):
        def result(batch_error, status=None):
            r = {'processed': 15, 'jobs': 5, 'failed': 0, 'batched': 15, 'batch_error': batch_error}
            if status:
                r = {'processed': 0, 'jobs': 0, 'failed': 0, 'batched': 0, 'batch_error': None,
                     'status': status}
            return r
        drain = AsyncMock(side_effect=[result('TimeoutError'), result('TimeoutError'), result(None),
                                       result(None), result(None, 'below_threshold')])

        async def go():
            with patch.object(pipeline, 'drain_inbox', new=drain):
                return await pipeline.drain_inbox_passes(
                    object(), object(), 'native',
                    deadline=asyncio.get_running_loop().time() + 3600)

        asyncio.run(go())
        windows = [c.kwargs['extraction_seconds'] for c in drain.await_args_list]
        self.assertEqual(windows, [None, pipeline.GEMINI_RETRY_BUDGET_SECONDS,
                                   pipeline.GEMINI_RETRY_BUDGET_SECONDS, None, None])


if __name__ == '__main__':
    unittest.main()
