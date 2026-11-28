import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper


def queued_row(age_minutes, id):
    posted = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
    return {'message_key': f'key-{id}', 'observed_at': posted.isoformat()}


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

        async def run():
            with patch.object(scraper, 'parse_jobs_batch', new=AsyncMock()) as parse:
                result = await pipeline.drain_inbox(object(), DB([queued_row(5, 1)]), 'native')
            return parse, result

        parse, result = asyncio.run(run())
        self.assertEqual(parse.await_count, 0)
        self.assertEqual(result['status'], 'below_threshold')
        self.assertEqual(result['queued'], 1)


if __name__ == "__main__":
    unittest.main()
