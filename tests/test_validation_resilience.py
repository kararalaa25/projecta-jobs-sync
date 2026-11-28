import asyncio
import json
import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper


TEXT = 'مطلوب تدريسيين في كلية الصيدلة بالنجف للتقديم اتصل 07901234567'


def item(index=0, source_text=TEXT, **overrides):
    payload = {'index': index,
               'jobs': [{'is_job_offer': True, 'title': 'Faculty member',
                         'company_name': 'College of Pharmacy', 'city': 'Najaf',
                         'role_category': 'Academic / Faculty', 'contact_phone': '07901234567',
                         'contact_telegram': None, 'salary_text': None,
                         'employment_type': 'Full time', 'source_text': source_text,
                         'disposition': 'job_offer'}],
               'shared_context': [], 'classification': 'job_offer',
               'needs_review': False, 'review_reasons': []}
    payload.update(overrides)
    return payload


class SchemaValidationTest(unittest.TestCase):
    def test_extra_fields_and_non_enum_values_normalize(self):
        noisy = item(jobs=[{**item()['jobs'][0], 'confidence': 0.9, 'gender': 'female',
                            'is_job_offer': 'true', 'employment_type': 'Full time',
                            'review_reasons': [f'reason-{i}' for i in range(10)]}],
                     classification='Job Offer', needs_review='false')
        parsed, errors = scraper.map_batch_items([noisy], [TEXT])
        self.assertEqual(errors, {})
        self.assertIn(0, parsed)
        job = parsed[0].jobs[0]
        self.assertIsNone(job.role_category)
        self.assertEqual(job.employment_type, 'Full-time')
        self.assertEqual(job.is_job_offer, True)

    def test_role_alias_and_long_text_normalize(self):
        noisy = item(jobs=[{**item()['jobs'][0], 'role_category': 'Receptionist',
                            'title': 'R' * 300, 'salary_text': 'S' * 500,
                            'source_text': TEXT}])
        parsed, errors = scraper.map_batch_items([noisy], [TEXT])
        self.assertEqual(errors, {})
        self.assertEqual(parsed[0].jobs[0].role_category, 'Receptionists / Admin')
        self.assertEqual(len(parsed[0].jobs[0].title), 200)
        self.assertEqual(len(parsed[0].jobs[0].salary_text), 300)

    def test_missing_source_is_a_review_flag_not_a_batch_error(self):
        missing = item(jobs=[{key: value for key, value in item()['jobs'][0].items()
                              if key != 'source_text'}])
        parsed, errors = scraper.map_batch_items([missing], [TEXT])
        self.assertEqual(errors, {})
        self.assertEqual(parsed[0].jobs, [])
        self.assertIn('ungrounded_excerpt', parsed[0].review_reasons)

    def test_validation_detail_is_actionable_and_sanitized(self):
        try:
            scraper.ParsedJob.model_validate({'is_job_offer': True, 'title': 123,
                'contact_phone': 'SECRET_PHONE', 'role_category': 'Unknown Role'})
        except Exception as exc:
            detail = scraper.validation_detail(exc)
        else:
            self.fail('Expected a ValidationError')
        self.assertIn('title', detail)
        self.assertIn('ValidationError', detail)
        self.assertNotIn('SECRET_PHONE', detail)


class ModelCandidateTest(unittest.TestCase):
    def test_discovery_pins_working_model_and_drops_known_404(self):
        class Pager:
            def __aiter__(self):
                async def rows():
                    for name in ('models/gemini-2.5-flash', 'models/gemini-1.5-flash'):
                        yield SimpleNamespace(name=name, supported_actions=None)
                return rows()

        class Client:
            def __init__(self):
                self.aio = SimpleNamespace(models=SimpleNamespace(list=AsyncMock(return_value=Pager())))

        with patch.dict(os.environ, {'TELEGRAM_GEMINI_MODEL': 'models/pinned'}), \
             patch.object(scraper, '_DEAD_MODELS', {'models/gemini-1.5-flash'}), \
             patch.object(scraper, '_WORKING_MODEL', None):
            names = asyncio.run(scraper.discover_models(Client()))
        self.assertEqual(names[0], 'models/pinned')
        self.assertIn('models/gemini-2.5-flash', names)
        self.assertNotIn('models/gemini-1.5-flash', names)

    def test_404_model_is_not_retried_on_next_call(self):
        class NotFound(RuntimeError):
            code = 404

        class Client:
            def __init__(self):
                self.calls = []
                self.aio = SimpleNamespace(models=SimpleNamespace(
                    generate_content=AsyncMock(side_effect=self.generate)))

            async def generate(self, model, contents, config):
                self.calls.append(model)
                if model == 'models/deprecated':
                    raise NotFound('not found')
                return SimpleNamespace(text=json.dumps({'jobs': []}))

        client = Client()
        with patch.object(scraper, '_MODEL_CACHE', {}), \
             patch.object(scraper, '_DEAD_MODELS', set()), \
             patch.object(scraper, '_WORKING_MODEL', None), \
             patch.object(scraper, 'discover_models', new=AsyncMock(
                 return_value=['models/deprecated', 'models/good'])):
            asyncio.run(scraper._parse_schema(client, 'text', scraper.ParsedPost, 'prompt'))
            scraper._MODEL_CACHE.clear()  # Simulate a fresh client on the next scheduled run.
            asyncio.run(scraper._parse_schema(client, 'text', scraper.ParsedPost, 'prompt'))
        self.assertNotIn('models/deprecated', client.calls[2:])
        self.assertEqual(client.calls[-1], 'models/good')


class RetryTransitionTest(unittest.TestCase):
    def test_validation_detail_reaches_retry_error_type(self):
        receipt = {'message_key': 'chan:1', 'channel': 'chan', 'chat_id': -1, 'message_id': 1,
                   'raw_text': 'مطلوب صيدلي في بغداد راتب مجزي للتقديم اتصل 07901234567',
                   'posted_at': datetime.now(timezone.utc).isoformat(),
                   'source_hash': 'hash', 'attempts': 0, 'state': 'pending'}
        captured = {}

        def commit(db, rec, records, retry, error, **kwargs):
            captured.update(retry=retry, error=error, records=len(records))
            return 'retry'

        with patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(None, object(), receipt, 'native',
                                 batch_failure='ValidationError[jobs.0.role_category:literal_error]'))
        self.assertTrue(result['retry'])
        self.assertEqual(captured['error'], 'ValidationError[jobs.0.role_category:literal_error]')
        self.assertGreater(captured['records'], 0)


if __name__ == '__main__':
    unittest.main()
