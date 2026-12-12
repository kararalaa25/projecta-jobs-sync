import asyncio
import json
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper
from iraq_taxonomy import locations

SEP = '\n\n❍✦ —— DNAIRAQ™ ••••••\n\n'
SECTIONS = [
    'بابل /\nمطلوب صيدلاني\nالمحاويل\n07827016283',
    'النجف /\nمطلوب فني مختبر في حي ميسان\n07810768454',
    'مطلوب تواجد في منطقة الدوانم\n07902716692',
]
TEXT = '#الصيدلة \n\n' + SEP.join(SECTIONS)


async def one_job_per_section(client, texts, sections=False):
    roles = {'بابل': 'Pharmacists', 'النجف': 'Assistants & Techs'}
    return {i: scraper._validate_parsed_post(scraper.ParsedPost(jobs=[{
        'is_job_offer': True, 'disposition': 'job_offer', 'title': 'تواجد',
        'role_category': next((r for k, r in roles.items() if k in text), None),
        'source_text': text.splitlines()[-2]}]), text) for i, text in enumerate(texts)}, {}


class DigestSectionsTest(unittest.TestCase):
    def test_every_section_becomes_its_own_complete_job(self):
        sections = scraper.split_digest_items(TEXT)
        with patch.object(scraper, '_parse_batch_call', one_job_per_section):
            parsed, errors = asyncio.run(scraper.parse_jobs_batch(None, [TEXT]))
        self.assertEqual(errors, {})
        self.assertEqual([j.source_text for j in parsed[0].jobs], sections)
        message = SimpleNamespace(raw_text=TEXT, id=1, date=datetime(2026, 12, 1, tzinfo=timezone.utc))
        records = pipeline.job_records(parsed[0], message, -100, 'dnairaq', 'native')
        self.assertEqual([(r['location_city'], json.loads(r['contact_info'])['phone'], r['role_category']) for r in records],
                         [('Babylon', '07827016283', 'Pharmacists'),
                          ('Najaf', '07810768454', 'Assistants & Techs'),
                          ('Baghdad', '07902716692', 'Pharmacists')])

    def test_missing_section_is_an_error_not_a_silent_loss(self):
        async def drops_one(client, texts, sections=False):
            parsed, _ = await one_job_per_section(client, texts)
            parsed.pop(1)
            return parsed, {}
        with patch.object(scraper, '_parse_batch_call', drops_one):
            parsed, errors = asyncio.run(scraper.parse_jobs_batch(None, [TEXT]))
        self.assertEqual((parsed, list(errors)), ({}, [0]))

    def test_same_role_and_city_with_different_phones_are_both_kept(self):
        jobs = [{'is_job_offer': True, 'title': 'صيدلاني', 'role_category': 'Pharmacists', 'source_text': text}
                for text in ('بغداد مطلوب صيدلاني 07827016283', 'بغداد مطلوب صيدلاني 07902716692')]
        raw = SEP.join(job['source_text'] for job in jobs)
        message = SimpleNamespace(raw_text=raw, id=1, date=datetime(2026, 12, 1, tzinfo=timezone.utc))
        records = pipeline.job_records(scraper.ParsedPost(jobs=jobs), message, -100, 'dnairaq', 'native')
        self.assertEqual(len(records), 2)

    def test_loosely_quoted_single_offer_keeps_its_section(self):
        item = {'index': 0, 'jobs': [{'is_job_offer': True, 'title': 'صيدلاني', 'source_text': 'not in the post'}]}
        parsed, _ = scraper.map_batch_items([item], [SECTIONS[0]], sections=True)
        self.assertEqual([j.source_text for j in parsed[0].jobs], [SECTIONS[0]])

    def test_offers_quoted_from_one_section_keep_its_only_number(self):
        ad = 'مندوب مبيعات\nالبصرة 5\nواسط 3\nإرسال واتساب 07748399058'
        raw = SEP.join([ad, SECTIONS[2]])
        jobs = [{'is_job_offer': True, 'title': 'مندوب', 'role_category': 'Medical Reps', 'source_text': line}
                for line in ('البصرة 5', 'واسط 3')]
        message = SimpleNamespace(raw_text=raw, id=1, date=datetime(2026, 12, 1, tzinfo=timezone.utc))
        records = pipeline.job_records(scraper.ParsedPost(jobs=jobs), message, -100, 'dnairaq', 'native')
        self.assertEqual([r['contact_phone'] if 'contact_phone' in r else json.loads(r['contact_info'])['phone'] for r in records],
                         ['07748399058', '07748399058'])

    def test_digest_never_goes_to_groq_as_one_post(self):
        with self.assertRaises(ValueError):
            asyncio.run(scraper.parse_jobs_with_groq(TEXT, 'key'))

    def test_neighbourhood_named_like_a_governorate(self):
        self.assertEqual(locations('شارع النجف قرب المستشفى\nالموقع: النجف'), ['Najaf'])
        self.assertEqual(locations(SECTIONS[1]), ['Najaf'])
        self.assertEqual(locations('مطلوب في ميسان'), ['Maysan'])


if __name__ == '__main__':
    unittest.main()
