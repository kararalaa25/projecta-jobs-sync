import json
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace

import telegram_pipeline as pipeline
import telegram_scraper as scraper
from iraq_taxonomy import employment_type, locations


class MetadataExtractionTest(unittest.TestCase):
    def test_arabic_shift_phrases_are_extracted_without_inventing_full_time(self):
        cases = [
            ('الشفت المسائي، كل يوم من ساعه ٨-١١ م، عدا الجمعه الدوام يكون من ٤-١١ م', 'Evening'),
            ('والشفت المسائي كل يوم', 'Evening'),
            ('كشفت الممرضة عن وظيفة', None),
            ('محتاجين تواجد صيدلانيه شفت صباحي بالدورة ابو دشير شارع الضغط', 'Day'),
            ('مطلوب ممرض للشفت الليلي', 'Night'),
            ('العمل بنظام مناوبة', 'Shift'),
            ('دوام كامل', 'Full-time'),
            ('دوام جزئي', 'Part-time'),
            ('دوام كامل أو دوام جزئي', None),
            ('مطلوب موظفة للعمل في عيادة', None),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(employment_type(text), expected)

    def test_pipeline_persists_shift_and_grounded_salary_for_parsed_offer(self):
        section = 'مطلوب صيدلانية للعمل في الشفت المسائي. الراتب ٦٠٠ الف. للتواصل 07901234567'
        job = scraper.ExtractedJob(
            is_job_offer=True, title='صيدلانية', company_name=None, city=None,
            role_category='Pharmacists', contact_phone=None, contact_telegram=None,
            salary_text=None, employment_type=None, contact_whatsapp=None,
            disposition='job_offer', source_text=section,
        )
        parsed = scraper.ParsedPost(jobs=[job], shared_context=[], classification='job_offer')
        message = SimpleNamespace(id=9, raw_text=section, date=datetime.now(timezone.utc))

        records = pipeline.job_records(parsed, message, -1001, 'chan-a', 'native')

        self.assertEqual(len(records), 1)
        meta = json.loads(records[0]['contact_info'])
        self.assertEqual(meta['employment_type'], 'Evening')
        # Shift detail stays in metadata; the live employment enum remains untouched.
        self.assertIsNone(records[0]['employment_type'])
        self.assertEqual(records[0]['salary_range'], '٦٠٠ الف')

    def test_unlabelled_pay_and_shift_are_not_invented(self):
        self.assertIsNone(scraper.salary_text('مطلوب موظفة أجهزة طبية للعمل ضمن فريقنا'))
        self.assertIsNone(employment_type('مطلوب موظفة أجهزة طبية للعمل ضمن فريقنا'))

    def test_salary_labels_are_grounded_and_stop_before_contacts(self):
        self.assertEqual(scraper.salary_text('الراتب: ٧٠٠ الف'), '٧٠٠ الف')
        self.assertEqual(scraper.salary_text('راتب مجزي. للتواصل 07701234567'), 'مجزي')
        self.assertEqual(scraper.salary_text('براتب مجزي'), 'مجزي')

    def test_locations_use_only_explicit_governorate_aliases(self):
        self.assertEqual(locations('مطلوب تواجد صيدلانيه في منطقه القادسية'), ['Al-Qadisiyyah'])
        self.assertEqual(locations('الصيدلية في حي الجامعة'), [])


if __name__ == '__main__':
    unittest.main()
