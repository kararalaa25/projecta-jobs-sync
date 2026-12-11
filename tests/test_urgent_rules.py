"""Auto-publish versus human review, on representative posts."""
import json
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace

import telegram_pipeline as pipeline
import telegram_scraper as scraper
from iraq_taxonomy import locations


def outcome(text, title='صيدلاني', role='Pharmacists', city=None, reasons=()):
    job = {'is_job_offer': True, 'disposition': 'job_offer', 'title': title, 'role_category': role,
           'city': city, 'source_text': text}
    parsed = scraper._validate_parsed_post(scraper.ParsedPost.model_validate({'jobs': [job]}), text)
    for reason in reasons:
        scraper.add_review_reason(parsed, reason)
    message = SimpleNamespace(id=1, raw_text=text, date=datetime.now(timezone.utc))
    records = pipeline.job_records(parsed, message, -100, 'chan', 'native_contacts')
    return [(pipeline.record_initial_status(r, parsed.review_reasons, parsed.classification, False), r)
            for r in records]


# Complete vacancies the worker must publish on its own.
COMPLETE = [
    ('مطلوب صيدلاني في بغداد للتواصل 07901234567', 'صيدلاني', 'Pharmacists'),
    ('مطلوب تواجد صيدلانية في زيونة 07711864239', 'صيدلانية', 'Pharmacists'),
    ('مطلوب صيدلانية في السيدية للتواصل @ibrahimm11111', 'صيدلانية', 'Pharmacists'),
    ('مطلوب تواجد صيدلاني للشفت المسائي 07801234567', 'صيدلاني', 'Pharmacists'),
    ('مطلوب طبيب اسنان في الاعظمية 07744342443', 'طبيب اسنان', 'Dentists'),
    ('عيادة اسنان في البصرة تحتاج طبيبة اسنان واتساب 07701234567', 'طبيبة اسنان', 'Dentists'),
    ('مطلوب مندوب علمي في كربلاء ارسال السيرة على hr@example.com', 'مندوب علمي', 'Medical Reps'),
    ('We are hiring a medical representative in Erbil https://forms.gle/abc123', 'Medical Representative', 'Medical Reps'),
    ('مطلوب سكرتيرة لعيادة في المنصور 07812345678', 'سكرتيرة', 'Receptionists / Admin'),
    ('مطلوب مساعد مختبر في النجف 07612345678', 'مساعد مختبر', 'Assistants & Techs'),
]


class AutoPublishTest(unittest.TestCase):
    def test_complete_vacancies_publish_without_review(self):
        statuses = [outcome(*case)[0][0] for case in COMPLETE]
        self.assertGreaterEqual(statuses.count('active') / len(statuses), 0.96, statuses)

    def test_districts_give_the_governorate(self):
        self.assertEqual(locations('صيدلية بالمنصور'), ['Baghdad'])
        self.assertEqual(locations('مجمع في جسر ديالى'), ['Baghdad'])
        self.assertEqual(locations('مطلوب صيدلاني في ديالى'), ['Diyala'])
        self.assertEqual(locations('صيدلية في البصرة قرب شارع المغرب'), ['Basra'])
        self.assertEqual(locations('يشترط شهادة الدورة'), [])

    def test_missing_contact_or_unclear_role_waits_for_review(self):
        self.assertEqual(outcome('مطلوب صيدلاني في بغداد')[0][0], 'pending')
        self.assertEqual(outcome('مطلوب موظف في بغداد 07901234567', 'موظف', None)[0][0], 'pending')

    def test_specialist_doctor_titles_get_a_category(self):
        status, record = outcome('Hiring an Ophthalmologist in Baghdad 07901234567', 'Ophthalmologist', None)[0]
        self.assertEqual((status, record['role_category']), ('active', 'General Physicians'))

    def test_conflicting_location_waits_for_review(self):
        status, _ = outcome('مطلوب صيدلاني في البصرة 07901234567', city='Erbil')[0]
        self.assertEqual(status, 'pending')

    def test_contact_outside_the_excerpt_is_recovered_for_a_single_offer(self):
        text = 'للتواصل 07901234567\nمطلوب صيدلاني في بغداد'
        job = {'is_job_offer': True, 'disposition': 'job_offer', 'title': 'صيدلاني',
               'role_category': 'Pharmacists', 'source_text': 'مطلوب صيدلاني في بغداد'}
        message = SimpleNamespace(id=1, raw_text=text, date=datetime.now(timezone.utc))
        [record] = pipeline.job_records(scraper.ParsedPost.model_validate({'jobs': [job]}), message,
                                        -100, 'chan', 'native_contacts')
        self.assertTrue(json.loads(record['contact_info'])['phone'])

    def records(self, text, *excerpts):
        jobs = [{'is_job_offer': True, 'disposition': 'job_offer', 'title': 'مندوب', 'role_category': role,
                 'source_text': excerpt} for excerpt, role in excerpts]
        message = SimpleNamespace(id=1, raw_text=text, date=datetime.now(timezone.utc))
        return [json.loads(r['contact_info']) for r in pipeline.job_records(
            scraper.ParsedPost.model_validate({'jobs': jobs}), message, -100, 'chan', 'native_contacts')]

    def test_shared_footer_contact_reaches_every_offer(self):
        offers = ('مندوب علمي في البصرة', 'Medical Reps'), ('صيدلاني في النجف', 'Pharmacists')
        text = '\n'.join(e for e, _ in offers) + '\nللتقديم hr@example.com أو 07901234567'
        metas = self.records(text, *offers)
        self.assertEqual([(m['email'], bool(m['phone'])) for m in metas], [('hr@example.com', True)] * 2)

    def test_one_offers_own_contact_is_not_copied_to_another(self):
        offers = ('مندوب علمي في البصرة 07901234567', 'Medical Reps'), ('صيدلاني في النجف', 'Pharmacists')
        metas = self.records('\n'.join(e for e, _ in offers), *offers)
        self.assertEqual([bool(m['phone']) for m in metas], [True, False])

    def test_unclear_shared_contact_only_holds_offers_without_their_own(self):
        statuses = [outcome(text, reasons=['ambiguous_shared_contact'])[0][0] for text in
                    ('مطلوب صيدلاني في بغداد 07901234567', 'مطلوب صيدلاني في بغداد')]
        self.assertEqual(statuses, ['active', 'pending'])

    def test_another_persons_contact_is_never_borrowed(self):
        offer = ('مطلوب صيدلاني في بغداد', 'Pharmacists')
        sale = self.records(offer[0] + '\nجهاز تعقيم للبيع 07901234567', offer)
        handle = self.records(offer[0] + '\nللتواصل 07901234567\nتابعونا @iraq_med_jobs', offer)
        self.assertFalse(sale[0]['phone'])
        self.assertEqual((bool(handle[0]['phone']), handle[0]['telegram']), (True, None))

    def test_non_physicians_are_not_filed_as_doctors(self):
        pipeline.ALIAS_RULES[:] = [{'kind': 'role', 'alias_pattern': 'ليزر', 'normalized_value': 'General Physicians'}]
        try:
            for title in ('طبيب بيطري', 'سائق لطبيب', 'Doctor assistant', 'عاملة تنظيف مركز ليزر'):
                self.assertIsNone(pipeline.role_fallback(title), title)
            self.assertEqual(pipeline.role_fallback('طبيبة ليزر'), 'General Physicians')
        finally:
            pipeline.ALIAS_RULES.clear()

    def test_saved_alias_rules_fill_a_missing_role(self):
        pipeline.ALIAS_RULES[:] = [{'kind': 'role', 'alias_pattern': 'مصور', 'normalized_value': 'Receptionists / Admin'}]
        try:
            status, record = outcome('مطلوب مصور في بغداد 07901234567', 'مصور', None)[0]
        finally:
            pipeline.ALIAS_RULES.clear()
        self.assertEqual((status, record['role_category']), ('active', 'Receptionists / Admin'))


if __name__ == '__main__':
    unittest.main()
