"""Real vacancies that were silently held with no job."""
import unittest

import telegram_scraper as scraper


class GroundingTest(unittest.TestCase):
    TEXT = 'مطلوب  صيدلاني‏ في بغداد \n\nللتواصل\xa007901234567'

    def parse(self, excerpt):
        job = {'is_job_offer': True, 'title': 'صيدلاني', 'role_category': 'pharmacist', 'source_text': excerpt}
        parsed = scraper.ParsedPost.model_validate({'jobs': [job]})
        return scraper._validate_parsed_post(parsed, self.TEXT)

    def test_spacing_differences_keep_the_offer_with_original_text(self):
        result = self.parse('مطلوب صيدلاني في بغداد\nللتواصل 07901234567')
        self.assertEqual([job.source_text for job in result.jobs], [self.TEXT])
        self.assertNotIn('ungrounded_excerpt', result.review_reasons)

    def test_invented_text_is_still_rejected(self):
        result = self.parse('مطلوب طبيب في البصرة')
        self.assertEqual(result.jobs, [])
        self.assertIn('ungrounded_excerpt', result.review_reasons)


class IntakeTest(unittest.TestCase):
    def test_hiring_posts_reach_the_ai(self):
        for text in (
            'مكتب علمي رصين وكيل لعدة شركات يعلن عن حاجته الى مندوب علمي في كربلاء',
            'مجمع طبي مميز ومؤثث بحاجة الى اطباء 1.نسائية 2.اطفال 07702322048',
            'محتاج مساعدة اسنان عندها خبرة من سكنة الاعظمية حصرا',
        ):
            self.assertTrue(scraper.ingestion_allowed(text), text)

    def test_reseller_solicitations_with_job_wording_stay_out(self):
        for text in (
            'مطلوب وكلاء في بغداد وجميع المحافظات لمنتجات العناية براتب وعمولة',
            'فرصة عمل ذهبية مطلوب وكلاء في جميع المحافظات لمنتجات العناية بالبشرة',
            'مطلوب موزعين و مندوبين لمنتجاتنا، كن وكيل معنا',
        ):
            self.assertFalse(scraper.ingestion_allowed(text), text)


if __name__ == '__main__':
    unittest.main()
