import unittest

from prefilter import is_job_candidate


class PrefilterTest(unittest.TestCase):
    def test_accepts_arabic_hiring_post_with_phone(self):
        text = "مطلوب صيدلي للعمل في صيدلية النور ببغداد، راتب مجزي. للتقديم اتصل 07901234567"
        self.assertTrue(is_job_candidate(text))

    def test_accepts_english_vacancy_with_link(self):
        text = "We are hiring a dentist in Erbil. Salary negotiable. Apply at t.me/hiringdesk"
        self.assertTrue(is_job_candidate(text))

    def test_accepts_role_plus_email_and_compensation(self):
        text = "Dental assistant needed, full time, salary 800k. Send CV to jobs@example.com"
        self.assertTrue(is_job_candidate(text))

    def test_rejects_short_chatter(self):
        self.assertFalse(is_job_candidate("hello everyone"))
        self.assertFalse(is_job_candidate("سلام عليكم"))

    def test_rejects_reaction_or_forward_without_hiring_context(self):
        self.assertFalse(is_job_candidate(" forwarded message 🔥🔥🔥"))
        self.assertFalse(is_job_candidate("❤️ ❤️ 😀"))
        self.assertFalse(is_job_candidate("من عنده فكرة؟ الجو حار اليوم"))

    def test_rejects_role_word_in_casual_commentary(self):
        self.assertFalse(is_job_candidate("شفت صيدلي بشارع الرشيد اليوم، بيعمل قهوة؟"))


if __name__ == "__main__":
    unittest.main()
