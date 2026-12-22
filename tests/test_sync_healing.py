import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import telegram_pipeline as pipeline
import telegram_scraper as scraper

TEXT = 'مطلوب صيدلي في بغداد للتقديم اتصل 07901234567'


def now_iso():
    return datetime.now(timezone.utc).isoformat()


class HealingQuery:
    """Minimal query stub supporting select filters and update, tracking calls."""

    def __init__(self, rows):
        # Share row dict references so update() persists back to db.rows.
        self.rows = list(rows)
        self.pending_update = None

    def select(self, *args):
        return self

    def in_(self, column, values):
        self.rows = [r for r in self.rows if r.get(column) in values]
        return self

    def eq(self, column, value):
        self.rows = [r for r in self.rows if r.get(column) == value]
        return self

    def lte(self, column, value):
        return self

    def lt(self, column, value):
        if column == 'lease_until':
            limit = datetime.fromisoformat(value.replace('Z', '+00:00'))
            self.rows = [r for r in self.rows if r.get('lease_until')
                         and datetime.fromisoformat(r['lease_until']) < limit]
        return self

    def neq(self, *args):
        return self

    def is_(self, column, value):
        if value is None:
            self.rows = [r for r in self.rows if r.get(column) is None]
        return self

    def or_(self, expression):
        # Supabase or_ syntax: "col1.op.val,col2.op.val" -> OR (union) of terms.
        terms = [t.strip() for t in expression.split(',') if t.strip()]
        matched = []
        for row in self.rows:
            keep = False
            for term in terms:
                for op in ('.gte.', '.lt.', '.like.', '.eq.', '.neq.'):
                    if op in term:
                        column, _, value = term.partition(op)
                        op = op.strip('.')
                        cell = row.get(column)
                        match = False
                        if op == 'gte':
                            match = isinstance(cell, (int, float)) and cell >= float(value)
                        elif op == 'lt':
                            match = isinstance(cell, (int, float)) and cell < float(value)
                        elif op == 'like':
                            match = isinstance(cell, str) and cell.startswith(value.rstrip('%'))
                        elif op == 'eq':
                            match = cell == value
                        elif op == 'neq':
                            match = cell != value
                        if match:
                            keep = True
                        break
                if keep:
                    break
            if keep:
                matched.append(row)
        self.rows = matched
        return self

    def order(self, *args, **kwargs):
        return self

    def limit(self, *args):
        return self

    def update(self, values):
        self.pending_update = values
        return self

    def execute(self):
        if self.pending_update is not None:
            for row in self.rows:
                row.update(self.pending_update)
            self.pending_update = None
        return SimpleNamespace(data=self.rows)


class HealingDB:
    def __init__(self, rows):
        self.rows = rows

    def table(self, name):
        return HealingQuery(list(self.rows))


class DigestIsolationTest(unittest.TestCase):
    def test_split_digest_items_splits_on_dnairaq(self):
        text = '1) مطلوب صيدلي في بغداد ❍✦ —— DNAIRAQ™ 2) مطلوب طبيب في البصرة ❍✦ —— DNAIRAQ™ 3) مطلوب ممرض في الموصل'
        items = scraper.split_digest_items(text)
        self.assertEqual(len(items), 3)
        self.assertIn('مطلوب صيدلي في بغداد', items[0])
        self.assertIn('مطلوب طبيب في البصرة', items[1])
        self.assertIn('مطلوب ممرض في الموصل', items[2])

    def test_split_digest_items_whole_post_when_no_separator(self):
        text = 'مطلوب صيدلي في بغداد للتقديم اتصل 07901234567'
        self.assertEqual(scraper.split_digest_items(text), [text])

    def test_fallback_post_skips_malformed_item_keeps_siblings(self):
        # First and third items are real offers; middle item is garbage with no
        # hiring signal and must be skipped without failing the whole message.
        bundle = (
            '1) مطلوب صيدلي في بغداد للتقديم اتصل 07901234567\n'
            '❍✦ —— DNAIRAQ™\n'
            'garbage with no hiring or contact at all\n'
            '❍✦ —— DNAIRAQ™\n'
            '2) مطلوب طبيب أسنان في البصرة للتقديم اتصل 07907654321'
        )
        parsed = pipeline.fallback_post(bundle)
        titles = [j.title for j in parsed.jobs if j.is_job_offer]
        self.assertGreaterEqual(len(titles), 2, titles)


class TerminalRetryTest(unittest.TestCase):
    def test_cleanup_promotes_attempts_ge_8_to_dead_letter(self):
        rows = [
            {'message_key': 'a:1', 'state': 'retry', 'attempts': 8, 'error_type': None},
            {'message_key': 'a:2', 'state': 'retry', 'attempts': 85, 'error_type': None},
            {'message_key': 'a:3', 'state': 'retry', 'attempts': 1, 'error_type': None},
            {'message_key': 'a:4', 'state': 'retry', 'attempts': 0, 'error_type': 'exhausted:ValueError'},
            {'message_key': 'a:5', 'state': 'complete', 'attempts': 9, 'error_type': None},
        ]
        db = HealingDB(rows)
        pipeline.cleanup_stuck_retries(db)
        states = {r['message_key']: r for r in db.rows}
        self.assertEqual(states['a:1']['state'], 'dead_letter')
        self.assertEqual(states['a:1']['error_type'], 'exhausted:max_attempts')
        self.assertEqual(states['a:2']['state'], 'dead_letter')  # legacy attempts up to 85
        self.assertEqual(states['a:3']['state'], 'retry')  # below cap untouched
        self.assertEqual(states['a:4']['state'], 'dead_letter')  # error_type like exhausted:%
        self.assertEqual(states['a:5']['state'], 'complete')  # complete rows untouched

    def test_cleanup_skips_live_lease_and_reclaims_expired_lease(self):
        now = datetime.now(timezone.utc)
        rows = [
            {'message_key': 'b:1', 'state': 'retry', 'attempts': 8, 'error_type': None,
             'claim_token': 'live', 'lease_owner': 'w1',
             'lease_until': (now + timedelta(minutes=4)).isoformat()},
            {'message_key': 'b:2', 'state': 'pending', 'attempts': 8, 'error_type': None,
             'claim_token': 'stale', 'lease_owner': 'w0',
             'lease_until': (now - timedelta(minutes=1)).isoformat()},
            {'message_key': 'b:3', 'state': 'retry', 'attempts': 9, 'error_type': None,
             'claim_token': None, 'lease_owner': None, 'lease_until': None},
        ]
        db = HealingDB(rows)
        pipeline.cleanup_stuck_retries(db)
        states = {r['message_key']: r for r in db.rows}
        self.assertEqual(states['b:1']['state'], 'retry')         # live lease untouched
        self.assertEqual(states['b:1']['claim_token'], 'live')
        self.assertEqual(states['b:2']['state'], 'dead_letter')   # abandoned claim reclaimed
        self.assertIsNone(states['b:2']['claim_token'])
        self.assertIsNone(states['b:2']['lease_until'])
        self.assertEqual(states['b:3']['state'], 'dead_letter')   # released row


class NonJobFilteringTest(unittest.TestCase):
    def test_non_job_ad_is_not_ingested(self):
        self.assertFalse(scraper.ingestion_allowed('للبيع شقة في البصرة بمبلغ 50000 دولار'))
        self.assertFalse(scraper.ingestion_allowed('دورة تدريبية مجانية في تطوير الويب'))
        self.assertFalse(scraper.ingestion_allowed('مرحبا بكل المتابعين كيف حالكم'))

    def test_job_ad_is_ingested(self):
        self.assertTrue(scraper.ingestion_allowed(TEXT))


class ReconciliationTest(unittest.TestCase):
    def test_reconcile_requeues_receipt_with_missing_job(self):
        rows = [
            {'message_key': 'a:1', 'state': 'complete', 'job_ids': ['job-missing'], 'attempts': 3},
            {'message_key': 'a:2', 'state': 'complete', 'job_ids': ['job-present'], 'attempts': 1},
            {'message_key': 'a:3', 'state': 'retry', 'job_ids': ['job-missing'], 'attempts': 1},
        ]
        db = HealingDB(rows)

        def select_stub(*args, **kwargs):
            q = HealingQuery([])
            if args and args[0] == 'job_offers':
                q.rows = [{'id': 'job-present'}]
            return q

        job_offer_queries = 0
        original_table = db.table
        def table_stub(name):
            nonlocal job_offer_queries
            if name == 'job_offers':
                job_offer_queries += 1
                return HealingQuery([{'id': 'job-present'}])
            return original_table(name)
        db.table = table_stub

        requeued = asyncio.run(pipeline.reconcile_missing_jobs(db))
        self.assertEqual(job_offer_queries, 1)
        self.assertIn('a:1', requeued)
        self.assertNotIn('a:2', requeued)
        self.assertNotIn('a:3', requeued)  # not complete, not reconciled
        a1 = [r for r in db.rows if r['message_key'] == 'a:1'][0]
        self.assertEqual(a1['state'], 'pending')
        self.assertEqual(a1['attempts'], 0)

    def test_reconcile_skips_live_lease_and_requeues_expired_lease(self):
        now = datetime.now(timezone.utc)
        rows = [
            {'message_key': 'c:1', 'state': 'complete', 'job_ids': ['job-missing'], 'attempts': 1,
             'claim_token': 'live', 'lease_until': (now + timedelta(minutes=4)).isoformat()},
            {'message_key': 'c:2', 'state': 'complete', 'job_ids': ['job-missing'], 'attempts': 1,
             'claim_token': 'stale', 'lease_until': (now - timedelta(minutes=1)).isoformat()},
        ]
        db = HealingDB(rows)
        original_table = db.table
        db.table = lambda name: (HealingQuery([]) if name == 'job_offers' else original_table(name))
        requeued = asyncio.run(pipeline.reconcile_missing_jobs(db))
        self.assertEqual(requeued, ['c:2'])
        states = {r['message_key']: r for r in db.rows}
        self.assertEqual(states['c:1']['state'], 'complete')
        self.assertEqual(states['c:1']['claim_token'], 'live')
        self.assertEqual(states['c:2']['state'], 'pending')
        self.assertIsNone(states['c:2']['claim_token'])
        self.assertIsNone(states['c:2']['lease_until'])


class AgencyDistributorFilterTest(unittest.TestCase):
    def test_agency_distributor_post_is_not_ingested(self):
        # Commercial channel-partner recruitment is not employment.
        self.assertFalse(scraper.is_agency_or_distributor(TEXT))
        self.assertTrue(scraper.ingestion_allowed(TEXT))
        for agency in (
            'مطلوب وكلاء في بغداد وجميع المحافظات العراقية',
            'وكالات تجارية للتوزيع في العراق',
            'موزع مستحضرات تجميل للتواصل',
            'فرنشايز مطاعم للبيع',
        ):
            self.assertTrue(scraper.is_agency_or_distributor(agency), agency)
            self.assertFalse(scraper.ingestion_allowed(agency), agency)

    def test_agency_distributor_post_is_filtered_not_retried(self):
        agency = {'message_key': 'a:4', 'channel': 'chan', 'chat_id': -100, 'message_id': 4,
                  'raw_text': 'مطلوب وكلاء في بغداد وجميع المحافظات العراقية للتواصل 07901234567',
                  'posted_at': now_iso(), 'source_hash': scraper.text_hash('س'),
                  'attempts': 0, 'state': 'pending'}
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error))
            return 'complete'

        with patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(
                None, HealingDB([agency]), agency, 'native'))
        self.assertTrue(result['filtered'])
        self.assertFalse(result['retry'])
        self.assertFalse(result['needs_review'])
        self.assertEqual(commits[0][2], 'filtered:non_job')


class OfferDedupTest(unittest.TestCase):
    def _job(self, role, city, salary=None, source_text='مطلوب صيدلي في بغداد'):
        return scraper.ExtractedJob(
            is_job_offer=True, title='صيدلي', role_category=role, city=city,
            salary_text=salary, employment_type=None, contact_phone=None,
            contact_telegram=None, contact_whatsapp=None, disposition='job_offer',
            source_text=source_text)

    def test_duplicate_role_city_salary_offers_deduped(self):
        # Two pharmacist jobs in Baghdad with the same salary must collapse to
        # a single offer card, not two side-by-side duplicates.
        parsed = scraper.ParsedPost(jobs=[self._job('Pharmacists', 'Baghdad', '500 دينار'),
                                          self._job('Pharmacists', 'Baghdad', '500 دينار',
                                                    source_text='مطلوب صيدلي في فرع آخر')],
                                    classification='job_offer')
        message = SimpleNamespace(id=1, raw_text='مطلوب صيدلي في بغداد',
                                  date=datetime.now(timezone.utc))
        records = pipeline.job_records(parsed, message, -100, 'chan-a', 'native')
        self.assertEqual(len(records), 1, records)

    def test_distinct_city_offers_preserved(self):
        # Same role but different cities are genuinely distinct offers.
        parsed = scraper.ParsedPost(jobs=[self._job('Pharmacists', 'Baghdad', source_text='مطلوب صيدلي في بغداد'),
                                          self._job('Pharmacists', 'Basra', source_text='مطلوب صيدلي في البصرة')],
                                    classification='job_offer')
        message = SimpleNamespace(id=1, raw_text='مطلوب صيدلي في بغداد والبصرة',
                                  date=datetime.now(timezone.utc))
        records = pipeline.job_records(parsed, message, -100, 'chan-a', 'native')
        self.assertEqual(len(records), 2, records)
        self.assertEqual({r['location_city'] for r in records}, {'Baghdad', 'Basra'})


class GeminiFallbackTest(unittest.TestCase):
    def test_process_receipt_falls_back_without_typeerror(self):
        receipt = {'message_key': 'a:1', 'channel': 'chan', 'chat_id': -100, 'message_id': 1,
                   'raw_text': TEXT, 'posted_at': now_iso(), 'source_hash': scraper.text_hash(TEXT),
                   'attempts': 0, 'state': 'pending'}
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error))
            return 'complete'

        # Simulate Gemini ClientError 404 / 504; Groq fallback must run cleanly
        # with no TypeError and keep the receipt queued for AI.
        with patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(
                None, HealingDB([receipt]), receipt, 'native',
                batch_failure='ClientError[404]', groq_api_key='k', groq_model='openai/gpt-oss-120b'))
        self.assertTrue(result['retry'])
        self.assertGreater(len(commits[0][0]), 0)
        self.assertTrue(commits[0][1])  # retried by a later AI pass


class NonJobFilteredTest(unittest.TestCase):
    def test_non_job_post_is_filtered_not_retried(self):
        # No hiring/intake keywords: ingestion_allowed is False.
        non_job = {'message_key': 'a:2', 'channel': 'chan', 'chat_id': -100, 'message_id': 2,
                   'raw_text': 'مرحبا بكل المتابعين كيف حالكم عندكم عروض؟',
                   'posted_at': now_iso(), 'source_hash': scraper.text_hash('س'),
                   'attempts': 0, 'state': 'pending'}
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error))
            return 'complete'

        with patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(
                None, HealingDB([non_job]), non_job, 'native'))
        self.assertTrue(result['filtered'])
        self.assertFalse(result['retry'])
        self.assertFalse(result['needs_review'])
        self.assertEqual(commits[0][2], 'filtered:non_job')


class ReviewNonRetryingTest(unittest.TestCase):
    def test_review_held_item_does_not_retry(self):
        # LLM returns no jobs but flags needs_review; text is ingestion-allowed.
        receipt = {'message_key': 'a:3', 'channel': 'chan', 'chat_id': -100, 'message_id': 3,
                   'raw_text': TEXT, 'posted_at': now_iso(), 'source_hash': scraper.text_hash(TEXT),
                   'attempts': 0, 'state': 'pending'}
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error))
            return 'complete'

        parsed = scraper.ParsedPost(jobs=[], needs_review=True,
                                    review_reasons=['ungrounded_excerpt'])
        with patch.object(scraper, 'parse_jobs', AsyncMock(return_value=parsed)), \
             patch.object(pipeline, 'commit_jobs', new=commit):
            result = asyncio.run(pipeline.process_receipt(
                None, HealingDB([receipt]), receipt, 'native'))
        self.assertFalse(result['retry'])
        self.assertFalse(result['filtered'])
        # It reads as a vacancy, so a person gets a row to decide on.
        [record] = commits[0][0]
        self.assertEqual(record['initial_status'], 'pending')

    def test_review_held_non_vacancy_stays_out_of_the_queue(self):
        text = 'نصيحة طبيب: راجع الصيدلاني قبل تناول أي دواء جديد'
        receipt = {'message_key': 'a:5', 'channel': 'chan', 'chat_id': -100, 'message_id': 5,
                   'raw_text': text, 'posted_at': now_iso(), 'source_hash': scraper.text_hash(text),
                   'attempts': 0, 'state': 'pending'}
        commits = []

        def commit(db, rec, records, retry=False, error=None, **kwargs):
            commits.append((records, retry, error))
            return 'complete'

        parsed = scraper.ParsedPost(jobs=[], needs_review=True)
        with patch.object(scraper, 'parse_jobs', AsyncMock(return_value=parsed)), \
             patch.object(pipeline, 'commit_jobs', new=commit):
            asyncio.run(pipeline.process_receipt(None, HealingDB([receipt]), receipt, 'native'))
        self.assertEqual(commits[0][0], [])
        self.assertTrue(str(commits[0][2]).startswith('review:'))


class WaitingJobsSurviveRereadTest(unittest.TestCase):
    def reread(self, jobs):
        receipt = {'message_key': 'a:6', 'channel': 'chan', 'chat_id': -100, 'message_id': 6,
                   'raw_text': TEXT, 'posted_at': now_iso(), 'source_hash': scraper.text_hash(TEXT),
                   'attempts': 0, 'state': 'retry', 'job_ids': ['1', '2']}
        commit, hold = MagicMock(return_value='complete'), MagicMock()
        with patch.object(scraper, 'parse_jobs', AsyncMock(return_value=scraper.ParsedPost(jobs=jobs))), \
             patch.object(pipeline, 'commit_jobs', new=commit), \
             patch.object(pipeline, 'hold_receipt', new=hold), \
             patch.object(pipeline, 'job_records', return_value=list(jobs)), \
             patch.object(pipeline, 'prior_jobs_public', return_value=False):
            result = asyncio.run(pipeline.process_receipt(
                None, HealingDB([receipt]), receipt, 'native'))
        return result, commit

    def test_empty_reread_holds_instead_of_archiving(self):
        result, commit = self.reread([])
        self.assertTrue(result['held'])
        commit.assert_not_called()

    def test_shorter_reread_holds_instead_of_archiving(self):
        result, commit = self.reread([SimpleNamespace(is_job_offer=True)])
        self.assertEqual(result['reason'], 'partial_group_change')
        commit.assert_not_called()

if __name__ == '__main__':
    unittest.main()
