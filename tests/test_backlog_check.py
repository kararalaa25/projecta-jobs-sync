import unittest
from unittest.mock import MagicMock

import backlog_check


class BacklogCheckTest(unittest.TestCase):
    def test_alarms_only_above_the_limit(self):
        for waiting, expected in ((0, 0), (50, 0), (51, 1)):
            db = MagicMock()
            db.table().select().eq().lt().execute.return_value.count = waiting
            self.assertEqual(backlog_check.check(db, limit=50), expected)
