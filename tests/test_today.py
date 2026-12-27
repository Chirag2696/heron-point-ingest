import unittest
from datetime import date

from app.core import deadline_boost, contact_on_date


class DeadlineTests(unittest.TestCase):

    def test_exactly_30_days_no_boost(self):
        self.assertEqual(
            deadline_boost(2, date(2026, 12, 1)),
            0
        )

    def test_29_days_with_boost(self):
        self.assertEqual(
            deadline_boost(2, date(2026, 12, 2)),
            6
        )

    def test_one_open_gap(self):
        self.assertEqual(
            deadline_boost(1, date(2026, 12, 15)),
            3
        )

    def test_deadline_day(self):
        self.assertEqual(
            deadline_boost(2, date(2026, 12, 31)),
            6
        )

    def test_after_deadline_no_boost(self):
        self.assertEqual(
            deadline_boost(2, date(2027, 1, 1)),
            0
        )

    def test_wisconsin_local_date(self):
        self.assertTrue(
            contact_on_date(
                "2026-12-28T05:59:59Z",
                date(2026, 12, 27)
            )
        )


if __name__ == "__main__":
    unittest.main()