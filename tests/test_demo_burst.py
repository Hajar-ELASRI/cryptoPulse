"""Synthetic trade ids must fit the 12 digits of the HBase row key."""

import unittest

from scripts.demo_burst import synthetic_id


class SyntheticIdTests(unittest.TestCase):
    def test_ids_have_12_digits_and_stay_above_binance_ids(self):
        # Now, the last milliseconds before the range wraps, and the wrap itself.
        for now_ms in (1_797_700_000_000, 1_799_999_999_990, 1_800_000_000_000):
            for seq in (0, 139):
                with self.subTest(now_ms=now_ms, seq=seq):
                    value = synthetic_id(seq, now_ms)
                    self.assertEqual(len(str(value)), 12)
                    self.assertGreaterEqual(value, 900_000_000_000)

    def test_ids_of_one_burst_are_distinct(self):
        self.assertEqual(len({synthetic_id(seq, 1_799_999_999_990) for seq in range(140)}), 140)


if __name__ == "__main__":
    unittest.main()
