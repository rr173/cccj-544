"""Storage-budget test matching the long-lived snapshot scenario.

Layout (per the specification):
  * 256 cold keys, each holding an independent 32 KiB incompressible value
  * 2 hot keys, each holding an independent 96 KiB incompressible value
  * 64 batches, each replacing both hot values
  * one read view opened before batch 1 and another after batch 32, both
    kept open through all 64 batches and one merge
  * disk growth versus the compacted baseline must stay at or below 4 MiB,
    counting WAL, merge files and deleted files still held open
"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import MVCCStore  # noqa: E402

COLD_KEYS = 256
COLD_VALUE = 32 * 1024
HOT_VALUE = 96 * 1024
BATCHES = 64
BUDGET = 4 * 1024 * 1024


class TestStorageBudget(unittest.TestCase):
    def test_disk_growth_after_merge_with_long_views(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)

            # Compacted, "already organized" baseline library.
            for i in range(COLD_KEYS):
                db.put(f"cold:{i:04d}".encode(), os.urandom(COLD_VALUE))
            hot_a = f"hot:{0}".encode()
            hot_b = f"hot:{1}".encode()
            db.put(hot_a, os.urandom(HOT_VALUE))
            db.put(hot_b, os.urandom(HOT_VALUE))
            db.merge()
            baseline = db.disk_usage()

            # Two views at distinct points in time.
            view_before = db.begin()
            a0 = view_before.get(hot_a)
            b0 = view_before.get(hot_b)
            self.assertIsNotNone(a0)

            for batch in range(1, BATCHES + 1):
                if batch == 33:
                    view_mid = db.begin()
                    a_mid = view_mid.get(hot_a)
                    b_mid = view_mid.get(hot_b)
                with db.begin() as txn:
                    txn.put(hot_a, os.urandom(HOT_VALUE))
                    txn.put(hot_b, os.urandom(HOT_VALUE))

            a_last = db.get(hot_a)
            b_last = db.get(hot_b)

            db.merge()

            # Both long-lived views still read their own point-in-time
            # values, and a new view reads the final batch.
            self.assertEqual(view_before.get(hot_a), a0)
            self.assertEqual(view_before.get(hot_b), b0)
            self.assertEqual(view_mid.get(hot_a), a_mid)
            self.assertEqual(view_mid.get(hot_b), b_mid)
            fresh = db.begin()
            self.assertEqual(fresh.get(hot_a), a_last)
            self.assertEqual(fresh.get(hot_b), b_last)

            # Cold data is fully intact, including values never re-read.
            for i in (0, 1, 127, 255):
                self.assertIsNotNone(
                    view_before.get(f"cold:{i:04d}".encode())
                )

            used = db.disk_usage()
            growth = used - baseline
            self.assertLessEqual(
                growth,
                BUDGET,
                f"disk grew {growth} bytes (limit {BUDGET}); "
                f"baseline={baseline} used={used}",
            )

            # Close views, merge again, reopen: budget keeps holding and
            # committed data survives.
            view_before.abort()
            view_mid.abort()
            fresh.abort()
            db.merge()
            db.close()

            db = MVCCStore.open(d)
            self.assertEqual(db.get(hot_a), a_last)
            self.assertEqual(db.get(hot_b), b_last)
            self.assertIsNotNone(db.get(b"cold:0000"))
            self.assertLessEqual(db.disk_usage() - baseline, BUDGET)
            db.close()


if __name__ == "__main__":
    unittest.main()
