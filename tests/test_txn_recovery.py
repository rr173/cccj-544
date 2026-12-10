"""Recovery tests: torn WAL, complete-but-unconfirmed batches, merge crashes."""

import os
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import (  # noqa: E402
    MVCCStore,
    ConflictError,
    _pack_frame,
    FRAME_PUT,
    FRAME_DEL,
    FRAME_COMMIT,
)

CHILD = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_crash_child.py")


class TestReopenPersistence(unittest.TestCase):
    def test_committed_batches_survive_reopen(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            with db.begin() as txn:
                txn.put(b"sample_rate", b"25600")
                txn.put(b"cutoff", b"400")
            db.put(b"single", b"yes")
            with db.begin() as txn:
                txn.delete(b"cutoff")
            db.close()

            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"sample_rate"), b"25600")
            self.assertEqual(db.get(b"single"), b"yes")
            self.assertIsNone(db.get(b"cutoff"))
            db.close()

    def test_torn_final_transaction_leaves_no_changes(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"kept", b"1")
            db.close()

            # Hand-write a partial batch: two complete data frames but only
            # the first half of the COMMIT frame, with no COMMIT boundary.
            raw = _pack_frame(FRAME_PUT, 2, b"torn", b"x")
            raw += _pack_frame(FRAME_DEL, 2, b"kept", b"")
            commit = _pack_frame(FRAME_COMMIT, 2)
            raw += commit[: len(commit) // 2]

            db = MVCCStore.open(d)
            db._debug_append_torn(raw)
            db.close()

            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"kept"), b"1")
            self.assertIsNone(db.get(b"torn"))
            # Store still accepts writes and merges after recovery.
            db.put(b"after", b"ok")
            db.merge()
            self.assertEqual(db.get(b"after"), b"ok")
            self.assertEqual(db.get(b"kept"), b"1")
            db.close()

    def test_complete_unconfirmed_batch_applies_wholesale(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"a", b"0")
            db.close()

            # A fully checksummed batch with COMMIT, as if the process died
            # just after fsync but before reporting success to the caller.
            raw = _pack_frame(FRAME_PUT, 2, b"a", b"1")
            raw += _pack_frame(FRAME_PUT, 2, b"b", b"2")
            raw += _pack_frame(FRAME_COMMIT, 2)
            with open(os.path.join(d, "wal.log"), "ab") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())

            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"a"), b"1")
            self.assertEqual(db.get(b"b"), b"2")
            db.close()

    def test_corrupt_frame_tail_is_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"good", b"v")
            db.close()
            with open(os.path.join(d, "wal.log"), "ab") as f:
                f.write(b"IGTXgarbage-not-a-real-frame")
            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"good"), b"v")
            db.put(b"more", b"v")
            db.close()


class TestMergeCrashRecovery(unittest.TestCase):
    def _run_child(self, d, hook):
        env = dict(os.environ, IGNISDB_CRASH_MERGE=hook, PYTHONPATH=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        return subprocess.run(
            [sys.executable, "-I", CHILD, d, hook],
            env=env,
            capture_output=True,
            text=True,
        )

    def test_crash_after_manifest_then_recover(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child(d, "after_manifest")
            self.assertEqual(proc.returncode, 91, proc.stderr)

            db = MVCCStore.open(d)
            # All pre-merge confirmed batches must be present.
            self.assertEqual(db.get(b"hot:0"), b"v-63")
            self.assertEqual(db.get(b"cold:10"), b"cold-value-10")
            self.assertIsNone(db.get(b"deleted-key"))
            db.put(b"post_recovery", b"1")
            db.merge()
            self.assertEqual(db.get(b"post_recovery"), b"1")
            self.assertEqual(db.get(b"hot:0"), b"v-63")
            db.close()

    def test_crash_after_wal_rotate_then_recover(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child(d, "after_wal_rotate")
            self.assertEqual(proc.returncode, 91, proc.stderr)

            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"hot:0"), b"v-63")
            self.assertEqual(db.get(b"cold:200"), b"cold-value-200")
            # Commit and merge again to prove full post-recovery operation.
            with db.begin() as txn:
                txn.put(b"new", b"x")
            db.merge()
            db.close()

            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"new"), b"x")
            self.assertEqual(db.get(b"hot:0"), b"v-63")
            db.close()


class TestMergeSemantics(unittest.TestCase):
    def test_snapshots_survive_merge_and_new_commits(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            for i in range(10):
                db.put(f"cold:{i}".encode(), f"c{i}".encode())
            db.put(b"hot", b"h0")

            before = db.begin()
            for i in range(1, 4):
                db.put(b"hot", f"h{i}".encode())
            mid = db.begin()
            for i in range(4, 7):
                db.put(b"hot", f"h{i}".encode())

            db.merge()  # views stay open across the merge
            self.assertEqual(before.get(b"hot"), b"h0")
            self.assertEqual(mid.get(b"hot"), b"h3")
            self.assertEqual(db.get(b"hot"), b"h6")

            db.merge()  # second merge with same views
            self.assertEqual(before.get(b"hot"), b"h0")
            self.assertEqual(mid.get(b"hot"), b"h3")
            self.assertEqual(db.begin().get(b"hot"), b"h6")
            before.abort()
            mid.abort()

            # Once views close, another merge can collect all old versions.
            db.merge()
            self.assertEqual(db.get(b"hot"), b"h6")
            db.close()

    def test_conflicts_still_detected_across_merge(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"k", b"v0")
            txn = db.begin()
            self.assertEqual(txn.get(b"k"), b"v0")
            db.merge()
            db.put(b"k", b"v1")
            with self.assertRaises(ConflictError):
                txn.put(b"other", b"x")
                txn.commit()
            txn.abort()
            db.close()

    def test_delete_survives_merge_and_reopen(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"doomed", b"x")
            db.delete(b"doomed")
            db.merge()
            self.assertIsNone(db.get(b"doomed"))
            db.close()
            db = MVCCStore.open(d)
            self.assertIsNone(db.get(b"doomed"))
            db.close()

    def test_commit_during_merge_is_visible_before_and_after_reopen(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"hot", b"h0")
            db.put(b"cold", b"c0")
            view = db.begin()

            import threading

            fired = threading.Event()

            def commit_while_merging():
                fired.wait(5)
                db.put(b"hot", b"during-merge")
                db.put(b"mid_key", b"born-during-merge")

            t = threading.Thread(target=commit_while_merging)
            t.start()
            old_hook = db._crash_hook

            def hook(point):
                if point == "snapshot_durable":
                    fired.set()
                    t.join(10)
                old_hook(point)

            db._crash_hook = hook
            db.merge()
            t.join()
            db._crash_hook = old_hook

            # The batch confirmed during the merge must be live in memory.
            self.assertEqual(db.get(b"hot"), b"during-merge")
            self.assertEqual(db.get(b"mid_key"), b"born-during-merge")
            # The pre-merge view is unaffected and cold data is intact.
            self.assertEqual(view.get(b"hot"), b"h0")
            self.assertEqual(view.get(b"cold"), b"c0")
            view.abort()

            # And it must survive a reopen from snapshot + rotated WAL.
            db.close()
            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"hot"), b"during-merge")
            self.assertEqual(db.get(b"mid_key"), b"born-during-merge")
            self.assertEqual(db.get(b"cold"), b"c0")
            with db.begin() as txn:
                txn.put(b"after", b"ok")
            db.merge()
            db.close()
            db = MVCCStore.open(d)
            self.assertEqual(db.get(b"after"), b"ok")
            db.close()


if __name__ == "__main__":
    unittest.main()
