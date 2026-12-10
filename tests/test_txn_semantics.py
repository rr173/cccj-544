"""Functional tests for savepoints, snapshot reads and conflict detection."""

import os
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import (  # noqa: E402
    MVCCStore,
    Transaction,
    ConflictError,
    SavepointNotFound,
)


class TxnTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.db = MVCCStore.open(self.dir)

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()


class TestPlainInterface(TxnTestBase):
    def test_put_get_delete(self):
        self.db.put(b"sample_rate", b"25600")
        self.assertEqual(self.db.get(b"sample_rate"), b"25600")
        self.assertTrue(self.db.delete(b"sample_rate"))
        self.assertIsNone(self.db.get(b"sample_rate"))
        # Deleting a missing key still commits a touch.
        self.assertFalse(self.db.delete(b"never_there"))

    def test_nonempty_binary_only(self):
        with self.assertRaises(ValueError):
            self.db.put(b"", b"v")
        with self.assertRaises(ValueError):
            self.db.put(b"k", b"")
        with self.assertRaises(TypeError):
            self.db.put("k", b"v")
        with self.assertRaises(TypeError):
            self.db.put(b"k", "v")

    def test_binary_round_trip(self):
        key = bytes(range(1, 256))
        value = bytes((i * 7) % 256 for i in range(4096))
        self.db.put(key, value)
        self.assertEqual(self.db.get(key), value)


class TestReadViewAndStaging(TxnTestBase):
    def test_snapshot_does_not_see_later_commits(self):
        self.db.put(b"sample_rate", b"25600")
        self.db.put(b"cutoff", b"400")
        txn = self.db.begin()
        self.assertEqual(txn.get(b"sample_rate"), b"25600")

        self.db.put(b"sample_rate", b"51200")  # external writer
        self.assertEqual(txn.get(b"sample_rate"), b"25600")  # frozen view
        self.assertEqual(self.db.get(b"sample_rate"), b"51200")

    def test_new_txn_sees_full_batch_old_txn_keeps_values(self):
        self.db.put(b"a", b"1")
        old = self.db.begin()
        with self.db.begin() as txn:
            txn.put(b"a", b"2")
            txn.put(b"b", b"20")
        self.assertEqual(self.db.get(b"a"), b"2")
        self.assertEqual(self.db.get(b"b"), b"20")
        self.assertEqual(old.get(b"a"), b"1")
        self.assertIsNone(old.get(b"b"))
        new = self.db.begin()
        self.assertEqual(new.get(b"a"), b"2")
        self.assertEqual(new.get(b"b"), b"20")
        old.abort()
        new.abort()

    def test_read_your_writes_and_deletes(self):
        self.db.put(b"k", b"v0")
        txn = self.db.begin()
        txn.put(b"k", b"v1")
        self.assertEqual(txn.get(b"k"), b"v1")
        txn.delete(b"k")
        self.assertIsNone(txn.get(b"k"))
        # External reader unaffected before commit.
        self.assertEqual(self.db.get(b"k"), b"v0")
        txn.abort()
        self.assertEqual(self.db.get(b"k"), b"v0")

    def test_lazy_first_lookup_uses_open_time_view(self):
        txn = self.db.begin()
        self.db.put(b"late", b"committed_after_open")
        self.assertIsNone(txn.get(b"late"))  # view says key did not exist
        self.assertEqual(self.db.begin().get(b"late"), b"committed_after_open")
        txn.abort()

    def test_staged_delete_of_missing_key(self):
        txn = self.db.begin()
        txn.delete(b"ghost")
        self.assertIsNone(txn.get(b"ghost"))
        txn.commit()
        self.assertIsNone(self.db.get(b"ghost"))


class TestSavepoints(TxnTestBase):
    def test_savepoint_rollback_restores_staging(self):
        self.db.put(b"sample_rate", b"25600")
        self.db.put(b"cutoff", b"400")
        txn = self.db.begin()

        sp0 = txn.savepoint("baseline")
        txn.put(b"sample_rate", b"51200")
        sp1 = txn.savepoint("after_rate")
        txn.put(b"cutoff", b"800")
        self.assertEqual(txn.get(b"sample_rate"), b"51200")
        self.assertEqual(txn.get(b"cutoff"), b"800")

        txn.rollback(sp1)
        self.assertEqual(txn.get(b"cutoff"), b"400")  # later write undone
        self.assertEqual(txn.get(b"sample_rate"), b"51200")
        # sp0 is older than sp1 and therefore still live; rolling back to
        # it restores the original staged (empty) state as well.
        self.assertIn(sp0, txn._savepoints)
        txn.rollback(sp0)
        self.assertEqual(txn.get(b"sample_rate"), b"25600")
        txn.abort()

    def test_rollback_drops_later_savepoints_but_keeps_editing(self):
        txn = self.db.begin()
        sp1 = txn.savepoint()
        txn.put(b"k", b"a")
        sp2 = txn.savepoint()
        txn.put(b"k", b"b")
        txn.rollback(sp1)
        self.assertNotIn(sp2, txn._savepoints)
        self.assertIn(sp1, txn._savepoints)
        self.assertIsNone(txn.get(b"k"))
        txn.put(b"k", b"c")
        txn.commit()
        self.assertEqual(self.db.get(b"k"), b"c")

    def test_named_savepoint_helper(self):
        txn = self.db.begin()
        txn.savepoint("p1")
        txn.put(b"k", b"x")
        txn.rollback_savepoint("p1")
        self.assertIsNone(txn.get(b"k"))
        with self.assertRaises(SavepointNotFound):
            txn.rollback_savepoint("missing")
        txn.abort()

    def test_multiple_savepoints_publish_selected_params(self):
        # The vibration-tuning workflow: try, retreat, then publish.
        self.db.put(b"sample_rate", b"25600")
        self.db.put(b"cutoff", b"400")
        txn = self.db.begin()
        base = txn.savepoint("base")

        txn.put(b"sample_rate", b"51200")
        txn.put(b"cutoff", b"900")
        txn.savepoint("aggressive")
        txn.rollback(base)  # discard the whole experiment

        txn.put(b"sample_rate", b"32000")
        txn.put(b"cutoff", b"500")
        txn.commit()

        self.assertEqual(self.db.get(b"sample_rate"), b"32000")
        self.assertEqual(self.db.get(b"cutoff"), b"500")


class TestConflictDetection(TxnTestBase):
    def test_conflict_on_read_key_touched_later(self):
        self.db.put(b"sample_rate", b"25600")
        txn = self.db.begin()
        self.assertEqual(txn.get(b"sample_rate"), b"25600")
        self.db.put(b"sample_rate", b"51200")  # single-key write counts
        txn.put(b"cutoff", b"500")
        with self.assertRaises(ConflictError):
            txn.commit()
        # Failed commit leaves no partial effects.
        self.assertIsNone(self.db.get(b"cutoff"))
        txn.abort()

    def test_conflict_on_staged_key_touched_later(self):
        txn = self.db.begin()
        txn.put(b"new_param", b"1")  # never read, only staged
        self.db.put(b"new_param", b"2")
        with self.assertRaises(ConflictError):
            txn.commit()
        txn.abort()

    def test_write_back_same_value_still_touches(self):
        self.db.put(b"k", b"v")
        txn = self.db.begin()
        txn.get(b"k")
        other = self.db.begin()
        other.put(b"k", b"v")  # same value, still a touch
        other.commit()
        with self.assertRaises(ConflictError):
            txn.commit()
        txn.abort()

    def test_add_then_delete_still_touches(self):
        txn = self.db.begin()
        # External: create then remove a key that did not exist at snapshot.
        other = self.db.begin()
        other.put(b"ephemeral", b"x")
        other.commit()
        other2 = self.db.begin()
        other2.delete(b"ephemeral")
        other2.commit()
        txn.put(b"ephemeral", b"mine")
        with self.assertRaises(ConflictError):
            txn.commit()
        txn.abort()
        self.assertIsNone(self.db.get(b"ephemeral"))

    def test_rolled_back_unread_write_does_not_conflict(self):
        self.db.put(b"k", b"v")
        txn = self.db.begin()
        sp = txn.savepoint()
        txn.put(b"k", b"trial")
        txn.rollback(sp)
        # Another txn touches k meanwhile; the rolled-back trial was never
        # read, so no conflict remains.
        self.db.put(b"k", b"v2")
        txn.commit()  # empty staging -> clean close
        self.assertEqual(self.db.get(b"k"), b"v2")

    def test_rollback_keeps_prior_read_in_conflict_set(self):
        self.db.put(b"k", b"v")
        txn = self.db.begin()
        self.assertEqual(txn.get(b"k"), b"v")  # explicit read
        sp = txn.savepoint()
        txn.put(b"k", b"trial")
        txn.rollback(sp)
        self.db.put(b"k", b"v2")
        with self.assertRaises(ConflictError):
            txn.commit()
        txn.abort()

    def test_disjoint_keys_commit_in_any_order(self):
        self.db.put(b"a", b"0")
        t1 = self.db.begin()
        t2 = self.db.begin()
        t1.put(b"a", b"1")
        t2.put(b"b", b"2")
        t1.commit()
        t2.commit()
        self.assertEqual(self.db.get(b"a"), b"1")
        self.assertEqual(self.db.get(b"b"), b"2")

    def test_two_txns_same_key_first_wins(self):
        self.db.put(b"k", b"0")
        t1 = self.db.begin()
        t2 = self.db.begin()
        t1.put(b"k", b"1")
        t2.put(b"k", b"2")
        t1.commit()
        with self.assertRaises(ConflictError):
            t2.commit()
        t2.abort()
        self.assertEqual(self.db.get(b"k"), b"1")

    def test_delete_then_recreate_conflicts_with_reader(self):
        self.db.put(b"k", b"v")
        reader = self.db.begin()
        self.assertEqual(reader.get(b"k"), b"v")
        other = self.db.begin()
        other.delete(b"k")
        other.commit()
        with self.assertRaises(ConflictError):
            reader.put(b"k", b"new")
            reader.commit()
        reader.abort()


class TestTransactionLifecycle(TxnTestBase):
    def test_context_manager_commits_and_aborts(self):
        with self.db.begin() as txn:
            txn.put(b"ok", b"1")
        self.assertEqual(self.db.get(b"ok"), b"1")

        with self.assertRaises(RuntimeError):
            with self.db.begin() as txn:
                txn.put(b"bad", b"1")
                raise RuntimeError("boom")
        self.assertIsNone(self.db.get(b"bad"))

    def test_reuse_after_close_rejected(self):
        txn = self.db.begin()
        txn.commit()
        with self.assertRaises(RuntimeError):
            txn.get(b"k")
        with self.assertRaises(RuntimeError):
            txn.put(b"k", b"v")
        txn.abort()  # idempotent

    def test_empty_commit_is_noop(self):
        txn = self.db.begin()
        seq_before = self.db.sequence
        txn.commit()
        self.assertEqual(self.db.sequence, seq_before)


class TestConcurrentCommits(unittest.TestCase):
    def test_serialized_commit_ordering_under_threads(self):
        with tempfile.TemporaryDirectory() as d:
            db = MVCCStore.open(d)
            db.put(b"counter", b"0")
            errors = []

            def worker(i):
                try:
                    for _ in range(50):
                        while True:
                            txn = db.begin()
                            cur = int(txn.get(b"counter"))
                            txn.put(b"counter", str(cur + 1).encode())
                            try:
                                txn.commit()
                                break
                            except ConflictError:
                                txn.abort()
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])
            self.assertEqual(int(db.get(b"counter")), 6 * 50)
            db.close()


if __name__ == "__main__":
    unittest.main()
