"""Tests for atomic key-group handover between sibling named branches.

Covers moving a group of binary keys from one named branch to another
branch of the same working library: all-or-nothing validation against the
committed data of both sides, serializability of opposite-direction
handovers, interplay with transactions, merges and long-lived read views,
crash atomicity of the commit protocol, torn-tail exclusion for ordinary
transactions, and staggered independent recovery of the two stations.
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ignisdb  # noqa: E402
from ignisdb import (  # noqa: E402
    MVCCStore,
    BranchNotFound,
    ConflictError,
    HandoverError,
    HandoverRejected,
)
from ignisdb.txn import (  # noqa: E402
    HANDOVER_LOG_NAME,
    _scan_coordinator_log,
)

CHILD = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "_handover_crash_child.py"
)


class HandoverTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.work = MVCCStore.open(self.dir)
        self._handles = []

    def tearDown(self):
        for db in self._handles:
            try:
                db.close()
            except Exception:
                pass
        self.work.close()
        self._tmp.cleanup()

    def track(self, db):
        self._handles.append(db)
        return db

    def make_pair(self, packs=3):
        """A working library with branches jia (holding packs) and yi."""
        self.work.put(b"work:param", b"work-value")
        jia = self.track(self.work.create_branch("jia"))
        yi = self.track(self.work.create_branch("yi"))
        for i in range(1, packs + 1):
            jia.put(f"pack:{i}".encode(), f"P{i}".encode() * 64)
        jia.put(b"jia:own", b"jia-stays")
        yi.put(b"yi:own", b"yi-stays")
        return jia, yi

    def pack_keys(self, packs=3):
        return [f"pack:{i}".encode() for i in range(1, packs + 1)]

    def reopen_all(self):
        for db in self._handles:
            try:
                db.close()
            except Exception:
                pass
        self._handles = []
        self.work.close()
        self.work = MVCCStore.open(self.dir)
        return self.work


class HandoverBasicTest(HandoverTestBase):
    def test_move_group_between_branches(self):
        jia, yi = self.make_pair()
        keys = self.pack_keys()
        result = jia.handover(yi, keys)
        self.assertEqual(result.source, "jia")
        self.assertEqual(result.target, "yi")
        self.assertEqual(set(result.keys), set(keys))
        # The target reads the whole group's original values...
        for i, key in enumerate(keys, start=1):
            self.assertEqual(yi.get(key), f"P{i}".encode() * 64)
            # ...and the source no longer finds them.
            self.assertIsNone(jia.get(key))
        # Untouched keys and the working library are unaffected.
        self.assertEqual(jia.get(b"jia:own"), b"jia-stays")
        self.assertEqual(yi.get(b"yi:own"), b"yi-stays")
        self.assertEqual(self.work.get(b"work:param"), b"work-value")
        self.assertIsNone(self.work.get(b"pack:1"))

    def test_handover_survives_reopen_and_merges(self):
        jia, yi = self.make_pair()
        keys = self.pack_keys()
        jia.handover(yi, keys)
        yi.handover(jia, keys[:1])  # one pack travels back
        jia.merge()
        yi.merge()
        self.reopen_all()
        jia = self.track(self.work.open_branch("jia"))
        yi = self.track(self.work.open_branch("yi"))
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(jia.get(b"pack:2"))
        self.assertIsNone(yi.get(b"pack:1"))
        self.assertEqual(yi.get(b"pack:2"), b"P2" * 64)
        self.assertEqual(yi.get(b"pack:3"), b"P3" * 64)

    def test_handover_without_working_library_handle(self):
        # The two stations operate directly on their branch directories;
        # the working library is never opened in this process.
        self.make_pair()
        self.reopen_all()
        self.work.close()
        jia = self.track(MVCCStore.open(os.path.join(self.dir, "branches", "jia")))
        yi = self.track(MVCCStore.open(os.path.join(self.dir, "branches", "yi")))
        result = jia.handover(yi, self.pack_keys(2))
        self.assertEqual(set(result.keys), {b"pack:1", b"pack:2"})
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(jia.get(b"pack:1"))
        # The working library's data is untouched by the handover.
        work = MVCCStore.open(self.dir)
        try:
            self.assertEqual(work.get(b"work:param"), b"work-value")
            self.assertIsNone(work.get(b"pack:1"))
        finally:
            work.close()
        self.work = MVCCStore.open(self.dir)

    def test_empty_group_is_a_noop(self):
        jia, yi = self.make_pair()
        result = jia.handover(yi, [])
        self.assertEqual(result.moved, {})
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(yi.get(b"pack:1"))

    def test_module_level_api_and_aliases(self):
        jia, yi = self.make_pair()
        ignisdb.handover(jia, yi, [b"pack:1"])
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        jia.transfer(yi, [b"pack:2"])
        self.assertEqual(yi.get(b"pack:2"), b"P2" * 64)
        jia.move_keys(yi, [b"pack:3"])
        self.assertEqual(yi.get(b"pack:3"), b"P3" * 64)
        # Pull spelling and name-based target resolution.
        jia.handover_from(yi, [b"pack:1"])
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        jia.handover("yi", [b"pack:1"])
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        # Four-argument module form: (parent, source_name, target_name, keys).
        ignisdb.handover(self.work, "yi", "jia", [b"pack:1"])
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        ignisdb.handover(self.dir, "jia", "yi", [b"pack:1"])
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        # Working-library style: resolve both branches by name.
        self.work.handover_between("yi", "jia", [b"pack:1"])
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(yi.get(b"pack:1"))

    def test_key_group_validation(self):
        jia, yi = self.make_pair()
        with self.assertRaises(TypeError):
            jia.handover(yi, b"pack:1")  # a bare key is not a group
        with self.assertRaises(TypeError):
            jia.handover(yi, ["pack:1"])  # keys must be bytes
        with self.assertRaises(ValueError):
            jia.handover(yi, [b""])  # keys must be non-empty
        with self.assertRaises(BranchNotFound):
            jia.handover("no-such-branch", [b"pack:1"])
        # Nothing moved after all the failures.
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(yi.get(b"pack:1"))


class HandoverValidationTest(HandoverTestBase):
    def test_source_missing_any_key_rejects_wholesale(self):
        jia, yi = self.make_pair()
        jia.delete(b"pack:2")
        with self.assertRaises(HandoverRejected):
            jia.handover(yi, self.pack_keys())
        # The whole group is refused: every key stays where it was.
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(jia.get(b"pack:2"))
        self.assertIsNone(yi.get(b"pack:1"))
        self.assertIsNone(yi.get(b"pack:3"))

    def test_target_holding_any_key_rejects_wholesale(self):
        jia, yi = self.make_pair()
        yi.put(b"pack:3", b"already-here")
        with self.assertRaises(HandoverRejected):
            jia.handover(yi, self.pack_keys())
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertEqual(jia.get(b"pack:3"), b"P3" * 64)
        self.assertEqual(yi.get(b"pack:3"), b"already-here")
        self.assertIsNone(yi.get(b"pack:1"))

    def test_rejection_leaves_no_trace_across_reopen(self):
        jia, yi = self.make_pair()
        with self.assertRaises(HandoverRejected):
            jia.handover(yi, self.pack_keys() + [b"pack:missing"])
        self.reopen_all()
        jia = self.track(self.work.open_branch("jia"))
        yi = self.track(self.work.open_branch("yi"))
        for i, key in enumerate(self.pack_keys(), start=1):
            self.assertEqual(jia.get(key), f"P{i}".encode() * 64)
            self.assertIsNone(yi.get(key))
        # A rejected handover never creates coordinator state.
        log_path = os.path.join(self.dir, HANDOVER_LOG_NAME)
        if os.path.exists(log_path):
            records, _ = _scan_coordinator_log(log_path)
            self.assertEqual(records, [])

    def test_same_branch_rejected(self):
        jia, yi = self.make_pair()
        with self.assertRaises(HandoverError):
            jia.handover(jia, [b"pack:1"])
        with self.assertRaises(HandoverError):
            jia.handover("jia", [b"pack:1"])

    def test_branches_of_different_working_libraries_rejected(self):
        jia, yi = self.make_pair()
        with tempfile.TemporaryDirectory() as other_dir:
            other = MVCCStore.open(other_dir)
            try:
                foreign = other.create_branch("foreign")
                try:
                    foreign.put(b"pack:9", b"x")
                    with self.assertRaises(HandoverError):
                        jia.handover(foreign, [b"pack:1"])
                    with self.assertRaises(HandoverError):
                        foreign.handover(jia, [b"pack:9"])
                finally:
                    foreign.close()
            finally:
                other.close()
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)

    def test_non_branch_store_rejected(self):
        jia, yi = self.make_pair()
        with tempfile.TemporaryDirectory() as plain_dir:
            plain = MVCCStore.open(plain_dir)
            try:
                with self.assertRaises(HandoverError):
                    jia.handover(plain, [b"pack:1"])
                with self.assertRaises(HandoverError):
                    plain.handover(jia, [b"pack:1"])
            finally:
                plain.close()
        # The working library itself is not a branch either.
        with self.assertRaises(HandoverError):
            self.work.handover(jia, [b"pack:1"])
        with self.assertRaises(HandoverError):
            jia.handover(self.work, [b"pack:1"])


    def test_validation_uses_committed_data_only(self):
        jia, yi = self.make_pair(packs=1)
        # An uncommitted staged delete on the source does not hide the
        # pack from the handover: the judgement uses committed data.
        txn = jia.begin()
        txn.delete(b"pack:1")
        jia.handover(yi, [b"pack:1"])
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        # The staged delete now conflicts with the handover's write.
        with self.assertRaises(ConflictError):
            txn.commit()
        txn.abort()
        # An uncommitted staged put on the source does not create a pack
        # for the handover either.
        txn2 = jia.begin()
        txn2.put(b"pack:staged", b"not-committed")
        with self.assertRaises(HandoverRejected):
            jia.handover(yi, [b"pack:staged"])
        txn2.abort()
        self.assertIsNone(yi.get(b"pack:staged"))

    def test_mixed_open_styles(self):
        # One branch opened through the working library, the other opened
        # directly by directory: the handover works across both.
        self.make_pair(packs=2)
        jia = self.track(self.work.open_branch("jia"))
        yi = self.track(MVCCStore.open(os.path.join(self.dir, "branches", "yi")))
        jia.handover(yi, [b"pack:1"])
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(jia.get(b"pack:1"))
        yi.handover(jia, [b"pack:1"])
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)


class HandoverConcurrencyTest(HandoverTestBase):
    def test_opposite_direction_handovers_serialize(self):
        # Two threads hand the same key over in opposite directions at the
        # same time; the outcome must equal some serial execution of the
        # two complete requests.
        outcomes = set()
        for _trial in range(20):
            with tempfile.TemporaryDirectory() as trial_dir:
                work = MVCCStore.open(trial_dir)
                jia = work.create_branch("jia")
                yi = work.create_branch("yi")
                jia.put(b"pack:1", b"P1" * 64)
                barrier = threading.Barrier(2)
                results, errors = {}, {}

                def move(src, dst, tag):
                    try:
                        barrier.wait(5)
                        results[tag] = src.handover(dst, [b"pack:1"])
                    except HandoverRejected as exc:
                        errors[tag] = exc

                t1 = threading.Thread(target=move, args=(jia, yi, "jy"))
                t2 = threading.Thread(target=move, args=(yi, jia, "yj"))
                t1.start()
                t2.start()
                t1.join(10)
                t2.join(10)
                self.assertFalse(t1.is_alive() or t2.is_alive(), "deadlock")
                jv, yv = jia.get(b"pack:1"), yi.get(b"pack:1")
                if not errors:
                    # jia->yi then yi->jia: both succeeded, key back at jia.
                    self.assertEqual(jv, b"P1" * 64)
                    self.assertIsNone(yv)
                    outcomes.add("both")
                else:
                    # yi->jia was rejected first (yi held nothing), then
                    # jia->yi moved the key to yi.
                    self.assertEqual(set(errors), {"yj"})
                    self.assertEqual(set(results), {"jy"})
                    self.assertEqual(yv, b"P1" * 64)
                    self.assertIsNone(jv)
                    outcomes.add("one")
                jia.close()
                yi.close()
                work.close()
        self.assertTrue(outcomes)

    def test_overlapping_groups_in_opposite_directions(self):
        jia, yi = self.make_pair(packs=2)
        yi.put(b"pack:9", b"P9" * 64)
        barrier = threading.Barrier(2)
        results, errors = {}, {}

        def move(src, dst, keys, tag):
            try:
                barrier.wait(5)
                results[tag] = src.handover(dst, keys)
            except HandoverRejected as exc:
                errors[tag] = exc

        # jia -> yi wants {pack:1, pack:9}; yi -> jia wants {pack:9}.
        t1 = threading.Thread(target=move, args=(jia, yi, [b"pack:1", b"pack:9"], "jy"))
        t2 = threading.Thread(target=move, args=(yi, jia, [b"pack:9"], "yj"))
        t1.start()
        t2.start()
        t1.join(10)
        t2.join(10)
        self.assertFalse(t1.is_alive() or t2.is_alive(), "deadlock")
        if not errors:
            # Serial order yj then jy: yi hands pack:9 to jia first, then
            # jia hands {pack:1, pack:9} to yi.
            self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
            self.assertEqual(yi.get(b"pack:9"), b"P9" * 64)
            self.assertIsNone(jia.get(b"pack:1"))
            self.assertIsNone(jia.get(b"pack:9"))
        else:
            # Serial order jy then yj: jy is rejected (jia lacks pack:9),
            # then yi hands pack:9 to jia.
            self.assertEqual(set(errors), {"jy"})
            self.assertEqual(jia.get(b"pack:9"), b"P9" * 64)
            self.assertIsNone(yi.get(b"pack:9"))
            self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)

    def test_handover_conflicts_with_open_transactions_like_a_write(self):
        jia, yi = self.make_pair(packs=2)
        # A transaction that read a moved key before the handover conflicts
        # at commit, exactly as with any other write.
        stale = jia.begin()
        self.assertEqual(stale.get(b"pack:1"), b"P1" * 64)
        stale.put(b"jia:own", b"changed")
        # An unrelated transaction on the target is not blocked.
        independent = yi.begin()
        independent.put(b"yi:new", b"n")
        jia.handover(yi, [b"pack:1"])
        with self.assertRaises(ConflictError):
            stale.commit()
        stale.abort()
        independent.commit()  # non-conflicting transaction completes
        self.assertEqual(yi.get(b"yi:new"), b"n")
        # A target-side reader of the moved key also conflicts.
        watcher = yi.begin()
        self.assertEqual(watcher.get(b"pack:2"), None)
        watcher.put(b"yi:other", b"o")
        jia.handover(yi, [b"pack:2"])
        with self.assertRaises(ConflictError):
            watcher.commit()
        watcher.abort()


class HandoverMergeViewTest(HandoverTestBase):
    def test_two_views_across_handover_and_merges(self):
        jia, yi = self.make_pair(packs=1)
        view_j_old = jia.begin()  # opened before the handover
        view_y_old = yi.begin()
        self.assertEqual(view_j_old.get(b"pack:1"), b"P1" * 64)
        jia.handover(yi, [b"pack:1"])
        view_j_new = jia.begin()  # opened after the handover was confirmed
        view_y_new = yi.begin()
        # Both pairs of views straddle the same merge of each branch.
        jia.merge()
        yi.merge()
        self.assertEqual(view_j_old.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(view_y_old.get(b"pack:1"))
        self.assertIsNone(view_j_new.get(b"pack:1"))
        self.assertEqual(view_y_new.get(b"pack:1"), b"P1" * 64)
        for view in (view_j_old, view_y_old, view_j_new, view_y_new):
            view.abort()
        self.reopen_all()
        jia = self.track(self.work.open_branch("jia"))
        yi = self.track(self.work.open_branch("yi"))
        self.assertIsNone(jia.get(b"pack:1"))
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)

    def test_handover_and_commits_complete_during_merges(self):
        jia, yi = self.make_pair(packs=1)
        jia.put(b"heavy", os.urandom(4096))
        yi.put(b"heavy", os.urandom(4096))
        errors = []

        # A handover lands while the SOURCE branch is mid-merge.
        fired = threading.Event()

        def handover_mid_source_merge():
            try:
                fired.wait(5)
                jia.handover(yi, [b"pack:1"])
                yi.put(b"plain", b"c1")  # normal commit alongside
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t = threading.Thread(target=handover_mid_source_merge)
        t.start()
        old_hook = jia._crash_hook

        def hook(point):
            if point == "snapshot_durable":
                fired.set()
            old_hook(point)

        jia._crash_hook = hook
        jia.merge()
        jia._crash_hook = old_hook
        t.join(10)
        self.assertFalse(t.is_alive(), "handover deadlocked behind source merge")

        # A handover lands while the TARGET branch is mid-merge.
        jia.put(b"pack:2", b"P2" * 64)
        fired2 = threading.Event()

        def handover_mid_target_merge():
            try:
                fired2.wait(5)
                jia.handover(yi, [b"pack:2"])
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t2 = threading.Thread(target=handover_mid_target_merge)
        t2.start()
        old_yi_hook = yi._crash_hook

        def yi_hook(point):
            if point == "snapshot_durable":
                fired2.set()
            old_yi_hook(point)

        yi._crash_hook = yi_hook
        yi.merge()
        yi._crash_hook = old_yi_hook
        t2.join(10)
        self.assertFalse(t2.is_alive(), "handover deadlocked behind target merge")

        self.assertEqual(errors, [])
        self.assertIsNone(jia.get(b"pack:1"))
        self.assertIsNone(jia.get(b"pack:2"))
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        self.assertEqual(yi.get(b"pack:2"), b"P2" * 64)
        self.assertEqual(yi.get(b"plain"), b"c1")

        # Everything is consistent after a reopen.
        self.reopen_all()
        jia = self.track(self.work.open_branch("jia"))
        yi = self.track(self.work.open_branch("yi"))
        self.assertIsNone(jia.get(b"pack:1"))
        self.assertEqual(yi.get(b"pack:1"), b"P1" * 64)
        self.assertEqual(yi.get(b"pack:2"), b"P2" * 64)
        self.assertEqual(yi.get(b"plain"), b"c1")

    def test_many_rounds_with_merges_and_reopen(self):
        jia, yi = self.make_pair(packs=2)
        jia.handover(yi, [b"pack:2"])  # pack:2 stays with yi for good
        for _round in range(5):
            jia.handover(yi, [b"pack:1"])
            yi.merge()
            yi.handover(jia, [b"pack:1"])
            jia.merge()
        self.reopen_all()
        jia = self.track(self.work.open_branch("jia"))
        yi = self.track(self.work.open_branch("yi"))
        self.assertEqual(jia.get(b"pack:1"), b"P1" * 64)
        self.assertIsNone(jia.get(b"pack:2"))
        self.assertIsNone(yi.get(b"pack:1"))
        self.assertEqual(yi.get(b"pack:2"), b"P2" * 64)

    def test_publish_still_works_after_handover(self):
        # The publish ledger and the handover ledger ride merges together.
        jia, yi = self.make_pair(packs=1)
        jia.handover(yi, [b"pack:1"])
        yi.merge()
        jia.merge()
        self.work.merge()
        result = yi.publish("round-1")
        self.assertEqual(result.applied[b"pack:1"], b"P1" * 64)
        self.assertEqual(self.work.get(b"pack:1"), b"P1" * 64)
        self.reopen_all()
        yi = self.track(self.work.open_branch("yi"))
        self.assertEqual(self.work.get(b"pack:1"), b"P1" * 64)
        self.assertEqual(len(yi.preview_publish()), 0)


class HandoverCrashTest(unittest.TestCase):
    def _run_child(self, *cmd_args):
        env = dict(
            os.environ,
            PYTHONPATH=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )
        return subprocess.run(
            [sys.executable, "-I", CHILD, *cmd_args],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def _open_pair_dirs(self, d):
        jia = MVCCStore.open(os.path.join(d, "branches", "jia"))
        yi = MVCCStore.open(os.path.join(d, "branches", "yi"))
        return jia, yi

    def test_crash_before_done_never_happened(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("crash", d, "before_done")
            self.assertEqual(proc.returncode, 96, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                # The handover never happened, uniformly on both sides.
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertEqual(jia.get(key), f"P{i}".encode() * 128)
                    self.assertIsNone(yi.get(key))
            finally:
                jia.close()
                yi.close()

    def test_crash_after_done_completes_wholesale(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("crash", d, "after_done")
            self.assertEqual(proc.returncode, 96, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertIsNone(jia.get(key))
                    self.assertEqual(yi.get(key), f"P{i}".encode() * 128)
                self.assertEqual(jia.get(b"jia:own"), b"jia-stays")
                self.assertEqual(yi.get(b"yi:own"), b"yi-stays")
            finally:
                jia.close()
                yi.close()

    def test_crash_after_source_wal_completes_wholesale(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("crash", d, "after_source_wal")
            self.assertEqual(proc.returncode, 96, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertIsNone(jia.get(key))
                    self.assertEqual(yi.get(key), f"P{i}".encode() * 128)
            finally:
                jia.close()
                yi.close()

    def test_crash_after_target_wal_completes_wholesale(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("crash", d, "after_target_wal")
            self.assertEqual(proc.returncode, 96, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertIsNone(jia.get(key))
                    self.assertEqual(yi.get(key), f"P{i}".encode() * 128)
            finally:
                jia.close()
                yi.close()

    def test_crash_after_apply_completes_wholesale(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("crash", d, "after_apply")
            self.assertEqual(proc.returncode, 96, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertIsNone(jia.get(key))
                    self.assertEqual(yi.get(key), f"P{i}".encode() * 128)
            finally:
                jia.close()
                yi.close()

    def test_torn_done_record_never_happened(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("torn-done", d)
            self.assertEqual(proc.returncode, 97, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                # The half-written commit record left no trace anywhere.
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertEqual(jia.get(key), f"P{i}".encode() * 128)
                    self.assertIsNone(yi.get(key))
                # And a fresh handover proceeds normally afterwards.
                jia.handover(yi, [b"pack:1"])
                self.assertIsNone(jia.get(b"pack:1"))
                self.assertEqual(yi.get(b"pack:1"), b"P1" * 128)
            finally:
                jia.close()
                yi.close()

    def test_confirmed_handover_survives_and_torn_txn_is_excluded(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("torn-after", d)
            self.assertEqual(proc.returncode, 98, proc.stderr)
            jia, yi = self._open_pair_dirs(d)
            try:
                # The confirmed handover is preserved...
                for i in range(1, 4):
                    key = f"pack:{i}".encode()
                    self.assertIsNone(jia.get(key))
                    self.assertEqual(yi.get(key), f"P{i}".encode() * 128)
                # ...while the torn final normal transaction is excluded
                # as a whole.
                self.assertIsNone(yi.get(b"yi:torn"))
                self.assertIsNone(yi.get(b"yi:torn2"))
                # The branch keeps accepting writes after the repair.
                yi.put(b"yi:after", b"ok")
                yi.merge()
                self.assertEqual(yi.get(b"yi:after"), b"ok")
            finally:
                jia.close()
                yi.close()

    def test_staggered_recovery_of_the_two_stations(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("staggered", d)
            self.assertEqual(proc.returncode, 96, proc.stderr)

            # The source station comes online first, completely alone:
            # it reads its own handover outcome, commits new normal
            # writes and merges without the other side ever being opened.
            jia = MVCCStore.open(os.path.join(d, "branches", "jia"))
            for i in range(1, 4):
                self.assertIsNone(jia.get(f"pack:{i}".encode()))
            jia.put(b"jia:new", b"1")
            jia.merge()
            jia.close()

            # The target station comes online later, also alone.
            yi = MVCCStore.open(os.path.join(d, "branches", "yi"))
            for i in range(1, 4):
                self.assertEqual(yi.get(f"pack:{i}".encode()), f"P{i}".encode() * 128)
            yi.put(b"yi:new", b"2")
            yi.merge()
            yi.close()

            # Next process start: the other side opens first this time and
            # still reads the same round's corresponding result.
            yi = MVCCStore.open(os.path.join(d, "branches", "yi"))
            self.assertEqual(yi.get(b"pack:1"), b"P1" * 128)
            self.assertEqual(yi.get(b"yi:new"), b"2")
            yi.close()
            jia = MVCCStore.open(os.path.join(d, "branches", "jia"))
            self.assertIsNone(jia.get(b"pack:1"))
            self.assertEqual(jia.get(b"jia:new"), b"1")

            # Both sides continue handing groups over.
            yi = MVCCStore.open(os.path.join(d, "branches", "yi"))
            result = yi.handover(jia, [b"pack:1", b"pack:2"])
            self.assertEqual(set(result.keys), {b"pack:1", b"pack:2"})
            self.assertEqual(jia.get(b"pack:1"), b"P1" * 128)
            self.assertIsNone(yi.get(b"pack:1"))
            jia.close()
            yi.close()

            # Once both sides confirmed, the coordinator log is empty.
            log_path = os.path.join(d, HANDOVER_LOG_NAME)
            if os.path.exists(log_path):
                records, _ = _scan_coordinator_log(log_path)
                self.assertEqual(records, [])

    def test_no_double_rollforward_after_merge_and_reopen(self):
        # A branch that already recovered its side must never re-apply the
        # same handover after a merge, even while the coordinator record
        # still waits for the other station.
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("crash", d, "after_done")
            self.assertEqual(proc.returncode, 96, proc.stderr)

            jia = MVCCStore.open(os.path.join(d, "branches", "jia"))
            self.assertIsNone(jia.get(b"pack:1"))  # rolled forward
            jia.put(b"pack:1", b"restored")  # the key is reused afterwards
            jia.merge()  # the applied-handover ledger rides the layer
            jia.close()

            jia = MVCCStore.open(os.path.join(d, "branches", "jia"))
            # A second roll-forward would clobber the restored value.
            self.assertEqual(jia.get(b"pack:1"), b"restored")
            jia.close()

            yi = MVCCStore.open(os.path.join(d, "branches", "yi"))
            self.assertEqual(yi.get(b"pack:1"), b"P1" * 128)
            yi.merge()
            yi.close()
            yi = MVCCStore.open(os.path.join(d, "branches", "yi"))
            self.assertEqual(yi.get(b"pack:1"), b"P1" * 128)
            yi.close()


if __name__ == "__main__":
    unittest.main()
