"""Tests for named branches: creation, name-based reopen, independence,
merge/view semantics, crash recovery and the three-library disk budget.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb import (  # noqa: E402
    MVCCStore,
    ConflictError,
    BranchNotFound,
)
from ignisdb.txn import allocated_bytes, unique_allocated_bytes  # noqa: E402

CHILD = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_branch_crash_child.py")
WORK = "work"
JIA = "jia"
YI = "yi"


def local_disk_dir() -> str:
    """A writable local filesystem directory for the budget scenario."""
    env = os.environ.get("IGNIS_TEST_DISK_DIR")
    if env and os.path.isdir(env) and os.access(env, os.W_OK):
        return env
    if os.path.isdir("/workspace") and os.access("/workspace", os.W_OK):
        return "/workspace"
    return tempfile.gettempdir()


class BranchNarrativeTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.work = MVCCStore.open(self.dir)

    def tearDown(self):
        for db in (getattr(self, "jia", None), getattr(self, "yi", None), self.work):
            try:
                db.close()
            except Exception:
                pass
        self._tmp.cleanup()

    def test_low_and_high_branches_pin_their_commit_points(self):
        # Low-frequency committed point, plus a key nobody reads until later.
        self.work.put(b"sample_rate", b"25600")
        self.work.put(b"filter_cutoff", b"400")
        self.work.put(b"latent:param", b"low-latent")

        low_view = self.work.begin()
        self.assertEqual(low_view.get(b"sample_rate"), b"25600")

        jia = self.work.create_branch(JIA)
        self.jia = jia
        self.assertEqual(jia.get(b"sample_rate"), b"25600")
        self.assertEqual(jia.get(b"filter_cutoff"), b"400")
        # Whole key space at fork time, including a key first read now.
        self.assertEqual(jia.get(b"latent:param"), b"low-latent")

        # Raise the sampling frequency in the working library.
        self.work.put(b"sample_rate", b"51200")
        self.work.put(b"filter_cutoff", b"900")

        yi = self.work.create_branch(YI)
        self.yi = yi
        self.assertEqual(yi.get(b"sample_rate"), b"51200")
        self.assertEqual(yi.get(b"filter_cutoff"), b"900")
        self.assertEqual(yi.get(b"latent:param"), b"low-latent")

        # 甲 remains pinned to the low point; the pre-raise read view too.
        self.assertEqual(jia.get(b"sample_rate"), b"25600")
        self.assertEqual(jia.get(b"filter_cutoff"), b"400")
        self.assertEqual(low_view.get(b"sample_rate"), b"25600")
        low_view.abort()

        # 甲 deletes a parameter; 乙 writes a different value; both continue.
        self.assertTrue(jia.delete(b"filter_cutoff"))
        self.assertIsNone(jia.get(b"filter_cutoff"))
        jia.put(b"sample_rate", b"12800")
        yi.put(b"sample_rate", b"102400")
        yi.put(b"experiment", b"yi-only")

        # The working library is untouched by either branch.
        self.assertEqual(self.work.get(b"sample_rate"), b"51200")
        self.assertEqual(self.work.get(b"filter_cutoff"), b"900")
        self.assertIsNone(self.work.get(b"experiment"))
        self.assertEqual(self.work.get(b"latent:param"), b"low-latent")

        # Each branch keeps its own result.
        self.assertEqual(jia.get(b"sample_rate"), b"12800")
        self.assertIsNone(jia.get(b"filter_cutoff"))
        self.assertEqual(yi.get(b"sample_rate"), b"102400")
        self.assertEqual(yi.get(b"filter_cutoff"), b"900")
        self.assertEqual(yi.get(b"experiment"), b"yi-only")

        # Branches support the full transaction/savepoint interface.
        with jia.begin() as txn:
            txn.put(b"txn-key", b"jia-txn")
            sp = txn.savepoint("sp")
            txn.put(b"txn-key", b"tentative")
            txn.rollback(sp)
        self.assertEqual(jia.get(b"txn-key"), b"jia-txn")

    def test_branch_without_prior_merge_captures_wal_state(self):
        # No merge anywhere: the fork base is materialised from WAL state.
        for i in range(20):
            self.work.put(f"k:{i}".encode(), f"v:{i}".encode())
        self.assertIsNone(self.work.get(b"never:read"))
        self.work.put(b"never:read", b"secret")
        jia = self.work.create_branch("raw-fork")
        self.jia = jia
        for i in range(20):
            self.assertEqual(jia.get(f"k:{i}".encode()), f"v:{i}".encode())
        self.assertEqual(jia.get(b"never:read"), b"secret")
        jia.put(b"after-fork", b"1")

    def test_name_based_reopen_after_process_restart(self):
        jia = self.work.create_branch(JIA)
        self.jia = jia
        jia.put(b"branch-only", b"alive")
        jia.close()
        self.work.close()

        # Reopen the working library the normal way, then reopen by name.
        work2 = MVCCStore.open(self.dir)
        self.work = work2
        self.assertEqual(work2.list_branches(), [JIA])
        self.assertTrue(work2.branch_exists(JIA))
        jia2 = work2.open_branch(JIA)
        self.jia = jia2
        self.assertEqual(jia2.get(b"branch-only"), b"alive")
        jia2.put(b"continued", b"yes")
        jia2.close()

        # Class/directory style and module-level helpers.
        jia3 = MVCCStore.open_branch(self.dir, JIA)
        self.jia = jia3
        self.assertEqual(jia3.get(b"continued"), b"yes")
        jia3.close()

        import ignisdb

        self.assertEqual(ignisdb.list_branches(self.dir), [JIA])
        jia4 = ignisdb.open_branch(self.dir, JIA)
        self.jia = jia4
        self.assertEqual(jia4.get(b"continued"), b"yes")
        jia4.close()

        # The branches mapping view supports common access patterns.
        view = work2.branches
        self.assertEqual(list(view), [JIA])
        self.assertEqual(len(view), 1)
        self.assertIn(JIA, view)
        view_store = view[JIA]
        self.assertEqual(view_store.get(b"branch-only"), b"alive")
        self.assertEqual(view.get("missing"), None)
        view_store.close()

        with self.assertRaises(BranchNotFound):
            work2.open_branch("does-not-exist")
        with self.assertRaises(BranchNotFound):
            MVCCStore.open_branch(self.dir, "ghost")

    def test_branch_delete_of_fork_base_key_survives_merge_and_reopen(self):
        # The key lives in the parent's organised full snapshot that the
        # branch references in place; the branch's delta merge must carry the
        # tombstone or reopen would resurrect the key from the shared base.
        self.work.put(b"base-key", b"base-val")
        self.work.merge()
        jia = self.work.create_branch("del-branch")
        self.addCleanup(jia.close)
        self.assertEqual(jia.get(b"base-key"), b"base-val")
        jia.delete(b"base-key")
        jia.put(b"new-key", b"new-val")
        jia.merge()
        self.assertIsNone(jia.get(b"base-key"))
        self.assertEqual(jia.get(b"new-key"), b"new-val")
        jia.close()

        jia2 = self.work.open_branch("del-branch")
        self.addCleanup(jia2.close)
        self.assertIsNone(jia2.get(b"base-key"))
        self.assertEqual(jia2.get(b"new-key"), b"new-val")
        # The working library still owns its copy.
        self.assertEqual(self.work.get(b"base-key"), b"base-val")

    def test_invalid_branch_names_rejected(self):
        for bad in ("", "a/b", "a\\b", "..", ".", "x\x00y"):
            with self.assertRaises((ValueError, TypeError)):
                self.work.create_branch(bad)
        self.assertEqual(self.work.list_branches(), [])

    def test_duplicate_create_returns_confirmed_branch(self):
        b1 = self.work.create_branch(JIA)
        self.jia = b1
        b1.put(b"k", b"v")
        b1.close()
        # Ambiguous-reply retry: creating the same name reopens the branch.
        b2 = self.work.create_branch(JIA)
        self.jia = b2
        self.assertEqual(b2.get(b"k"), b"v")


class BranchIsolationTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.work = MVCCStore.open(self.dir)
        self.jia = self.work.create_branch(JIA)
        self.yi = self.work.create_branch(YI)

    def tearDown(self):
        for db in (self.jia, self.yi, self.work):
            db.close()
        self._tmp.cleanup()

    def test_conflicts_are_local_to_each_library(self):
        self.work.put(b"shared-key", b"work-v0")
        # Branch forks before the parent write; the branch has its own copy.
        jia2 = self.work.create_branch("jia2")
        self.addCleanup(jia2.close)
        jtxn = jia2.begin()
        self.assertEqual(jtxn.get(b"shared-key"), b"work-v0")

        # The working library writes the same logical key concurrently.
        self.work.put(b"shared-key", b"work-v1")
        self.yi.put(b"shared-key", b"yi-v1")

        # No cross-library conflict: the branch transaction commits.
        jtxn.put(b"jia-only", b"1")
        jtxn.commit()
        self.assertEqual(jia2.get(b"shared-key"), b"work-v0")
        self.assertEqual(jia2.get(b"jia-only"), b"1")
        self.assertEqual(self.work.get(b"shared-key"), b"work-v1")
        self.assertEqual(self.yi.get(b"shared-key"), b"yi-v1")

        # Inside the branch, first-committer-wins still applies.
        reader = jia2.begin()
        self.assertEqual(reader.get(b"jia-only"), b"1")
        jia2.put(b"jia-only", b"2")
        with self.assertRaises(ConflictError):
            reader.put(b"other", b"x")
            reader.commit()
        reader.abort()
        self.assertEqual(jia2.get(b"jia-only"), b"2")

    def test_disjoint_branch_writers_commit_independently(self):
        t1 = self.jia.begin()
        t2 = self.yi.begin()
        t1.put(b"a", b"jia")
        t2.put(b"a", b"yi")  # same key name, different library
        t1.commit()
        t2.commit()
        self.assertEqual(self.jia.get(b"a"), b"jia")
        self.assertEqual(self.yi.get(b"a"), b"yi")
        self.assertIsNone(self.work.get(b"a"))


class BranchMergeViewTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.work = MVCCStore.open(self.dir)
        self.jia = self.work.create_branch(JIA)
        self.yi = self.work.create_branch(YI)

    def tearDown(self):
        for db in (self.jia, self.yi, self.work):
            db.close()
        self._tmp.cleanup()

    def test_two_views_keep_values_across_branch_merges(self):
        self.jia.put(b"hot", b"h0")
        early = self.jia.begin()
        self.assertEqual(early.get(b"hot"), b"h0")
        for i in range(1, 6):
            self.jia.put(b"hot", f"h{i}".encode())
        mid = self.jia.begin()
        self.assertEqual(mid.get(b"hot"), b"h5")
        for i in range(6, 11):
            self.jia.put(b"hot", f"h{i}".encode())

        self.jia.merge()
        self.assertEqual(early.get(b"hot"), b"h0")
        self.assertEqual(mid.get(b"hot"), b"h5")
        self.assertEqual(self.jia.get(b"hot"), b"h10")

        self.jia.merge()  # second merge with the same views open
        self.assertEqual(early.get(b"hot"), b"h0")
        self.assertEqual(mid.get(b"hot"), b"h5")
        self.assertEqual(self.jia.begin().get(b"hot"), b"h10")
        early.abort()
        mid.abort()
        self.jia.merge()

        # Survives reopen by name after branch merges.
        self.jia.close()
        jia2 = self.work.open_branch(JIA)
        self.jia = jia2
        self.assertEqual(jia2.get(b"hot"), b"h10")
        jia2.merge()
        self.assertEqual(jia2.get(b"hot"), b"h10")

    def test_other_libraries_keep_committing_while_one_merges(self):
        import threading

        for i in range(64):
            self.jia.put(f"cold:{i}".encode(), os.urandom(4096))
        self.jia.put(b"hot", b"before")
        view = self.jia.begin()
        self.assertEqual(view.get(b"hot"), b"before")

        fired = threading.Event()
        errors = []

        def commit_elsewhere():
            try:
                fired.wait(5)
                for i in range(20):
                    self.work.put(f"work-during:{i}".encode(), f"w{i}".encode())
                    self.yi.put(f"yi-during:{i}".encode(), f"y{i}".encode())
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t = threading.Thread(target=commit_elsewhere)
        t.start()
        old_hook = self.jia._crash_hook

        def hook(point):
            if point == "snapshot_durable":
                fired.set()
            old_hook(point)

        self.jia._crash_hook = hook
        self.jia.merge()
        self.jia._crash_hook = old_hook
        t.join(10)
        self.assertEqual(errors, [])
        self.assertFalse(t.is_alive())

        self.assertEqual(view.get(b"hot"), b"before")
        self.assertEqual(self.jia.get(b"hot"), b"before")
        for i in range(20):
            self.assertEqual(self.work.get(f"work-during:{i}".encode()), f"w{i}".encode())
            self.assertEqual(self.yi.get(f"yi-during:{i}".encode()), f"y{i}".encode())
        view.abort()

        # Everything survives a full reopen by name.
        self.jia.close()
        self.yi.close()
        self.work.close()
        work2 = MVCCStore.open(self.dir)
        jia2 = work2.open_branch(JIA)
        yi2 = work2.open_branch(YI)
        self.assertEqual(jia2.get(b"hot"), b"before")
        for i in range(64):
            self.assertIsNotNone(jia2.get(f"cold:{i}".encode()))
        for i in range(20):
            self.assertEqual(yi2.get(f"yi-during:{i}".encode()), f"y{i}".encode())
            self.assertEqual(work2.get(f"work-during:{i}".encode()), f"w{i}".encode())
        jia2.close()
        yi2.close()
        work2.close()


class BranchCrashChildTest(unittest.TestCase):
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

    def test_create_crash_after_registry_publishes_complete_branch(self):
        d = tempfile.mkdtemp(prefix="ignis-branch-crash-", dir=local_disk_dir())
        self.addCleanup(shutil.rmtree, d, True)
        proc = self._run_child("create-crash", d, JIA, "after_registry")
        self.assertEqual(proc.returncode, 92, proc.stderr)

        work = MVCCStore.open(d)
        try:
            self.assertIn(JIA, work.list_branches())
            jia = work.open_branch(JIA)
            self.addCleanup(jia.close)
            self.assertEqual(jia.get(b"sample_rate"), b"25600")
            self.assertEqual(jia.get(b"filter_cutoff"), b"400")
            latent = jia.get(b"pack:never-read")
            self.assertIsNotNone(latent)
            self.assertEqual(len(latent), 4 + 4096)
            # The confirmed branch keeps working and merging.
            jia.put(b"post_crash", b"ok")
            jia.merge()
            self.assertEqual(jia.get(b"post_crash"), b"ok")
            jia.close()
        finally:
            work.close()

        # Reopen through the class/directory API.
        jia2 = MVCCStore.open_branch(d, JIA)
        self.assertEqual(jia2.get(b"post_crash"), b"ok")
        self.assertEqual(jia2.get(b"sample_rate"), b"25600")
        jia2.close()

    def test_create_crash_before_registry_means_no_name(self):
        d = tempfile.mkdtemp(prefix="ignis-branch-crash-", dir=local_disk_dir())
        self.addCleanup(shutil.rmtree, d, True)
        proc = self._run_child("create-crash", d, JIA, "after_branch_dir")
        self.assertEqual(proc.returncode, 92, proc.stderr)

        work = MVCCStore.open(d)
        try:
            self.assertEqual(work.list_branches(), [])
            with self.assertRaises(BranchNotFound):
                work.open_branch(JIA)
            # The name can be created afterwards; the orphan tree is replaced.
            jia = work.create_branch(JIA)
            self.assertEqual(jia.get(b"sample_rate"), b"25600")
            self.assertEqual(jia.get(b"pack:never-read"), b"low-" + b"x" * 4096)
            jia.close()
        finally:
            work.close()

    def test_fleet_torn_wal_and_lost_reply_recover_by_name(self):
        d = tempfile.mkdtemp(prefix="ignis-fleet-crash-", dir=local_disk_dir())
        self.addCleanup(shutil.rmtree, d, True)
        proc = self._run_child("fleet-torn", d)
        self.assertEqual(proc.returncode, 93, proc.stderr)

        work = MVCCStore.open(d)
        try:
            self.assertEqual(work.get(b"work:param"), b"work-value")
            self.assertEqual(work.get(b"work:batch-a"), b"wa")
            self.assertEqual(work.get(b"work:batch-b"), b"wb")

            jia = work.open_branch(JIA)
            # Confirmed batches survived; the committed deletion is present.
            self.assertIsNone(jia.get(b"jia:param"))
            self.assertEqual(jia.get(b"jia:batch"), b"j1")
            # The half-written final batch appears nowhere.
            self.assertIsNone(jia.get(b"jia:torn"))
            # Recovery repaired the torn tail; new writes and a merge work.
            jia.put(b"after_torn", b"recovered")
            jia.merge()
            self.assertEqual(jia.get(b"after_torn"), b"recovered")
            jia.close()

            yi = MVCCStore.open_branch(d, YI)
            self.assertEqual(yi.get(b"yi:param"), b"yi-high")
            # The fully flushed batch whose reply was lost applies whole.
            self.assertEqual(yi.get(b"yi:lost-reply"), b"whole-batch")
            yi.close()
        finally:
            work.close()

        # Final reopen of all three by name preserves every confirmed batch.
        work2 = MVCCStore.open(d)
        try:
            jia2 = work2.open_branch(JIA)
            yi2 = work2.open_branch(YI)
            self.assertEqual(jia2.get(b"jia:batch"), b"j1")
            self.assertIsNone(jia2.get(b"jia:torn"))
            # The committed deletion survived the post-crash delta merge.
            self.assertIsNone(jia2.get(b"jia:param"))
            self.assertEqual(jia2.get(b"after_torn"), b"recovered")
            self.assertEqual(yi2.get(b"yi:lost-reply"), b"whole-batch")
            self.assertEqual(work2.get(b"work:batch-a"), b"wa")
            jia2.close()
            yi2.close()
        finally:
            work2.close()


class BranchDiskBudgetTest(unittest.TestCase):
    PACK_COUNT = 128
    PACK_SIZE = 256 * 1024
    BUDGET = 8 * 1024 * 1024

    def test_three_libraries_grow_at_most_8mib_after_merge_and_reopen(self):
        root = tempfile.mkdtemp(prefix="ignis-branch-budget-test-", dir=local_disk_dir())
        self.addCleanup(shutil.rmtree, root, True)
        work_dir = os.path.join(root, WORK)

        original = {}
        work = MVCCStore.open(work_dir)
        for i in range(self.PACK_COUNT):
            data = os.urandom(self.PACK_SIZE)
            original[i] = data
            work.put(f"pack:{i:04d}".encode(), data)
        work.merge()
        baseline_store = work.disk_usage()
        baseline_tree = allocated_bytes(root)

        jia = work.create_branch(JIA)
        yi = work.create_branch(YI)

        plans = {
            work: ([0, 1, 2, 3], {}),
            jia: ([4, 5, 6, 7], {}),
            yi: ([8, 9, 10, 11], {}),
        }
        replaced = {}
        for db, (idxs, _) in plans.items():
            values = {i: os.urandom(self.PACK_SIZE) for i in idxs}
            replaced[db] = values
            with db.begin() as txn:
                for i in idxs:
                    txn.put(f"pack:{i:04d}".encode(), values[i])

        jia.merge()
        yi.merge()
        work.merge()

        used_sum = work.disk_usage() + jia.disk_usage() + yi.disk_usage()
        used_tree = allocated_bytes(root)
        used_unique = unique_allocated_bytes(root)

        self.assertLessEqual(
            used_sum - baseline_store,
            self.BUDGET,
            f"sum(disk_usage) growth {used_sum - baseline_store} > {self.BUDGET}",
        )
        self.assertLessEqual(
            used_tree - baseline_tree,
            self.BUDGET,
            f"tree growth {used_tree - baseline_tree} > {self.BUDGET}",
        )
        self.assertLessEqual(
            used_unique - baseline_tree,
            self.BUDGET,
            f"unique growth {used_unique - baseline_tree} > {self.BUDGET}",
        )

        for db, values in replaced.items():
            for i, val in values.items():
                self.assertEqual(db.get(f"pack:{i:04d}".encode()), val)
        for i in (0, 64, 127):
            self.assertEqual(work.get(f"pack:{i:04d}".encode()), original[i] if i not in (0, 1, 2, 3) else replaced[work][i])
            self.assertEqual(jia.get(f"pack:{i:04d}".encode()), original[i] if i not in (4, 5, 6, 7) else replaced[jia][i])
            self.assertEqual(yi.get(f"pack:{i:04d}".encode()), original[i] if i not in (8, 9, 10, 11) else replaced[yi][i])

        jia.close()
        yi.close()
        work.close()

        work2 = MVCCStore.open(work_dir)
        jia2 = work2.open_branch(JIA)
        yi2 = MVCCStore.open_branch(work_dir, YI)
        try:
            for db, values in replaced.items():
                reopened = {work: work2, jia: jia2, yi: yi2}[db]
                for i in range(self.PACK_COUNT):
                    expected = values.get(i, original[i])
                    self.assertEqual(
                        reopened.get(f"pack:{i:04d}".encode()), expected,
                        f"reopened library lost pack {i}",
                    )
            post_tree = allocated_bytes(root)
            self.assertLessEqual(post_tree - baseline_tree, self.BUDGET)
        finally:
            jia2.close()
            yi2.close()
            work2.close()


if __name__ == "__main__":
    unittest.main()
