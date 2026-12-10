"""Named-branch disk-budget acceptance scenario.

Mirrors the specification's quantitative end-to-end check:

* the working library is first organised (one merge) and holds 128
  independent 256 KiB random parameter packs (32 MiB logical);
* two named branches are derived from that organised point -- branch initial
  state is the whole key space at the fork commit point, including keys
  never read;
* the working library and each branch replace four packs with freshly
  generated independent 256 KiB random data;
* each of the three libraries completes one merge;
* the total disk blocks allocated to the three libraries may grow by at
  most 8 MiB versus the pre-branch baseline -- counting blocks of files
  that were unlinked but are still open;
* after closing and reopening all three by name, every library still holds
  its own committed packs.

The three libraries live on one local Linux filesystem (the data root is
chosen on the same local disk as the workspace).  Run:

    python -I benchmarks/branch_budget.py [data_root]

Exit code 0 means every assertion (including the 8 MiB budget under several
accounting methods) held.
"""

import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb import MVCCStore  # noqa: E402
from ignisdb.txn import allocated_bytes, unique_allocated_bytes  # noqa: E402

PACK_COUNT = 128
PACK_SIZE = 256 * 1024
REPLACEMENTS = 4
BUDGET = 8 * 1024 * 1024

WORK_NAME = "work"
BRANCH_A = "jia"
BRANCH_B = "yi"


def pack_key(i: int) -> bytes:
    return f"pack:{i:04d}".encode()


def pick_local_root() -> str:
    explicit = os.environ.get("IGNIS_BRANCH_BUDGET_ROOT")
    if explicit:
        os.makedirs(explicit, exist_ok=True)
        return explicit
    # Prefer the workspace mount: in the task image /workspace is the local
    # ext4 disk while /tmp may be an overlay.  Fall back to the system temp.
    for candidate in ("/workspace", tempfile.gettempdir()):
        try:
            probe = tempfile.mkdtemp(prefix=".branch-budget-probe-", dir=candidate)
            os.rmdir(probe)
            return candidate
        except OSError:
            continue
    return tempfile.gettempdir()


def main() -> int:
    base_disk = pick_local_root()
    root = tempfile.mkdtemp(prefix="ignis-branch-budget-", dir=base_disk)
    work_dir = os.path.join(root, WORK_NAME)
    print(f"data root (local disk): {root}")
    print(f"filesystem device      : {os.stat(root).st_dev}")

    original: dict[int, bytes] = {}
    replaced: dict[str, dict[int, bytes]] = {
        WORK_NAME: {},
        BRANCH_A: {},
        BRANCH_B: {},
    }
    t0 = time.time()

    try:
        # -- 1. Organised working library with 128 random packs ---------------
        work = MVCCStore.open(work_dir)
        for i in range(PACK_COUNT):
            data = os.urandom(PACK_SIZE)
            original[i] = data
            work.put(pack_key(i), data)
        work.merge()  # "already organised" baseline
        baseline_store = work.disk_usage()
        baseline_tree = allocated_bytes(root)
        baseline_unique = unique_allocated_bytes(root)
        print(
            f"baseline after organize: store={baseline_store/1048576:6.2f} MiB "
            f"tree={baseline_tree/1048576:6.2f} MiB "
            f"unique={baseline_unique/1048576:6.2f} MiB"
        )

        # -- 2. Derive two named branches at the organised commit point -------
        jia = work.create_branch(BRANCH_A)
        yi = work.create_branch(BRANCH_B)
        assert work.list_branches() == [BRANCH_A, BRANCH_B]
        # Whole key space is present in each branch, even unread keys.
        for i in (0, 1, 63, 127):
            assert jia.get(pack_key(i)) == original[i]
            assert yi.get(pack_key(i)) == original[i]

        after_create_tree = allocated_bytes(root)
        print(
            f"after branch creation : tree={after_create_tree/1048576:6.2f} MiB "
            f"(delta {(after_create_tree - baseline_tree)/1048576:+.3f} MiB)"
        )

        # -- 3. Each library replaces four packs with fresh random data -------
        stores = {WORK_NAME: work, BRANCH_A: jia, BRANCH_B: yi}
        index_plan = {
            WORK_NAME: [0, 1, 2, 3],
            BRANCH_A: [4, 5, 6, 7],
            BRANCH_B: [8, 9, 10, 11],
        }
        for name, idxs in index_plan.items():
            db = stores[name]
            new_values = {i: os.urandom(PACK_SIZE) for i in idxs}
            replaced[name] = new_values
            with db.begin() as txn:
                for i in idxs:
                    txn.put(pack_key(i), new_values[i])
            # Read back through a fresh view inside the same process.
            for i in idxs:
                assert db.get(pack_key(i)) == new_values[i]

        # -- 4. Each library completes one merge ------------------------------
        # Merge the branches first, then the work library; the others keep
        # serving reads and commits throughout (separate locks/directories).
        jia.merge()
        yi.merge()
        work.merge()

        used_store_sum = sum(s.disk_usage() for s in (work, jia, yi))
        used_tree = allocated_bytes(root)
        used_unique = unique_allocated_bytes(root)
        print(
            f"after all merges      : sum(store)={used_store_sum/1048576:6.2f} MiB "
            f"tree={used_tree/1048576:6.2f} MiB unique={used_unique/1048576:6.2f} MiB"
        )
        for name, db in stores.items():
            print(f"  {name:5s} disk_usage={db.disk_usage()/1048576:6.3f} MiB")

        growth_store = used_store_sum - baseline_store
        growth_tree = used_tree - baseline_tree
        growth_unique = used_unique - baseline_unique
        print(
            f"growth vs pre-branch  : sum(store)={growth_store/1048576:+.3f} MiB "
            f"tree={growth_tree/1048576:+.3f} MiB "
            f"unique={growth_unique/1048576:+.3f} MiB   budget=8.000 MiB"
        )

        failures = []
        for metric, growth in (
            ("sum(disk_usage)", growth_store),
            ("tree st_blocks", growth_tree),
            ("unique inodes", growth_unique),
        ):
            if growth > BUDGET:
                failures.append(f"{metric} growth {growth} exceeds {BUDGET}")
        if failures:
            for f in failures:
                print("BUDGET FAIL:", f)

        # Logical contents before reopen.
        _verify_contents(stores, original, replaced)

        # -- 5. Close all and reopen by name ----------------------------------
        jia.close()
        yi.close()
        work.close()

        work2 = MVCCStore.open(work_dir)
        jia2 = work2.open_branch(BRANCH_A)
        yi2 = MVCCStore.open_branch(work_dir, BRANCH_B)
        reopened = {WORK_NAME: work2, BRANCH_A: jia2, BRANCH_B: yi2}
        _verify_contents(reopened, original, replaced)

        reopen_store_sum = sum(s.disk_usage() for s in (work2, jia2, yi2))
        reopen_tree = allocated_bytes(root)
        print(
            f"after reopen          : sum(store)={reopen_store_sum/1048576:6.2f} MiB "
            f"tree={reopen_tree/1048576:6.2f} MiB "
            f"growth(tree)={(reopen_tree - baseline_tree)/1048576:+.3f} MiB"
        )
        if reopen_tree - baseline_tree > BUDGET:
            failures.append("post-reopen tree growth exceeds budget")

        # A brand-new read transaction in each reopened library sees exactly
        # that library's committed parameter packs (lazy first reads too).
        for name, db in reopened.items():
            txn = db.begin()
            try:
                for i in range(PACK_COUNT):
                    expected = replaced[name].get(i, original[i])
                    assert txn.get(pack_key(i)) == expected, (name, i)
            finally:
                txn.abort()

        for db in reopened.values():
            db.close()

        elapsed = time.time() - t0
        if failures:
            print("RESULT: FAIL")
            for f in failures:
                print(" -", f)
            return 1
        print(f"RESULT: PASS in {elapsed:.1f}s — all three libraries retain "
              f"their committed packs and disk growth stays within 8 MiB")
        return 0
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _verify_contents(stores, original, replaced):
    for name, db in stores.items():
        changed = replaced[name]
        for i in range(PACK_COUNT):
            expected = changed.get(i, original[i])
            got = db.get(pack_key(i))
            assert got == expected, f"{name} pack {i} mismatch"
        # Spot-check sizes to make sure random payloads round-trip fully.
        for i in list(changed)[:1] + [0, 64, 127]:
            v = db.get(pack_key(i))
            assert v is not None and len(v) == PACK_SIZE, (name, i, None if v is None else len(v))


if __name__ == "__main__":
    sys.exit(main())
