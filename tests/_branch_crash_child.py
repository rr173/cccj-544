"""Child process for named-branch crash/interleave tests.

Modes:

* ``create-crash <work_dir> <name> <hook_point>``
    Populates the working library, then calls ``create_branch`` with
    ``IGNISDB_CRASH_BRANCH=<hook_point>`` set by the parent.  The engine
    exits abruptly (code 92) at the requested publication point.

* ``fleet-torn <work_dir>``
    Opens a working library plus two named branches, commits confirmed
    batches in all three, hand-appends a *torn* final batch to one branch's
    WAL and a complete-but-unconfirmed batch to another, then exits
    abruptly (code 93) without cleanly closing anything.

The parent reopens the directory by branch name and verifies the durability
rules.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import (  # noqa: E402
    MVCCStore,
    _pack_frame,
    FRAME_PUT,
    FRAME_DEL,
    FRAME_COMMIT,
)


def mode_create_crash(work_dir: str, name: str, hook: str) -> None:
    os.environ["IGNISDB_CRASH_BRANCH"] = hook
    work = MVCCStore.open(work_dir)
    work.put(b"sample_rate", b"25600")
    work.put(b"filter_cutoff", b"400")
    # A large, never-read-before fork-space key.
    work.put(b"pack:never-read", b"low-" + b"x" * 4096)
    work.merge()  # organised point -> branch reuses the immutable snapshot
    work.create_branch(name)
    # Reaching here means the hook did not fire.
    print(f"branch crash hook {hook} did not fire", file=sys.stderr)
    work.close()
    sys.exit(2)


def mode_fleet_torn(work_dir: str) -> None:
    work = MVCCStore.open(work_dir)
    work.put(b"work:param", b"work-value")
    with work.begin() as txn:
        txn.put(b"work:batch-a", b"wa")
        txn.put(b"work:batch-b", b"wb")

    jia = work.create_branch("jia")
    yi = work.create_branch("yi")

    # Confirmed batches in every library (callers got success).
    jia.put(b"jia:param", b"jia-low")
    with jia.begin() as txn:
        txn.put(b"jia:batch", b"j1")
        txn.delete(b"jia:param")  # jia deletes its own parameter
    yi.put(b"yi:param", b"yi-high")

    # Half-written final batch in jia's WAL: two complete data frames and
    # only the first half of the COMMIT frame.
    raw = _pack_frame(FRAME_PUT, 100, b"jia:torn", b"torn-value")
    raw += _pack_frame(FRAME_DEL, 100, b"jia:batch", b"")
    commit = _pack_frame(FRAME_COMMIT, 100)
    raw += commit[: len(commit) // 2]
    jia._debug_append_torn(raw)

    # A fully flushed batch whose confirmation was lost in yi: complete
    # frames + COMMIT, appended straight to the WAL.
    complete = _pack_frame(FRAME_PUT, 200, b"yi:lost-reply", b"whole-batch")
    complete += _pack_frame(FRAME_COMMIT, 200)
    with open(os.path.join(yi.data_dir, "wal.log"), "ab") as f:
        f.write(complete)
        f.flush()
        os.fsync(f.fileno())

    # Abrupt exit: nothing is closed, the torn tail is the last bytes of
    # jia's WAL.
    os._exit(93)


def main() -> None:
    mode = sys.argv[1]
    if mode == "create-crash":
        mode_create_crash(sys.argv[2], sys.argv[3], sys.argv[4])
    elif mode == "fleet-torn":
        mode_fleet_torn(sys.argv[2])
    else:
        raise SystemExit(f"unknown mode {mode!r}")


if __name__ == "__main__":
    main()
