"""Child process for branch-handover crash/interleave tests.

Modes:

* ``crash <work_dir> <hook_point>``
    Populates a working library and two named branches, then runs a
    handover with ``IGNISDB_CRASH_HANDOVER=<hook_point>`` so the process
    exits abruptly (code 96) at the requested point of the commit
    protocol.  The parent verifies both branches recover uniformly: the
    whole handover is in effect, or none of it.

* ``torn-done <work_dir>``
    Populates both branches, then hand-appends a *torn* DONE record (half
    of a coordinator frame, no valid CRC) to the coordinator log and exits
    abruptly (code 97).  The parent verifies the half-written handover
    uniformly never happened and later handovers still work.

* ``torn-after <work_dir>``
    Runs a fully confirmed handover, then hand-appends a torn *normal*
    transaction batch to the target branch's WAL and exits abruptly
    (code 98).  The parent verifies the confirmed handover survived and
    the torn normal transaction is excluded wholesale.

* ``staggered <work_dir>``
    Runs a handover that crashes (code 96) after the source branch's WAL
    batch is durable but before the target's.  The parent then brings the
    two stations online one at a time, each completely alone.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import (  # noqa: E402
    MVCCStore,
    HANDOVER_LOG_NAME,
    _pack_frame,
    _b64,
    FRAME_HANDOVER,
    FRAME_PUT,
    FRAME_COMMIT,
)
import json  # noqa: E402


def _populate(work_dir: str):
    work = MVCCStore.open(work_dir)
    work.put(b"work:param", b"work-value")
    jia = work.create_branch("jia")
    yi = work.create_branch("yi")
    jia.put(b"pack:1", b"P1" * 128)
    jia.put(b"pack:2", b"P2" * 128)
    jia.put(b"pack:3", b"P3" * 128)
    jia.put(b"jia:own", b"jia-stays")
    yi.put(b"yi:own", b"yi-stays")
    return work, jia, yi


def mode_crash(work_dir: str, hook: str) -> None:
    work, jia, yi = _populate(work_dir)
    os.environ["IGNISDB_CRASH_HANDOVER"] = hook
    jia.handover(yi, [b"pack:1", b"pack:2", b"pack:3"])
    print(f"handover crash hook {hook} did not fire", file=sys.stderr)
    sys.exit(2)


def mode_torn_done(work_dir: str) -> None:
    work, jia, yi = _populate(work_dir)
    # A half-written DONE record in the coordinator log: the commit record
    # of a handover that was never confirmed and never reached the WALs.
    record = {
        "type": "handover_done",
        "id": "torn-handover",
        "source": "jia",
        "target": "yi",
        "items": [[_b64(b"pack:1"), _b64(b"P1" * 128)]],
    }
    frame = _pack_frame(
        FRAME_HANDOVER, 0, b"torn-handover", json.dumps(record).encode("utf-8")
    )
    log_path = os.path.join(work_dir, HANDOVER_LOG_NAME)
    with open(log_path, "ab") as f:
        f.write(frame[: len(frame) // 2])
        f.flush()
        os.fsync(f.fileno())
    os._exit(97)


def mode_torn_after(work_dir: str) -> None:
    work, jia, yi = _populate(work_dir)
    # A confirmed handover (caller received success)...
    jia.handover(yi, [b"pack:1", b"pack:2", b"pack:3"])
    # ...followed by a torn final normal transaction on the target branch:
    # two complete data frames and only half of the COMMIT frame.
    seq = yi.sequence + 1
    raw = _pack_frame(FRAME_PUT, seq, b"yi:torn", b"torn-value")
    raw += _pack_frame(FRAME_PUT, seq, b"yi:torn2", b"torn-value2")
    commit = _pack_frame(FRAME_COMMIT, seq)
    raw += commit[: len(commit) // 2]
    yi._debug_append_torn(raw)
    os._exit(98)


def mode_staggered(work_dir: str) -> None:
    work, jia, yi = _populate(work_dir)
    os.environ["IGNISDB_CRASH_HANDOVER"] = "after_source_wal"
    jia.handover(yi, [b"pack:1", b"pack:2", b"pack:3"])
    print("handover crash hook did not fire", file=sys.stderr)
    sys.exit(2)


def main() -> None:
    mode = sys.argv[1]
    if mode == "crash":
        mode_crash(sys.argv[2], sys.argv[3])
    elif mode == "torn-done":
        mode_torn_done(sys.argv[2])
    elif mode == "torn-after":
        mode_torn_after(sys.argv[2])
    elif mode == "staggered":
        mode_staggered(sys.argv[2])
    else:
        raise SystemExit(f"unknown mode {mode!r}")


if __name__ == "__main__":
    main()
