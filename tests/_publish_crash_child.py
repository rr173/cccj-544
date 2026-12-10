"""Child process for branch-publish crash/interleave tests.

Modes:

* ``torn-round <work_dir>``
    Populates a working library and a branch, then hand-appends a *torn*
    publish batch (one complete data frame plus half of the PUBLISH record
    frame, no COMMIT) to the working library's WAL and exits abruptly
    (code 95).  The parent verifies the partial round never happened.

* ``unanswered-round <work_dir>``
    Populates both libraries, prints the preview proposal as JSON, then
    commits with ``IGNISDB_CRASH_PUBLISH=after_wal`` so the process exits
    (code 94) after the round's batch is fully flushed but before the
    caller is answered.  The parent verifies the round applies wholesale
    and the publish number still returns the original result.

* ``interleave-crash <work_dir>``
    Interleaves two publish rounds with merges of both libraries and two
    long-lived read views, confirming normal commits in between, then exits
    (code 94) in the middle of round two's commit (batch durable, reply
    lost).  The parent verifies every confirmed commit and round survives
    and that previewing/publishing can continue.
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import (  # noqa: E402
    MVCCStore,
    _pack_frame,
    FRAME_PUT,
    FRAME_PUBLISH,
)


def mode_torn_round(work_dir: str) -> None:
    work = MVCCStore.open(work_dir)
    work.put(b"sample_rate", b"25600")
    jia = work.create_branch("jia")
    jia.put(b"sample_rate", b"36")
    # A torn publish round in the working library's WAL: complete data
    # frame, half of the PUBLISH record frame, no COMMIT boundary.
    seq = work.sequence + 1
    raw = _pack_frame(FRAME_PUT, seq, b"sample_rate", b"36")
    record = _pack_frame(
        FRAME_PUBLISH,
        seq,
        b"jia",
        b'{"type":"round","branch":"jia","id":"r1","round":1}',
    )
    raw += record[: len(record) // 2]
    work._debug_append_torn(raw)
    os._exit(95)


def mode_unanswered_round(work_dir: str, hook: str = "after_wal") -> None:
    work = MVCCStore.open(work_dir)
    work.put(b"sample_rate", b"25600")
    work.put(b"filter_cutoff", b"400")
    jia = work.create_branch("jia")
    jia.put(b"sample_rate", b"36")
    jia.put(b"filter_cutoff", b"500")
    work.put(b"sample_rate", b"30")
    preview = jia.preview_publish()
    # Hand the exact proposal to the parent so it can resend it as-is.
    print(json.dumps(preview.to_dict()))
    sys.stdout.flush()
    os.environ["IGNISDB_CRASH_PUBLISH"] = hook
    work.commit_publish(preview, "round-1", choices={b"sample_rate": "theirs"})
    print("publish crash hook did not fire", file=sys.stderr)
    sys.exit(2)


def mode_interleave_crash(work_dir: str) -> None:
    work = MVCCStore.open(work_dir)
    work.put(b"p", b"w0")
    jia = work.create_branch("jia")

    view1 = work.begin()  # read transaction opened before round 1
    assert view1.get(b"p") == b"w0"

    jia.put(b"p", b"j1")
    jia.publish("r1")  # round 1 confirmed

    view2 = work.begin()  # read transaction opened between the rounds
    assert view2.get(b"p") == b"j1"

    work.put(b"plain", b"c1")  # confirmed normal commit
    work.merge()
    jia.merge()
    assert view1.get(b"p") == b"w0"
    assert view2.get(b"p") == b"j1"

    jia.put(b"p", b"j2")
    preview = jia.preview_publish()
    print(json.dumps(preview.to_dict()))
    sys.stdout.flush()
    os.environ["IGNISDB_CRASH_PUBLISH"] = "after_wal"
    work.commit_publish(preview, "r2")  # dies with the batch durable
    print("publish crash hook did not fire", file=sys.stderr)
    sys.exit(2)


def main() -> None:
    mode = sys.argv[1]
    if mode == "torn-round":
        mode_torn_round(sys.argv[2])
    elif mode == "unanswered-round":
        mode_unanswered_round(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else "after_wal")
    elif mode == "interleave-crash":
        mode_interleave_crash(sys.argv[2])
    else:
        raise SystemExit(f"unknown mode {mode!r}")


if __name__ == "__main__":
    main()
