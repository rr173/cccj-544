"""Child process used by merge crash-recovery tests.

Builds a populated store, keeps two read views open, commits a batch that
arrives *during* the merge, then calls merge() with IGNISDB_CRASH_MERGE
pointing at one of the engine's crash hooks.  The process is expected to
terminate abruptly (exit code 91); the parent reopens the directory.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb.txn import MVCCStore  # noqa: E402


def main(data_dir: str, hook: str) -> None:
    db = MVCCStore.open(data_dir)

    # 256 cold keys plus two hot keys, mirroring the storage-budget scenario.
    for i in range(256):
        db.put(f"cold:{i}".encode(), f"cold-value-{i}".encode())
    db.put(b"hot:0", b"v-0")
    db.put(b"hot:1", b"w-0")
    db.put(b"deleted-key", b"gone")
    db.delete(b"deleted-key")

    early = db.begin()
    for i in range(1, 33):
        db.put(b"hot:0", f"v-{i}".encode())
        db.put(b"hot:1", f"w-{i}".encode())
    late = db.begin()  # view opened after batch 32
    assert late.get(b"hot:0") == b"v-32"
    for i in range(33, 64):
        db.put(b"hot:0", f"v-{i}".encode())
        db.put(b"hot:1", f"w-{i}".encode())

    # A batch committed while the merge is in progress.  The merge plan is
    # taken first; this lands in the WAL tail that must be carried over.
    db.put(b"hot:0", b"v-63")
    db.put(b"hot:1", b"w-63")

    assert early.get(b"hot:0") == b"v-0"
    assert late.get(b"hot:0") == b"v-32"

    db.merge()
    # Reaching here means the requested hook did not fire.
    print(f"hook {hook} did not fire", file=sys.stderr)
    early.abort()
    late.abort()
    db.close()
    sys.exit(2)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
