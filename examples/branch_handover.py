"""Handing a group of parameter packs from one station's branch to another.

Two stations keep their device parameter packs on named branches derived
from the same working library.  When a group of devices is reassigned to
the other station, their packs move as one atomic group: the receiving
branch reads the whole group's original values, the source branch no
longer finds the keys, and the working library is not involved.  A group
that cannot move wholesale (the source is missing a key, or the receiver
already holds one) is refused with nothing changed on either side.

Run:

    python -I examples/branch_handover.py [data_dir]
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb import MVCCStore, HandoverRejected  # noqa: E402


def main() -> None:
    data_dir = sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(prefix="ignis-handover-demo-")
    own_tmp = len(sys.argv) <= 1
    print(f"working library: {data_dir}")

    try:
        work = MVCCStore.open(data_dir)
        work.put(b"site:profile", b"baseline")
        jia = work.create_branch("jia")
        yi = work.create_branch("yi")

        # Station jia holds three packs; station yi holds its own.
        for dev in (17, 18, 19):
            jia.put(f"device:{dev}:pack".encode(), f"pack-of-{dev}".encode() * 32)
        yi.put(b"device:20:pack", b"pack-of-20" * 32)

        group = [b"device:17:pack", b"device:18:pack", b"device:19:pack"]
        result = jia.handover(yi, group)
        print(f"handover {result.handover_id[:8]}...: "
              f"{len(result.moved)} packs {result.source} -> {result.target}")
        assert yi.get(b"device:18:pack") == b"pack-of-18" * 32
        assert jia.get(b"device:18:pack") is None
        assert work.get(b"device:18:pack") is None  # work never involved

        # A group that cannot move wholesale is refused: yi already holds
        # device:17's pack now, so nothing moves on either side.
        try:
            jia.handover(yi, [b"device:17:pack"])
        except HandoverRejected as exc:
            print(f"refused as a whole: {exc}")

        # The packs can travel back the same way.
        yi.handover(jia, [b"device:17:pack"])
        assert jia.get(b"device:17:pack") == b"pack-of-17" * 32

        jia.merge()
        yi.merge()
        jia.close()
        yi.close()
        work.close()

        # After a restart each station opens just its own branch -- by
        # name or straight by directory -- and reads its side of the
        # handover; no other handle is needed.
        yi = MVCCStore.open(os.path.join(data_dir, "branches", "yi"))
        print("yi alone after restart:",
              yi.get(b"device:18:pack") is not None,
              yi.get(b"device:19:pack") is not None)
        yi.put(b"yi:note", b"back-online")  # new commits and merges work
        yi.merge()
        yi.close()

        work = MVCCStore.open(data_dir)
        jia = work.open_branch("jia")
        print("jia after restart:", jia.get(b"device:17:pack") is not None)
        print("work untouched:", work.get(b"device:18:pack") is None)
        jia.close()
        work.close()
        print("OK")
    finally:
        if own_tmp:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
