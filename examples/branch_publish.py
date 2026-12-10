"""Publishing tuned parameters from an experiment branch to the working library.

The maintenance engineer tuned the sampling parameters on a named branch
derived from the working library.  Meanwhile the field also adjusted the
working library directly.  This script previews a publish round -- the
experiment side's net changes, both sides' current values and the
conflicts that need a human decision -- then commits it with a publish
number and per-conflict choices.

Run:

    python -I examples/branch_publish.py [data_dir]
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb import MVCCStore, PublishStale  # noqa: E402


def show(preview):
    print(f"preview of branch {preview.branch!r} (round {preview.base_round + 1}):")
    if not preview.changes:
        print("  (no net experiment changes)")
    for change in preview:
        verdict = "CONFLICT - needs a choice" if change.conflict else "auto: adopt experiment"
        print(
            f"  {change.key!r}: {change.kind} "
            f"baseline={change.branch_baseline!r} "
            f"experiment={change.branch_value!r} work={change.work_value!r}  {verdict}"
        )


def main() -> None:
    data_dir = sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(prefix="ignis-publish-demo-")
    own_tmp = len(sys.argv) <= 1
    print(f"working library: {data_dir}")

    try:
        work = MVCCStore.open(data_dir)
        work.put(b"sample_rate", b"25600")
        work.put(b"filter_cutoff", b"400")

        jia = work.create_branch("jia")

        # The experiment branch tunes one parameter to 36; the field set
        # the same parameter to 30 in the working library.  Reopening both
        # sides still reads 36 and 30 respectively.
        jia.put(b"sample_rate", b"36")
        work.put(b"sample_rate", b"30")
        jia.put(b"filter_cutoff", b"500")  # branch-only change, no conflict

        preview = jia.preview_publish()
        show(preview)

        # Adjudicate: take the experiment value for the conflicted key.
        result = work.commit_publish(preview, "round-1", choices={b"sample_rate": "theirs"})
        print(f"published round {result.round}: {result.applied}")
        print("work now:", work.get(b"sample_rate"), work.get(b"filter_cutoff"))
        print("branch keeps its own values:", jia.get(b"sample_rate"))

        # Resending the same submission returns the original result.
        again = work.commit_publish(preview, "round-1", choices={b"sample_rate": "theirs"})
        assert again == result
        print("idempotent resend returned the original result")

        # Next round: the baselines moved, so only fresh changes appear.
        jia.put(b"sample_rate", b"48")
        preview2 = jia.preview_publish()
        show(preview2)
        result2 = work.commit_publish(preview2, "round-2")
        print(f"published round {result2.round}: {result2.applied}")

        # A stale preview is rejected wholesale and can be re-previewed.
        stale = jia.preview_publish()
        jia.put(b"sample_rate", b"64")
        try:
            work.commit_publish(stale, "round-3")
        except PublishStale:
            print("stale preview rejected; preview again and resubmit")
        work.commit_publish(jia.preview_publish(), "round-3")
        print("work after round 3:", work.get(b"sample_rate"))

        jia.close()
        work.close()

        # Everything survives a restart.
        work = MVCCStore.open(data_dir)
        jia = work.open_branch("jia")
        print("after reopen:", work.get(b"sample_rate"), jia.get(b"sample_rate"))
        print("next preview is empty:", len(jia.preview_publish()) == 0)
        jia.close()
        work.close()
        print("OK")
    finally:
        if own_tmp:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
