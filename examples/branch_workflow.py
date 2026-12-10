"""Named-branch tuning workflow for the vibration-monitoring case.

The maintenance engineer keeps a working IgnisDB library with the committed
sampling parameters.  Before raising the sampling frequency they open a
long-lived read transaction (which keeps seeing the old values), and they
derive a named branch ``jia`` from the *low-frequency commit point*.  After
the working library is tuned to the high frequency, a second branch ``yi``
is derived from that high-frequency point.

Each branch is an independent embedded ``MVCCStore``: it has its own binary
key/value API, transactions, savepoints, merge and crash recovery.  Branches
share the immutable bulk of the fork point copy-on-write, so a branch that
only changes a few parameters costs only the changed data on disk.

After the process exits, the branches are reopened **by name** through the
working library's registry and can keep being written.

Run:

    python -I examples/branch_workflow.py [data_dir]
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb import MVCCStore  # noqa: E402


def main() -> None:
    data_dir = sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(prefix="ignis-branch-demo-")
    own_tmp = len(sys.argv) <= 1
    print(f"working library: {data_dir}")

    try:
        work = MVCCStore.open(data_dir)

        # Low-frequency committed configuration.
        work.put(b"sample_rate", b"25600")
        work.put(b"filter_cutoff", b"400")
        work.put(b"pack:baseline", b"low-frequency parameter pack")

        # The engineer's read transaction stays on the low-frequency view.
        reader = work.begin()
        assert reader.get(b"sample_rate") == b"25600"

        # Derive experiment 甲 at the low-frequency commit point.  The branch
        # pins the ENTIRE key space, including keys never read here.
        jia = work.create_branch("jia")
        print("jia initial:", jia.get(b"sample_rate"), jia.get(b"filter_cutoff"))

        # Raise the sampling frequency in the working library.
        work.put(b"sample_rate", b"51200")
        work.put(b"filter_cutoff", b"900")

        # Derive experiment 乙 at the high-frequency commit point.
        yi = work.create_branch("yi")
        print("yi initial:", yi.get(b"sample_rate"), yi.get(b"filter_cutoff"))

        # The old read transaction and 甲 both still see the low point.
        print("reader view :", reader.get(b"sample_rate"), reader.get(b"filter_cutoff"))
        print("jia view    :", jia.get(b"sample_rate"), jia.get(b"filter_cutoff"))
        reader.abort()

        # 甲 drops an unsuitable parameter; 乙 tries its own value.
        jia.delete(b"filter_cutoff")
        jia.put(b"sample_rate", b"12800")
        yi.put(b"sample_rate", b"102400")
        yi.put(b"experiment", b"aggressive")

        # Each branch can merge and reopen independently.
        jia.merge()
        yi.merge()
        jia.close()
        yi.close()
        work.close()

        # New process: reopen the working library and the experiments by name.
        work = MVCCStore.open(data_dir)
        print("branches:", work.list_branches())
        jia = work.open_branch("jia")
        yi = MVCCStore.open_branch(data_dir, "yi")
        print("jia after reopen:", jia.get(b"sample_rate"), jia.get(b"filter_cutoff"))
        print("yi after reopen :", yi.get(b"sample_rate"), yi.get(b"filter_cutoff"), yi.get(b"experiment"))
        print("work after reopen:", work.get(b"sample_rate"), work.get(b"filter_cutoff"))

        with jia.begin() as txn:
            txn.put(b"jia:continued", b"writing-into-old-experiment")
        print("jia continued:", jia.get(b"jia:continued"))

        jia.close()
        yi.close()
        work.close()
        print("OK")
    finally:
        if own_tmp:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
