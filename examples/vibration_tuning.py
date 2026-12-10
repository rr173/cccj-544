"""Vibration-monitoring tuning workflow with savepoints.

The monitoring program stores two tuning parameters in IgnisDB:

  * ``sample_rate``       -- sampling rate in Hz
  * ``filter_cutoff``     -- low-pass filter cutoff in Hz

A tuning transaction lets an engineer try several changes, retreat from
unsuitable attempts via savepoints, and finally publish the selected
parameters as one atomic batch.  Readers in the monitoring process keep
using the previously committed values until commit succeeds.
"""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ignisdb import MVCCStore, ConflictError


def main() -> None:
    data_dir = os.environ.get("IGNISDB_DATA", tempfile.mkdtemp(prefix="ignis-vib-"))
    db = MVCCStore.open(data_dir)

    # Initial committed configuration.
    if db.get(b"sample_rate") is None:
        db.put(b"sample_rate", b"25600")
        db.put(b"filter_cutoff", b"400")

    print("committed before tuning:",
          db.get(b"sample_rate"), db.get(b"filter_cutoff"))

    txn = db.begin()
    baseline = txn.savepoint("baseline")

    # Attempt 1: aggressive sampling.
    txn.put(b"sample_rate", b"51200")
    txn.put(b"filter_cutoff", b"900")
    aggressive = txn.savepoint("aggressive")
    print("attempt 1 view:", txn.get(b"sample_rate"), txn.get(b"filter_cutoff"))

    # Attempt 2: even more aggressive -- judged unsuitable, retreat.
    txn.put(b"sample_rate", b"102400")
    txn.put(b"filter_cutoff", b"1800")
    print("attempt 2 view:", txn.get(b"sample_rate"), txn.get(b"filter_cutoff"))
    txn.rollback(aggressive)
    print("after rollback:", txn.get(b"sample_rate"), txn.get(b"filter_cutoff"))

    # Final selection, published as one batch.
    txn.put(b"sample_rate", b"32000")
    txn.put(b"filter_cutoff", b"500")
    try:
        txn.commit()
    except ConflictError:
        txn.abort()
        print("another writer changed the parameters; retry the tuning pass")
        return

    print("committed after tuning:",
          db.get(b"sample_rate"), db.get(b"filter_cutoff"))
    print("data directory:", data_dir)
    db.close()


if __name__ == "__main__":
    main()
