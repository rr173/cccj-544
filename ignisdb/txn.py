"""
IgnisDB transactional embedded engine.

This module provides a synchronous, embedded key/value interface with:

* Snapshot-isolation transactions opened against the last committed state.
* Read-your-writes semantics with staged puts and deletes.
* Nested savepoints; rolling back restores staged state and drops later
  savepoints while the transaction stays editable.
* First-committer-wins conflict detection at commit time.  Any key the
  transaction explicitly read or still has staged is checked against the
  global commit sequence, and a single-key "autocommit" write counts as a
  touch exactly like a transactional batch.
* An append-only WAL where each transaction is one checksummed, framed
  batch terminated by a COMMIT frame.  Torn tail bytes are ignored on
  reopen; a fully flushed batch whose confirmation was lost still applies
  as a whole.
* Snapshot compaction ("merge") that retains exactly the versions still
  visible to open read views plus the current head, atomically switching
  WAL and snapshot through a manifest, so confirmed transactions survive
  process crashes even when the crash happens mid-merge.

Keys and values are non-empty ``bytes``.  Deleted keys are represented
internally by tombstones and are never visible to users.
"""

from __future__ import annotations

import json
import os
import struct
import threading
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

# ---------------------------------------------------------------------------
# On-disk frame format
# ---------------------------------------------------------------------------
#
# Every frame is self describing and checksummed:
#
#   magic(4) = b'IGTX'
#   type(1)  uint8
#   seq(8)   uint64 big-endian   -- commit sequence of the frame
#   klen(4)  uint32 big-endian   -- key length (0 for non-data frames)
#   key(klen)
#   vlen(4)  uint32 big-endian   -- value length
#   value(vlen)
#   crc(4)   uint32 big-endian   -- zlib.crc32 of every preceding byte
#
# A transaction on disk is zero or more PUT/DEL data frames sharing one
# sequence number, followed by exactly one COMMIT frame with that same
# sequence.  Recovery only applies batches whose COMMIT frame is intact;
# a torn final batch leaves no trace.

FRAME_MAGIC = b"IGTX"
FRAME_PUT = 1
FRAME_DEL = 2
FRAME_COMMIT = 3
FRAME_SNAP_END = 4

_HEADER = struct.Struct(">4sBQII")  # magic, type, seq, klen, vlen
_CRC = struct.Struct(">I")
_FIXED_OVERHEAD = _HEADER.size + _CRC.size

WAL_NAME = "wal.log"
WAL_OLD_NAME = "wal.log.old"
MANIFEST_NAME = "manifest.json"
SNAPSHOT_PREFIX = "snapshot_"
SNAPSHOT_SUFFIX = ".igtx"
TMP_SUFFIX = ".tmp"


class ConflictError(Exception):
    """Raised when a transaction cannot commit due to a concurrent write."""


class SavepointNotFound(Exception):
    """Raised when rollback() is given an unknown or already dropped savepoint."""


def _validate_key(key: object) -> bytes:
    if not isinstance(key, bytes):
        raise TypeError("keys must be bytes")
    if len(key) == 0:
        raise ValueError("keys must be non-empty")
    return key


def _validate_value(value: object) -> bytes:
    if not isinstance(value, bytes):
        raise TypeError("values must be bytes")
    if len(value) == 0:
        raise ValueError("values must be non-empty")
    return value


def _pack_frame(kind: int, seq: int, key: bytes = b"", value: bytes = b"") -> bytes:
    body = _HEADER.pack(FRAME_MAGIC, kind, seq, len(key), len(value)) + key + value
    return body + _CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)


def _read_exact(f, size: int) -> bytes:
    chunks = []
    remaining = size
    while remaining:
        chunk = f.read(remaining)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _iter_frames(path: Path):
    """Yield ``(kind, seq, key, value)`` frames from ``path``.

    Parsing stops at the first truncated or checksum-invalid frame, which
    is exactly the torn tail left by an abrupt process exit.
    """
    if not path.exists():
        return
    with open(path, "rb") as f:
        while True:
            head = _read_exact(f, _HEADER.size)
            if not head:
                return
            if len(head) < _HEADER.size:
                return
            magic, kind, seq, klen, vlen = _HEADER.unpack(head)
            if magic != FRAME_MAGIC:
                return
            key = _read_exact(f, klen) if klen else b""
            if len(key) < klen:
                return
            value = _read_exact(f, vlen) if vlen else b""
            if len(value) < vlen:
                return
            crc_blob = _read_exact(f, _CRC.size)
            if len(crc_blob) < _CRC.size:
                return
            (stored_crc,) = _CRC.unpack(crc_blob)
            if zlib.crc32(head + key + value) & 0xFFFFFFFF != stored_crc:
                return
            yield kind, seq, key, value


def _iter_committed_batches(path: Path):
    """Yield ``(seq, [(kind, key, value), ...])`` for complete batches.

    A batch is a run of PUT/DEL frames sharing one sequence followed by a
    COMMIT frame at that sequence.  Frames from a torn batch are dropped
    when the next valid commit boundary cannot be reconciled with them.
    """
    batch: List[Tuple[int, bytes, bytes]] = []
    batch_seq: Optional[int] = None
    for kind, seq, key, value in _iter_frames(path):
        if kind in (FRAME_PUT, FRAME_DEL):
            if batch_seq is not None and seq != batch_seq:
                # Sequence change without a commit: previous run was torn.
                batch = []
            batch_seq = seq
            batch.append((kind, key, value))
        elif kind == FRAME_COMMIT:
            if batch_seq is not None and seq == batch_seq:
                yield batch_seq, batch
            # A commit with no data, or a mismatched commit, discards any
            # frames accumulated so far.
            batch = []
            batch_seq = None
        elif kind == FRAME_SNAP_END:
            # Snapshot files end with this marker; nothing else follows.
            return


def _iter_committed_bytes(data: bytes):
    """Same as :func:`_iter_committed_batches` but for an in-memory buffer."""
    batch: List[Tuple[int, bytes, bytes]] = []
    batch_seq: Optional[int] = None
    view = memoryview(data)
    pos = 0
    total = len(data)
    while pos < total:
        if total - pos < _HEADER.size:
            return
        magic, kind, seq, klen, vlen = _HEADER.unpack(view[pos : pos + _HEADER.size])
        if magic != FRAME_MAGIC:
            return
        end = pos + _HEADER.size + klen + vlen + _CRC.size
        if end > total:
            return
        key = bytes(view[pos + _HEADER.size : pos + _HEADER.size + klen])
        value = bytes(
            view[pos + _HEADER.size + klen : pos + _HEADER.size + klen + vlen]
        )
        (stored_crc,) = _CRC.unpack(
            view[end - _CRC.size : end]
        )
        if zlib.crc32(bytes(view[pos : end - _CRC.size])) & 0xFFFFFFFF != stored_crc:
            return
        if kind in (FRAME_PUT, FRAME_DEL):
            if batch_seq is not None and seq != batch_seq:
                batch = []
            batch_seq = seq
            batch.append((kind, key, value))
        elif kind == FRAME_COMMIT:
            if batch_seq is not None and seq == batch_seq:
                yield batch_seq, batch
            batch = []
            batch_seq = None
        pos = end


@dataclass
class Savepoint:
    """A named point in a transaction's staged-edit history."""

    id: int
    label: Optional[str]
    # Snapshot of the staging dict at creation time.
    staging: Dict[bytes, bytes]


@dataclass
class _Chain:
    """Version chain for one key, ordered oldest -> newest by sequence."""

    entries: List[Tuple[int, int, bytes]] = field(default_factory=list)
    # entries hold (seq, kind, value); kind is FRAME_PUT or FRAME_DEL

    def visible_at(self, seq: int) -> Optional[bytes]:
        """Newest PUT value visible at sequence ``seq``, or None."""
        for entry_seq, kind, value in reversed(self.entries):
            if entry_seq <= seq:
                if kind == FRAME_PUT:
                    return value
                return None
        return None


class Transaction:
    """A snapshot-isolation transaction with savepoints.

    Create one with :meth:`MVCCStore.begin`.  Reads see the committed read
    view captured when the transaction opened, overlaid with this
    transaction's own staged writes and deletes.  Nothing staged is
    visible to other readers until :meth:`commit` succeeds.
    """

    def __init__(self, store: "MVCCStore", snapshot_seq: int, txn_id: int):
        self._store = store
        self._snapshot_seq = snapshot_seq
        self._id = txn_id
        # staging maps key -> value; b"" is a staged tombstone.
        self._staging: Dict[bytes, bytes] = {}
        self._read_set: Set[bytes] = set()
        self._savepoints: List[Savepoint] = []
        self._closed = False

    # -- lifecycle ---------------------------------------------------------

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def snapshot_sequence(self) -> int:
        return self._snapshot_seq

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("transaction has already been committed or aborted")

    # -- point operations --------------------------------------------------

    def get(self, key: bytes) -> Optional[bytes]:
        """Return the visible value, or None for missing/deleted keys.

        Staged changes take precedence; otherwise the value comes from the
        read view captured at open time, even for keys inspected for the
        first time long after the transaction started.
        """
        key = _validate_key(key)
        self._check_open()

        staged = self._staging.get(key)
        if staged is not None:
            return None if staged == b"" else staged

        value = self._store._snapshot_read(key, self._snapshot_seq)
        # Every read that falls through to the snapshot is an explicit read
        # and participates in commit-time conflict detection.
        self._read_set.add(key)
        return value

    def put(self, key: bytes, value: bytes) -> None:
        """Stage a write; visible to this transaction only until commit."""
        key = _validate_key(key)
        value = _validate_value(value)
        self._check_open()
        self._staging[key] = value

    def delete(self, key: bytes) -> None:
        """Stage a deletion of ``key``."""
        key = _validate_key(key)
        self._check_open()
        self._staging[key] = b""

    # -- savepoints --------------------------------------------------------

    def savepoint(self, label: Optional[str] = None) -> Savepoint:
        """Record the current staged state so it can be restored later.

        Any number of savepoints may be taken in one transaction.
        """
        self._check_open()
        sp = Savepoint(
            id=len(self._savepoints) + 1,
            label=label,
            staging=dict(self._staging),
        )
        self._savepoints.append(sp)
        return sp

    def rollback(self, savepoint: Savepoint) -> None:
        """Restore staged state to ``savepoint`` and drop later savepoints.

        The savepoint itself remains usable.  The read set is *not*
        undone: keys already read stay relevant for conflict detection,
        while writes that were rolled back and never read do not.
        """
        self._check_open()
        if savepoint not in self._savepoints:
            raise SavepointNotFound(
                f"savepoint {savepoint.id!r} is unknown or was already dropped"
            )
        idx = self._savepoints.index(savepoint)
        self._staging = dict(savepoint.staging)
        # Keep the target savepoint; discard everything established later.
        del self._savepoints[idx + 1 :]

    def rollback_savepoint(self, label: str) -> None:
        """Roll back to the most recent savepoint carrying ``label``."""
        for sp in reversed(self._savepoints):
            if sp.label == label:
                self.rollback(sp)
                return
        raise SavepointNotFound(f"no live savepoint labelled {label!r}")

    # -- termination -------------------------------------------------------

    def commit(self) -> None:
        """Atomically publish all staged changes.

        Raises :class:`ConflictError` if any explicitly read key, or any
        key still staged at commit, was touched by a successful write after
        this transaction's read view was taken.  On conflict nothing is
        published and the transaction remains usable (callers may abort).
        """
        self._check_open()
        self._store._commit_transaction(self)

    def abort(self) -> None:
        """Discard all staged changes; nothing is persisted."""
        if self._closed:
            return
        self._store._unregister_txn(self)
        self._staging.clear()
        self._read_set.clear()
        self._savepoints.clear()
        self._closed = True

    def __enter__(self) -> "Transaction":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if not self._closed:
            if exc_type is None:
                self.commit()
            else:
                self.abort()
        return False


class MVCCStore:
    """Embedded transactional binary key/value store.

    All operations are thread-safe.  Commits (including single-key
    :meth:`put`/:meth:`delete`) are serialized under one commit mutex, so
    conflict checking and the batch becoming visible happen in one
    indivisible step with respect to other commits and merges.
    """

    def __init__(self, data_dir: os.PathLike):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()

        # Committed state: key -> version chain, plus last-touch sequence
        # per key for O(1) conflict checks.
        self._chains: Dict[bytes, _Chain] = {}
        self._touch: Dict[bytes, int] = {}
        self._seq = 0
        self._next_txn_id = 1

        self._active_txns: "weakref.WeakSet[Transaction]" = self._make_txn_set()
        self._closed = False

        self._wal_path = self.data_dir / WAL_NAME
        self._manifest_path = self.data_dir / MANIFEST_NAME
        self._wal_file = None  # type: ignore[assignment]
        self._recover()
        self._wal_file = open(self._wal_path, "ab")

    @staticmethod
    def _make_txn_set():
        import weakref

        return weakref.WeakSet()

    # -- open/close --------------------------------------------------------

    @classmethod
    def open(cls, data_dir: os.PathLike) -> "MVCCStore":
        """Open (creating if needed) a store rooted at ``data_dir``."""
        return cls(data_dir)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            if self._wal_file is not None:
                self._wal_file.flush()
                os.fsync(self._wal_file.fileno())
                self._wal_file.close()
                self._wal_file = None
            self._closed = True

    def __enter__(self) -> "MVCCStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("store is closed")

    # -- recovery ----------------------------------------------------------

    def _recover(self) -> None:
        """Rebuild committed state from snapshot + WAL.

        Only fully checksummed frames are read, and only batches terminated
        by a COMMIT frame are applied, so a partially written final
        transaction leaves no changes.  A complete batch whose confirmation
        the process never reported still applies as a whole.
        """
        manifest = self._read_manifest()
        snapshot_file: Optional[Path] = None
        wal_path = self._wal_path
        base_seq = 0

        if manifest is not None:
            candidate = self.data_dir / manifest["snapshot"]
            if candidate.exists() and self._snapshot_is_complete(candidate):
                snapshot_file = candidate
                base_seq = int(manifest["seq"])
                wal_path = self.data_dir / manifest.get("wal", WAL_NAME)
                if not wal_path.exists():
                    # Manifest landed but WAL rotation did not; the pre-merge
                    # WAL still contains the full history.
                    old = self.data_dir / WAL_OLD_NAME
                    wal_path = old if old.exists() else self._wal_path

        if snapshot_file is not None:
            self._apply_snapshot_file(snapshot_file)
        if wal_path.exists():
            self._apply_replay_file(wal_path, min_seq=base_seq)

        self._seq = max(
            [base_seq] + [seq for seq in self._touch.values()], default=0
        )

        # Remove stale temp files and snapshots older than the live one.
        for tmp in self.data_dir.glob(f"*{TMP_SUFFIX}"):
            self._unlink_quiet(tmp)
        if snapshot_file is not None:
            live = snapshot_file.name
            for snap in self.data_dir.glob(f"{SNAPSHOT_PREFIX}*{SNAPSHOT_SUFFIX}"):
                if snap.name != live:
                    self._unlink_quiet(snap)
        old = self.data_dir / WAL_OLD_NAME
        if old.exists():
            self._unlink_quiet(old)

    def _read_manifest(self) -> Optional[dict]:
        if not self._manifest_path.exists():
            return None
        try:
            with open(self._manifest_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    @staticmethod
    def _snapshot_is_complete(path: Path) -> bool:
        last = None
        for frame in _iter_frames(path):
            last = frame
        return last is not None and last[0] == FRAME_SNAP_END

    def _apply_replay_file(self, path: Path, min_seq: int) -> None:
        for seq, batch in _iter_committed_batches(path):
            if seq <= min_seq:
                continue
            for kind, key, value in batch:
                self._apply_entry(seq, kind, key, value)

    def _apply_snapshot_file(self, path: Path) -> None:
        """Replay a compacted snapshot.

        Snapshot files hold raw version frames (no COMMIT boundary; the
        SNAP_END marker proves completeness) ordered by key, so each frame
        is applied directly in sequence order.
        """
        for kind, seq, key, value in _iter_frames(path):
            if kind in (FRAME_PUT, FRAME_DEL):
                self._apply_entry(seq, kind, key, value)

    def _apply_entry(self, seq: int, kind: int, key: bytes, value: bytes) -> None:
        chain = self._chains.get(key)
        if chain is None:
            chain = _Chain()
            self._chains[key] = chain
        # Replay is ordered; guard anyway against duplicate re-delivery.
        if not chain.entries or chain.entries[-1][0] < seq:
            chain.entries.append((seq, kind, value))
        self._touch[key] = seq
        self._seq = max(self._seq, seq)

    # -- transactions ------------------------------------------------------

    def begin(self) -> Transaction:
        """Open a transaction on a fresh committed read view."""
        with self._lock:
            self._check_open()
            txn = Transaction(self, self._seq, self._next_txn_id)
            self._next_txn_id += 1
            self._active_txns.add(txn)
            return txn

    def _register_txn(self, txn: Transaction) -> None:
        self._active_txns.add(txn)

    def _unregister_txn(self, txn: Transaction) -> None:
        try:
            self._active_txns.remove(txn)
        except KeyError:
            pass

    def _snapshot_read(self, key: bytes, seq: int) -> Optional[bytes]:
        with self._lock:
            chain = self._chains.get(key)
            if chain is None:
                return None
            return chain.visible_at(seq)

    def _commit_transaction(self, txn: Transaction) -> None:
        with self._lock:
            self._check_open()
            staged = txn._staging
            read_set = txn._read_set

            # First-committer-wins check, evaluated against the same global
            # state under the same mutex that serializes every commit.
            conflicted: List[bytes] = []
            for key in read_set | staged.keys():
                if self._touch.get(key, 0) > txn._snapshot_seq:
                    conflicted.append(key)
            if conflicted:
                raise ConflictError(
                    f"keys touched by concurrent writers: "
                    f"{sorted(conflicted)!r}"
                )

            if not staged:
                # Nothing to publish: just close the read view.
                self._unregister_txn(txn)
                txn._closed = True
                return

            commit_seq = self._seq + 1
            frames = []
            for key, value in staged.items():
                kind = FRAME_DEL if value == b"" else FRAME_PUT
                frames.append(_pack_frame(kind, commit_seq, key, value))
            frames.append(_pack_frame(FRAME_COMMIT, commit_seq))

            # Durability first: the whole batch (and only the whole batch)
            # is made crash-proof before any in-memory state changes.
            self._wal_file.write(b"".join(frames))
            self._wal_file.flush()
            os.fsync(self._wal_file.fileno())

            for key, value in staged.items():
                kind = FRAME_DEL if value == b"" else FRAME_PUT
                self._apply_entry(commit_seq, kind, key, value)
            self._seq = commit_seq

            self._unregister_txn(txn)
            txn._closed = True

    # -- plain point interface (single-key autocommit writes) --------------

    def get(self, key: bytes) -> Optional[bytes]:
        """Read the latest committed value (None if missing/deleted)."""
        key = _validate_key(key)
        self._check_open()
        return self._snapshot_read(key, self._seq)

    def put(self, key: bytes, value: bytes) -> None:
        """Autocommit a single key; counts as a touch for open transactions."""
        key = _validate_key(key)
        value = _validate_value(value)
        self._check_open()
        with self._lock:
            txn = Transaction(self, self._seq, self._next_txn_id)
            self._next_txn_id += 1
            self._register_txn(txn)
            try:
                txn.put(key, value)
                txn.commit()
            except BaseException:
                txn.abort()
                raise

    def delete(self, key: bytes) -> bool:
        """Autocommit a single-key deletion; returns whether anything was staged."""
        key = _validate_key(key)
        self._check_open()
        with self._lock:
            txn = Transaction(self, self._seq, self._next_txn_id)
            self._next_txn_id += 1
            self._register_txn(txn)
            try:
                existed = key in self._chains and self._chains[key].visible_at(self._seq) is not None
                txn.delete(key)
                txn.commit()
                return existed
            except BaseException:
                txn.abort()
                raise

    # -- merge / compaction ------------------------------------------------

    def merge(self) -> None:
        """Compact obsolete versions and rotate the WAL.

        Retains exactly the versions each open read view can still see plus
        the current head value of every live key; everything older becomes
        garbage and its disk space is reclaimed.  Reads and commits against
        both pre-merge and post-merge snapshots keep working throughout.
        """
        with self._lock:
            self._check_open()

            head_seq = self._seq
            snapshot_seqs = sorted(
                {t._snapshot_seq for t in self._active_txns} | {head_seq}
            )

            # Plan retention while holding a consistent view.
            retained: Dict[bytes, List[Tuple[int, int, bytes]]] = {}
            for key, chain in self._chains.items():
                kept = self._retain_entries(chain.entries, snapshot_seqs)
                if kept is not None:
                    retained[key] = kept

            wal_offset = self._wal_file.tell()
            new_seq = head_seq + 1  # snapshot identity; no data uses it
            snap_name = f"{SNAPSHOT_PREFIX}{new_seq:020d}{SNAPSHOT_SUFFIX}"
            snap_path = self.data_dir / snap_name
            tmp_snap = self.data_dir / (snap_name + TMP_SUFFIX)

        # Long file I/O happens outside the commit mutex; the plan above is
        # immutable, and commits during the merge simply append to the WAL.
        try:
            with open(tmp_snap, "wb") as f:
                for key in sorted(retained):
                    for entry_seq, kind, value in retained[key]:
                        f.write(_pack_frame(kind, entry_seq, key, value))
                f.write(_pack_frame(FRAME_SNAP_END, head_seq))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_snap, snap_path)
            self._fsync_dir()
            self._crash_hook("snapshot_durable")

            with self._lock:
                # Copy every WAL byte that arrived after the plan was taken.
                tail = b""
                if wal_offset:
                    with open(self._wal_path, "rb") as f:
                        f.seek(wal_offset)
                        tail = f.read()

                new_wal_tmp = self.data_dir / (WAL_NAME + TMP_SUFFIX)
                with open(new_wal_tmp, "wb") as f:
                    if tail:
                        f.write(tail)
                    f.flush()
                    os.fsync(f.fileno())

                # Crash ordering: snapshot + new WAL are durable before the
                # manifest names them; the manifest rename is the switch.
                manifest = {
                    "snapshot": snap_name,
                    "seq": head_seq,
                    "wal": WAL_NAME,
                }
                manifest_tmp = self.data_dir / (MANIFEST_NAME + TMP_SUFFIX)
                with open(manifest_tmp, "w", encoding="utf-8") as f:
                    json.dump(manifest, f)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(manifest_tmp, self._manifest_path)
                self._fsync_dir()

                self._crash_hook("after_manifest")

                # Rotate the live WAL handle.
                old_handle = self._wal_file
                old_handle.flush()
                os.fsync(old_handle.fileno())
                old_handle.close()
                old_wal = self.data_dir / WAL_OLD_NAME
                os.replace(self._wal_path, old_wal)
                os.replace(new_wal_tmp, self._wal_path)
                self._fsync_dir()
                self._wal_file = open(self._wal_path, "ab")

                # Trim in-memory chains to the same retention plan, then drop
                # keys whose retained history is tombstones only.
                new_chains: Dict[bytes, _Chain] = {}
                new_touch: Dict[bytes, int] = {}
                for key, kept in retained.items():
                    visible = any(kind == FRAME_PUT for _, kind, _ in kept)
                    if not visible:
                        continue
                    new_chains[key] = _Chain(entries=list(kept))
                    new_touch[key] = kept[-1][0]
                self._chains = new_chains
                self._touch = new_touch

                # Commits that landed while the snapshot file was being
                # written were carried into the new WAL as a tail; reapply
                # them to memory so the live process never loses a batch
                # it already confirmed.  These sequences are newer than
                # every retained entry, so they simply extend the chains.
                tail_max_seq = head_seq
                for frame_seq, batch in _iter_committed_bytes(tail):
                    if frame_seq <= head_seq:
                        continue
                    for kind, key, value in batch:
                        self._apply_entry(frame_seq, kind, key, value)
                    tail_max_seq = max(tail_max_seq, frame_seq)
                self._seq = max(head_seq, tail_max_seq)

                self._crash_hook("after_wal_rotate")

                # Reclaim old snapshots and the pre-merge WAL.  No reader
                # keeps file descriptors for these (all file reads stream
                # and close), so unlink releases the blocks immediately.
                for snap in self.data_dir.glob(
                    f"{SNAPSHOT_PREFIX}*{SNAPSHOT_SUFFIX}"
                ):
                    if snap.name != snap_name:
                        self._unlink_quiet(snap)
                self._unlink_quiet(old_wal)
                self._fsync_dir()
        except BaseException:
            self._unlink_quiet(tmp_snap)
            raise

    @staticmethod
    def _retain_entries(
        entries: List[Tuple[int, int, bytes]], snapshot_seqs: List[int]
    ) -> Optional[List[Tuple[int, int, bytes]]]:
        """Choose the minimal version set serving every open snapshot.

        For each snapshot boundary keep only the newest entry not newer
        than it; entries above the newest boundary are unreachable once the
        boundary entry exists, so only the current head is kept from that
        tail.
        """
        kept: List[Tuple[int, int, bytes]] = []
        seen: Set[int] = set()
        for boundary in snapshot_seqs:
            chosen = None
            for entry in reversed(entries):
                if entry[0] <= boundary:
                    chosen = entry
                    break
            if chosen is not None and chosen[0] not in seen:
                seen.add(chosen[0])
                kept.append(chosen)
        kept.sort(key=lambda e: e[0])
        if not any(kind == FRAME_PUT for _, kind, _ in kept):
            # Nothing visible to any snapshot or to the current view.
            return None
        return kept

    # -- disk accounting ---------------------------------------------------

    def disk_usage(self) -> int:
        """Bytes actually allocated for this store on disk.

        Counts filesystem blocks (``st_blocks``) of every file in the data
        directory plus deleted files still held open by this process, which
        is what the OS keeps on disk until the last descriptor closes.
        """
        total = 0
        for root, _dirs, files in os.walk(self.data_dir):
            for name in files:
                st = os.stat(os.path.join(root, name))
                total += st.st_blocks * 512

        deleted = self._deleted_open_file_bytes()
        return total + deleted

    @staticmethod
    def _deleted_open_file_bytes() -> int:
        total = 0
        fd_dir = Path("/proc/self/fd")
        if not fd_dir.is_dir():
            return 0
        for entry in fd_dir.iterdir():
            try:
                target = os.readlink(entry)
            except OSError:
                continue
            if target.endswith(" (deleted)"):
                try:
                    st = os.stat(entry)
                    total += st.st_blocks * 512
                except OSError:
                    continue
        return total

    # -- helpers -----------------------------------------------------------

    def _fsync_dir(self) -> None:
        fd = os.open(str(self.data_dir), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _unlink_quiet(path: Path) -> None:
        try:
            path.unlink()
        except FileNotFoundError:
            pass

    def _crash_hook(self, point: str) -> None:
        """Test-only abrupt-exit hook driven by IGNISDB_CRASH_MERGE."""
        wanted = os.environ.get("IGNISDB_CRASH_MERGE")
        if wanted == point:
            os._exit(91)

    # -- test/debug helpers ------------------------------------------------

    def _debug_append_torn(self, raw: bytes) -> None:
        """Append bytes with no COMMIT frame and no clean close (tests)."""
        with self._lock:
            self._wal_file.write(raw)
            self._wal_file.flush()
            os.fsync(self._wal_file.fileno())

    @property
    def sequence(self) -> int:
        return self._seq
