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
BRANCH_REGISTRY_NAME = "branches.json"
BRANCH_MARKER_NAME = "branch.json"
BRANCHES_DIR = "branches"
FORKS_DIR = "forks"
SNAPSHOT_PREFIX = "snapshot_"
LAYER_PREFIX = "layer_"
SNAPSHOT_SUFFIX = ".igtx"
TMP_SUFFIX = ".tmp"

# Manifest schema versions.  Version 1 names one full snapshot; version 2
# names an ordered stack of local snapshot/layer files plus optional
# ``base_refs`` pointing at immutable layers owned by a parent (fork) store.
MANIFEST_VERSION = 2
REGISTRY_VERSION = 1

# Crash-injection points honoured by the branch machinery (test only).
BRANCH_CRASH_ENV = "IGNISDB_CRASH_BRANCH"


class ConflictError(Exception):
    """Raised when a transaction cannot commit due to a concurrent write."""


class SavepointNotFound(Exception):
    """Raised when rollback() is given an unknown or already dropped savepoint."""


class BranchError(Exception):
    """Base class for named-branch errors."""


class BranchNotFound(BranchError):
    """Raised when a branch name has no confirmed registry entry."""


class BranchExists(BranchError):
    """Raised when creating a branch whose name already exists."""


def validate_branch_name(name: object) -> str:
    """Validate a user-supplied branch name and return it unchanged."""
    if not isinstance(name, str):
        raise TypeError("branch name must be a str")
    if not name:
        raise ValueError("branch name must be non-empty")
    if name in (".", ".."):
        raise ValueError("invalid branch name")
    if "/" in name or "\\" in name or "\x00" in name:
        raise ValueError("branch name must not contain path separators")
    if os.sep and os.sep in name:
        raise ValueError("branch name must not contain path separators")
    try:
        encoded = name.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("branch name must be valid UTF-8") from exc
    if len(encoded) > 200:
        raise ValueError("branch name is too long (max 200 UTF-8 bytes)")
    return name


def _safe_name_component(name: str) -> str:
    """Return a filesystem-safe component for *name* (names are already valid)."""
    return name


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


def _scan_committed_wal(path: Path) -> Tuple[List[Tuple[int, List[Tuple[int, bytes, bytes]]]], int]:
    """Scan a WAL file.

    Returns ``(batches, durable_end)`` where *batches* is the list of fully
    committed ``(seq, frames)`` batches and *durable_end* is the byte offset
    immediately after the last intact COMMIT frame.  Everything after
    *durable_end* is a torn or uncommitted tail (complete data frames of a
    batch whose COMMIT never landed, a half-written frame, or garbage) and
    may be truncated on recovery.
    """
    batches: List[Tuple[int, List[Tuple[int, bytes, bytes]]]] = []
    batch: List[Tuple[int, bytes, bytes]] = []
    batch_seq: Optional[int] = None
    durable_end = 0
    if not path.exists():
        return batches, durable_end
    with open(path, "rb") as f:
        while True:
            frame_start = f.tell()
            head = _read_exact(f, _HEADER.size)
            if not head:
                break
            if len(head) < _HEADER.size:
                break
            magic, kind, seq, klen, vlen = _HEADER.unpack(head)
            if magic != FRAME_MAGIC:
                break
            key = _read_exact(f, klen) if klen else b""
            if len(key) < klen:
                break
            value = _read_exact(f, vlen) if vlen else b""
            if len(value) < vlen:
                break
            crc_blob = _read_exact(f, _CRC.size)
            if len(crc_blob) < _CRC.size:
                break
            (stored_crc,) = _CRC.unpack(crc_blob)
            if zlib.crc32(head + key + value) & 0xFFFFFFFF != stored_crc:
                break
            frame_end = f.tell()
            if kind in (FRAME_PUT, FRAME_DEL):
                if batch_seq is not None and seq != batch_seq:
                    batch = []
                batch_seq = seq
                batch.append((kind, key, value))
            elif kind == FRAME_COMMIT:
                if batch_seq is not None and seq == batch_seq:
                    batches.append((batch_seq, batch))
                    durable_end = frame_end
                batch = []
                batch_seq = None
            elif kind == FRAME_SNAP_END:
                # A snapshot-style file accidentally scanned as WAL: stop.
                break
    return batches, durable_end


def _atomic_write_json(path: Path, payload: dict) -> None:
    """Write JSON atomically (tmp + fsync + rename) and fsync the directory."""
    tmp = path.with_name(path.name + TMP_SUFFIX)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fd = os.open(str(path.parent), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# ---------------------------------------------------------------------------
# Named-branch registry
# ---------------------------------------------------------------------------

def _read_branch_registry(parent_dir: os.PathLike) -> Dict[str, dict]:
    """Return the confirmed branch registry of a working library.

    The registry is published by an atomic rename, so a missing/corrupt
    (never published) file simply means "no branches".
    """
    path = Path(parent_dir) / BRANCH_REGISTRY_NAME
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    branches = data.get("branches")
    if not isinstance(branches, dict):
        return {}
    return branches


def _write_branch_registry(parent_dir: Path, branches: Dict[str, dict]) -> None:
    _atomic_write_json(
        parent_dir / BRANCH_REGISTRY_NAME,
        {"version": REGISTRY_VERSION, "branches": branches},
    )


def _resolve_branch_dir(parent_dir: Path, record: dict) -> Path:
    rel = record.get("dir") or f"{BRANCHES_DIR}/{record.get('name', '')}"
    branch_dir = Path(rel)
    if not branch_dir.is_absolute():
        branch_dir = parent_dir / branch_dir
    return branch_dir


class BranchRegistryView:
    """Convenient mapping-like view over a working library's branches.

    ``db.branches`` returns one of these.  It supports name membership,
    iteration over names, ``len``, indexing (which opens the branch), and
    calling it to obtain the list of confirmed names.
    """

    def __init__(self, store: "MVCCStore"):
        self._store = store

    def names(self) -> List[str]:
        return self._store.list_branches()

    def __call__(self) -> List[str]:
        return self.names()

    def __iter__(self):
        return iter(self.names())

    def __len__(self) -> int:
        return len(self.names())

    def __contains__(self, name) -> bool:
        return self._store.branch_exists(name)

    def __getitem__(self, name: str) -> "MVCCStore":
        return self._store.open_branch(name)

    def get(self, name: str, default=None):
        if self._store.branch_exists(name):
            return self._store.open_branch(name)
        return default

    def __repr__(self) -> str:
        return f"BranchRegistryView({self.names()!r})"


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

    def __init__(self, data_dir: os.PathLike, *, external_layers: Optional[List[os.PathLike]] = None):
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
        self._registry_path = self.data_dir / BRANCH_REGISTRY_NAME
        self._wal_file = None  # type: ignore[assignment]

        # Layered storage state.  ``_base_refs`` are immutable layer files
        # owned by a parent/fork store (shared, never copied); ``_layers``
        # are this store's own compacted layer file names; ``_compacted_seq``
        # is the manifest watermark: WAL frames with larger sequences are
        # replayed after the layer stack.
        self._base_refs: List[dict] = []
        self._layers: List[str] = []
        self._compacted_seq = 0
        self._branch_name: Optional[str] = None
        if external_layers:
            self._base_refs = [
                {"path": str(Path(p)), "seq": 0, "external": True}
                for p in external_layers
            ]

        self._recover()
        self._wal_file = open(self._wal_path, "ab")

    @staticmethod
    def _make_txn_set():
        import weakref

        return weakref.WeakSet()

    # -- open/close --------------------------------------------------------

    @classmethod
    def open(
        cls,
        data_dir: os.PathLike,
        branch: Optional[str] = None,
        *,
        external_layers: Optional[List[os.PathLike]] = None,
    ) -> "MVCCStore":
        """Open (creating if needed) a store rooted at ``data_dir``.

        If ``branch`` is given, ``data_dir`` is treated as a parent/working
        library directory and the named branch registered there is opened
        instead (see :meth:`open_branch`).
        """
        if branch is not None:
            return cls.open_branch(data_dir, branch)
        return cls(data_dir, external_layers=external_layers)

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

    # -- named branches ----------------------------------------------------

    @property
    def branches(self) -> BranchRegistryView:
        """Mapping-like view of this working library's confirmed branches."""
        return BranchRegistryView(self)

    def list_branches(self) -> List[str]:
        """Return the confirmed branch names, sorted lexicographically.

        Call as ``work.list_branches()`` on an open store, or as
        ``MVCCStore.list_branches(work_dir)`` with a directory path.
        """
        if not isinstance(self, MVCCStore):
            return sorted(_read_branch_registry(Path(self)).keys())
        with self._lock:
            self._check_open()
            return sorted(_read_branch_registry(self.data_dir).keys())

    # Aliases for the various natural spellings of "list branches".
    branch_names = list_branches
    branch_list = list_branches
    branches_list = list_branches

    def branch_exists(self, name: str) -> bool:
        """Return whether *name* is a confirmed branch of this library."""
        name = validate_branch_name(name)
        if not isinstance(self, MVCCStore):
            return name in _read_branch_registry(Path(self))
        with self._lock:
            return name in _read_branch_registry(self.data_dir)

    def open_branch(self, name: Optional[str] = None) -> "MVCCStore":
        """Reopen a named branch by name.

        Supports two call styles:

        * ``work.open_branch("jia")`` -- on an open working store;
        * ``MVCCStore.open_branch(work_dir, "jia")`` -- class/directory
          style, which reads the registry without opening the parent WAL.
        """
        if not isinstance(self, MVCCStore):
            # Class-style call: MVCCStore.open_branch(parent_dir, name).
            parent_dir = Path(self)
            bname = validate_branch_name(name)
            record = _read_branch_registry(parent_dir).get(bname)
            if record is None:
                raise BranchNotFound(
                    f"no branch named {bname!r} in {parent_dir}"
                )
            branch_dir = _resolve_branch_dir(parent_dir, record)
            store = MVCCStore(branch_dir)
            store._branch_name = bname
            return store

        store = self
        bname = validate_branch_name(name)
        with store._lock:
            store._check_open()
            record = _read_branch_registry(store.data_dir).get(bname)
        if record is None:
            raise BranchNotFound(
                f"no branch named {bname!r} in {store.data_dir}"
            )
        branch_dir = _resolve_branch_dir(store.data_dir, record)
        branch = MVCCStore(branch_dir)
        branch._branch_name = bname
        return branch

    # Natural aliases for reopen/use-by-name.
    get_branch = open_branch
    reopen_branch = open_branch
    load_branch = open_branch
    find_branch = open_branch
    open_named_branch = open_branch

    def branch(self, name: Optional[str] = None) -> "MVCCStore":
        """Return the named branch, creating it at the current point if absent.

        This is the tolerant single-entry spelling of the branch API:
        ``work.branch('jia')`` opens a confirmed branch or forks a new one.
        Use :meth:`open_branch` for a strict reopen that raises
        :class:`BranchNotFound` for an unknown name.  Class/directory style
        ``MVCCStore.branch(work_dir, name)`` is supported as well.
        """
        if not isinstance(self, MVCCStore):
            parent_dir = Path(self)
            if name in _read_branch_registry(parent_dir):
                return MVCCStore.open_branch(parent_dir, name)
            return MVCCStore.create_branch(parent_dir, name)
        name = validate_branch_name(name)
        if self.branch_exists(name):
            return self.open_branch(name)
        return self.create_branch(name)

    def create_branch(self, name: Optional[str] = None) -> "MVCCStore":
        """Create a named branch pinned to this store's current committed point.

        Call as ``work.create_branch("jia")`` on an open working store, or as
        ``MVCCStore.create_branch(work_dir, "jia")`` with a directory path.

        The branch's initial key space is the *entire* committed state at
        the current sequence -- every key, including keys never read before
        -- and the branch is thereafter an independent library with its own
        WAL, layers, transactions, merge and conflict detection.

        Storage sharing is copy-on-write at the immutable-layer level: when
        the current point is already fully compacted, the branch references
        the parent's immutable layer files in place (no bulk copy, so the
        three libraries stay within the small disk budget); otherwise a
        compacted fork base is materialised under ``forks/``.  In both cases
        later parent commits and merges never modify the frozen base.

        Branch publication is crash-atomic: the branch directory and its
        manifest are durable before ``branches.json`` is replaced, so a
        creation whose reply was lost is either fully present under the
        name or absent -- never half-open.
        """
        if not isinstance(self, MVCCStore):
            # Class-style call: MVCCStore.create_branch(parent_dir, name).
            parent_dir = Path(self)
            with MVCCStore.open(parent_dir) as parent:
                return parent.create_branch(name)

        name = validate_branch_name(name)
        with self._lock:
            self._check_open()
            registry = _read_branch_registry(self.data_dir)
            if name in registry:
                # Idempotent retry of an un-acknowledged creation: the
                # confirmed branch is reopened rather than forked again.
                record = registry[name]
                branch_dir = _resolve_branch_dir(self.data_dir, record)
                store = MVCCStore(branch_dir)
                store._branch_name = name
                return store

            fork_seq = self._seq
            branch_dir = self.data_dir / BRANCHES_DIR / name
            if branch_dir.exists() and any(branch_dir.iterdir()):
                # Orphan directory from a crashed pre-registry creation with
                # the same name; remove only the private branch tree so the
                # atomic publication below decides the name.
                import shutil

                shutil.rmtree(branch_dir)
            branch_dir.mkdir(parents=True, exist_ok=True)

            # Choose the immutable base layers for the fork point.
            base_refs: List[dict] = []
            compacted_stack = [self.data_dir / n for n in self._layers]
            stack_complete = bool(self._layers) and self._seq <= self._compacted_seq
            if stack_complete and all(p.exists() for p in compacted_stack):
                # The whole committed state lives in the durable layer stack
                # and no WAL-only commit is newer than the watermark.
                for p in compacted_stack:
                    base_refs.append(
                        {
                            "path": os.path.relpath(p, start=branch_dir),
                            "seq": fork_seq,
                        }
                    )
                base_record_paths = [
                    str(p.relative_to(self.data_dir)) for p in compacted_stack
                ]
            else:
                # Materialise one full snapshot of the current head keyspace.
                forks_dir = self.data_dir / FORKS_DIR
                forks_dir.mkdir(parents=True, exist_ok=True)
                fork_name = f"fork_{_safe_name_component(name)}_{fork_seq:020d}{SNAPSHOT_SUFFIX}"
                fork_path = forks_dir / fork_name
                tmp_fork = forks_dir / (fork_name + TMP_SUFFIX)
                with open(tmp_fork, "wb") as f:
                    for key in sorted(self._chains):
                        chain = self._chains[key]
                        for entry_seq, kind, value in reversed(chain.entries):
                            if entry_seq <= fork_seq:
                                if kind == FRAME_PUT:
                                    f.write(
                                        _pack_frame(FRAME_PUT, entry_seq, key, value)
                                    )
                                break
                    f.write(_pack_frame(FRAME_SNAP_END, fork_seq))
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_fork, fork_path)
                self._fsync_dir_path(forks_dir)
                base_refs.append(
                    {
                        "path": os.path.relpath(fork_path, start=branch_dir),
                        "seq": fork_seq,
                    }
                )
                base_record_paths = [f"{FORKS_DIR}/{fork_name}"]

            branch_manifest = {
                "version": MANIFEST_VERSION,
                "seq": fork_seq,
                "wal": WAL_NAME,
                "layers": [],
                "base_refs": base_refs,
                "branch": {"name": name, "parent": str(self.data_dir)},
            }
            _atomic_write_json(branch_dir / MANIFEST_NAME, branch_manifest)
            marker = {
                "name": name,
                "parent": str(self.data_dir),
                "created_seq": fork_seq,
            }
            _atomic_write_json(branch_dir / BRANCH_MARKER_NAME, marker)
            self._fsync_dir_path(branch_dir)
            self._fsync_dir_path(self.data_dir / BRANCHES_DIR)

            self._crash_branch_hook("after_branch_dir")

            record = {
                "name": name,
                "dir": f"{BRANCHES_DIR}/{name}",
                "base_refs": base_record_paths,
                "base_seq": fork_seq,
                "created_seq": fork_seq,
            }
            registry[name] = record
            _write_branch_registry(self.data_dir, registry)
            self._fsync_dir_path(self.data_dir)

            self._crash_branch_hook("after_registry")

            store = MVCCStore(branch_dir)
            store._branch_name = name
            return store

    # Natural alias for the fork-style spelling.
    fork = create_branch
    new_branch = create_branch
    add_branch = create_branch

    def _crash_branch_hook(self, point: str) -> None:
        """Test-only abrupt-exit hook driven by IGNISDB_CRASH_BRANCH.

        Accepted points cover the publication windows:

        * ``after_branch_dir`` / ``after_manifest`` / ``before_registry``:
          branch directory and manifest are durable but the name is not
          published in ``branches.json`` yet;
        * ``after_registry`` / ``registered`` / ``done``: the branch is
          confirmed and fully openable by name.
        """
        wanted = os.environ.get(BRANCH_CRASH_ENV)
        if not wanted:
            return
        early_points = {"after_branch_dir", "after_manifest", "before_registry", "branch_dir"}
        late_points = {"after_registry", "registered", "done", "complete"}
        if wanted == point or (point == "after_branch_dir" and wanted in early_points) or (
            point == "after_registry" and wanted in late_points
        ):
            os._exit(92)

    def _fsync_dir_path(self, path: os.PathLike) -> None:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # -- recovery ----------------------------------------------------------

    def _recover(self) -> None:
        """Rebuild committed state from immutable layers + WAL.

        Recovery understands three on-disk generations:

        * legacy v1 manifest naming one full ``snapshot_*.igtx``;
        * v2 manifests naming an ordered stack of local layer files;
        * branch manifests whose ``base_refs`` point at immutable layers of
          the parent/working library (shared, not copied).

        Only fully checksummed frames are read, and only batches terminated
        by a COMMIT frame are applied, so a partially written final batch
        leaves no changes.  The uncommitted WAL tail is truncated so later
        appends can never hide behind torn bytes.  A complete batch whose
        confirmation the process never reported still applies as a whole.
        """
        manifest = self._read_manifest()
        wal_path = self._wal_path
        base_seq = 0
        layer_files: List[Tuple[Path, int]] = []  # (path, seq-for-completeness)
        live_layer_names: Set[str] = set()

        if manifest is not None:
            base_seq = int(manifest.get("seq", 0))
            manifest_wal = manifest.get("wal", WAL_NAME)

            # External/fork base layers first: they are the frozen point in
            # time the branch was opened from.
            for ref in manifest.get("base_refs", []) or []:
                ref_path = Path(ref["path"])
                if not ref_path.is_absolute():
                    ref_path = (self.data_dir / ref_path).resolve()
                if ref_path.exists():
                    layer_files.append((ref_path, int(ref.get("seq", base_seq))))
                    self._base_refs.append(
                        {"path": str(ref_path), "seq": int(ref.get("seq", base_seq))}
                    )

            if manifest.get("version", 1) >= 2 or "layers" in manifest:
                names = list(manifest.get("layers", []))
                # A v2 manifest may still list the legacy full snapshot.
                for name in names:
                    candidate = self.data_dir / name
                    if candidate.exists():
                        layer_files.append((candidate, base_seq))
                        live_layer_names.add(candidate.name)
                        self._layers.append(candidate.name)
            else:
                snap_name = manifest["snapshot"]
                candidate = self.data_dir / snap_name
                if candidate.exists() and self._snapshot_is_complete(candidate):
                    layer_files.append((candidate, base_seq))
                    live_layer_names.add(candidate.name)
                    self._layers.append(candidate.name)
                    wal_path = self.data_dir / manifest_wal
                    if not wal_path.exists():
                        # Manifest landed but WAL rotation did not; the
                        # pre-merge WAL still contains the full history.
                        old = self.data_dir / WAL_OLD_NAME
                        wal_path = old if old.exists() else self._wal_path

        # Constructor-supplied external layers (name-based open path).
        for ref in self._base_refs:
            p = Path(ref["path"])
            if p.exists() and not any(lp == p for lp, _ in layer_files):
                layer_files.insert(0, (p, int(ref.get("seq", 0))))

        for layer_path, _seq in layer_files:
            self._apply_snapshot_file(layer_path)

        # Crash window between renaming the old WAL aside and installing the
        # rotated one: the manifest-named WAL may be missing while
        # wal.log.old still holds the complete pre-rotation history.
        if not wal_path.exists():
            old_wal = self.data_dir / WAL_OLD_NAME
            if old_wal.exists():
                wal_path = old_wal

        if wal_path.exists():
            batches, durable_end = _scan_committed_wal(wal_path)
            for seq, batch in batches:
                if seq <= base_seq:
                    # Layers already cover sequences at/below the watermark.
                    continue
                for kind, key, value in batch:
                    self._apply_entry(seq, kind, key, value)
            # Repair a torn/uncommitted tail of the live WAL so subsequent
            # appends start at a clean COMMIT boundary.
            try:
                size = wal_path.stat().st_size
            except OSError:
                size = durable_end
            if wal_path == self._wal_path and durable_end < size:
                with open(wal_path, "r+b") as f:
                    f.truncate(durable_end)
                    f.flush()
                    os.fsync(f.fileno())

        self._compacted_seq = base_seq
        self._seq = max(
            [base_seq] + [seq for seq in self._touch.values()], default=0
        )

        # Remove stale temp files and layer/snapshot files the manifest does
        # not name (orphans left by a crash between layer rename and manifest
        # switch).  Never touch files in subdirectories (branch trees, forks).
        for tmp in self.data_dir.glob(f"*{TMP_SUFFIX}"):
            self._unlink_quiet(tmp)
        for pattern in (
            f"{SNAPSHOT_PREFIX}*{SNAPSHOT_SUFFIX}",
            f"{LAYER_PREFIX}*{SNAPSHOT_SUFFIX}",
        ):
            for layer in self.data_dir.glob(pattern):
                if layer.name not in live_layer_names:
                    self._unlink_quiet(layer)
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

        Storage is layered: the first compaction of a standalone store
        writes one full snapshot.  Later compactions (and every compaction
        of a branch, whose frozen fork base already contains the whole key
        space) write a small delta layer containing only keys touched since
        the previous watermark, while older immutable layers stay in place.
        This is what lets a working library and its branches each replace a
        handful of large packs and merge without rewriting the shared bulk.
        The WAL is always rotated atomically through the manifest.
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

            wal_offset = os.fstat(self._wal_file.fileno()).st_size
            new_seq = head_seq + 1  # layer identity; no data uses it

            # A store with no local layer and no external fork base has all
            # of its state in the WAL: emit one full snapshot.  Otherwise
            # emit a delta of keys touched since the last compaction
            # watermark; their retained history (including versions still
            # visible to open views) travels in the new layer.  A touched key
            # whose retained set is tombstone-only must still be written as a
            # DEL frame: older immutable layers / the fork base may still
            # contain its PUT, and omitting the tombstone would resurrect the
            # key on reopen.
            full_mode = not self._layers and not self._base_refs
            layer_frames: Dict[bytes, List[Tuple[int, int, bytes]]] = {}
            if full_mode:
                for key in sorted(retained):
                    layer_frames[key] = retained[key]
                layer_name = f"{SNAPSHOT_PREFIX}{new_seq:020d}{SNAPSHOT_SUFFIX}"
            else:
                touched_keys = [
                    key
                    for key in sorted(self._chains)
                    if self._touch.get(key, 0) > self._compacted_seq
                ]
                for key in touched_keys:
                    kept = retained.get(key)
                    if kept is not None:
                        layer_frames[key] = kept
                    else:
                        # Retention collapsed this key to its head tombstone
                        # (no open view needs the old PUT): persist that
                        # tombstone so the layered stack stays correct.
                        layer_frames[key] = [self._chains[key].entries[-1]]
                layer_name = (
                    f"{LAYER_PREFIX}{new_seq:020d}{SNAPSHOT_SUFFIX}"
                    if layer_frames
                    else None
                )

            layer_keys = sorted(layer_frames)
            layer_path = self.data_dir / layer_name if layer_name else None
            tmp_layer = (
                self.data_dir / (layer_name + TMP_SUFFIX)
                if layer_name
                else None
            )

        # Long file I/O happens outside the commit mutex; the plan above is
        # immutable, and commits during the merge simply append to the WAL.
        try:
            if tmp_layer is not None:
                with open(tmp_layer, "wb") as f:
                    for key in layer_keys:
                        for entry_seq, kind, value in layer_frames[key]:
                            f.write(_pack_frame(kind, entry_seq, key, value))
                    f.write(_pack_frame(FRAME_SNAP_END, head_seq))
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_layer, layer_path)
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

                # Crash ordering: layer + new WAL are durable before the
                # manifest names them; the manifest rename is the switch.
                manifest_layers = list(self._layers)
                if layer_name is not None:
                    manifest_layers.append(layer_name)
                manifest = {
                    "version": MANIFEST_VERSION,
                    "seq": head_seq,
                    "wal": WAL_NAME,
                    "layers": manifest_layers,
                }
                if self._base_refs:
                    manifest["base_refs"] = list(self._base_refs)
                manifest_tmp = self.data_dir / (MANIFEST_NAME + TMP_SUFFIX)
                with open(manifest_tmp, "w", encoding="utf-8") as f:
                    json.dump(manifest, f, ensure_ascii=False)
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
                if layer_name is not None:
                    self._layers = manifest_layers
                self._compacted_seq = head_seq

                # Commits that landed while the layer file was being written
                # were carried into the new WAL as a tail; reapply them to
                # memory so the live process never loses a batch it already
                # confirmed.  These sequences are newer than every retained
                # entry, so they simply extend the chains.
                tail_max_seq = head_seq
                for frame_seq, batch in _iter_committed_bytes(tail):
                    if frame_seq <= head_seq:
                        continue
                    for kind, key, value in batch:
                        self._apply_entry(frame_seq, kind, key, value)
                    tail_max_seq = max(tail_max_seq, frame_seq)
                self._seq = max(head_seq, tail_max_seq)

                self._crash_hook("after_wal_rotate")

                # Reclaim layer/snapshot files no longer named by the
                # manifest and the pre-merge WAL.  Branch base refs live in
                # the parent directory and are never touched here; all file
                # reads stream and close, so unlink releases blocks at once
                # and any descriptor still open is accounted by disk_usage.
                live_names = set(self._layers)
                for pattern in (
                    f"{SNAPSHOT_PREFIX}*{SNAPSHOT_SUFFIX}",
                    f"{LAYER_PREFIX}*{SNAPSHOT_SUFFIX}",
                ):
                    for layer in self.data_dir.glob(pattern):
                        if layer.name not in live_names:
                            self._unlink_quiet(layer)
                self._unlink_quiet(old_wal)
                self._fsync_dir()
        except BaseException:
            if tmp_layer is not None:
                self._unlink_quiet(tmp_layer)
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


# ---------------------------------------------------------------------------
# Module-level named-branch convenience API
# ---------------------------------------------------------------------------

def _as_parent_store(parent: "os.PathLike | MVCCStore") -> "MVCCStore":
    if isinstance(parent, MVCCStore):
        return parent
    return MVCCStore.open(parent)


def create_branch(parent: "os.PathLike | MVCCStore", name: str) -> "MVCCStore":
    """Create a named branch from an open working store or its directory.

    If *parent* is a path, a short-lived working-store handle is opened for
    the registry update; the returned branch is an independent library.
    """
    if isinstance(parent, MVCCStore):
        return parent.create_branch(name)
    with MVCCStore.open(parent) as db:
        return db.create_branch(name)


def open_branch(parent: "os.PathLike | MVCCStore", name: str) -> "MVCCStore":
    """Reopen a named branch from an open working store or its directory."""
    if isinstance(parent, MVCCStore):
        return parent.open_branch(name)
    return MVCCStore.open_branch(parent, name)


def list_branches(parent: "os.PathLike | MVCCStore") -> List[str]:
    """List confirmed branch names of a working store or directory."""
    if isinstance(parent, MVCCStore):
        return parent.list_branches()
    return sorted(_read_branch_registry(Path(parent)).keys())


def allocated_bytes(path: os.PathLike, *, include_deleted_open: bool = True) -> int:
    """Bytes actually allocated under *path* (``st_blocks`` accounting).

    Optionally adds blocks of files unlinked but still open by this process
    (the same accounting :meth:`MVCCStore.disk_usage` uses).  Hard-linked
    directory entries are counted per entry, matching a plain directory
    walk; use :func:`unique_allocated_bytes` for inode-deduplicated ``du``
    semantics.
    """
    total = 0
    root = Path(path)
    if root.exists():
        for dirpath, _dirs, files in os.walk(root):
            for name in files:
                try:
                    st = os.stat(os.path.join(dirpath, name))
                except OSError:
                    continue
                total += st.st_blocks * 512
    if include_deleted_open:
        total += MVCCStore._deleted_open_file_bytes()
    return total


def unique_allocated_bytes(path: os.PathLike) -> int:
    """Allocated bytes under *path* counting each hard-linked inode once."""
    total = 0
    seen_inodes: Set[Tuple[int, int]] = set()
    root = Path(path)
    if root.exists():
        for dirpath, _dirs, files in os.walk(root):
            for name in files:
                try:
                    st = os.stat(os.path.join(dirpath, name))
                except OSError:
                    continue
                ident = (st.st_dev, st.st_ino)
                if ident in seen_inodes:
                    continue
                seen_inodes.add(ident)
                total += st.st_blocks * 512
    return total
