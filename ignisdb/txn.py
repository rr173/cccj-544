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
* Named branches: independent forks pinned to a commit point over the
  whole key space, with crash-atomic creation and name-based reopen.
* Branch publishing: a directly derived named branch can be previewed and
  published back into its working library as one adjudicated, atomic
  round.  A preview lists the experiment side's net changes against the
  round baselines (the branch-creation values for round one), both sides'
  current values and the conflicts needing a human choice.  Committing
  with a caller-chosen publish number applies the adopted changes, the
  next round's baselines and the idempotent publish result as a single
  WAL batch, so all three always recover together.
* Branch handover: a group of binary keys can be moved atomically between
  two named branches directly derived from the same working library.  The
  whole group is validated against the committed data of both sides (the
  source must hold every key, the target must hold none) and committed
  through a shared coordinator log whose DONE record is the atomic commit
  point; each branch then carries its own part in its own WAL, so either
  side recovers the outcome independently of the other.

Keys and values are non-empty ``bytes``.  Deleted keys are represented
internally by tombstones and are never visible to users.
"""

from __future__ import annotations

import base64
import json
import os
import struct
import threading
import uuid
import weakref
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
#
# A branch-publish round is one such batch as well: optional PUT/DEL frames
# for the adopted keys, exactly one PUBLISH frame carrying the round record
# (branch name, publish id, adjudicated baselines and the idempotent
# result), and a COMMIT frame.  The working library's data, the next
# round's comparison baselines and the publish-id result therefore always
# recover together; a partially written round never happened, and a fully
# flushed round whose reply was lost still applies as a whole.
#
# A branch handover appears in each participant's WAL as one such batch
# too: DEL frames (source side) or PUT frames (target side) for the moved
# keys, exactly one HANDOVER frame carrying the handover id and role, and
# a COMMIT frame.  The handover's atomic commit point is the DONE record
# in the shared coordinator log (see the handover section below); each
# branch's own batch makes the outcome part of its own durable history,
# and a HANDOVER ledger frame inside merge layers keeps the applied-id
# set intact across WAL rotations.

FRAME_MAGIC = b"IGTX"
FRAME_PUT = 1
FRAME_DEL = 2
FRAME_COMMIT = 3
FRAME_SNAP_END = 4
FRAME_PUBLISH = 5
FRAME_HANDOVER = 6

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
HANDOVER_LOG_NAME = "handover.log"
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

# Crash-injection points honoured by the publish machinery (test only).
PUBLISH_CRASH_ENV = "IGNISDB_CRASH_PUBLISH"

# Crash-injection points honoured by the handover machinery (test only).
HANDOVER_CRASH_ENV = "IGNISDB_CRASH_HANDOVER"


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


class PublishError(Exception):
    """Base class for branch-publish failures."""


class PublishStale(PublishError):
    """The preview no longer matches current state; preview again.

    Raised when the experiment side's pending key set or values changed,
    when any previewed working-library value changed, or when the branch
    already has a newer successful publish round.  The whole round is
    rejected; the maintainer may preview again and resubmit.
    """


class PublishIdConflict(PublishError):
    """A successful publish id was resubmitted with a different proposal.

    Resending the exact same preview with the same choices returns the
    original result; the same id with a different proposal or different
    choices is explicitly rejected.
    """


class HandoverError(Exception):
    """Base class for branch-handover failures."""


class HandoverRejected(HandoverError):
    """The whole key group was refused; both branches are unchanged.

    Raised when the source branch is missing any key of the group, or
    when the target branch already holds any of them, judged against the
    committed data of both branches at the moment the handover would take
    effect.  Nothing is written on either side.
    """


# Adjudication choices for conflicting keys in a publish round.
PUBLISH_THEIRS = "theirs"  # adopt the experiment (branch) value
PUBLISH_OURS = "ours"      # keep the working-library value


class PublishChoice:
    """Named constants for per-conflict publish choices."""

    THEIRS = PUBLISH_THEIRS
    OURS = PUBLISH_OURS
    ADOPT = PUBLISH_THEIRS
    KEEP = PUBLISH_OURS


_THEIRS_ALIASES = {"theirs", "branch", "experiment", "trial", "adopt", "take"}
_OURS_ALIASES = {"ours", "work", "working", "keep", "retain", "stay"}


def _normalize_choice(value: object) -> str:
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in _THEIRS_ALIASES:
            return PUBLISH_THEIRS
        if lowered in _OURS_ALIASES:
            return PUBLISH_OURS
    raise ValueError(
        f"unknown publish choice {value!r}; use 'theirs' (adopt the "
        "experiment value) or 'ours' (keep the working value)"
    )


def validate_publish_id(publish_id: object) -> str:
    """Validate a caller-supplied publish number and return it as a str."""
    if isinstance(publish_id, bool):
        raise TypeError("publish id must be a str or int")
    if isinstance(publish_id, int):
        publish_id = str(publish_id)
    if not isinstance(publish_id, str):
        raise TypeError("publish id must be a str or int")
    if not publish_id:
        raise ValueError("publish id must be non-empty")
    if len(publish_id.encode("utf-8")) > 200:
        raise ValueError("publish id is too long (max 200 UTF-8 bytes)")
    return publish_id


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

    A batch is a run of PUT/DEL/PUBLISH/HANDOVER frames sharing one
    sequence followed by a COMMIT frame at that sequence.  Frames from a
    torn batch are dropped when the next valid commit boundary cannot be
    reconciled with them.
    """
    batch: List[Tuple[int, bytes, bytes]] = []
    batch_seq: Optional[int] = None
    for kind, seq, key, value in _iter_frames(path):
        if kind in (FRAME_PUT, FRAME_DEL, FRAME_PUBLISH, FRAME_HANDOVER):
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
        if kind in (FRAME_PUT, FRAME_DEL, FRAME_PUBLISH, FRAME_HANDOVER):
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
            if kind in (FRAME_PUT, FRAME_DEL, FRAME_PUBLISH, FRAME_HANDOVER):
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


def _read_json_quiet(path: Path) -> Optional[dict]:
    """Read a JSON object, returning None if missing or unreadable."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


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


# ---------------------------------------------------------------------------
# Branch publishing: previews, results and the durable publish ledger
# ---------------------------------------------------------------------------

def _b64(value: Optional[bytes]) -> Optional[str]:
    if value is None:
        return None
    return base64.b64encode(value).decode("ascii")


def _unb64(text: Optional[str]) -> Optional[bytes]:
    if text is None:
        return None
    return base64.b64decode(text.encode("ascii"))


@dataclass(frozen=True)
class PublishChange:
    """One key's previewed change in a publish round.

    ``None`` values mean the key is missing on that side; missing and
    present are distinct states.  ``conflict`` is set only when the working
    library also has a net change for the key *and* the two current values
    differ, so a human choice is required.
    """

    key: bytes
    branch_baseline: Optional[bytes]   # experiment-side comparison base
    work_baseline: Optional[bytes]     # working-library comparison base
    branch_value: Optional[bytes]      # current experiment value
    work_value: Optional[bytes]        # current working-library value
    conflict: bool

    @property
    def kind(self) -> str:
        """'add', 'replace' or 'delete' from the experiment side's view."""
        if self.branch_value is None:
            return "delete"
        if self.branch_baseline is None:
            return "add"
        return "replace"


class PublishPreview:
    """A computed publish round: net experiment changes and conflicts.

    The preview is the proposal that :meth:`MVCCStore.commit_publish`
    validates and applies.  It is immutable; serialize it with
    :meth:`to_dict` (and rebuild with :meth:`from_dict`) to resubmit an
    identical proposal after a process restart.
    """

    __slots__ = ("branch", "base_round", "changes", "_branch_store", "_parent_dir")

    def __init__(
        self,
        branch: str,
        base_round: int,
        changes: Dict[bytes, PublishChange],
        _branch_store: "Optional[MVCCStore]" = None,
        _parent_dir: Optional[str] = None,
    ):
        self.branch = branch
        self.base_round = base_round
        self.changes = changes
        self._branch_store = _branch_store
        self._parent_dir = _parent_dir

    @property
    def keys(self) -> List[bytes]:
        """Keys with a net experiment-side change, sorted."""
        return list(self.changes)

    @property
    def conflicts(self) -> List[bytes]:
        """Keys needing a human choice at commit time."""
        return [key for key, change in self.changes.items() if change.conflict]

    def __len__(self) -> int:
        return len(self.changes)

    def __bool__(self) -> bool:
        return bool(self.changes)

    def __iter__(self):
        return iter(self.changes.values())

    def __repr__(self) -> str:
        return (
            f"PublishPreview(branch={self.branch!r}, "
            f"base_round={self.base_round}, keys={len(self.changes)}, "
            f"conflicts={len(self.conflicts)})"
        )

    def _proposal(self) -> Dict[bytes, Tuple[Optional[bytes], Optional[bytes]]]:
        """The identity of this proposal: key -> (branch value, work value)."""
        return {
            key: (change.branch_value, change.work_value)
            for key, change in self.changes.items()
        }

    def to_dict(self) -> dict:
        """A JSON-able snapshot of this proposal for later resubmission."""
        return {
            "branch": self.branch,
            "base_round": self.base_round,
            "parent_dir": self._parent_dir,
            "changes": [
                [
                    _b64(key),
                    _b64(change.branch_baseline),
                    _b64(change.work_baseline),
                    _b64(change.branch_value),
                    _b64(change.work_value),
                    change.conflict,
                ]
                for key, change in self.changes.items()
            ],
        }

    @classmethod
    def from_dict(cls, doc: dict) -> "PublishPreview":
        changes: Dict[bytes, PublishChange] = {}
        for item in doc.get("changes", []):
            key = _unb64(item[0])
            changes[key] = PublishChange(
                key=key,
                branch_baseline=_unb64(item[1]),
                work_baseline=_unb64(item[2]),
                branch_value=_unb64(item[3]),
                work_value=_unb64(item[4]),
                conflict=bool(item[5]),
            )
        return cls(
            branch=doc["branch"],
            base_round=int(doc["base_round"]),
            changes=changes,
            _parent_dir=doc.get("parent_dir"),
        )


@dataclass
class PublishResult:
    """The adjudicated outcome of one successful publish round."""

    branch: str
    publish_id: str
    round: int
    # Every key of the round mapped to its working-library result
    # (None = the key is absent there after the round).
    applied: Dict[bytes, Optional[bytes]]
    # Normalized per-conflict choices that were adjudicated.
    choices: Dict[bytes, str]

    @property
    def keys(self) -> List[bytes]:
        return list(self.applied)


class _BranchPublishState:
    """Durable per-branch publish ledger entry."""

    __slots__ = ("round", "baselines", "ids")

    def __init__(self) -> None:
        # Number of successful rounds adjudicated for this branch.
        self.round = 0
        # key -> (experiment baseline, working baseline), advanced by every
        # round that included the key; keys absent here still compare
        # against the branch-creation value.
        self.baselines: Dict[bytes, Tuple[Optional[bytes], Optional[bytes]]] = {}
        # publish id -> round record (proposal, choices, result).
        self.ids: Dict[str, dict] = {}


def _round_record_to_json(record: dict) -> dict:
    return {
        "type": "round",
        "branch": record["branch"],
        "id": record["id"],
        "round": record["round"],
        "proposal": [
            [_b64(key), _b64(branch_value), _b64(work_value)]
            for key, (branch_value, work_value) in sorted(record["proposal"].items())
        ],
        "choices": {
            _b64(key): choice for key, choice in sorted(record["choices"].items())
        },
        "applied": [
            [_b64(key), _b64(value)] for key, value in sorted(record["applied"].items())
        ],
        "baselines": [
            [_b64(key), _b64(exp_base), _b64(work_base)]
            for key, (exp_base, work_base) in sorted(record["baselines"].items())
        ],
    }


def _encode_round_record(record: dict) -> bytes:
    return json.dumps(_round_record_to_json(record), ensure_ascii=False).encode("utf-8")


def _decode_round_record(doc: dict) -> Optional[dict]:
    try:
        branch = doc["branch"]
        pid = doc["id"]
        round_no = int(doc["round"])
        proposal = {}
        for k, branch_value, work_value in doc.get("proposal", []):
            proposal[_unb64(k)] = (_unb64(branch_value), _unb64(work_value))
        choices = {_unb64(k): v for k, v in doc.get("choices", {}).items()}
        applied = {}
        for k, v in doc.get("applied", []):
            applied[_unb64(k)] = _unb64(v)
        baselines = {}
        for k, e, w in doc.get("baselines", []):
            baselines[_unb64(k)] = (_unb64(e), _unb64(w))
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(branch, str) or not isinstance(pid, str):
        return None
    return {
        "branch": branch,
        "id": pid,
        "round": round_no,
        "proposal": proposal,
        "choices": choices,
        "applied": applied,
        "baselines": baselines,
    }


def _encode_ledger_snapshot(ledger: Dict[str, _BranchPublishState]) -> bytes:
    doc = {"type": "ledger", "branches": {}}
    for name in sorted(ledger):
        state = ledger[name]
        doc["branches"][name] = {
            "round": state.round,
            "baselines": [
                [_b64(key), _b64(exp_base), _b64(work_base)]
                for key, (exp_base, work_base) in sorted(state.baselines.items())
            ],
            "ids": {
                pid: _round_record_to_json(record)
                for pid, record in sorted(state.ids.items())
            },
        }
    return json.dumps(doc, ensure_ascii=False).encode("utf-8")


def _decode_ledger_snapshot(doc: dict) -> Dict[str, _BranchPublishState]:
    ledger: Dict[str, _BranchPublishState] = {}
    branches = doc.get("branches")
    if not isinstance(branches, dict):
        return ledger
    for name, payload in branches.items():
        if not isinstance(name, str) or not isinstance(payload, dict):
            continue
        state = _BranchPublishState()
        try:
            state.round = int(payload.get("round", 0))
        except (TypeError, ValueError):
            state.round = 0
        for item in payload.get("baselines", []):
            try:
                key = _unb64(item[0])
                state.baselines[key] = (_unb64(item[1]), _unb64(item[2]))
            except (TypeError, ValueError, IndexError):
                continue
        ids = payload.get("ids", {})
        if isinstance(ids, dict):
            for _pid, record_doc in ids.items():
                record = _decode_round_record(record_doc)
                if record is not None:
                    state.ids[record["id"]] = record
        ledger[name] = state
    return ledger


def _result_from_record(record: dict) -> PublishResult:
    return PublishResult(
        branch=record["branch"],
        publish_id=record["id"],
        round=record["round"],
        applied=dict(record["applied"]),
        choices=dict(record["choices"]),
    )


def _normalize_choices(choices: object, preview: "PublishPreview") -> Dict[bytes, str]:
    """Normalize the caller's adjudication choices to {key: 'theirs'|'ours'}."""
    if choices is None:
        return {}
    if isinstance(choices, str):
        choice = _normalize_choice(choices)
        return {
            key: choice for key, change in preview.changes.items() if change.conflict
        }
    if not isinstance(choices, dict):
        raise TypeError(
            "choices must be a dict of key -> choice, a single choice "
            "string applied to every conflict, or None"
        )
    normalized: Dict[bytes, str] = {}
    for key, value in choices.items():
        _validate_key(key)
        normalized[key] = _normalize_choice(value)
    return normalized


# ---------------------------------------------------------------------------
# Branch handover: atomic key-group moves between sibling named branches
# ---------------------------------------------------------------------------
#
# A handover moves a whole group of binary keys from one named branch to a
# sibling branch of the same working library.  The group is validated and
# committed under both branches' locks (acquired in a deterministic global
# order, so two opposite-direction handovers simply serialize), then made
# durable in three steps:
#
# 1. A DONE record -- naming both branches and carrying every key with its
#    value -- is appended to the shared coordinator log
#    ``<working library>/handover.log`` and fsynced.  This record is the
#    atomic commit point of the handover: once it is durable the handover
#    is irrevocable, and before it exists the handover never happened.
# 2. Each branch's own WAL receives its part as one ordinary committed
#    batch (DEL frames on the source, PUT frames with the original values
#    on the target, plus a HANDOVER marker frame carrying the handover id),
#    so the outcome lives in each branch's own history.
# 3. Once both sides are durable the coordinator record is garbage
#    collected; the log only ever retains handovers whose outcome is not
#    yet durable on both branches.
#
# Recovery is per-branch and independent: a branch that opens and finds a
# DONE record naming it, without the matching marker in its own WAL or
# layers, rolls its part forward from the DONE record alone -- it never
# needs the other branch (or the working library) to be opened.  A torn
# DONE record is ignored like any torn tail, so a half-written handover
# uniformly never happened on both sides.


@dataclass
class HandoverResult:
    """The outcome of one successful branch handover."""

    source: str
    target: str
    handover_id: str
    # Every moved key mapped to the value the target branch now reads.
    moved: Dict[bytes, bytes]

    @property
    def keys(self) -> List[bytes]:
        return list(self.moved)


def _encode_handover_marker(
    handover_id: str, role: str, peer: str, keys: List[bytes]
) -> bytes:
    """The HANDOVER frame payload recorded in a branch's own WAL batch."""
    return json.dumps(
        {
            "type": "handover",
            "id": handover_id,
            "role": role,
            "peer": peer,
            "keys": [_b64(key) for key in keys],
        },
        ensure_ascii=False,
    ).encode("utf-8")


def _encode_handover_ledger(ids) -> bytes:
    """Snapshot of a branch's applied-handover id set, carried in layers."""
    return json.dumps(
        {"type": "handover_ledger", "ids": sorted(ids)}, ensure_ascii=False
    ).encode("utf-8")


# Process-local locks serializing coordinator-log access per working
# library.  The lock is always the last one acquired (after any store
# locks), so lock ordering stays cycle-free.
_COORDINATOR_LOCKS_GUARD = threading.Lock()
_COORDINATOR_LOCKS: Dict[str, threading.Lock] = {}


def _coordinator_lock(parent_dir: object) -> threading.Lock:
    real = os.path.realpath(str(parent_dir))
    with _COORDINATOR_LOCKS_GUARD:
        lock = _COORDINATOR_LOCKS.get(real)
        if lock is None:
            lock = threading.Lock()
            _COORDINATOR_LOCKS[real] = lock
        return lock


def _scan_coordinator_log(path: Path) -> Tuple[List[Tuple[str, dict]], int]:
    """Scan the coordinator log.

    Returns ``(records, durable_end)`` where *records* is the ordered list
    of ``(handover_id, doc)`` for every intact frame and *durable_end* is
    the byte offset after the last intact frame; anything beyond it is a
    torn tail left by an abrupt exit and may be truncated.
    """
    path = Path(path)
    records: List[Tuple[str, dict]] = []
    durable_end = 0
    if not path.exists():
        return records, durable_end
    with open(path, "rb") as f:
        while True:
            head = _read_exact(f, _HEADER.size)
            if not head or len(head) < _HEADER.size:
                break
            magic, kind, _seq, klen, vlen = _HEADER.unpack(head)
            if magic != FRAME_MAGIC or kind != FRAME_HANDOVER:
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
            durable_end = f.tell()
            try:
                doc = json.loads(value.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                continue
            if not isinstance(doc, dict):
                continue
            if doc.get("type") not in ("handover_done", "handover_applied"):
                continue
            hid = doc.get("id")
            if not isinstance(hid, str) or not hid:
                continue
            records.append((hid, doc))
    return records, durable_end


def _coordinator_prepare_locked(parent_dir: Path) -> Path:
    """Repair a torn coordinator-log tail so appends start clean."""
    path = Path(parent_dir) / HANDOVER_LOG_NAME
    _records, durable_end = _scan_coordinator_log(path)
    try:
        size = path.stat().st_size
    except OSError:
        size = durable_end
    if path.exists() and durable_end < size:
        with open(path, "r+b") as f:
            f.truncate(durable_end)
            f.flush()
            os.fsync(f.fileno())
    return path


def _coordinator_append_locked(parent_dir: Path, handover_id: str, doc: dict) -> None:
    """Append one record to the coordinator log and make it durable."""
    path = Path(parent_dir) / HANDOVER_LOG_NAME
    created = not path.exists()
    frame = _pack_frame(
        FRAME_HANDOVER,
        0,
        handover_id.encode("utf-8"),
        json.dumps(doc, ensure_ascii=False).encode("utf-8"),
    )
    with open(path, "ab") as f:
        f.write(frame)
        f.flush()
        os.fsync(f.fileno())
    if created:
        fd = os.open(str(parent_dir), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _gc_coordinator_locked(parent_dir: Path, extra_fully_applied) -> None:
    """Drop records of handovers whose outcome is durable on both branches.

    A DONE record may be forgotten once both participants recorded their
    APPLIED marker (each is written only after that branch's own WAL holds
    the handover batch), or once the caller vouches for both sides (the
    live commit path, which has just fsynced both WALs).
    """
    path = Path(parent_dir) / HANDOVER_LOG_NAME
    if not path.exists():
        return
    records, _durable_end = _scan_coordinator_log(path)
    if not records:
        return
    dones: Dict[str, dict] = {}
    applied: Dict[str, Set[str]] = {}
    for hid, doc in records:
        if doc["type"] == "handover_done":
            dones[hid] = doc
        elif doc["type"] == "handover_applied":
            branch = doc.get("branch")
            if isinstance(branch, str):
                applied.setdefault(hid, set()).add(branch)
    fully: Set[str] = set(extra_fully_applied)
    for hid, doc in dones.items():
        have = applied.get(hid, set())
        if doc.get("source") in have and doc.get("target") in have:
            fully.add(hid)
    if not fully:
        return
    kept = [(hid, doc) for hid, doc in records if hid not in fully]
    if len(kept) == len(records):
        return
    tmp = path.with_name(path.name + TMP_SUFFIX)
    with open(tmp, "wb") as f:
        for hid, doc in kept:
            f.write(
                _pack_frame(
                    FRAME_HANDOVER,
                    0,
                    hid.encode("utf-8"),
                    json.dumps(doc, ensure_ascii=False).encode("utf-8"),
                )
            )
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fd = os.open(str(parent_dir), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _normalize_handover_keys(keys: object) -> List[bytes]:
    """Validate the handover key group, deduplicated in first-seen order."""
    if isinstance(keys, (bytes, bytearray, str)):
        raise TypeError(
            "keys must be an iterable of bytes keys, not a single key"
        )
    try:
        iterator = iter(keys)  # type: ignore[arg-type]
    except TypeError:
        raise TypeError("keys must be an iterable of bytes keys") from None
    key_list: List[bytes] = []
    seen: Set[bytes] = set()
    for key in iterator:
        key = _validate_key(key)
        if key not in seen:
            seen.add(key)
            key_list.append(key)
    return key_list


# ---------------------------------------------------------------------------
# Process-local registry of open stores
# ---------------------------------------------------------------------------
#
# Publishing needs the working library and the branch in one process.  When
# a branch was opened without a parent handle (class-style ``open_branch``
# or by directory), the registry lets it find the already-open working
# library instead of opening a second handle on the same directory.

_OPEN_STORES_LOCK = threading.Lock()
_OPEN_STORES: Dict[str, "weakref.ReferenceType[MVCCStore]"] = {}


def _register_open_store(store: "MVCCStore") -> None:
    real = os.path.realpath(str(store.data_dir))
    with _OPEN_STORES_LOCK:
        _OPEN_STORES[real] = weakref.ref(store)


def _deregister_open_store(store: "MVCCStore") -> None:
    real = os.path.realpath(str(store.data_dir))
    with _OPEN_STORES_LOCK:
        ref = _OPEN_STORES.get(real)
        if ref is not None and ref() is store:
            del _OPEN_STORES[real]


def _find_open_store(path: os.PathLike) -> "Optional[MVCCStore]":
    real = os.path.realpath(str(path))
    with _OPEN_STORES_LOCK:
        ref = _OPEN_STORES.get(real)
        store = ref() if ref is not None else None
        if store is None:
            _OPEN_STORES.pop(real, None)
    if store is not None and not store._closed:
        return store
    return None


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

        # Branch-publish state.  ``_publish_ledger`` maps branch name to its
        # durable ledger (round counter, per-key baselines, id results); it
        # is rebuilt from PUBLISH frames during recovery and carried through
        # merges as snapshot frames inside layer files.  ``_creation_cache``
        # is this branch's immutable fork-point key space, computed lazily
        # from the shared base layers.  ``_parent``/``_parent_dir`` link a
        # branch handle to its working library for publish operations.
        self._publish_ledger: Dict[str, _BranchPublishState] = {}
        self._creation_cache: Optional[Dict[bytes, bytes]] = None
        self._parent: Optional["MVCCStore"] = None
        self._parent_dir: Optional[str] = None
        self._owns_parent = False
        self._resolved_branches: Dict[str, "MVCCStore"] = {}
        self._owned_resolved: Set[str] = set()

        # Ids of handovers this branch has applied (as source or target).
        # Rebuilt from HANDOVER frames in the WAL and from ledger snapshots
        # carried inside layer files; used to make recovery roll-forward
        # idempotent.  Only ever grows during the life of a store object.
        self._handover_applied: Set[str] = set()

        self._recover()
        self._wal_file = open(self._wal_path, "ab")
        self._recover_handovers()
        _register_open_store(self)

    @staticmethod
    def _make_txn_set():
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
        owned_branches: List["MVCCStore"] = []
        owned_parent: "Optional[MVCCStore]" = None
        with self._lock:
            if self._closed:
                return
            if self._wal_file is not None:
                self._wal_file.flush()
                os.fsync(self._wal_file.fileno())
                self._wal_file.close()
                self._wal_file = None
            self._closed = True
            _deregister_open_store(self)
            # Branch handles this store opened implicitly for name-based
            # publish operations; user-held handles are untouched.
            for name in list(self._owned_resolved):
                handle = self._resolved_branches.pop(name, None)
                if handle is not None:
                    owned_branches.append(handle)
            self._owned_resolved.clear()
            if self._owns_parent:
                owned_parent = self._parent
            self._parent = None
        # Close implicitly opened handles after releasing our lock: lock
        # ordering (working library before branch) can never deadlock with
        # an in-flight publish.
        for handle in owned_branches:
            if not handle._closed:
                handle.close()
        if owned_parent is not None and not owned_parent._closed:
            owned_parent.close()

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
            store._parent_dir = str(parent_dir)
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
        branch._parent = store
        branch._parent_dir = str(store.data_dir)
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
                store._parent = self
                store._parent_dir = str(self.data_dir)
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
            store._parent = self
            store._parent_dir = str(self.data_dir)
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
        layer_files: List[Tuple[Path, int, bool]] = []  # (path, seq, is_base_ref)
        live_layer_names: Set[str] = set()

        if manifest is not None:
            base_seq = int(manifest.get("seq", 0))
            manifest_wal = manifest.get("wal", WAL_NAME)

            # External/fork base layers first: they are the frozen point in
            # time the branch was opened from.  They are borrowed data: any
            # PUBLISH frames inside them belong to the *parent's* ledger and
            # are skipped here.
            for ref in manifest.get("base_refs", []) or []:
                ref_path = Path(ref["path"])
                if not ref_path.is_absolute():
                    ref_path = (self.data_dir / ref_path).resolve()
                if ref_path.exists():
                    layer_files.append((ref_path, int(ref.get("seq", base_seq)), True))
                    self._base_refs.append(
                        {"path": str(ref_path), "seq": int(ref.get("seq", base_seq))}
                    )

            if manifest.get("version", 1) >= 2 or "layers" in manifest:
                names = list(manifest.get("layers", []))
                # A v2 manifest may still list the legacy full snapshot.
                for name in names:
                    candidate = self.data_dir / name
                    if candidate.exists():
                        layer_files.append((candidate, base_seq, False))
                        live_layer_names.add(candidate.name)
                        self._layers.append(candidate.name)
            else:
                snap_name = manifest["snapshot"]
                candidate = self.data_dir / snap_name
                if candidate.exists() and self._snapshot_is_complete(candidate):
                    layer_files.append((candidate, base_seq, False))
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
            if p.exists() and not any(lp == p for lp, _, _ in layer_files):
                layer_files.insert(0, (p, int(ref.get("seq", 0)), True))

        for layer_path, _seq, is_base_ref in layer_files:
            self._apply_snapshot_file(layer_path, include_publish=not is_base_ref)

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
        # ``self._seq`` already reflects every applied entry, including
        # publish-only batches that touch no key and therefore leave no
        # trace in ``_touch``.
        self._seq = max(
            [base_seq, self._seq] + [seq for seq in self._touch.values()], default=0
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

    def _apply_snapshot_file(self, path: Path, include_publish: bool = True) -> None:
        """Replay a compacted snapshot.

        Snapshot files hold raw version frames (no COMMIT boundary; the
        SNAP_END marker proves completeness) ordered by key, so each frame
        is applied directly in sequence order.  PUBLISH frames carry the
        store's own publish-ledger snapshot and HANDOVER frames its own
        applied-handover ledger; both are ignored when the file is a
        borrowed fork base owned by a parent library.
        """
        for kind, seq, key, value in _iter_frames(path):
            if kind in (FRAME_PUT, FRAME_DEL):
                self._apply_entry(seq, kind, key, value)
            elif kind in (FRAME_PUBLISH, FRAME_HANDOVER) and include_publish:
                self._apply_entry(seq, kind, key, value)

    def _apply_entry(self, seq: int, kind: int, key: bytes, value: bytes) -> None:
        if kind == FRAME_PUBLISH:
            self._apply_publish_frame(key, value)
            self._seq = max(self._seq, seq)
            return
        if kind == FRAME_HANDOVER:
            self._apply_handover_frame(value)
            self._seq = max(self._seq, seq)
            return
        chain = self._chains.get(key)
        if chain is None:
            chain = _Chain()
            self._chains[key] = chain
        # Replay is ordered; guard anyway against duplicate re-delivery.
        if not chain.entries or chain.entries[-1][0] < seq:
            chain.entries.append((seq, kind, value))
        self._touch[key] = seq
        self._seq = max(self._seq, seq)

    # -- publish ledger ------------------------------------------------------

    def _apply_publish_frame(self, key: bytes, value: bytes) -> None:
        """Apply one PUBLISH frame from a WAL batch or a layer file."""
        try:
            doc = json.loads(value.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return
        if not isinstance(doc, dict):
            return
        doc_type = doc.get("type")
        if doc_type == "ledger":
            # A full snapshot of the ledger at a merge watermark; layers
            # are applied oldest-first, so later snapshots replace earlier.
            self._publish_ledger = _decode_ledger_snapshot(doc)
        elif doc_type == "round":
            record = _decode_round_record(doc)
            if record is not None:
                self._apply_publish_record(record)

    def _apply_publish_record(self, record: dict) -> None:
        """Fold one adjudicated round into the ledger (idempotent)."""
        state = self._publish_ledger.get(record["branch"])
        if state is None:
            state = _BranchPublishState()
            self._publish_ledger[record["branch"]] = state
        if record["id"] in state.ids:
            # Duplicate delivery (e.g. a publish that committed while a
            # merge was rotating the WAL is replayed from the tail).
            return
        state.baselines.update(record["baselines"])
        state.ids[record["id"]] = record
        state.round = max(state.round, record["round"])

    # -- handover ledger -----------------------------------------------------

    def _apply_handover_frame(self, value: bytes) -> None:
        """Apply one HANDOVER frame from a WAL batch or a layer file."""
        try:
            doc = json.loads(value.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return
        if not isinstance(doc, dict):
            return
        doc_type = doc.get("type")
        if doc_type == "handover":
            hid = doc.get("id")
            if isinstance(hid, str) and hid:
                self._handover_applied.add(hid)
        elif doc_type == "handover_ledger":
            # A snapshot of the applied-id set taken at a merge watermark;
            # ids only ever accumulate, so snapshots union together.
            ids = doc.get("ids")
            if isinstance(ids, list):
                for hid in ids:
                    if isinstance(hid, str) and hid:
                        self._handover_applied.add(hid)

    def _recover_handovers(self) -> None:
        """Roll forward this branch's part of any durable handover.

        Runs at open time, right after the local WAL is replayed.  A
        handover's DONE record in the shared coordinator log is its commit
        point: if this branch is a participant and its own history does not
        yet contain the handover's marker, the missing part is appended to
        this branch's WAL as one committed batch and applied.  Each side
        recovers on its own -- opening one branch never requires the other
        branch, or the working library, to be opened.  A handover whose
        DONE record never landed (or is torn) left no trace anywhere and
        uniformly never happened.
        """
        name, parent_dir = self._branch_identity()
        if name is None or parent_dir is None:
            return  # not a named branch: handovers do not concern this store
        log_path = Path(parent_dir) / HANDOVER_LOG_NAME
        if not log_path.exists():
            return
        lock = _coordinator_lock(parent_dir)
        with lock:
            _coordinator_prepare_locked(Path(parent_dir))
            records, _durable_end = _scan_coordinator_log(log_path)
            if not records:
                return
            dones: Dict[str, dict] = {}
            applied: Dict[str, Set[str]] = {}
            order: List[str] = []
            for hid, doc in records:
                if doc["type"] == "handover_done":
                    if hid not in dones:
                        order.append(hid)
                    dones[hid] = doc
                elif doc["type"] == "handover_applied":
                    branch = doc.get("branch")
                    if isinstance(branch, str):
                        applied.setdefault(hid, set()).add(branch)
            for hid in order:
                record = dones[hid]
                is_source = record.get("source") == name
                is_target = record.get("target") == name
                if not (is_source or is_target):
                    continue
                if hid not in self._handover_applied:
                    items = [
                        (_unb64(k), _unb64(v)) for k, v in record.get("items", [])
                    ]
                    keys = [k for k, _v in items]
                    role = "source" if is_source else "target"
                    peer = record.get("target") if is_source else record.get("source")
                    marker = _encode_handover_marker(hid, role, peer or "", keys)
                    seq = self._seq + 1
                    frames = []
                    for k, v in items:
                        if is_source:
                            frames.append(_pack_frame(FRAME_DEL, seq, k, b""))
                        else:
                            frames.append(_pack_frame(FRAME_PUT, seq, k, v))
                    frames.append(_pack_frame(FRAME_HANDOVER, seq, b"", marker))
                    frames.append(_pack_frame(FRAME_COMMIT, seq))
                    self._wal_file.write(b"".join(frames))
                    self._wal_file.flush()
                    os.fsync(self._wal_file.fileno())
                    for k, v in items:
                        if is_source:
                            self._apply_entry(seq, FRAME_DEL, k, b"")
                        else:
                            self._apply_entry(seq, FRAME_PUT, k, v)
                    self._apply_entry(seq, FRAME_HANDOVER, b"", marker)
                    self._seq = seq
                if name not in applied.get(hid, set()):
                    # Let the coordinator forget this handover once the
                    # other side also confirms; appended only after this
                    # branch's own batch above is durable.
                    _coordinator_append_locked(
                        Path(parent_dir),
                        hid,
                        {"type": "handover_applied", "id": hid, "branch": name},
                    )
                    applied.setdefault(hid, set()).add(name)
            _gc_coordinator_locked(Path(parent_dir), set())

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

    # -- branch publishing ---------------------------------------------------

    def preview_publish(self, branch: "Optional[MVCCStore | str]" = None) -> "PublishPreview":
        """Compute the publish round a named branch would publish now.

        Called on a working library as ``work.preview_publish(branch)``
        (handle or name), or on a branch handle as
        ``branch.preview_publish()``.  The preview lists every binary key
        with a net experiment-side change against the round baselines (the
        branch-creation values for the first round), the current value on
        both sides, and which of those keys are conflicts -- keys where the
        working library also moved away from its baseline *and* the two
        current values differ.  Adds, replacements and deletions all
        participate; a missing key and a present key are different states.
        """
        if branch is None:
            parent = self._require_parent_store()
            return parent.preview_publish(self)
        with self._lock:
            self._check_open()
            branch_store = self._coerce_branch_ref(branch)
            name = self._verify_branch_membership(branch_store)
            # The fork-point key space is immutable; warm the cache before
            # taking the branch lock so the scan never blocks commits.
            branch_store._creation_state()
            with branch_store._lock:
                changes, base_round = self._compute_preview_locked(branch_store, name)
            return PublishPreview(
                branch=name,
                base_round=base_round,
                changes=changes,
                _branch_store=branch_store,
                _parent_dir=os.path.realpath(str(self.data_dir)),
            )

    def commit_publish(
        self,
        preview: "PublishPreview | dict",
        publish_id: object,
        choices: object = None,
        branch: "Optional[MVCCStore]" = None,
    ) -> PublishResult:
        """Adjudicate and atomically publish one previewed round.

        ``publish_id`` is the caller-chosen publish number; ``choices``
        maps every conflicting key to ``"theirs"`` (adopt the experiment
        value) or ``"ours"`` (keep the working value), or is a single such
        string applied to all conflicts.  Non-conflicting keys adopt the
        experiment value.

        The whole round is rejected with :class:`PublishStale` -- and may be
        re-previewed -- if the experiment side's pending key set or values
        changed since the preview, if any previewed working-library value
        changed, or if the branch already has a newer successful round.
        Writes to keys outside the preview never block a publish.

        A successful publish number is idempotent: resubmitting the same
        proposal with the same choices returns the original result (even
        after a restart) and changes nothing; the same number with a
        different proposal or different choices raises
        :class:`PublishIdConflict`.
        """
        pid = validate_publish_id(publish_id)
        if isinstance(preview, dict):
            preview = PublishPreview.from_dict(preview)
        if not isinstance(preview, PublishPreview):
            raise TypeError("preview must be a PublishPreview")
        norm_choices = _normalize_choices(choices, preview)
        conflict_keys = {
            key for key, change in preview.changes.items() if change.conflict
        }
        if set(norm_choices) != conflict_keys:
            missing = sorted(conflict_keys - set(norm_choices))
            extra = sorted(set(norm_choices) - conflict_keys)
            raise PublishError(
                f"choices must cover exactly the preview's conflicts; "
                f"missing={missing!r} unexpected={extra!r}"
            )
        proposal = preview._proposal()
        with self._lock:
            self._check_open()
            if preview._parent_dir and preview._parent_dir != os.path.realpath(
                str(self.data_dir)
            ):
                raise PublishError(
                    "preview belongs to a different working library"
                )
            state = self._publish_ledger.get(preview.branch)
            if state is not None and pid in state.ids:
                record = state.ids[pid]
                if record["proposal"] == proposal and record["choices"] == norm_choices:
                    # Idempotent resend: return the original result and
                    # leave every later write and publish untouched.
                    return _result_from_record(record)
                raise PublishIdConflict(
                    f"publish id {pid!r} was already used for a different "
                    f"proposal or different choices on branch {preview.branch!r}"
                )
            base_round = state.round if state is not None else 0
            if base_round != preview.base_round:
                raise PublishStale(
                    f"branch {preview.branch!r} already published round "
                    f"{base_round}; preview again"
                )
            branch_store = branch if branch is not None else preview._branch_store
            if branch_store is None or branch_store._closed:
                branch_store = self._resolve_branch(preview.branch)
            else:
                branch_name, _ = branch_store._branch_identity()
                if branch_name != preview.branch:
                    raise PublishError(
                        f"preview is for branch {preview.branch!r}, not "
                        f"{branch_name!r}"
                    )
            with branch_store._lock:
                changes, _ = self._compute_preview_locked(branch_store, preview.branch)
                current = {
                    key: (change.branch_value, change.work_value)
                    for key, change in changes.items()
                }
                if current != proposal:
                    raise PublishStale(
                        "branch or working library changed since the preview; "
                        "preview again"
                    )

                commit_seq = self._seq + 1
                data_frames: List[Tuple[int, bytes, bytes]] = []
                applied: Dict[bytes, Optional[bytes]] = {}
                new_baselines: Dict[bytes, Tuple[Optional[bytes], Optional[bytes]]] = {}
                for key in sorted(changes):
                    change = changes[key]
                    if change.conflict and norm_choices[key] == PUBLISH_OURS:
                        # Keep the working value: no write, but the key is
                        # still adjudicated by this round.
                        result_value = change.work_value
                    else:
                        # Adopt the experiment value (the default for every
                        # non-conflicting key).
                        result_value = change.branch_value
                        if change.branch_value != change.work_value:
                            if change.branch_value is None:
                                data_frames.append((FRAME_DEL, key, b""))
                            else:
                                data_frames.append((FRAME_PUT, key, change.branch_value))
                    applied[key] = result_value
                    new_baselines[key] = (change.branch_value, result_value)
                record = {
                    "branch": preview.branch,
                    "id": pid,
                    "round": base_round + 1,
                    "proposal": proposal,
                    "choices": norm_choices,
                    "applied": applied,
                    "baselines": new_baselines,
                }
                frames = [
                    _pack_frame(kind, commit_seq, key, value)
                    for kind, key, value in data_frames
                ]
                frames.append(
                    _pack_frame(
                        FRAME_PUBLISH,
                        commit_seq,
                        preview.branch.encode("utf-8"),
                        _encode_round_record(record),
                    )
                )
                frames.append(_pack_frame(FRAME_COMMIT, commit_seq))

                # One durable batch: adopted data, next-round baselines and
                # the publish-id result always recover together.
                self._wal_file.write(b"".join(frames))
                self._wal_file.flush()
                os.fsync(self._wal_file.fileno())
                self._crash_publish_hook("after_wal")

                for kind, key, value in data_frames:
                    self._apply_entry(commit_seq, kind, key, value)
                self._apply_publish_record(record)
                self._seq = commit_seq
                self._crash_publish_hook("after_apply")
                return _result_from_record(record)

    def publish(self, *args, choices: object = None, preview: "Optional[PublishPreview]" = None) -> PublishResult:
        """Preview and commit a publish round in one call.

        Branch style: ``branch.publish(publish_id, choices=...)``.
        Working-library style: ``work.publish(branch, publish_id, ...)``.
        Pass ``preview=`` to commit a previously computed preview instead.
        """
        if len(args) >= 2:
            branch_ref, publish_id = args[0], args[1]
            if preview is None:
                preview = self.preview_publish(branch_ref)
            return self.commit_publish(preview, publish_id, choices)
        if len(args) == 1:
            parent = self._require_parent_store()
            if preview is None:
                preview = parent.preview_publish(self)
            return parent.commit_publish(preview, args[0], choices, branch=self)
        raise TypeError(
            "publish expects (publish_id) on a branch handle or "
            "(branch, publish_id) on a working library"
        )

    # Natural aliases for the publish entry points.
    publish_branch = publish
    preview_round = preview_publish
    plan_publish = preview_publish

    # -- branch handover -----------------------------------------------------

    def handover(self, target: "MVCCStore | str", keys) -> HandoverResult:
        """Move a group of binary keys atomically to a sibling branch.

        ``self`` is the source branch; ``target`` is the receiving branch
        (an open handle or a branch name of the same working library).  The
        whole group is judged against the committed data of both branches
        at the moment the handover takes effect: if the source is missing
        any key, or the target already holds any of them, the entire group
        is refused with :class:`HandoverRejected` and both sides are left
        exactly as they were.

        On success the target reads the whole group's original values and
        the source no longer finds the keys; the working library is not
        involved.  The handover is one atomic, durable unit across both
        branches: a crash mid-way is recovered uniformly -- either the
        whole handover is in effect or none of it -- and each branch
        recovers its side independently when it is next opened.
        """
        source = self
        key_list = _normalize_handover_keys(keys)
        if isinstance(target, MVCCStore):
            target_store = target
        else:
            target_store = source._resolve_peer_branch(target)
        if target_store is source:
            raise HandoverError("source and target branches must differ")
        src_name, src_parent = source._branch_identity()
        tgt_name, tgt_parent = target_store._branch_identity()
        if src_name is None or src_parent is None:
            raise HandoverError(
                f"store at {source.data_dir} is not a named branch"
            )
        if tgt_name is None or tgt_parent is None:
            raise HandoverError(
                f"store at {target_store.data_dir} is not a named branch"
            )
        if os.path.realpath(src_parent) != os.path.realpath(tgt_parent):
            raise HandoverError(
                f"branches {src_name!r} and {tgt_name!r} were not derived "
                "from the same working library"
            )
        if src_name == tgt_name:
            raise HandoverError("source and target branches must differ")
        if not key_list:
            # An empty group moves nothing; still a valid, durable no-op.
            return HandoverResult(
                source=src_name, target=tgt_name, handover_id="", moved={}
            )

        # Lock both branches in one deterministic global order so two
        # opposite-direction handovers (or a handover racing a publish or
        # a merge) can never deadlock; the pair then simply serializes.
        first, second = sorted(
            (source, target_store),
            key=lambda s: os.path.realpath(str(s.data_dir)),
        )
        with first._lock:
            with second._lock:
                source._check_open()
                target_store._check_open()
                missing = [
                    key
                    for key in key_list
                    if source._snapshot_read(key, source._seq) is None
                ]
                if missing:
                    raise HandoverRejected(
                        f"source branch {src_name!r} is missing "
                        f"{len(missing)} key(s): {sorted(missing)!r}"
                    )
                present = [
                    key
                    for key in key_list
                    if target_store._snapshot_read(key, target_store._seq)
                    is not None
                ]
                if present:
                    raise HandoverRejected(
                        f"target branch {tgt_name!r} already holds "
                        f"{len(present)} key(s): {sorted(present)!r}"
                    )
                moved = {
                    key: source._snapshot_read(key, source._seq)
                    for key in key_list
                }
                hid = uuid.uuid4().hex
                parent_dir = os.path.realpath(src_parent)
                record = {
                    "type": "handover_done",
                    "id": hid,
                    "source": src_name,
                    "target": tgt_name,
                    "items": [
                        [_b64(key), _b64(value)]
                        for key, value in sorted(moved.items())
                    ],
                }
                coord_lock = _coordinator_lock(parent_dir)
                with coord_lock:
                    _coordinator_prepare_locked(Path(parent_dir))
                    self._crash_handover_hook("before_done")
                    # The DONE record is the atomic commit point: durable
                    # here, the handover is irrevocable; absent or torn, it
                    # never happened.
                    _coordinator_append_locked(Path(parent_dir), hid, record)
                    self._crash_handover_hook("after_done")

                    src_seq = source._seq + 1
                    src_marker = _encode_handover_marker(
                        hid, "source", tgt_name, key_list
                    )
                    frames = [
                        _pack_frame(FRAME_DEL, src_seq, key, b"")
                        for key in key_list
                    ]
                    frames.append(
                        _pack_frame(FRAME_HANDOVER, src_seq, b"", src_marker)
                    )
                    frames.append(_pack_frame(FRAME_COMMIT, src_seq))
                    source._wal_file.write(b"".join(frames))
                    source._wal_file.flush()
                    os.fsync(source._wal_file.fileno())
                    self._crash_handover_hook("after_source_wal")

                    tgt_seq = target_store._seq + 1
                    tgt_marker = _encode_handover_marker(
                        hid, "target", src_name, key_list
                    )
                    frames = [
                        _pack_frame(FRAME_PUT, tgt_seq, key, moved[key])
                        for key in key_list
                    ]
                    frames.append(
                        _pack_frame(FRAME_HANDOVER, tgt_seq, b"", tgt_marker)
                    )
                    frames.append(_pack_frame(FRAME_COMMIT, tgt_seq))
                    target_store._wal_file.write(b"".join(frames))
                    target_store._wal_file.flush()
                    os.fsync(target_store._wal_file.fileno())
                    self._crash_handover_hook("after_target_wal")

                    # Both sides durable: publish in memory.  The deletes
                    # and puts count as touches for open transactions, so a
                    # concurrent transaction that read the moved keys still
                    # conflicts at commit exactly as with any other write.
                    for key in key_list:
                        source._apply_entry(src_seq, FRAME_DEL, key, b"")
                    source._apply_entry(src_seq, FRAME_HANDOVER, b"", src_marker)
                    source._seq = src_seq
                    for key in key_list:
                        target_store._apply_entry(
                            tgt_seq, FRAME_PUT, key, moved[key]
                        )
                    target_store._apply_entry(
                        tgt_seq, FRAME_HANDOVER, b"", tgt_marker
                    )
                    target_store._seq = tgt_seq
                    self._crash_handover_hook("after_apply")

                    # Both branches carry the handover in their own WALs,
                    # so the coordinator record can be forgotten at once.
                    _gc_coordinator_locked(Path(parent_dir), {hid})
                return HandoverResult(
                    source=src_name,
                    target=tgt_name,
                    handover_id=hid,
                    moved=moved,
                )

    # Natural aliases for the handover entry point.
    hand_over = handover
    transfer = handover
    move_keys = handover
    handover_to = handover

    def handover_from(self, source: "MVCCStore | str", keys) -> HandoverResult:
        """Pull a group of keys from a sibling branch (inverse spelling)."""
        if isinstance(source, MVCCStore):
            source_store = source
        else:
            source_store = self._resolve_peer_branch(source)
        return source_store.handover(self, keys)

    def handover_between(
        self, source: "MVCCStore | str", target: "MVCCStore | str", keys
    ) -> HandoverResult:
        """Hand a key group between two named branches of this library.

        Convenience spelling for the maintainer holding the working
        library: both branches are resolved by name (handles are accepted
        too) and the handover runs directly between them -- the working
        library's own data is not involved.
        """
        if isinstance(source, MVCCStore):
            source_store = source
        else:
            with self._lock:
                source_store = self._resolve_branch(source)
        return source_store.handover(target, keys)

    def _resolve_peer_branch(self, name: str) -> "MVCCStore":
        """Find or open a sibling branch of the same working library."""
        name = validate_branch_name(name)
        my_name, parent_dir = self._branch_identity()
        if my_name is None or parent_dir is None:
            raise HandoverError(
                f"store at {self.data_dir} is not a named branch"
            )
        if name == my_name:
            raise HandoverError("source and target branches must differ")
        with self._lock:
            cached = self._resolved_branches.get(name)
            if cached is not None and not cached._closed:
                return cached
            record = _read_branch_registry(Path(parent_dir)).get(name)
            if record is None:
                raise BranchNotFound(f"no branch named {name!r} in {parent_dir}")
            branch_dir = _resolve_branch_dir(Path(parent_dir), record)
            existing = _find_open_store(str(branch_dir))
            if existing is not None:
                self._resolved_branches[name] = existing
                return existing
            store = MVCCStore(branch_dir)
            store._branch_name = name
            store._parent_dir = str(Path(parent_dir))
            self._resolved_branches[name] = store
            self._owned_resolved.add(name)
            return store

    def _crash_handover_hook(self, point: str) -> None:
        """Test-only abrupt-exit hook driven by IGNISDB_CRASH_HANDOVER.

        * ``before_done``: before the coordinator commit record is written;
        * ``after_done``: the DONE record is durable, nothing else exists;
        * ``after_source_wal``: the source branch's batch is durable too;
        * ``after_target_wal`` / ``after_apply``: both batches are durable.
        """
        wanted = os.environ.get(HANDOVER_CRASH_ENV)
        if wanted == point:
            os._exit(96)


    def _compute_preview_locked(
        self, branch_store: "MVCCStore", name: str
    ) -> Tuple[Dict[bytes, PublishChange], int]:
        """Preview computation; caller holds both stores' locks."""
        state = self._publish_ledger.get(name)
        baselines = state.baselines if state is not None else {}
        base_round = state.round if state is not None else 0
        creation = branch_store._creation_state()
        candidates = set(creation) | set(baselines)
        for key, chain in branch_store._chains.items():
            if chain.visible_at(branch_store._seq) is not None:
                candidates.add(key)
        changes: Dict[bytes, PublishChange] = {}
        for key in sorted(candidates):
            if key in baselines:
                exp_base, work_base = baselines[key]
            else:
                exp_base = work_base = creation.get(key)
            branch_value = branch_store._snapshot_read(key, branch_store._seq)
            if branch_value == exp_base:
                continue  # no net experiment-side change
            work_value = self._snapshot_read(key, self._seq)
            conflict = work_value != work_base and work_value != branch_value
            changes[key] = PublishChange(
                key=key,
                branch_baseline=exp_base,
                work_baseline=work_base,
                branch_value=branch_value,
                work_value=work_value,
                conflict=conflict,
            )
        return changes, base_round

    def _creation_state(self) -> Dict[bytes, bytes]:
        """This branch's fork-point key space, from its immutable base layers."""
        if self._creation_cache is not None:
            return self._creation_cache
        state: Dict[bytes, bytes] = {}
        for ref in self._base_refs:
            path = Path(ref["path"])
            for kind, _seq, key, value in _iter_frames(path):
                if kind == FRAME_PUT:
                    state[key] = value
                elif kind == FRAME_DEL:
                    state.pop(key, None)
                elif kind == FRAME_SNAP_END:
                    break
        self._creation_cache = state
        return state

    def _branch_identity(self) -> Tuple[Optional[str], Optional[str]]:
        """Resolve (name, parent dir) for a branch store, if it is one."""
        name = self._branch_name
        parent_dir = self._parent_dir
        if name is None or parent_dir is None:
            marker = _read_json_quiet(self.data_dir / BRANCH_MARKER_NAME)
            if marker:
                name = name or marker.get("name")
                parent_dir = parent_dir or marker.get("parent")
        if name is None or parent_dir is None:
            manifest = self._read_manifest() or {}
            info = manifest.get("branch") or {}
            name = name or info.get("name")
            parent_dir = parent_dir or info.get("parent")
        if name:
            self._branch_name = name
        if parent_dir:
            self._parent_dir = parent_dir
        return name, parent_dir

    def _require_parent_store(self) -> "MVCCStore":
        """The working library this branch publishes to (same process)."""
        self._check_open()
        parent = self._parent
        if parent is not None and not parent._closed:
            if self._owns_parent:
                # If the caller opened their own handle on the working
                # library meanwhile, switch to it and drop the implicit
                # one, so one directory never has two writers.
                _, parent_dir = self._branch_identity()
                existing = _find_open_store(parent_dir) if parent_dir else None
                if existing is not None and existing is not parent:
                    parent.close()
                    self._parent = existing
                    self._owns_parent = False
                    return existing
            return parent
        name, parent_dir = self._branch_identity()
        if name is None or parent_dir is None:
            raise PublishError(
                f"store at {self.data_dir} is not a named branch; open it "
                "through its working library to publish"
            )
        existing = _find_open_store(parent_dir)
        if existing is not None:
            self._parent = existing
            self._owns_parent = False
            return existing
        parent = MVCCStore.open(parent_dir)
        if name not in _read_branch_registry(parent.data_dir):
            parent.close()
            raise PublishError(
                f"branch {name!r} is not registered in {parent_dir}"
            )
        self._parent = parent
        self._owns_parent = True
        return parent

    def _coerce_branch_ref(self, branch: "MVCCStore | str") -> "MVCCStore":
        if isinstance(branch, MVCCStore):
            return branch
        if isinstance(branch, str):
            return self._resolve_branch(branch)
        raise TypeError("branch must be an MVCCStore handle or a branch name")

    def _verify_branch_membership(self, branch_store: "MVCCStore") -> str:
        name, parent_dir = branch_store._branch_identity()
        if name is None:
            raise PublishError(
                f"store at {branch_store.data_dir} is not a named branch"
            )
        if parent_dir is not None and os.path.realpath(parent_dir) != os.path.realpath(
            str(self.data_dir)
        ):
            raise PublishError(
                f"branch {name!r} was not derived from this working library"
            )
        if name not in _read_branch_registry(self.data_dir):
            raise BranchNotFound(f"no branch named {name!r} in {self.data_dir}")
        return name

    def _resolve_branch(self, name: str) -> "MVCCStore":
        """Find or open the named branch, reusing handles in this process."""
        name = validate_branch_name(name)
        cached = self._resolved_branches.get(name)
        if cached is not None and not cached._closed:
            return cached
        record = _read_branch_registry(self.data_dir).get(name)
        if record is None:
            raise BranchNotFound(f"no branch named {name!r} in {self.data_dir}")
        branch_dir = _resolve_branch_dir(self.data_dir, record)
        existing = _find_open_store(str(branch_dir))
        if existing is not None:
            self._resolved_branches[name] = existing
            return existing
        store = MVCCStore(branch_dir)
        store._branch_name = name
        store._parent = self
        store._parent_dir = str(self.data_dir)
        self._resolved_branches[name] = store
        self._owned_resolved.add(name)
        return store

    def _crash_publish_hook(self, point: str) -> None:
        """Test-only abrupt-exit hook driven by IGNISDB_CRASH_PUBLISH.

        * ``after_wal``: the round's batch is fully flushed but the caller
          was never answered;
        * ``after_apply``: the round is durable and applied in memory.
        """
        wanted = os.environ.get(PUBLISH_CRASH_ENV)
        if wanted == point:
            os._exit(94)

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

            # The publish ledger rides inside the layer file as one PUBLISH
            # frame so it survives WAL rotation.  Serialized now, under the
            # lock; rounds published during the file I/O below travel in the
            # WAL tail instead and are replayed on top of this snapshot.
            ledger_blob = (
                _encode_ledger_snapshot(self._publish_ledger)
                if self._publish_ledger
                else None
            )
            # The applied-handover id set rides the same way as one
            # HANDOVER frame, so a merged branch never re-applies (or
            # forgets) a handover across restarts.
            handover_blob = (
                _encode_handover_ledger(self._handover_applied)
                if self._handover_applied
                else None
            )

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
                candidate = f"{LAYER_PREFIX}{new_seq:020d}{SNAPSHOT_SUFFIX}"
                if layer_frames:
                    layer_name = candidate
                elif (
                    ledger_blob is not None or handover_blob is not None
                ) and candidate not in self._layers:
                    # A ledger-only layer so the publish ledger and the
                    # applied-handover set survive WAL rotation.  The name
                    # is derived from the head sequence, which advances with
                    # every commit, publish round and handover; if a layer
                    # with this name already exists it carries exactly this
                    # content and must not be replaced.
                    layer_name = candidate
                else:
                    layer_name = None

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
                    if ledger_blob is not None:
                        f.write(_pack_frame(FRAME_PUBLISH, head_seq, b"", ledger_blob))
                    if handover_blob is not None:
                        f.write(_pack_frame(FRAME_HANDOVER, head_seq, b"", handover_blob))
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


def preview_publish(
    parent: "os.PathLike | MVCCStore", branch: "str | MVCCStore"
) -> "PublishPreview":
    """Preview the publish round a named branch would publish now."""
    if isinstance(parent, MVCCStore):
        return parent.preview_publish(branch)
    existing = _find_open_store(parent)
    if existing is not None:
        return existing.preview_publish(branch)
    with MVCCStore.open(parent) as db:
        return db.preview_publish(branch)


def commit_publish(
    parent: "os.PathLike | MVCCStore",
    preview: "PublishPreview | dict",
    publish_id: object,
    choices: object = None,
) -> "PublishResult":
    """Adjudicate and atomically publish one previewed round."""
    if isinstance(parent, MVCCStore):
        return parent.commit_publish(preview, publish_id, choices)
    existing = _find_open_store(parent)
    if existing is not None:
        return existing.commit_publish(preview, publish_id, choices)
    with MVCCStore.open(parent) as db:
        return db.commit_publish(preview, publish_id, choices)


def publish(
    parent: "os.PathLike | MVCCStore",
    branch: "str | MVCCStore",
    publish_id: object,
    choices: object = None,
) -> "PublishResult":
    """Preview and commit a branch publish round in one call."""
    if isinstance(parent, MVCCStore):
        return parent.publish(branch, publish_id, choices=choices)
    existing = _find_open_store(parent)
    if existing is not None:
        return existing.publish(branch, publish_id, choices=choices)
    with MVCCStore.open(parent) as db:
        return db.publish(branch, publish_id, choices=choices)


def handover(*args) -> "HandoverResult":
    """Move a group of binary keys atomically between two sibling branches.

    Two call styles:

    * ``handover(source_branch, target, keys)`` -- *source_branch* is an
      open branch handle and *target* a sibling branch handle or name;
    * ``handover(parent, source_name, target_name, keys)`` -- resolve both
      branches of a working library (open handle or directory) by name.

    The working library itself is not involved in the move.  See
    :meth:`MVCCStore.handover` for the semantics.
    """
    if len(args) == 3:
        source, target, keys = args
        if not isinstance(source, MVCCStore):
            raise TypeError(
                "handover(source, target, keys) expects the source branch "
                "as an open MVCCStore handle"
            )
        return source.handover(target, keys)
    if len(args) == 4:
        parent, source_name, target_name, keys = args
        if isinstance(parent, MVCCStore):
            work = parent
            close_work = False
        else:
            # Reuse the caller's already-open handles on this library and
            # its branches: one directory never has two writers.
            work = _find_open_store(parent)
            close_work = work is None
            if work is None:
                work = MVCCStore.open(parent)
        try:
            source = work._resolve_branch(source_name)
            return source.handover(target_name, keys)
        finally:
            if close_work:
                work.close()
    raise TypeError(
        "handover expects (source_branch, target, keys) or "
        "(parent, source_name, target_name, keys)"
    )


# Natural aliases for the module-level handover entry point.
transfer = handover
move_keys = handover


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
