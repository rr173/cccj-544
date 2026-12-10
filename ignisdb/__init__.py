"""IgnisDB v2 - LSM-Tree + Tiered Storage Engine

High-performance key-value database with:
- Log-Structured Merge Tree storage engine
- Tiered caching (Hot LRU + Warm mmap + Cold disk)
- Fixed RAM usage (64-128 MB) regardless of dataset size
- Unlimited disk-backed storage
- Backward compatible RESP protocol server
"""

from .engine import LSMEngine, DB
from .server import Server
from .txn import (
    MVCCStore,
    Transaction,
    Savepoint,
    ConflictError,
    SavepointNotFound,
    BranchError,
    BranchNotFound,
    BranchExists,
    BranchRegistryView,
    PublishChange,
    PublishChoice,
    PublishError,
    PublishIdConflict,
    PublishPreview,
    PublishResult,
    PublishStale,
    HandoverError,
    HandoverRejected,
    HandoverResult,
    create_branch,
    open_branch,
    list_branches,
    preview_publish,
    commit_publish,
    publish,
    handover,
)

__version__ = "2.4.0"
__all__ = [
    "LSMEngine",
    "DB",
    "Server",
    "MVCCStore",
    "Transaction",
    "Savepoint",
    "ConflictError",
    "SavepointNotFound",
    "BranchError",
    "BranchNotFound",
    "BranchExists",
    "BranchRegistryView",
    "PublishChange",
    "PublishChoice",
    "PublishError",
    "PublishIdConflict",
    "PublishPreview",
    "PublishResult",
    "PublishStale",
    "HandoverError",
    "HandoverRejected",
    "HandoverResult",
    "create_branch",
    "open_branch",
    "list_branches",
    "preview_publish",
    "commit_publish",
    "publish",
    "handover",
]
