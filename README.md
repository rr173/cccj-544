# 🔥 IgnisDB v2: LSM-Tree + Tiered Storage Database

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)

> High-performance key-value database with LSM-Tree storage engine, tiered caching,
> and unlimited storage capacity — all in pure Python.

## What is IgnisDB?

IgnisDB is a key-value database built from scratch in Python. **v2** introduces a
Log-Structured Merge Tree (LSM-Tree) storage engine that keeps RAM usage fixed at
64–128 MB regardless of dataset size, while providing unlimited disk-backed storage.

It supports two modes:
- **Embedded**: Direct API calls, zero network overhead
- **Server**: RESP protocol TCP server, backward compatible with v1 clients

## Performance Benchmarks

Benchmarked on Linux x86_64, 100K keys × 100 bytes each:

| Metric | Result |
|---|---|
| **Write throughput** | **20,037 ops/sec** |
| **Read throughput (hot cache)** | **857,382 ops/sec** |
| **Read throughput (sequential)** | **963,234 ops/sec** |
| **ZADD (sorted set)** | **1,427,362 ops/sec** |
| **ZRANGEBYSCORE** | **6,902 ops/sec** |
| **Full-text indexing** | **196,289 docs/sec** |
| **Full-text search** | **15,031 searches/sec** |
| **RAM usage (100K keys)** | **90.5 MB** |
| **Cache hit rate** | **100%** |

### Memory Efficiency

| Dataset Size | RAM Usage | Notes |
|---|---|---|
| 100K keys (10 MB data) | ~90 MB | Hot cache + MemTable |
| 1M keys (100 MB data) | ~128 MB | SSTables on disk, cache capped |
| 10M keys (1 GB data) | ~128 MB | Same RAM, unlimited disk |

> **Key insight**: Unlike v1 where 2 GB of data required 2 GB of RAM, v2 maintains
> constant memory usage through tiered storage. Cold data lives on disk via mmap'd
> SSTables; only frequently accessed keys occupy the hot LRU cache.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                   Client / API                       │
├─────────────────────────────────────────────────────┤
│              RESP Protocol Server                    │
│         (backward compatible with v1)                │
├──────────┬──────────────────────────────────────────┤
│ Hot Cache│  LRU Cache (64 MB fixed)                 │
│          │  Most frequently accessed keys             │
├──────────┼──────────────────────────────────────────┤
│ MemTable │  SkipList (16 MB)                         │
│          │  Recent writes, sorted in-memory           │
├──────────┼──────────────────────────────────────────┤
│ WAL      │  Write-Ahead Log                          │
│          │  Crash recovery guarantee                  │
├──────────┼──────────────────────────────────────────┤
│ SSTables │  Sorted String Tables (disk, mmap'd)      │
│          │  Bloom filter + sparse index               │
│          │  Background compaction                     │
└──────────┴──────────────────────────────────────────┘
```

### Write Path
1. Key-value → **WAL** append (crash safety)
2. Key-value → **MemTable** (SkipList, sorted)
3. When MemTable reaches 16 MB → flush to **SSTable** on disk
4. Background **compaction** merges old SSTables

### Read Path
1. Check **Hot Cache** (LRU, ~0.001ms)
2. Check **MemTable** (~0.005ms)
3. Check **Immutable MemTables** (flush queue)
4. Check **SSTables** newest-first (bloom filter skip, ~2-5ms)

## Quick Start

### Embedded Transactions with Savepoints (v2.1)

`MVCCStore` is a synchronous embedded binary key/value store offering
snapshot-isolation transactions, savepoints and crash-safe batch commits.
It lives alongside the LSM engine and does not change any existing API.

```python
from ignisdb import MVCCStore, ConflictError

db = MVCCStore.open('/var/lib/ignisdb/txn')

db.put(b'sample_rate', b'25600')      # plain single-key autocommit writes
db.put(b'filter_cutoff', b'400')

txn = db.begin()                       # read view of committed state
base = txn.savepoint('baseline')
txn.put(b'sample_rate', b'51200')     # staged: visible inside the txn only
txn.put(b'filter_cutoff', b'900')
txn.rollback(base)                     # discard an unsuitable experiment
txn.put(b'sample_rate', b'32000')
txn.put(b'filter_cutoff', b'500')
try:
    txn.commit()                       # whole batch published atomically
except ConflictError:
    txn.abort()                        # another writer touched a read/staged key
```

Guarantees:

- **Snapshot reads**: a transaction sees the committed values present when
  it opened, including for keys inspected for the first time much later;
  staged puts/deletes take precedence (read-your-writes).
- **Savepoints**: any number per transaction; rollback restores the staged
  state, drops later savepoints, and leaves the transaction editable.
  Reads already performed remain part of the conflict set; rolled-back
  writes that were never read do not.
- **First-committer-wins conflicts**: commit fails wholesale if any key
  explicitly read or still staged was touched by another successful write
  (single-key `put`/`delete` included) after the view opened — even if the
  other write restored the original value, or added then deleted the key.
- **Atomic durability**: each transaction is one checksummed WAL batch
  closed by a COMMIT frame. A torn tail leaves no changes; a fully flushed
  batch whose confirmation was lost still applies as a whole on reopen.
- **Merge with long-lived views**: `merge()` compacts obsolete versions
  while retaining every value an open read view can still see, rotates the
  WAL atomically via a manifest, and survives crashes at every step.

### Named Branches (v2.2)

A working library can fork **named branches** at the current committed
point.  Each branch is a fully independent `MVCCStore`: its own binary
key/value API, snapshot transactions, savepoints, WAL, layers, merge and
first-committer-wins conflict set — conflicts are only ever triggered by
writes inside that same library.

```python
from ignisdb import MVCCStore

work = MVCCStore.open('/var/lib/ignisdb/work')
work.put(b'sample_rate', b'25600')          # low-frequency commit point
work.put(b'latent_pack', b'...')            # committed but never read yet

reader = work.begin()                         # keeps seeing the low values
assert reader.get(b'sample_rate') == b'25600'

jia = work.create_branch('jia')              # 甲: pinned to the low point
assert jia.get(b'sample_rate') == b'25600'
assert jia.get(b'latent_pack') == b'...'      # whole key space at fork time,
                                             # including keys read for the
                                             # first time only afterwards

work.put(b'sample_rate', b'51200')           # raise the sampling frequency
yi = work.create_branch('yi')                # 乙: pinned to the high point
assert yi.get(b'sample_rate') == b'51200'
assert jia.get(b'sample_rate') == b'25600'  # 甲 is unaffected by the raise
assert reader.get(b'sample_rate') == b'25600'

jia.delete(b'filter_cutoff')                 # 甲 drops a parameter
jia.put(b'sample_rate', b'12800')
yi.put(b'sample_rate', b'102400')            # 乙 writes its own value
# the working library never changes because of branch writes
assert work.get(b'sample_rate') == b'51200'
```

After the process exits, reopen the working library and reopen a branch
**by name** to keep writing inside that exact old parameter set:

```python
work = MVCCStore.open('/var/lib/ignisdb/work')
print(work.list_branches())                  # ['jia', 'yi']
jia = work.open_branch('jia')                # instance style
yi  = MVCCStore.open_branch('/var/lib/ignisdb/work', 'yi')  # directory style
jia.put(b'sample_rate', b'9600')
jia.merge()                                  # branches merge independently
jia.close(); yi.close(); work.close()

# A branch directory is itself a normal store and can be opened directly:
again = MVCCStore.open('/var/lib/ignisdb/work/branches/jia')
```

Design and guarantees:

- **Point-in-time coverage of the whole key space**: the fork base contains
  every committed key at creation, including keys first read much later.
  When the fork point is already compacted, the branch references the
  parent's immutable layer files in place (copy-on-write sharing, no bulk
  copy); otherwise a compacted fork snapshot is materialised under
  `forks/`.  Later parent commits and merges never modify a frozen base.
- **Small disk footprint for parameter experiments**: merges write delta
  layers containing only touched keys (with explicit tombstones), so three
  libraries that each replace four 256 KiB packs and merge once grow by
  only the new payload (~3 MiB for the twelve new packs plus overhead),
  comfortably inside an 8 MiB budget over a 128×256 KiB organised baseline.
  All three libraries must live on the same local Linux filesystem.
- **Crash publication**: the branch directory and manifest are fsynced
  before `branches.json` is replaced atomically.  A `create_branch` whose
  reply was lost therefore either finds the complete branch under the name
  or finds no such name — never a half-open branch.
- **Recovery parity**: every library keeps its own checksummed batch WAL;
  a torn final batch is ignored (and its tail repaired on reopen), every
  batch that received success is retained, and a fully flushed batch whose
  confirmation was lost applies as a whole.  Branches survive merge and
  crash recovery with their own commits intact, and any library may merge
  while the others keep committing.

Other entry points: `MVCCStore.create_branch(path, name)`,
`ignisdb.create_branch(parent, name)`, `ignisdb.open_branch(parent, name)`,
`ignisdb.list_branches(parent)`, the `work.branches` mapping view
(`'jia' in work.branches`, `work.branches['jia']`, `list(work.branches)`),
the tolerant get-or-create `work.branch('jia')` (class style
`MVCCStore.branch(path, name)`), strict reopen aliases
`get_branch`/`reopen_branch`/`load_branch`, and creation aliases
`fork`/`new_branch`.  Errors are `BranchNotFound` and the `BranchError`
family (`BranchExists`).

### Publishing a Branch Back to the Working Library (v2.3)

A directly derived named branch can publish its tuned parameters into the
working library as one adjudicated, atomic round.  The maintainer first
**previews** the round: which binary keys have a net change on the
experiment side, the current value on both sides, and which keys are
conflicts that need a human decision.  The first round compares both
sides against the branch-creation values; later rounds compare against
the values adjudicated by the previous round.

```python
from ignisdb import MVCCStore, PublishStale, PublishIdConflict

work = MVCCStore.open('/var/lib/ignisdb/work')
work.put(b'sample_rate', b'25600')
jia = work.create_branch('jia')

jia.put(b'sample_rate', b'36')        # experiment side tunes the parameter
work.put(b'sample_rate', b'30')       # the field tunes the working library
jia.put(b'filter_cutoff', b'500')     # a branch-only change

preview = jia.preview_publish()        # or work.preview_publish('jia')
for change in preview:
    print(change.key, change.branch_value, change.work_value, change.conflict)
# sample_rate:  36 vs 30  conflict=True   (both sides moved, values differ)
# filter_cutoff: 500 vs 400 conflict=False (only the branch moved)

# Submit the preview with a publish number and a choice for every
# conflict: 'theirs' adopts the experiment value, 'ours' keeps the
# working value.  Non-conflicting keys always adopt the experiment value.
result = work.commit_publish(preview, 'round-7', choices={b'sample_rate': 'theirs'})
assert work.get(b'sample_rate') == b'36'    # the whole round is visible at once
assert jia.get(b'sample_rate') == b'36'     # the branch keeps its own values
```

Guarantees:

- **Conflicts are minimal**: a key needs a human choice only when the
  working library also moved away from its baseline *and* the two current
  values differ.  Adds, replacements and deletions all participate, and a
  missing key is a different state from a present one.
- **Whole-round validation**: if the experiment side's pending key set or
  values changed since the preview, if any previewed working-library
  value changed, or if the branch already has a newer successful round,
  `commit_publish` raises `PublishStale` and nothing is applied — preview
  again and resubmit.  Writes to keys outside the preview never block a
  publish.
- **Per-key baselines**: every key in the round advances its baselines to
  the reviewed experiment value and to the working library's result at
  publish completion — even when every conflict chose to keep the working
  value.  All other keys keep their baselines, so the next preview only
  lists what changed since.
- **Idempotent publish numbers**: resubmitting the same proposal with the
  same choices returns the original result (even after a restart) and
  changes nothing; the same number with a different proposal or choices
  raises `PublishIdConflict`.  Serialize a preview with
  `preview.to_dict()` / `PublishPreview.from_dict()` to resubmit it after
  a restart.
- **Crash atomicity**: the adopted changes, the next-round baselines and
  the publish-number result are one checksummed WAL batch.  A partially
  written round never happened; a fully flushed round whose reply was
  lost applies as a whole.  The publish ledger rides inside merge layers,
  so merges of either library — even interleaved with read views held
  open across rounds — keep every confirmed commit and publish intact.
- `PublishError` is the base of `PublishStale` and `PublishIdConflict`;
  module-level `ignisdb.preview_publish` / `commit_publish` / `publish`
  accept an open store or a directory.

### Handing Parameter Packs Between Branches (v2.4)

When a group of devices moves to another station, their parameter packs
move with them: a **handover** moves a whole group of binary keys from
one named branch to another named branch directly derived from the same
working library — atomically, so the two stations never both find (or
both lose) a pack, even across a crash.

```python
from ignisdb import MVCCStore, HandoverRejected

jia = MVCCStore.open('/var/lib/ignisdb/work/branches/jia')  # the source station
yi  = MVCCStore.open('/var/lib/ignisdb/work/branches/yi')   # the receiving station

packs = [b'device:17:pack', b'device:18:pack', b'device:19:pack']
try:
    result = jia.handover(yi, packs)     # one atomic group, work library untouched
except HandoverRejected:
    pass                                 # nothing moved, on either side

assert yi.get(b'device:17:pack') is not None  # the whole group, original values
assert jia.get(b'device:17:pack') is None     # the source no longer finds them
```

Guarantees:

- **All-or-nothing validation**: the whole group is judged against the
  committed data of both branches at the moment the handover takes
  effect.  If the source is missing any key, or the target already holds
  any of them, the entire group is refused with `HandoverRejected` and
  both sides are left exactly as they were.
- **The working library does not participate**: its data is untouched,
  and no working-library handle is needed — the two branch handles are
  enough.  Entry points: `source.handover(target, keys)` (handle or
  name), `target.handover_from(source, keys)`,
  `work.handover_between('jia', 'yi', keys)`, and module-level
  `ignisdb.handover(jia, yi, keys)` /
  `ignisdb.handover(work_dir, 'jia', 'yi', keys)`.
- **Serializable under concurrency**: opposite-direction handovers over
  the same keys simply serialize — the result always equals some order
  of the two complete requests.  A handover counts as a write on the
  moved keys for open transactions (first-committer-wins), while
  non-conflicting transactions and merges of either branch proceed.
- **Crash atomicity**: the handover's commit record lives in a shared
  coordinator log (`handover.log` next to the working library); once it
  is durable the handover is irrevocable, and each branch then carries
  its own part in its own WAL batch.  A confirmed handover survives any
  exit; a half-written one uniformly never happened on both sides; a
  torn final ordinary transaction is excluded as a whole.
- **Independent, staggered recovery**: after downtime the two stations
  may come online one at a time.  Opening just one branch — by name or
  by directory — rolls its own side of any durable handover forward, and
  the branch can immediately serve reads, accept new commits and merge,
  without the other branch (or the working library) being opened.  The
  next start sees the same round's result on the other side, and
  handovers can continue.
- **Views and merges**: read transactions opened before a handover keep
  their values, transactions opened after the confirmation see the
  result — even when both views straddle the same merge.  The
  applied-handover ledger rides merge layers, so merges and restarts
  never re-apply or forget a handover.

`HandoverError` is the base of `HandoverRejected`; a `HandoverResult`
carries `source`, `target`, `handover_id` and the `moved` key/value map.

### Installation

```bash
git clone https://github.com/buraksocial/IgnisDB.git
cd IgnisDB
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

Run the RESP server with `python main.py` (defaults to `127.0.0.1:6380` and
stores database files in `./data`). Use `--host`, `--port`, or `--data-dir` to
override these settings.

### Embedded Mode (Recommended)

```python
import asyncio
from ignisdb import DB

async def main():
    async with await DB.open('/var/lib/ignisdb') as db:
        # Basic key-value
        await db.set(b'name', b'IgnisDB v2')
        value = await db.get(b'name')
        print(value)  # b'IgnisDB v2'

        # String keys also work
        await db.set('description', 'LSM-Tree based KV store')

        # Sorted Sets
        engine = db.engine
        engine.zadd(b'leaderboard', 100.0, b'alice')
        engine.zadd(b'leaderboard', 200.0, b'bob')
        top = engine.zrevrange(b'leaderboard', 0, 2)
        print(top)  # [b'bob', b'alice']

        # Full-Text Search
        engine.ft_add('post:1', 'Introduction to Python programming')
        engine.ft_add('post:2', 'Advanced Python decorators')
        results = engine.ft_search('python', limit=5)
        print(results)  # [('post:1', score), ('post:2', score)]

asyncio.run(main())
```

### Server Mode (Backward Compatible)

```python
import asyncio
from ignisdb import DB, Server

async def main():
    db = await DB.open('/var/lib/ignisdb')
    server = Server(db.engine, host='localhost', port=6380)
    await server.serve()  # RESP protocol, works with any Redis client

asyncio.run(main())
```

Connect with telnet or any Redis-compatible client:
```bash
telnet localhost 6380
SET name "IgnisDB"
GET name
```

## Supported Commands

### String Operations (v1 compatible)
| Command | Description |
|---|---|
| `GET key` | Get value by key |
| `SET key value [EX seconds]` | Set key-value with optional TTL |
| `DEL key [key ...]` | Delete one or more keys |
| `EXISTS key` | Check if key exists |
| `EXPIRE key seconds` | Set TTL on a key |
| `TTL key` | Get remaining TTL |
| `PERSIST key` | Remove TTL from key |

### List Operations (v1 compatible)
| Command | Description |
|---|---|
| `LPUSH key value [value ...]` | Push values to head of list |
| `RPUSH key value [value ...]` | Push values to tail of list |
| `LRANGE key start stop` | Get range of list elements |
| `LLEN key` | Get list length |

### Hash Operations (v1 compatible)
| Command | Description |
|---|---|
| `HSET key field value` | Set hash field |
| `HGET key field` | Get hash field |
| `HGETALL key` | Get all fields and values |
| `HDEL key field [field ...]` | Delete hash fields |

### Set Operations (v1 compatible)
| Command | Description |
|---|---|
| `SADD key member [member ...]` | Add members to set |
| `SMEMBERS key` | Get all members |
| `SISMEMBER key member` | Check membership |
| `SREM key member [member ...]` | Remove members |

### Sorted Set Operations (v2 NEW)
| Command | Description |
|---|---|
| `ZADD key score member [score member ...]` | Add/update members with scores |
| `ZRANGE key start stop` | Range by rank (ascending) |
| `ZREVRANGE key start stop` | Range by rank (descending) |
| `ZRANGEBYSCORE key min max [LIMIT offset count]` | Range by score |
| `ZREVRANGEBYSCORE key max min [LIMIT offset count]` | Reverse range by score |
| `ZSCORE key member` | Get member's score |
| `ZREM key member [member ...]` | Remove members |
| `ZCARD key` | Get cardinality |

### Full-Text Search (v2 NEW)
| Command | Description |
|---|---|
| `FT.ADD doc_id text` | Index a document |
| `FT.SEARCH query [LIMIT count]` | Search with TF-IDF ranking |

### Utility
| Command | Description |
|---|---|
| `PING [message]` | Ping server |
| `INFO` | Server statistics |
| `CACHE.STATS` | Cache hit/miss statistics |
| `AUTH password` | Authentication |

## Migration Guide: v1 → v2

### For Application Developers

#### Embedded Mode (New, Recommended)
v2 introduces an embedded mode that eliminates network overhead entirely:

```python
# ❌ v1: Network-only
import asyncio
from ignisdb import Client

async def main():
    client = await Client.connect('localhost:6380')
    await client.set('key', 'value')
    value = await client.get('key')
```

```python
# ✅ v2: Embedded (no network, direct function calls)
import asyncio
from ignisdb import DB

async def main():
    async with await DB.open('/var/lib/ignisdb') as db:
        await db.set('key', 'value')
        value = await db.get('key')
```

#### Server Mode (Drop-in Replacement)
If you prefer the client-server model, v2's server is fully backward compatible:

```python
# v2 server — same port, same protocol, same commands
from ignisdb import DB, Server

db = await DB.open('/var/lib/ignisdb')
server = Server(db.engine, host='localhost', port=6380)
await server.serve()
```

Your existing v1 clients continue to work without any changes.

### Key Differences

| Aspect | v1 | v2 |
|---|---|---|
| Storage | All data in RAM | LSM-Tree (RAM + disk) |
| RAM usage | Linear with data | Fixed 64–128 MB |
| Data capacity | Limited by RAM | Unlimited (disk) |
| Persistence | Snapshot + AOF | WAL + SSTables |
| Crash recovery | Replay AOF | Replay WAL (faster) |
| Sorted sets | ❌ | ✅ ZADD/ZRANGE/etc. |
| Full-text search | ❌ | ✅ FT.ADD/FT.SEARCH |
| Secondary indexes | ❌ | ✅ Score-based ordering |
| Embedded mode | ❌ | ✅ Zero network overhead |
| RESP compatibility | ✅ | ✅ Backward compatible |

### Breaking Changes

There are **no breaking changes** for server-mode users. The RESP protocol and all
v1 commands work identically.

For embedded mode users migrating from direct `StorageEngine` access:
- `StorageEngine` → `LSMEngine` / `DB`
- All methods are now `async`
- Keys and values are `bytes` (strings auto-encoded)

## Project Structure

```
IgnisDB/
├── ignisdb/                  # v2 package
│   ├── __init__.py           # Package exports
│   ├── engine.py             # LSMEngine + DB API
│   ├── memtable.py           # SkipList implementation
│   ├── wal.py                # Write-Ahead Log
│   ├── sstable.py            # SSTable + mmap
│   ├── cache.py              # TieredCache (LRU)
│   ├── bloom.py              # BloomFilter
│   ├── sorted_set.py         # SortedSet (ZADD/ZRANGE)
│   ├── search.py             # InvertedIndex (full-text)
│   └── server.py             # RESP server wrapper
├── tests/                    # Test suite (63 tests)
│   ├── test_bloom.py
│   ├── test_memtable.py
│   ├── test_sstable.py
│   ├── test_engine.py
│   ├── test_cache.py
│   ├── test_sorted_set.py
│   └── test_search.py
├── benchmarks/
│   └── mixed_workload.py     # Comprehensive benchmark
├── examples/
│   └── basic_usage.py        # Usage examples
├── README.md
├── main.py                   # RESP server entry point
├── requirements.txt          # No runtime dependencies
└── LICENSE
```

## Running Tests

```bash
pip install pytest pytest-asyncio
python -m pytest tests/ -v
```

## Running Benchmarks

```bash
python benchmarks/mixed_workload.py
```

## Configuration

Default settings can be overridden when opening the database:

```python
db = await DB.open(
    '/var/lib/ignisdb',
    memtable_size=16 * 1024 * 1024,   # 16 MB MemTable flush threshold
    cache_size=64 * 1024 * 1024,       # 64 MB hot cache
)
```

## Version History

- **v2.4** — Branch handover: atomic, crash-safe moves of a whole binary
  key group between two named branches of the same working library, with
  all-or-nothing validation against both sides' committed data,
  serializable opposite-direction handovers, a shared coordinator log as
  the commit point, per-branch WAL batches and independent staggered
  recovery of the two stations
- **v2.3** — Branch publishing: preview and adjudicated, atomic publish
  rounds from a directly derived named branch into its working library,
  with per-key baselines, conflict choices, idempotent publish numbers
  and crash-safe round records that survive merges and restarts
- **v2.2** — Named branches: crash-atomic creation and name-based reopen of
  independent `MVCCStore` forks pinned to a commit point over the whole key
  space, copy-on-write immutable layer sharing with delta merges and
  tombstones, per-library conflict isolation, and the three-library 8 MiB
  disk-budget scenario
- **v2.1** — `MVCCStore`: snapshot-isolation transactions, savepoints,
  first-committer-wins conflict detection, crash-safe batch WAL and
  snapshot merge with long-lived read views
- **v2.0** — LSM-Tree engine, tiered storage, sorted sets, full-text search
- **v1.x** — In-memory asyncio KV store with RESP protocol ([v1 branch](../../tree/v1))

## License

MIT License. See [LICENSE](LICENSE).

## Contributing

Contributions are welcome! Please open an issue or submit a pull request.

## References

- [RocksDB Wiki](https://github.com/facebook/rocksdb/wiki)
- [LevelDB Documentation](https://github.com/google/leveldb/blob/main/doc/index.md)
- [LSM-Tree Paper](https://www.cs.umb.edu/~poneil/lsmtree.pdf)
- [Bloom Filter (Wikipedia)](https://en.wikipedia.org/wiki/Bloom_filter)
