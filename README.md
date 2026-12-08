# lsm-tree

A zero-dependency **LSM-tree** (log-structured merge-tree) key-value store for
Python 3.11+. It implements the same storage-engine ideas behind LevelDB and
RocksDB — a skip-list MemTable, a write-ahead log, immutable SSTables with
bloom filters and sparse indexes, and compaction — in a small, readable,
pure-Python codebase with no third-party dependencies.

## Features

- **MemTable** backed by a hand-written skip list (expected O(log n) reads
  and writes, ordered iteration for flushes and scans)
- **Write-ahead log (WAL)** — every write is appended and `fsync`ed before it
  touches memory; CRC32 checksums make a torn tail record from a crash
  detectable and safely ignorable
- **SSTables** — immutable sorted files with a sparse index (one entry per 4
  records), per-entry CRC32 checksums, and a footer with magic bytes
- **Bloom filters** — classic bit-array filters with double hashing; lookups
  for absent keys usually skip the file entirely, with **no false negatives**
- **Compaction** — heap-merge of all SSTables into one, newest version wins,
  tombstones dropped (safe because every older version participates)
- **Crash recovery** — reopening loads the SSTables listed in `MANIFEST` and
  replays the WAL into a fresh MemTable
- **Range scans** over `[start, end)` merged across the MemTable and all
  SSTables, newest version first
- Thread-safe API (a single re-entrant lock guards all operations)
- Keys and values are `bytes`; `str` inputs are encoded as UTF-8

## Installation

```bash
pip install .
```

Or run straight from a checkout without installing:

```bash
PYTHONPATH=src python examples/demo.py
```

## Quick start

```python
from lsm_tree import LSMTree

db = LSMTree("my-db")

db.put(b"apple", b"red")
db.put(b"banana", b"yellow")
print(db.get(b"apple"))          # b'red'

db.delete(b"banana")
print(db.get(b"banana"))         # None

db.flush()                       # MemTable -> SSTable, WAL reset
db.compact()                     # merge SSTables, drop tombstones

for key, value in db.scan(b"a", b"c"):   # range [start, end)
    print(key, value)

db.close()

# Reopening recovers everything: SSTables are loaded from MANIFEST
# and any unflushed writes are replayed from the WAL.
db = LSMTree.open("my-db")
print(db.get(b"apple"))          # b'red'
db.close()
```

## Example output

Real output of `PYTHONPATH=src python examples/demo.py`:

```
== put ==
after 4 puts:
  apple = red
  banana = yellow
  cherry = dark red
  date = brown
== flush + overwrite + delete ==
sstables after flush: 1
banana = green (unripe)
date   = None
== range scan [banana, cherry) ==
  banana = green (unripe)
== flush + compact ==
sstables before compact: 2
sstables after compact:  1
after compaction:
  apple = red
  banana = green (unripe)
  cherry = dark red
== reopen (WAL replay + SSTable load) ==
after reopen:
  apple = red
  banana = green (unripe)
  cherry = dark red
  elderberry = purple
done
```

## Design

### Write path

1. `put`/`delete` appends a CRC-protected record to `wal.log` and `fsync`s it.
2. The write is applied to the MemTable (skip list); deletes become tombstones.
3. When the MemTable reaches `memtable_max_entries` (default 1000), it is
   flushed automatically; `flush()` does the same on demand.
4. A flush writes a new SSTable, records it in `MANIFEST` (written atomically
   via a temp file + rename), clears the MemTable and truncates the WAL.

### Read path

`get` checks the MemTable first, then SSTables from newest to oldest. Each
SSTable lookup consults its bloom filter before touching data, then uses the
sparse index to seek to the right run of entries and scans at most
`INDEX_STRIDE` records, verifying each entry's CRC32.

### Compaction

`compact()` heap-merges every SSTable. For duplicate keys the entry from the
newest SSTable wins; tombstones are dropped because the merge includes all
older versions, so a deleted key can never resurface. The merged table
replaces the old files, which are then deleted.

### Recovery

Opening a store loads the SSTables named in `MANIFEST`, then replays `wal.log`
into a fresh MemTable. Replay stops cleanly at a truncated or
CRC-mismatching tail record — exactly what a crash mid-write leaves behind —
so all fully-written records survive.

### On-disk layout

```
my-db/
  MANIFEST        JSON: live SSTable list (oldest -> newest), next file id
  wal.log         append-only write-ahead log
  000001.sst      SSTable: [entries][sparse index][bloom filter][footer]
  000002.sst
```

### API

| Method | Description |
| --- | --- |
| `LSMTree(path, memtable_max_entries=1000, bloom_bits_per_key=10)` | Open or create a store |
| `LSMTree.open(path, ...)` | Alias for the constructor |
| `put(key, value)` | Insert or overwrite |
| `get(key)` | Return the value, or `None` if absent/deleted |
| `delete(key)` | Delete a key (absent keys are fine) |
| `scan(start=None, end=None)` | Live pairs in `[start, end)`, sorted by key |
| `flush()` | Write the MemTable out as an SSTable |
| `compact()` | Merge all SSTables into one, dropping tombstones |
| `sstable_count()` | Number of live SSTables |
| `close()` | Close handles (unflushed writes stay in the WAL) |
| `key in db` | Membership test |

The store also works as a context manager (`with LSMTree(path) as db: ...`).

## Tests

The test suite uses only the standard library (`unittest`):

```bash
python -m unittest discover -s tests -v
```

It covers put/get/overwrite/delete (including deleting absent keys and
re-putting after delete), empty-database queries, range scans across the
MemTable and SSTables, WAL replay after reopen, recovery from a truncated
WAL tail, automatic flush at the MemTable threshold, compaction correctness
(newest-wins merging, tombstone removal verified by reading the merged file
directly, survival across reopen), bloom-filter guarantees (zero false
negatives over 1,000 keys, low false-positive rate, serialization
round-trip), and a randomized model-based test that runs 600 mixed
operations against a plain `dict` oracle.

## Project layout

```
src/lsm_tree/
  __init__.py    public API exports
  engine.py      LSMTree: write/read paths, flush, compaction, recovery
  memtable.py    MemTable wrapper
  skiplist.py    skip list (ordered in-memory map with tombstones)
  wal.py         write-ahead log: append, truncate, replay
  sstable.py     SSTable writer/reader: sparse index, CRC32, footer
  bloom.py       bloom filter with double hashing
tests/
  test_lsm.py    unittest suite (core + boundary cases)
examples/
  demo.py        end-to-end demo
```

## License

MIT — see [LICENSE](LICENSE).
