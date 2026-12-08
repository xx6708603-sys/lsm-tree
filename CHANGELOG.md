# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-08

### Added

- `LSMTree` key-value store with `put` / `get` / `delete` / `scan` /
  `flush` / `compact` / `close` API and context-manager support.
- Skip-list MemTable with tombstone support and ordered iteration.
- Write-ahead log with CRC32-protected, `fsync`ed records; replay on open
  stops cleanly at a truncated or corrupt tail left by a crash.
- SSTable format: sorted entries with per-entry CRC32 checksums, a sparse
  index (one entry per 4 records), an embedded bloom filter, and a
  magic-byte footer.
- Bloom filter using double hashing (SHA-256 based), with serialization
  round-trip support and a no-false-negatives guarantee.
- Full-merge compaction: newest version of each key wins, tombstones are
  dropped, and superseded SSTable files are removed.
- Crash recovery via `MANIFEST` (atomically updated) plus WAL replay.
- Automatic MemTable flush at a configurable entry threshold.
- `unittest` suite (35 tests) covering core operations, boundary cases,
  durability, compaction, bloom-filter guarantees, and a randomized
  dict-model comparison.
- `examples/demo.py` end-to-end demonstration.
