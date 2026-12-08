"""LSMTree: a log-structured merge-tree key-value store.

Write path:  WAL append -> MemTable (skip list) -> flush to SSTable.
Read path:   MemTable, then SSTables from newest to oldest
             (bloom filter first, then sparse index).
Compaction:  size-tiered style full merge of all SSTables into one,
             keeping the newest version of each key and dropping
             tombstones (safe because every older version is merged).
Recovery:    load SSTables listed in MANIFEST, then replay the WAL
             into a fresh MemTable.
"""
from __future__ import annotations

import heapq
import json
import os
import threading

from .memtable import MemTable
from .sstable import SSTableReader, SSTableWriter
from .wal import OP_DELETE, OP_PUT, WAL, replay

MANIFEST_NAME = "MANIFEST"
WAL_NAME = "wal.log"


def _to_bytes(x: bytes | str) -> bytes:
    if isinstance(x, bytes):
        return x
    if isinstance(x, str):
        return x.encode("utf-8")
    raise TypeError(f"expected bytes or str, got {type(x).__name__}")


class LSMTree:
    """An embeddable LSM-tree store persisted in a directory.

    Keys and values are ``bytes``; ``str`` inputs are encoded as UTF-8.
    ``get`` returns ``bytes`` or ``None``. ``scan`` yields
    ``(key, value)`` byte pairs in ascending key order over the range
    ``[start, end)`` (``None`` means unbounded).

    Example:
        >>> import tempfile
        >>> db = LSMTree(tempfile.mkdtemp())
        >>> db.put(b"a", b"1")
        >>> db.get(b"a")
        b'1'
        >>> db.close()
    """

    def __init__(
        self,
        path: str,
        memtable_max_entries: int = 1000,
        bloom_bits_per_key: int = 10,
    ):
        self.path = path
        self.memtable_max_entries = memtable_max_entries
        self.bloom_bits_per_key = bloom_bits_per_key
        self._lock = threading.RLock()
        self._closed = False
        os.makedirs(path, exist_ok=True)
        self._manifest_path = os.path.join(path, MANIFEST_NAME)
        self._sstables: list[SSTableReader] = []  # oldest -> newest
        self._next_id = 1
        self._load_manifest()
        self._memtable = MemTable()
        # Crash recovery: replay any WAL records not yet flushed.
        wal_path = os.path.join(path, WAL_NAME)
        for op, key, value in replay(wal_path):
            if op == OP_PUT:
                self._memtable.put(key, value)
            elif op == OP_DELETE:
                self._memtable.delete(key)
        self._wal = WAL(wal_path)

    # -- manifest --------------------------------------------------------
    def _load_manifest(self) -> None:
        if not os.path.exists(self._manifest_path):
            return
        with open(self._manifest_path, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)
        self._next_id = manifest.get("next_id", 1)
        for name in manifest.get("sstables", []):
            self._sstables.append(SSTableReader(os.path.join(self.path, name)))

    def _save_manifest(self) -> None:
        manifest = {
            "next_id": self._next_id,
            "sstables": [os.path.basename(t.path) for t in self._sstables],
        }
        tmp = self._manifest_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._manifest_path)

    def _new_sstable_path(self) -> str:
        name = f"{self._next_id:06d}.sst"
        self._next_id += 1
        return os.path.join(self.path, name)

    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("LSMTree is closed")

    # -- writes ----------------------------------------------------------
    def put(self, key: bytes | str, value: bytes | str) -> None:
        key_b, value_b = _to_bytes(key), _to_bytes(value)
        with self._lock:
            self._check_open()
            self._wal.append_put(key_b, value_b)
            self._memtable.put(key_b, value_b)
            if len(self._memtable) >= self.memtable_max_entries:
                self._flush_locked()

    def delete(self, key: bytes | str) -> None:
        """Delete ``key``. Deleting an absent key is a no-op semantically
        (a tombstone is still recorded so older versions stay hidden)."""
        key_b = _to_bytes(key)
        with self._lock:
            self._check_open()
            self._wal.append_delete(key_b)
            self._memtable.delete(key_b)
            if len(self._memtable) >= self.memtable_max_entries:
                self._flush_locked()

    # -- reads -----------------------------------------------------------
    def get(self, key: bytes | str) -> bytes | None:
        key_b = _to_bytes(key)
        with self._lock:
            self._check_open()
            found, value = self._memtable.get(key_b)
            if found:
                return value
            for table in reversed(self._sstables):  # newest first
                found, value = table.get(key_b)
                if found:
                    return value
            return None

    def scan(self, start: bytes | str | None = None, end: bytes | str | None = None) -> list[tuple[bytes, bytes]]:
        """Return live (key, value) pairs in [start, end), sorted by key."""
        start_b = _to_bytes(start) if start is not None else None
        end_b = _to_bytes(end) if end is not None else None
        with self._lock:
            self._check_open()
            merged: dict[bytes, bytes | None] = {}
            # Apply oldest -> newest so newer versions win; MemTable last.
            for table in self._sstables:
                for key, value in table.items():
                    if start_b is not None and key < start_b:
                        continue
                    if end_b is not None and key >= end_b:
                        continue
                    merged[key] = value
            for key, value in self._memtable.items():
                if start_b is not None and key < start_b:
                    continue
                if end_b is not None and key >= end_b:
                    continue
                merged[key] = value
            return [(k, v) for k, v in sorted(merged.items()) if v is not None]

    def __contains__(self, key: bytes | str) -> bool:
        return self.get(key) is not None

    # -- maintenance -----------------------------------------------------
    def flush(self) -> None:
        """Write the MemTable out as a new SSTable and reset the WAL."""
        with self._lock:
            self._check_open()
            self._flush_locked()

    def _flush_locked(self) -> None:
        if not self._memtable:
            return
        path = self._new_sstable_path()
        writer = SSTableWriter(path, expected_items=len(self._memtable), bits_per_key=self.bloom_bits_per_key)
        for key, value in self._memtable.items():
            writer.add(key, value)
        writer.finish()
        self._sstables.append(SSTableReader(path))
        self._save_manifest()
        self._memtable.clear()
        self._wal.truncate()

    def compact(self) -> None:
        """Merge all SSTables into one.

        The newest version of each key wins. Tombstones are dropped:
        because every SSTable participates, no older version of a
        deleted key can resurface.
        """
        with self._lock:
            self._check_open()
            if len(self._sstables) < 2:
                if len(self._sstables) == 1:
                    # Still rewrite to purge tombstones in the lone table.
                    pass
                else:
                    return
            # Heap-merge iterators; priority = recency (higher = newer).
            heap: list[tuple[bytes, int, bytes | None, object]] = []
            iterators = []
            for priority, table in enumerate(self._sstables):
                it = iter(table.items())
                iterators.append(it)
                try:
                    key, value = next(it)
                    heapq.heappush(heap, (key, -priority, value, it))
                except StopIteration:
                    pass
            merged: list[tuple[bytes, bytes]] = []
            last_key: bytes | None = None
            while heap:
                key, neg_priority, value, it = heapq.heappop(heap)
                try:
                    next_key, next_value = next(it)  # type: ignore[arg-type]
                    heapq.heappush(heap, (next_key, neg_priority, next_value, it))
                except StopIteration:
                    pass
                if key == last_key:
                    continue  # older duplicate of a key already emitted
                last_key = key
                if value is not None:  # drop tombstones
                    merged.append((key, value))
            old_tables = self._sstables
            self._sstables = []
            if merged:
                path = self._new_sstable_path()
                writer = SSTableWriter(path, expected_items=len(merged), bits_per_key=self.bloom_bits_per_key)
                for key, value in merged:
                    writer.add(key, value)
                writer.finish()
                self._sstables = [SSTableReader(path)]
            self._save_manifest()
            for table in old_tables:
                table.close()
                os.remove(table.path)

    def sstable_count(self) -> int:
        """Number of live SSTables (useful for tests and diagnostics)."""
        return len(self._sstables)

    # -- lifecycle -------------------------------------------------------
    def close(self) -> None:
        """Close file handles. Unflushed writes remain in the WAL and
        are replayed on the next open."""
        with self._lock:
            if self._closed:
                return
            self._wal.close()
            for table in self._sstables:
                table.close()
            self._closed = True

    @classmethod
    def open(cls, path: str, **kwargs) -> "LSMTree":
        """Open (or create) a store at ``path`` — alias for the constructor."""
        return cls(path, **kwargs)

    def __enter__(self) -> "LSMTree":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
