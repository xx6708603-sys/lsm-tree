"""SSTable: an immutable, sorted on-disk key-value file.

Layout::

    [data entries ...][sparse index][bloom filter][footer]

Data entry (big-endian)::

    key_len(uint32) value_len(int32, -1 = tombstone) key value crc32(uint32)

The CRC covers the entry's key, value and tombstone flag. The sparse
index records the offset of every ``INDEX_STRIDE``-th entry, so a point
lookup reads at most one small run of entries. The bloom filter lets a
lookup skip the file entirely for most absent keys.

Footer (32 bytes)::

    index_offset(uint64) bloom_offset(uint64) num_entries(uint64) magic(8B)
"""
from __future__ import annotations

import bisect
import os
import struct
import zlib

from .bloom import BloomFilter

MAGIC = b"LSMTSST1"
INDEX_STRIDE = 4
_ENTRY_HEAD = struct.Struct(">Ii")
_FOOTER = struct.Struct(">QQQ8s")


class CorruptionError(Exception):
    """Raised when an SSTable entry fails its checksum."""


def _entry_crc(key: bytes, value: bytes | None) -> int:
    flag = b"\x01" if value is None else b"\x00"
    return zlib.crc32(flag + key + (value or b"")) & 0xFFFFFFFF


class SSTableWriter:
    """Writes sorted entries to a new SSTable file."""

    def __init__(self, path: str, expected_items: int = 1024, bits_per_key: int = 10):
        self.path = path
        self._fh = open(path, "wb")
        self._bloom = BloomFilter(expected_items=max(1, expected_items), bits_per_key=bits_per_key)
        self._index: list[tuple[bytes, int]] = []
        self._count = 0
        self._last_key: bytes | None = None

    def add(self, key: bytes, value: bytes | None) -> None:
        """Add an entry. Keys must arrive in strictly ascending order."""
        if self._last_key is not None and key <= self._last_key:
            raise ValueError("SSTable entries must be added in strictly ascending key order")
        self._last_key = key
        offset = self._fh.tell()
        if self._count % INDEX_STRIDE == 0:
            self._index.append((key, offset))
        value_len = -1 if value is None else len(value)
        self._fh.write(_ENTRY_HEAD.pack(len(key), value_len))
        self._fh.write(key)
        if value is not None:
            self._fh.write(value)
        self._fh.write(struct.pack(">I", _entry_crc(key, value)))
        self._bloom.add(key)
        self._count += 1

    def finish(self) -> None:
        index_offset = self._fh.tell()
        self._fh.write(struct.pack(">Q", len(self._index)))
        for key, offset in self._index:
            self._fh.write(struct.pack(">IQ", len(key), offset))
            self._fh.write(key)
        bloom_offset = self._fh.tell()
        self._fh.write(self._bloom.to_bytes())
        self._fh.write(_FOOTER.pack(index_offset, bloom_offset, self._count, MAGIC))
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()


class SSTableReader:
    """Reads an SSTable: bloom check, sparse-index seek, short scan."""

    def __init__(self, path: str):
        self.path = path
        self._fh = open(path, "rb")
        size = os.fstat(self._fh.fileno()).st_size
        if size < _FOOTER.size:
            raise CorruptionError(f"{path}: file too small")
        self._fh.seek(size - _FOOTER.size)
        index_offset, bloom_offset, self.num_entries, magic = _FOOTER.unpack(self._fh.read(_FOOTER.size))
        if magic != MAGIC:
            raise CorruptionError(f"{path}: bad magic")
        self._index_offset = index_offset
        # Load the sparse index.
        self._fh.seek(index_offset)
        (index_count,) = struct.unpack(">Q", self._fh.read(8))
        self._index_keys: list[bytes] = []
        self._index_offsets: list[int] = []
        for _ in range(index_count):
            key_len, offset = struct.unpack(">IQ", self._fh.read(12))
            key = self._fh.read(key_len)
            self._index_keys.append(key)
            self._index_offsets.append(offset)
        # Load the bloom filter.
        self._fh.seek(bloom_offset)
        bloom_data = self._fh.read(size - _FOOTER.size - bloom_offset)
        self.bloom = BloomFilter.from_bytes(bloom_data)

    # -- internal --------------------------------------------------------
    def _read_entry_at(self, offset: int):
        """Return (key, value_or_None, next_offset) for the entry at offset."""
        self._fh.seek(offset)
        head = self._fh.read(_ENTRY_HEAD.size)
        if len(head) < _ENTRY_HEAD.size:
            raise CorruptionError(f"{self.path}: truncated entry header")
        key_len, value_len = _ENTRY_HEAD.unpack(head)
        key = self._fh.read(key_len)
        value = None
        if value_len >= 0:
            value = self._fh.read(value_len)
        (crc,) = struct.unpack(">I", self._fh.read(4))
        if crc != _entry_crc(key, value):
            raise CorruptionError(f"{self.path}: entry checksum mismatch for key {key!r}")
        return key, value, self._fh.tell()

    # -- public ----------------------------------------------------------
    def get(self, key: bytes) -> tuple[bool, bytes | None]:
        """Return (found, value). found=True, value=None means tombstone."""
        if self.num_entries == 0 or not self.bloom.might_contain(key):
            return False, None
        pos = bisect.bisect_right(self._index_keys, key) - 1
        offset = self._index_offsets[pos] if pos >= 0 else 0
        end = self._index_offsets[pos + 1] if 0 <= pos + 1 < len(self._index_offsets) else self._index_offset
        while offset < end:
            entry_key, value, offset = self._read_entry_at(offset)
            if entry_key == key:
                return True, value
            if entry_key > key:
                break
        return False, None

    def items(self):
        """Yield (key, value_or_None) for every entry, in key order."""
        offset = 0
        for _ in range(self.num_entries):
            key, value, offset = self._read_entry_at(offset)
            yield key, value

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.close()
