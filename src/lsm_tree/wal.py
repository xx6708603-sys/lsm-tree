"""Write-ahead log (WAL): append-only durability for MemTable writes.

Record format (all integers big-endian)::

    crc32(payload) : uint32
    payload_len    : uint32
    payload        : op(1B) key_len(uint32) key value_len(uint32) value

op is 1 for put and 2 for delete (value_len is 0 for deletes).
On replay, a truncated or CRC-mismatching tail record (the signature of
a crash mid-write) stops replay cleanly; earlier records are intact.
"""
from __future__ import annotations

import os
import struct
import zlib

OP_PUT = 1
OP_DELETE = 2
_HEADER = struct.Struct(">II")


def _encode(op: int, key: bytes, value: bytes) -> bytes:
    payload = struct.pack(">BII", op, len(key), len(value)) + key + value
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER.pack(crc, len(payload)) + payload


class WAL:
    def __init__(self, path: str):
        self.path = path
        self._fh = open(path, "ab")

    def append_put(self, key: bytes, value: bytes) -> None:
        self._fh.write(_encode(OP_PUT, key, value))
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def append_delete(self, key: bytes) -> None:
        self._fh.write(_encode(OP_DELETE, key, b""))
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def truncate(self) -> None:
        """Reset the log to empty (called after a successful flush)."""
        self._fh.close()
        with open(self.path, "wb") as fh:
            fh.flush()
            os.fsync(fh.fileno())
        self._fh = open(self.path, "ab")

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.flush()
            self._fh.close()


def replay(path: str):
    """Yield (op, key, value) for each intact record in the log at ``path``."""
    if not os.path.exists(path):
        return
    with open(path, "rb") as fh:
        data = fh.read()
    offset = 0
    total = len(data)
    while offset + _HEADER.size <= total:
        crc, length = _HEADER.unpack_from(data, offset)
        start = offset + _HEADER.size
        end = start + length
        if end > total:
            break  # truncated tail from a crash mid-write
        payload = data[start:end]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            break  # corrupt tail; stop replay
        if len(payload) < 9:
            break
        op, key_len, value_len = struct.unpack_from(">BII", payload, 0)
        key = payload[9:9 + key_len]
        value = payload[9 + key_len:9 + key_len + value_len]
        if len(key) != key_len or len(value) != value_len:
            break
        yield op, key, value
        offset = end
