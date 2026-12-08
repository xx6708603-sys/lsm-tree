"""Bloom filter: standard bit array with double hashing.

Guarantees no false negatives: if a key was added, ``might_contain``
always returns True. False positives are possible at a rate controlled
by ``bits_per_key`` and the number of hash functions.
"""
from __future__ import annotations

import hashlib
import math
import struct


class BloomFilter:
    """A classic Bloom filter using double hashing (Kirsch-Mitzenmacher)."""

    def __init__(self, expected_items: int = 1024, bits_per_key: int = 10, num_hashes: int | None = None):
        if expected_items < 1:
            expected_items = 1
        if bits_per_key < 1:
            raise ValueError("bits_per_key must be >= 1")
        self.m = max(64, expected_items * bits_per_key)
        if num_hashes is None:
            # Optimal k = (m / n) * ln(2)
            num_hashes = max(1, int(round((self.m / expected_items) * math.log(2))))
        self.k = num_hashes
        self.bits = bytearray((self.m + 7) // 8)
        self.count = 0

    # -- hashing ---------------------------------------------------------
    def _hashes(self, key: bytes):
        digest = hashlib.sha256(key).digest()
        h1 = int.from_bytes(digest[:8], "little")
        h2 = int.from_bytes(digest[8:16], "little") or 1
        for i in range(self.k):
            yield (h1 + i * h2) % self.m

    # -- operations ------------------------------------------------------
    def add(self, key: bytes) -> None:
        for pos in self._hashes(key):
            self.bits[pos >> 3] |= 1 << (pos & 7)
        self.count += 1

    def might_contain(self, key: bytes) -> bool:
        for pos in self._hashes(key):
            if not (self.bits[pos >> 3] >> (pos & 7)) & 1:
                return False
        return True

    __contains__ = might_contain

    # -- serialization ---------------------------------------------------
    def to_bytes(self) -> bytes:
        header = struct.pack(">QQQ", self.m, self.k, self.count)
        return header + bytes(self.bits)

    @classmethod
    def from_bytes(cls, data: bytes) -> "BloomFilter":
        if len(data) < 24:
            raise ValueError("bloom filter data too short")
        m, k, count = struct.unpack(">QQQ", data[:24])
        bf = cls.__new__(cls)
        bf.m = m
        bf.k = k
        bf.count = count
        bf.bits = bytearray(data[24:24 + (m + 7) // 8])
        if len(bf.bits) != (m + 7) // 8:
            raise ValueError("bloom filter data truncated")
        return bf
