"""MemTable: the mutable in-memory write buffer (backed by a skip list)."""
from __future__ import annotations

from .skiplist import SkipList


class MemTable:
    def __init__(self):
        self._sl = SkipList()
        self.approx_bytes = 0

    def put(self, key: bytes, value: bytes) -> None:
        existing = self._sl.get_node(key)
        if existing is None:
            self.approx_bytes += len(key) + len(value) + 16
        else:
            old_len = len(existing.value) if existing.value else 0
            self.approx_bytes += len(value) - old_len
        self._sl.put(key, value)

    def delete(self, key: bytes) -> None:
        existing = self._sl.get_node(key)
        if existing is None:
            self.approx_bytes += len(key) + 16
        self._sl.delete(key)

    def get(self, key: bytes) -> tuple[bool, bytes | None]:
        """Return (found, value). found=True with value=None means tombstone."""
        node = self._sl.get_node(key)
        if node is None:
            return False, None
        if node.deleted:
            return True, None
        return True, node.value

    def items(self):
        """Yield (key, value_or_None_for_tombstone) sorted by key."""
        for key, value, deleted in self._sl.items():
            yield key, (None if deleted else value)

    def clear(self) -> None:
        self._sl = SkipList()
        self.approx_bytes = 0

    def __len__(self) -> int:
        return len(self._sl)

    def __bool__(self) -> bool:
        return len(self._sl) > 0
