"""Skip list: the ordered in-memory structure behind the MemTable.

A probabilistic balanced structure with expected O(log n) search,
insert and delete, and O(n) ordered iteration.
"""
from __future__ import annotations

import random

MAX_LEVEL = 32
P = 0.25


class _Node:
    __slots__ = ("key", "value", "deleted", "forward")

    def __init__(self, key: bytes | None, value: bytes | None, level: int, deleted: bool = False):
        self.key = key
        self.value = value
        self.deleted = deleted
        self.forward: list[_Node | None] = [None] * (level + 1)


class SkipList:
    """Ordered map from bytes keys to bytes values, with tombstones."""

    def __init__(self, rng: random.Random | None = None):
        self._head = _Node(None, None, MAX_LEVEL)
        self._level = 0
        self._size = 0
        self._rng = rng or random.Random()

    def _random_level(self) -> int:
        lvl = 0
        while lvl < MAX_LEVEL and self._rng.random() < P:
            lvl += 1
        return lvl

    def _find_update(self, key: bytes) -> list[_Node]:
        update: list[_Node] = [self._head] * (MAX_LEVEL + 1)
        node = self._head
        for lvl in range(self._level, -1, -1):
            nxt = node.forward[lvl]
            while nxt is not None and nxt.key is not None and nxt.key < key:
                node = nxt
                nxt = node.forward[lvl]
            update[lvl] = node
        return update

    def put(self, key: bytes, value: bytes) -> None:
        update = self._find_update(key)
        cand = update[0].forward[0]
        if cand is not None and cand.key == key:
            cand.value = value
            cand.deleted = False
            return
        lvl = self._random_level()
        if lvl > self._level:
            for i in range(self._level + 1, lvl + 1):
                update[i] = self._head
            self._level = lvl
        node = _Node(key, value, lvl)
        for i in range(lvl + 1):
            node.forward[i] = update[i].forward[i]
            update[i].forward[i] = node
        self._size += 1

    def delete(self, key: bytes) -> None:
        """Insert or mark a tombstone for ``key``."""
        update = self._find_update(key)
        cand = update[0].forward[0]
        if cand is not None and cand.key == key:
            cand.value = None
            cand.deleted = True
            return
        lvl = self._random_level()
        if lvl > self._level:
            for i in range(self._level + 1, lvl + 1):
                update[i] = self._head
            self._level = lvl
        node = _Node(key, None, lvl, deleted=True)
        for i in range(lvl + 1):
            node.forward[i] = update[i].forward[i]
            update[i].forward[i] = node
        self._size += 1

    def get_node(self, key: bytes) -> _Node | None:
        node = self._head
        for lvl in range(self._level, -1, -1):
            nxt = node.forward[lvl]
            while nxt is not None and nxt.key is not None and nxt.key < key:
                node = nxt
                nxt = node.forward[lvl]
        cand = node.forward[0]
        if cand is not None and cand.key == key:
            return cand
        return None

    def items(self):
        """Yield (key, value, deleted) in ascending key order."""
        node = self._head.forward[0]
        while node is not None:
            yield node.key, node.value, node.deleted
            node = node.forward[0]

    def __len__(self) -> int:
        return self._size
