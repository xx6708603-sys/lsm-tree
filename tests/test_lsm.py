"""Core and boundary tests for the LSM-tree store."""
import os
import random
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from lsm_tree import BloomFilter, LSMTree  # noqa: E402
from lsm_tree.sstable import SSTableReader  # noqa: E402


class LSMTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.db = LSMTree(self.dir)

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def reopen(self):
        self.db.close()
        self.db = LSMTree(self.dir)


class TestBasicOperations(LSMTestBase):
    def test_put_and_get(self):
        self.db.put(b"hello", b"world")
        self.assertEqual(self.db.get(b"hello"), b"world")

    def test_get_missing_key_returns_none(self):
        self.assertIsNone(self.db.get(b"nope"))

    def test_empty_database(self):
        self.assertIsNone(self.db.get(b"anything"))
        self.assertEqual(self.db.scan(), [])
        self.assertEqual(self.db.sstable_count(), 0)

    def test_overwrite(self):
        self.db.put(b"k", b"v1")
        self.db.put(b"k", b"v2")
        self.assertEqual(self.db.get(b"k"), b"v2")

    def test_str_keys_and_values(self):
        self.db.put("name", "lsm")
        self.assertEqual(self.db.get("name"), b"lsm")

    def test_empty_value(self):
        self.db.put(b"k", b"")
        self.assertEqual(self.db.get(b"k"), b"")
        self.assertIn(b"k", self.db)

    def test_binary_keys_and_values(self):
        self.db.put(b"\x00\xff\x01", b"\xfe\x00binary")
        self.assertEqual(self.db.get(b"\x00\xff\x01"), b"\xfe\x00binary")

    def test_delete_existing_key(self):
        self.db.put(b"k", b"v")
        self.db.delete(b"k")
        self.assertIsNone(self.db.get(b"k"))

    def test_delete_nonexistent_key(self):
        self.db.delete(b"ghost")  # must not raise
        self.assertIsNone(self.db.get(b"ghost"))

    def test_delete_then_reput(self):
        self.db.put(b"k", b"v1")
        self.db.delete(b"k")
        self.db.put(b"k", b"v2")
        self.assertEqual(self.db.get(b"k"), b"v2")

    def test_overwrite_across_flush(self):
        self.db.put(b"k", b"old")
        self.db.flush()
        self.db.put(b"k", b"new")
        self.assertEqual(self.db.get(b"k"), b"new")

    def test_delete_hides_flushed_value(self):
        self.db.put(b"k", b"v")
        self.db.flush()
        self.db.delete(b"k")
        self.assertIsNone(self.db.get(b"k"))


class TestScan(LSMTestBase):
    def test_full_scan_sorted(self):
        for k in [b"c", b"a", b"b"]:
            self.db.put(k, k.upper())
        self.assertEqual(self.db.scan(), [(b"a", b"A"), (b"b", b"B"), (b"c", b"C")])

    def test_range_scan(self):
        for i in range(10):
            self.db.put(f"key{i:02d}".encode(), str(i).encode())
        result = self.db.scan(b"key03", b"key06")
        self.assertEqual([k for k, _ in result], [b"key03", b"key04", b"key05"])

    def test_scan_open_ended(self):
        for i in range(5):
            self.db.put(f"k{i}".encode(), b"v")
        self.assertEqual(len(self.db.scan(b"k3")), 2)
        self.assertEqual(len(self.db.scan(None, b"k2")), 2)

    def test_scan_merges_memtable_and_sstables(self):
        self.db.put(b"a", b"1")
        self.db.put(b"b", b"2")
        self.db.flush()
        self.db.put(b"b", b"2-new")
        self.db.put(b"c", b"3")
        self.db.delete(b"a")
        self.assertEqual(self.db.scan(), [(b"b", b"2-new"), (b"c", b"3")])

    def test_scan_empty_range(self):
        self.db.put(b"m", b"v")
        self.assertEqual(self.db.scan(b"x", b"z"), [])


class TestDurability(LSMTestBase):
    def test_wal_replay_after_reopen_without_flush(self):
        self.db.put(b"durable", b"yes")
        self.db.put(b"also", b"here")
        self.reopen()  # close() does not flush; WAL must replay
        self.assertEqual(self.db.get(b"durable"), b"yes")
        self.assertEqual(self.db.get(b"also"), b"here")

    def test_delete_survives_reopen_via_wal(self):
        self.db.put(b"k", b"v")
        self.db.flush()
        self.db.delete(b"k")
        self.reopen()
        self.assertIsNone(self.db.get(b"k"))

    def test_flushed_data_survives_reopen(self):
        for i in range(50):
            self.db.put(f"key{i}".encode(), f"val{i}".encode())
        self.db.flush()
        self.reopen()
        for i in range(50):
            self.assertEqual(self.db.get(f"key{i}".encode()), f"val{i}".encode())

    def test_truncated_wal_tail_is_ignored(self):
        self.db.put(b"good", b"record")
        self.db.close()
        wal_path = os.path.join(self.dir, "wal.log")
        with open(wal_path, "ab") as fh:
            fh.write(b"\x00\x00\x00")  # partial garbage tail, as after a crash
        self.db = LSMTree(self.dir)
        self.assertEqual(self.db.get(b"good"), b"record")

    def test_auto_flush_at_memtable_threshold(self):
        self.db.close()
        self.db = LSMTree(self.dir, memtable_max_entries=10)
        for i in range(25):
            self.db.put(f"k{i:02d}".encode(), b"v")
        self.assertGreaterEqual(self.db.sstable_count(), 2)
        self.assertEqual(len(self.db.scan()), 25)

    def test_close_is_idempotent_and_reopen_works(self):
        self.db.put(b"k", b"v")
        self.db.close()
        self.db.close()
        with self.assertRaises(ValueError):
            self.db.get(b"k")
        self.db = LSMTree.open(self.dir)
        self.assertEqual(self.db.get(b"k"), b"v")


class TestCompaction(LSMTestBase):
    def _build_multi_table_db(self):
        self.db.put(b"a", b"a1")
        self.db.put(b"b", b"b1")
        self.db.put(b"c", b"c1")
        self.db.flush()
        self.db.put(b"b", b"b2")   # overwrite in a newer table
        self.db.delete(b"c")       # tombstone in a newer table
        self.db.put(b"d", b"d2")
        self.db.flush()

    def test_compaction_preserves_live_data(self):
        self._build_multi_table_db()
        before = self.db.scan()
        self.db.compact()
        self.assertEqual(self.db.scan(), before)
        self.assertEqual(self.db.get(b"b"), b"b2")
        self.assertIsNone(self.db.get(b"c"))

    def test_compaction_merges_to_one_table(self):
        self._build_multi_table_db()
        self.assertEqual(self.db.sstable_count(), 2)
        self.db.compact()
        self.assertEqual(self.db.sstable_count(), 1)

    def test_compaction_drops_tombstones(self):
        self._build_multi_table_db()
        self.db.compact()
        # Inspect the merged file directly: no tombstone entries remain.
        sst_files = [f for f in os.listdir(self.dir) if f.endswith(".sst")]
        self.assertEqual(len(sst_files), 1)
        reader = SSTableReader(os.path.join(self.dir, sst_files[0]))
        try:
            entries = dict(reader.items())
        finally:
            reader.close()
        self.assertNotIn(b"c", entries)
        self.assertTrue(all(v is not None for v in entries.values()))
        self.assertEqual(entries, {b"a": b"a1", b"b": b"b2", b"d": b"d2"})

    def test_compaction_result_survives_reopen(self):
        self._build_multi_table_db()
        self.db.compact()
        self.reopen()
        self.assertEqual(self.db.scan(), [(b"a", b"a1"), (b"b", b"b2"), (b"d", b"d2")])

    def test_compact_empty_and_single_table(self):
        self.db.compact()  # no tables: no-op, must not raise
        self.db.put(b"k", b"v")
        self.db.flush()
        self.db.compact()
        self.assertEqual(self.db.get(b"k"), b"v")

    def test_compaction_with_memtable_writes_pending(self):
        self._build_multi_table_db()
        self.db.put(b"e", b"e3")  # still only in MemTable + WAL
        self.db.compact()
        self.assertEqual(self.db.get(b"e"), b"e3")
        self.reopen()
        self.assertEqual(self.db.get(b"e"), b"e3")

    def test_all_deleted_compacts_to_nothing(self):
        self.db.put(b"a", b"1")
        self.db.flush()
        self.db.delete(b"a")
        self.db.flush()
        self.db.compact()
        self.assertEqual(self.db.scan(), [])
        self.reopen()
        self.assertEqual(self.db.scan(), [])


class TestBloomFilter(unittest.TestCase):
    def test_no_false_negatives(self):
        bf = BloomFilter(expected_items=1000, bits_per_key=10)
        keys = [f"key-{i}".encode() for i in range(1000)]
        for k in keys:
            bf.add(k)
        for k in keys:
            self.assertTrue(bf.might_contain(k), f"false negative for {k!r}")

    def test_false_positive_rate_is_low(self):
        bf = BloomFilter(expected_items=1000, bits_per_key=10)
        for i in range(1000):
            bf.add(f"present-{i}".encode())
        false_positives = sum(1 for i in range(1000) if bf.might_contain(f"absent-{i}".encode()))
        self.assertLess(false_positives, 50)  # expected ~0.8% at 10 bits/key

    def test_serialization_round_trip(self):
        bf = BloomFilter(expected_items=100, bits_per_key=10)
        for i in range(100):
            bf.add(f"k{i}".encode())
        restored = BloomFilter.from_bytes(bf.to_bytes())
        for i in range(100):
            self.assertTrue(restored.might_contain(f"k{i}".encode()))

    def test_sstable_bloom_has_no_false_negatives(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = LSMTree(tmp)
            keys = [f"user:{i:04d}".encode() for i in range(500)]
            for k in keys:
                db.put(k, b"v")
            db.flush()
            sst_files = [f for f in os.listdir(tmp) if f.endswith(".sst")]
            reader = SSTableReader(os.path.join(tmp, sst_files[0]))
            try:
                for k in keys:
                    self.assertTrue(reader.bloom.might_contain(k))
                    self.assertEqual(reader.get(k), (True, b"v"))
            finally:
                reader.close()
                db.close()


class TestModelBased(LSMTestBase):
    def test_random_workload_matches_dict_model(self):
        rng = random.Random(20261208)
        model: dict[bytes, bytes] = {}
        keys = [f"k{i:03d}".encode() for i in range(60)]
        for step in range(600):
            action = rng.random()
            key = rng.choice(keys)
            if action < 0.55:
                value = f"v{step}".encode()
                self.db.put(key, value)
                model[key] = value
            elif action < 0.75:
                self.db.delete(key)
                model.pop(key, None)
            elif action < 0.85:
                self.db.flush()
            elif action < 0.92:
                self.db.compact()
            else:
                self.reopen()
            self.assertEqual(self.db.get(key), model.get(key), f"step {step}")
        self.assertEqual(self.db.scan(), sorted(model.items()))
        self.reopen()
        self.assertEqual(self.db.scan(), sorted(model.items()))


if __name__ == "__main__":
    unittest.main()
