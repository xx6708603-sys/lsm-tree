"""End-to-end demo of the LSM-tree store.

Run from the repository root:

    PYTHONPATH=src python examples/demo.py
"""
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from lsm_tree import LSMTree


def show(db: LSMTree, title: str) -> None:
    print(title)
    for key, value in db.scan():
        print(f"  {key.decode()} = {value.decode()}")


def main() -> None:
    db_dir = tempfile.mkdtemp(prefix="lsm-demo-")
    db = LSMTree(db_dir)

    print("== put ==")
    db.put(b"apple", b"red")
    db.put(b"banana", b"yellow")
    db.put(b"cherry", b"dark red")
    db.put(b"date", b"brown")
    show(db, "after 4 puts:")

    print("== flush + overwrite + delete ==")
    db.flush()
    print(f"sstables after flush: {db.sstable_count()}")
    db.put(b"banana", b"green (unripe)")
    db.delete(b"date")
    print(f"banana = {db.get(b'banana').decode()}")
    print(f"date   = {db.get(b'date')}")

    print("== range scan [banana, cherry) ==")
    for key, value in db.scan(b"banana", b"cherry"):
        print(f"  {key.decode()} = {value.decode()}")

    print("== flush + compact ==")
    db.flush()
    print(f"sstables before compact: {db.sstable_count()}")
    db.compact()
    print(f"sstables after compact:  {db.sstable_count()}")
    show(db, "after compaction:")

    print("== reopen (WAL replay + SSTable load) ==")
    db.put(b"elderberry", b"purple")  # unflushed: recovered from the WAL
    db.close()
    db = LSMTree(db_dir)
    show(db, "after reopen:")
    db.close()
    print("done")


if __name__ == "__main__":
    main()
