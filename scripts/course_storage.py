"""Course storage workloads. All time measurements use the monotonic clock."""
from __future__ import annotations

import hashlib
import json
import os
import random
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import eval_lib

SAVE_SEED = 20261226
BLOCK_SIZE = 4096
SAVE_COUNT = 100
GAP_S = 0.020


def save_blocks() -> list[bytes]:
    rng = random.Random(SAVE_SEED)
    return [rng.randbytes(BLOCK_SIZE) for _ in range(SAVE_COUNT)]


def cas_size(state: Path) -> tuple[int, int, int]:
    """Number, content bytes, allocated bytes. Do not charge shard directories."""
    count = size = allocated = 0
    for path in (state / "cas").rglob("*"):
        if path.is_file() and not path.is_symlink():
            st = path.stat()
            count += 1
            size += st.st_size
            allocated += st.st_blocks * 512
    return count, size, allocated


def metadata(state: Path) -> sqlite3.Connection:
    return sqlite3.connect((state / "meta.db").resolve().as_uri() + "?mode=ro", uri=True)


def seed_sizes(state: Path) -> dict[str, int]:
    """Snapshot the tracked tree before any operations, including duplicate files."""
    with closing(metadata(state)) as db:
        logical, = db.execute(
            "SELECT COALESCE(SUM(size), 0) FROM tree_entries WHERE branch_id='main' AND blake3 IS NOT NULL"
        ).fetchone()
    return {"seed_logical_bytes": logical, "cas_after_init_bytes": cas_size(state)[1]}


def event_sizes(state: Path) -> tuple[int, int, int]:
    """Count all branches without the CLI history branch filter or row limit."""
    with closing(metadata(state)) as db:
        events, = db.execute("SELECT COUNT(*) FROM events").fetchone()
        writes = size = 0
        for after, in db.execute(
            "SELECT after_state FROM events WHERE op IN ('Create','Write','Truncate','Symlink')"
        ):
            writes += 1
            size += json.loads(after)["size"]
    return events, writes, size


def run_saves(path: Path, blocks: list[bytes], bin_path: Path, recovery: bool) -> dict:
    """One fsync only, followed by close. Recovery runs never yield elapsed samples."""
    # Windows text-mode descriptors expand LF bytes in the random 4 KiB payload.
    flags = os.O_WRONLY | os.O_TRUNC | getattr(os, "O_BINARY", 0)
    start = time.perf_counter_ns()
    for i, block in enumerate(blocks, 1):
        fd = os.open(path, flags)
        try:
            if os.write(fd, block) != BLOCK_SIZE:
                raise OSError(f"short write at save {i}")
            if i == SAVE_COUNT:
                os.fsync(fd)
        finally:
            os.close(fd)
        if recovery and i == 50:
            eval_lib.run_cli(
                ["checkpoint", "create", "--mount", str(path.parent), "cp-50", "--json"],
                bin_path=bin_path, parse_json=True,
            )
        if i < SAVE_COUNT:
            time.sleep(GAP_S)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if path.read_bytes() != blocks[-1]:
        raise RuntimeError("final save differs from input #100")
    if not recovery:
        return {"elapsed_ms": elapsed}
    eval_lib.run_cli(
        ["restore", "--mount", str(path.parent), "cp-50", "--force", "--json"],
        bin_path=bin_path, parse_json=True,
    )
    restored = path.read_bytes()
    expected = blocks[49]
    return {
        "matched_bytes": sum(a == b for a, b in zip(expected, restored)),
        "restored_bytes": len(restored),
        "expected_bytes": len(expected),
        "expected_sha256": hashlib.sha256(expected).hexdigest(),
        "restored_sha256": hashlib.sha256(restored).hexdigest(),
        "verified": restored == expected,
    }

def _put_file(db: sqlite3.Connection, inode: int, name: str, data: bytes) -> None:
    db.execute("INSERT OR REPLACE INTO fs_inode VALUES (?, ?)", (inode, len(data)))
    db.execute("INSERT OR REPLACE INTO fs_dentry VALUES (1, ?, ?)", (name, inode))
    db.execute("DELETE FROM fs_data WHERE ino=?", (inode,))
    db.executemany(
        "INSERT INTO fs_data VALUES (?, ?, ?)",
        ((inode, offset // BLOCK_SIZE, data[offset:offset+BLOCK_SIZE].ljust(BLOCK_SIZE, b"\0"))
         for offset in range(0, len(data), BLOCK_SIZE)),
    )


def _wait_for_writer(path: Path, db: sqlite3.Connection, mode: str,
                     sample: tuple[int, str, bytes]) -> float:
    """Independent probe: a second writer queues during one full sample replay."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    waiting = Event()

    def contender() -> float:
        with closing(sqlite3.connect(path, timeout=15)) as other:
            other.execute(f"PRAGMA synchronous={mode}")
            waiting.set()
            start = time.perf_counter_ns()
            other.execute("BEGIN IMMEDIATE")
            elapsed = (time.perf_counter_ns() - start) / 1e6
            other.rollback()
            return elapsed

    with ThreadPoolExecutor(max_workers=1) as pool:
        db.execute("BEGIN IMMEDIATE")
        future = pool.submit(contender)
        try:
            if not waiting.wait(timeout=5):
                raise TimeoutError("second SQLite writer did not start")
            _put_file(db, *sample)
            db.commit()
        finally:
            db.rollback()
        return future.result(timeout=16)


def sqlite_replay(path: Path, mode: str, files: list[tuple[int, str, bytes]],
                  gap_s: float) -> dict[str, float]:
    """Replay a flat namespace, one transaction per file. Inspect WAL before checkpoint."""
    if mode not in {"OFF", "FULL"} or path.exists():
        raise ValueError("expected OFF/FULL and a fresh database path")
    wal = Path(str(path) + "-wal")
    with closing(sqlite3.connect(path)) as db:
        db.executescript(f"""
            PRAGMA page_size=4096;
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous={mode};
            PRAGMA wal_autocheckpoint=0;
            CREATE TABLE fs_inode(ino INTEGER PRIMARY KEY, size INTEGER NOT NULL);
            CREATE TABLE fs_dentry(parent_ino INTEGER, name TEXT, ino INTEGER,
                                   PRIMARY KEY(parent_ino,name));
            CREATE TABLE fs_data(ino INTEGER, chunk_index INTEGER,
                                 data BLOB CHECK(length(data)=4096), PRIMARY KEY(ino,chunk_index));
            INSERT INTO fs_inode VALUES(1, 0);
            PRAGMA wal_checkpoint(TRUNCATE);
        """)
        initial = path.stat().st_size
        total = sum(len(data) for _, _, data in files)
        start = time.perf_counter_ns()
        for index, sample in enumerate(files):
            if gap_s and index:
                time.sleep(gap_s)
            db.execute("BEGIN IMMEDIATE")
            _put_file(db, *sample)
            db.commit()
        elapsed = (time.perf_counter_ns() - start) / 1e6
        wal_bytes = wal.stat().st_size
        frames, tail = divmod(wal_bytes - 32, BLOCK_SIZE + 24)
        if tail or frames < 1:
            raise RuntimeError("unexpected WAL frame size")
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        size = path.stat().st_size
        final_files = {sample[0]: sample for sample in files}
        for ino, _, data in final_files.values():
            chunks = db.execute("SELECT data FROM fs_data WHERE ino=? ORDER BY chunk_index", (ino,))
            if b"".join(blob for blob, in chunks)[:len(data)] != data:
                raise RuntimeError(f"SQLite replay mismatch for inode {ino}")
        wait = _wait_for_writer(path, db, mode, max(final_files.values(), key=lambda item: len(item[2])))
        return {
            "elapsed_ms": elapsed,
            "logical_bytes": total,
            "db_bytes": size,
            "db_growth_bytes": size - initial,
            "wal_bytes": wal_bytes,
            "wal_page_amplification": frames * BLOCK_SIZE / total,
            "contended_begin_ms": wait,
        }
