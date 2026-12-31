#!/usr/bin/env python3
"""Compare two EpochFS binaries on a four-client v2 write workload.

Use an even number of pairs for exact AB/BA balance. Pair zero is a warmup.
Each raw.jsonl row covers one fresh mount. File i belongs to client i % 4.
marks_ns[i] gives start, open, last write, fsync and close relative to barrier
release. Only complete verified runs produce summary.json. Negative paired
change means a faster candidate. Percentiles use linear interpolation.
The write phase includes all writes to a file. Call percentiles pool individual
writes across the measured files. Use --block-bytes 4096 --idle-handles 64
to exercise registry contention from unrelated open files.

To compare the default CLI with the optional build in a fresh directory, run
    out=$(mktemp -d)
    cargo build --release --locked -p epochfs-cli
    cp target/release/epochfs "$out/base"
    cargo build --release --locked -p epochfs-cli --features epochfs-core/many-open-writers
    cp target/release/epochfs "$out/candidate"
    python3 scripts/bench_write_tail.py --baseline "$out/base" --candidate "$out/candidate" \\
        --pairs 24 --block-bytes 4096 --idle-handles 64 --output "$out/results"
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path

import eval_lib
from course_storage import metadata

ROLES = ("baseline", "candidate")
CLIENTS = 4
FILES = CLIENTS * 3
MIB = 1024 * 1024
FILE_BYTES = 4 * MIB
BLOCK_BYTES = 64 * 1024


def order(pair: int) -> tuple[str, ...]:
    return ROLES if pair % 2 else ROLES[::-1]


def corpus() -> list[memoryview]:
    """Repeat a file-specific 1 MiB pattern four times, prepared before timing."""
    pattern = bytes(range(256)) * 4096
    return [memoryview((((i + 1) * 256).to_bytes(8, "little") + pattern[8:]) * 4)
            for i in range(FILES)]


def write_files(paths: list[Path], data: list[memoryview], row: dict, block: int) -> None:
    start = 0
    marks: list[list[int] | None] = [None] * FILES
    row["write_ns"] = [[] for _ in paths]
    row["marks_ns"] = marks  # Keep completed files even if a later operation fails.

    def release() -> None:
        nonlocal start
        start = time.perf_counter_ns()

    gate = threading.Barrier(CLIENTS, action=release, timeout=20)

    def client(worker: int) -> int:
        tid = threading.get_native_id()
        gate.wait()
        for i in range(worker, FILES, CLIENTS):
            buf = data[i]
            t0 = time.perf_counter_ns()
            with paths[i].open("wb", buffering=0) as stream:
                durations = row["write_ns"][i]
                t1 = time.perf_counter_ns()
                for off in range(0, FILE_BYTES, block):
                    chunk = buf[off:off + block]
                    before = time.perf_counter_ns()
                    count = stream.write(chunk)
                    durations.append(time.perf_counter_ns() - before)
                    if count != block:
                        raise OSError(f"short write on {paths[i]}")
                t2 = time.perf_counter_ns()
                os.fsync(stream.fileno())
                t3 = time.perf_counter_ns()
            t4 = time.perf_counter_ns()
            marks[i] = [t - start for t in (t0, t1, t2, t3, t4)]
        return tid

    with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
        row["client_tids"] = list(pool.map(client, range(CLIENTS)))
    if len(set(row["client_tids"])) != CLIENTS:
        raise RuntimeError("expected four distinct clients")
    row["ms"] = max(ts[-1] for ts in marks if ts is not None) / 1e6


def sample(binary: Path, args: argparse.Namespace, data: list[memoryview], row: dict) -> None:
    layout = args.layout
    idle = [f"idle{i}" for i in range(args.idle_handles)]
    names = [f"d{i % CLIENTS}/f{i}" if layout == "split" else f"f{i}" for i in range(FILES)]
    row["paths"] = names
    with eval_lib.isolated_epochfs_env(), tempfile.TemporaryDirectory(
        dir=eval_lib.CACHE_EVAL_ROOT, prefix="write-tail-",
    ) as tmp:
        lower, mount, state = [Path(tmp) / p for p in ("lower", "mnt", "state")]
        lower.mkdir()
        if layout == "split":
            for i in range(CLIENTS):
                (lower / f"d{i}").mkdir()
        for name in idle + (names if layout == "precreated" else []):
            (lower / name).touch(exist_ok=False)
        eval_lib.init_workspace(lower, state_dir=state, name="tail", bin_path=binary)
        with eval_lib.epochfs_mount(
            mount, workspace="tail", auto_init=False, bin_path=binary, coalesce_ms=0,
            env={"EPOCHFS_FUSE_THREADS": str(CLIENTS)},
        ) as handle:
            # Exclude init events, especially those for precreated empty files.
            with closing(metadata(state)) as db:
                seq, = db.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()
            with ExitStack() as stack:
                for name in idle:
                    stack.enter_context((mount / name).open("r+b", buffering=0))
                write_files([mount / name for name in names], data, row, args.block_bytes)
        eval_lib.assert_no_stale_mounts(mount)
        if handle.proc.returncode != 0:
            raise RuntimeError(f"mount exited with {handle.proc.returncode}")
        if not (state / "wal" / "wal.log").is_file():
            raise RuntimeError("expected a v2 workspace")
        with closing(metadata(state)) as db:
            events = db.execute(
                """SELECT t.rel_path, t.blake3, e.after_state
                   FROM tree_entries t JOIN events e ON t.updated_seq = e.seq
                   AND t.branch_id = e.branch_id AND t.rel_path = e.rel_path
                   WHERE t.branch_id = 'main' AND t.size = ? AND e.seq > ?
                   AND e.op IN ('Create', 'Write')""", (FILE_BYTES, seq),
            )
            hashes = {}
            for path, digest, after in events:
                final = json.loads(after)
                if (digest and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)
                        and final["size"] == FILE_BYTES and final["content_hash"] == digest):
                    hashes[os.fsdecode(path).lstrip("/")] = digest
        missing = sorted(set(names) - hashes.keys())
        if missing:
            raise RuntimeError(f"missing new events for {missing}")
        row["event_paths"] = len(hashes)
        for name, expected in zip(names, data):
            digest = hashes[name]
            obj = state / "cas" / digest[:2] / digest
            if (lower / name).read_bytes() != expected or obj.read_bytes() != expected:
                raise RuntimeError(f"lower or CAS content mismatch for {name}")
        for name in idle:
            if (lower / name).stat().st_size:
                raise RuntimeError(f"idle file modified: {name}")
        row["verified_files"] = FILES
        check = eval_lib.run_cli(
            ["fsck", "--check-only", "--verify-content", "--json", "--state-dir", str(state)],
            bin_path=binary, parse_json=True,
        )
        row["fsck"] = check.get("ok") is True
        if not row["fsck"]:
            raise RuntimeError(f"fsck failed: {check}")


def percentile(values: list[float], pct: int) -> float:
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[pct - 1]


def summarize(rows: list[dict], pairs: int) -> dict:
    """Require exactly one verified sample per role and pair, including warmup."""
    by_key = {}
    for row in rows:
        key = row["pair"], row["role"]
        if key in by_key or row["role"] not in ROLES or not row["ok"]:
            raise ValueError(f"duplicate or failed sample {key}")
        marks = row["marks_ns"]
        if len(marks) != FILES or any(
            not ts or len(ts) != 5 or ts[0] < 0 or ts != sorted(ts) for ts in marks
        ):
            raise ValueError(f"incomplete or non-monotonic file timings for {key}")
        if (row["warmup"] != (row["pair"] == 0)
                or row["position"] != order(row["pair"]).index(row["role"])
                or len(row["client_tids"]) != CLIENTS or len(set(row["client_tids"])) != CLIENTS
                or row["fsck"] is not True or row["verified_files"] != FILES
                or row["event_paths"] != FILES):
            raise ValueError(f"invalid schedule or verification data for {key}")
        if (row["ms"] <= 0 or row["ms"] != max(ts[4] for ts in marks) / 1e6
                or any(a[4] > b[0] for a, b in zip(marks, marks[CLIENTS:]))):
            raise ValueError(f"inconsistent client timeline for {key}")
        if len(row["write_ns"]) != FILES or row["block_bytes"] not in (4096, BLOCK_BYTES):
            raise ValueError(f"invalid write workload for {key}")
        for times, ts in zip(row["write_ns"], marks):
            if (len(times) != FILE_BYTES // row["block_bytes"] or min(times) < 0
                    or sum(times) > ts[2] - ts[1]):
                raise ValueError(f"inconsistent write timings for {key}")
        by_key[key] = row
    if set(by_key) != {(i, role) for i in range(pairs + 1) for role in ROLES}:
        raise ValueError("incomplete or unexpected pairs")

    result = {"pairs": pairs, "percentile_method": "linear_interpolation_inclusive"}
    walls = {}
    if len({r["block_bytes"] for r in rows}) != 1:
        raise ValueError("inconsistent write sizes")
    for role in ROLES:
        samples = [by_key[i, role] for i in range(1, pairs + 1)]
        walls[role] = [r["ms"] for r in samples]
        marks = [ts for r in samples for ts in r["marks_ns"]]
        calls = [ns / 1000 for r in samples for file in r["write_ns"] for ns in file]
        result[role] = {
            "write_calls": len(calls),
            "write_call_p95_us": percentile(calls, 95),
            "write_call_p99_us": percentile(calls, 99),
            "wall_p50_ms": statistics.median(walls[role]),
            "wall_p90_ms": percentile(walls[role], 90),
            "files": len(marks),
            "file_p95_ms": percentile([(ts[4] - ts[0]) / 1e6 for ts in marks], 95),
        }
        for i, phase in enumerate(("open", "write", "fsync", "close")):
            intervals = [(ts[i + 1] - ts[i]) / 1e6 for ts in marks]
            result[role][f"{phase}_p95_ms"] = percentile(intervals, 95)
    changes = [100 * (b - a) / a for a, b in zip(walls["baseline"], walls["candidate"])]
    result["paired_wall_median_change_pct"] = statistics.median(changes)
    result["candidate_wins"] = sum(x < 0 for x in changes)
    # A change of sign between orders can expose cache or load drift.
    result["by_order"] = {
        label: {"pairs": len(group), "median_change_pct": statistics.median(group)}
        for label, group in (("AB", changes[::2]), ("BA", changes[1::2])) if group
    }
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--pairs", type=int, required=True, help="measured pairs, excluding warmup")
    parser.add_argument("--layout", choices=("flat", "split", "precreated"), default="flat",
                        help="one directory, one per client, or 12 existing empty files")
    parser.add_argument("--idle-handles", type=int, default=0,
                        help="hold this many unrelated files open for writing during the test")
    parser.add_argument("--block-bytes", type=int, default=BLOCK_BYTES, choices=(4096, BLOCK_BYTES))
    parser.add_argument("--output", type=Path, required=True, help="new output directory")
    parser.add_argument("--allow-identical", action="store_true",
                        help="allow identical binaries for a noise control")
    args = parser.parse_args(argv)
    if args.idle_handles < 0:
        parser.error("--idle-handles must be non-negative")
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    binaries = {role: eval_lib.resolve_epochfs_bin(getattr(args, role), build_if_missing=False)
                for role in ROLES}
    output = args.output.expanduser()
    fingerprints = {role: eval_lib.binary_fingerprints(binary) for role, binary in binaries.items()}
    identical = len({fp["epochfs_sha256"] for fp in fingerprints.values()}) == 1
    if identical and not args.allow_identical:
        parser.error("identical binaries, use --allow-identical for a noise control")
    output.mkdir(parents=True, exist_ok=False)
    data = corpus()
    digest = hashlib.sha256()
    for buf in data:
        digest.update(buf)
    eval_lib.write_json_atomic(output / "bench_params.json", {
        "binaries": fingerprints, "layout": args.layout, "pairs": args.pairs, "warmup_pairs": 1,
        "clients": CLIENTS, "fuse_threads": CLIENTS, "files": FILES, "file_bytes": FILE_BYTES,
        "block_bytes": args.block_bytes, "idle_handles": args.idle_handles, "coalesce_ms": 0, "wal": 2,
        "identical_binaries": identical, "corpus_sha256": digest.hexdigest(),
    })
    raw = output / "raw.jsonl"
    for pair in range(args.pairs + 1):
        for position, role in enumerate(order(pair)):
            row = dict(pair=pair, warmup=pair == 0, role=role, position=position,
                       block_bytes=args.block_bytes, ok=False)
            try:
                sample(binaries[role], args, data, row)
                row["ok"] = True
            except BaseException as exc:
                row["error"] = f"{type(exc).__name__}: {exc}"
                raise
            finally:
                eval_lib.append_jsonl(raw, row)
            print(f"pair {pair} {role}: {row['ms']:.3f} ms", flush=True)
    for role, binary in binaries.items():
        if eval_lib.binary_fingerprints(binary) != fingerprints[role]:
            raise RuntimeError(f"{role} binary changed during run")
    summary = summarize(eval_lib.read_jsonl(raw), args.pairs)
    eval_lib.write_json_atomic(output / "summary.json", summary)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
