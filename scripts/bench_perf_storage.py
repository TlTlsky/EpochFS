#!/usr/bin/env python3
"""E3 (performance comparison) and E4 (storage overhead & deduplication) benchmark runner.

Implements E3 performance and E4 storage/dedup evaluation and imports
shared helpers and schema constants from scripts/eval_lib.py.

Workloads:
  E3:
    - MB-1: Sequential large file write & read (128 MiB full; 8 MiB quick)
    - MB-2: Small file create, 3 updates, delete (1000x4 KiB full; 80x4 KiB quick)
    - MB-3: High-frequency stat + partial read (2000 files full; 150 files quick)
    - MA-1: Git workflow (status -> modify -> diff -> commit) on 2000-file repo
    - MA-2: Toolchain build/test (cargo cold, cargo incremental, pytest) on agent_bugfix_repo
    - MA-3: Agent burst workload (rounds of read 5 -> 4 trial edits -> check)
    - SAVE-100: 0/200 ms save coalescing and independent cp-50 recovery
    - SQLITE-4K: offline SQLite chunk storage (no AgentFS or FUSE)
    - OP-1: Time-travel CLI latency (checkpoint, history, diff, restore, fork) at 500/2000 events
  E4:
    - MA-3 (EpochFS-Default)
    - MA-2 (EpochFS-Default vs EpochFS-NoBypass)
    - fork-3way (3-way epochfs fork from shared checkpoint)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import course_storage as course  # noqa: E402
import eval_lib  # noqa: E402

CONFIG_BASELINE = "Baseline-0"
CONFIG_PASSTHROUGH = "Control-Passthrough"
CONFIG_DEFAULT = "EpochFS-Default"
CONFIG_NOBYPASS = "EpochFS-NoBypass"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line flags for E3/E4 benchmarking."""
    parser = argparse.ArgumentParser(
        description="Run EpochFS E3 performance and E4 storage/dedup benchmarks.",
    )
    parser.add_argument(
        "--run-id",
        default="e3_e4_run",
        help="Run identifier under eval/raw_results/<run_id>/ [default: e3_e4_run]",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=None,
        help="Measured iterations per cell for MB-1..3, MA-1, MA-3, OP-1 [default: 5; 2 with --quick]",
    )
    parser.add_argument(
        "--ma2-runs",
        type=int,
        default=None,
        help="Measured iterations for MA-2 cargo/pytest benchmark [default: 5; 2 with --quick]",
    )
    parser.add_argument(
        "--e4-runs",
        type=int,
        default=None,
        help="Measured iterations for E4 storage metrics [default: 5; 2 with --quick]",
    )
    parser.add_argument(
        "--include-passthrough",
        action="store_true",
        help="Include Control-Passthrough (epochfs mount --passthrough) in E3 benchmarks.",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Use smaller counts/sizes and fewer iterations for fast smoke testing.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=20261128,
        help="Deterministic PRNG seed [default: 20261128]",
    )
    parser.add_argument(
        "--only",
        default="",
        help="Optional comma-separated subset of workloads to run (e.g. MB-1,MA-2,E4,SAVE-100,SQLITE-4K).",
    )
    parser.add_argument(
        "--bin",
        "--epochfs-bin",
        dest="bin",
        type=Path,
        default=None,
        help="Path to epochfs binary [default: EPOCHFS_BIN or target/release/epochfs].",
    )
    return parser.parse_args(argv)


def build_workload_params(args: argparse.Namespace) -> dict[str, Any]:
    """Build concrete workload scale parameters for full or --quick mode."""
    quick = bool(args.quick)
    runs = args.runs if args.runs is not None else (2 if quick else 5)
    ma2_runs = args.ma2_runs if args.ma2_runs is not None else (2 if quick else 5)
    e4_runs = args.e4_runs if args.e4_runs is not None else (2 if quick else 5)
    if runs < 1 or ma2_runs < 1 or e4_runs < 1:
        raise ValueError("Iteration counts (--runs, --ma2-runs, --e4-runs) must be >= 1")

    return {
        "quick": quick,
        "runs": runs,
        "ma2_runs": ma2_runs,
        "e4_runs": e4_runs,
        "include_passthrough": bool(args.include_passthrough),
        "seed": args.seed,
        "coalesce_ms_default": 200,
        "save_100": {"seed": course.SAVE_SEED, "count": course.SAVE_COUNT,
                     "bytes": course.BLOCK_SIZE, "sleep_ms": course.GAP_S * 1000,
                     "coalesce_ms": [0, 200], "fsync_at": 100, "checkpoint_at": 50},
        "mb1_size_bytes": (8 * 1024 * 1024) if quick else (128 * 1024 * 1024),
        "mb1_chunk_bytes": 1024 * 1024,
        "mb2_files": 80 if quick else 1000,
        "mb2_file_bytes": 4096,
        "mb2_updates_per_file": 3,
        "mb3_files": 150 if quick else 2000,
        "mb3_file_bytes": 4096,
        "mb3_read_bytes": 512,
        "ma1_files": 150 if quick else 2000,
        "ma1_modify_files": 5 if quick else 20,
        "ma2_patch_preset_bugs": True,
        "ma3_rounds": 100 if quick else 300,
        "ma3_files": 8 if quick else 20,
        "ma3_file_bytes": 16384,
        "ma3_edits_per_round": 4,
        "ma3_reads_per_round": 5,
        "op1_depths": [50, 150] if quick else [500, 2000],
        "op1_base_files": 20 if quick else 50,
        "fork3_base_files": 15 if quick else 40,
        "fork3_file_bytes": 8192 if quick else 16384,
        "fork3_main_updates": 6 if quick else 20,
        "fork3_branch_edits": 4 if quick else 10,
        "gc_keep_events": 1,
        "gc_grace_secs": 0,
        "limits_disclosed": [
            "Linux page cache is not dropped between iterations (no sudo).",
            "MA-2 patches the 2 preset fixture bugs (TC-FAIL-1, TC-FAIL-2) in scratch copies so cargo test and pytest exit 0.",
            "E4 CAS directory is <state_dir>/cas (EpochFS implementation path) and WAL/SQLite includes <state_dir>/wal/wal.log + meta.db*.",
            "E4 raw_write_syscalls is counted directly in Python for MA-3/fork-3way and taken from FUSE stats (raw_write_ops, excluding bypass_raw_ops) for external cargo/pytest in MA-2 so coalescing_ratio reflects tracked writes only.",
            "Dedup savings use CAS content bytes, tracked seed logical bytes and all branches' Create/Write/Truncate/Symlink after sizes.",
            "SQLite-4KiB is an offline chunk replay, not an AgentFS mount. WAL frame bytes exclude checkpoint writes.",
        ],
    }


def _perf_row(
    run_id: str,
    workload: str,
    config: str,
    iteration: int,
    warmup: int,
    metric: str,
    value: float,
    unit: str,
    notes: str = "",
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "experiment": "E3",
        "workload": workload,
        "config": config,
        "iteration": iteration,
        "warmup": warmup,
        "metric": metric,
        "value": round(value, 6),
        "unit": unit,
        "notes": notes,
    }


def _storage_row(
    run_id: str,
    workload: str,
    config: str,
    iteration: int,
    metric: str,
    value: float | int,
    unit: str,
) -> dict[str, Any]:
    val_out: Any = round(value, 6) if isinstance(value, float) else int(value)
    return {
        "run_id": run_id,
        "workload": workload,
        "config": config,
        "iteration": iteration,
        "metric": metric,
        "value": val_out,
        "unit": unit,
    }


def _run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout_s: float = 300.0,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        cmd,
        cwd=str(cwd) if cwd is not None else None,
        env=merged_env,
        capture_output=True,
        text=True,
        timeout=timeout_s,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"command {' '.join(cmd)} failed (rc={proc.returncode}) in {cwd}:\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc


def _clean_dir(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)
    eval_lib.check_ext4(path)


@contextmanager
def open_bench_workspace(
    scratch_dir: Path,
    config: str,
    bin_path: Path,
    *,
    coalesce_ms: int = 200,
    seed_fn: Callable[[Path], None] | None = None,
) -> Iterator[tuple[Path, Path | None, Path | None, eval_lib.MountHandle | None]]:
    """Prepare and mount (if applicable) a workspace for one config iteration.

    Yields `(active_dir, lower_dir, state_dir, mount_handle)` where `active_dir`
    is the directory the workload operates on. Always unmounts cleanly on exit.
    """
    _clean_dir(scratch_dir)
    if config == CONFIG_BASELINE:
        work = scratch_dir / "work"
        work.mkdir(parents=True, exist_ok=True)
        if seed_fn is not None:
            seed_fn(work)
        yield work, None, None, None
        return

    lower = scratch_dir / "lower"
    mount = scratch_dir / "mnt"
    state_dir = scratch_dir / "state"
    ready_file = scratch_dir / "mount.ready"
    lower.mkdir(parents=True, exist_ok=True)
    mount.mkdir(parents=True, exist_ok=True)

    if seed_fn is not None:
        seed_fn(lower)

    if config == CONFIG_PASSTHROUGH:
        with eval_lib.epochfs_mount(
            mount,
            lower=lower,
            ready_file=ready_file,
            passthrough=True,
            auto_init=False,
            bin_path=bin_path,
        ) as handle:
            yield mount, lower, None, handle
        return

    if config == CONFIG_DEFAULT:
        no_bypass = False
    elif config == CONFIG_NOBYPASS:
        no_bypass = True
    else:
        raise ValueError(f"unsupported config: {config!r}")

    state_dir.mkdir(parents=True, exist_ok=True)
    with eval_lib.epochfs_mount(
        mount,
        lower=lower,
        state_dir=state_dir,
        ready_file=ready_file,
        coalesce_ms=coalesce_ms,
        no_bypass=no_bypass,
        auto_init=True,
        bin_path=bin_path,
    ) as handle:
        yield mount, lower, state_dir, handle


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    if lo == hi:
        return sorted_vals[lo]
    frac = rank - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def _e3_configs(include_passthrough: bool, *, include_nobypass: bool = False) -> list[str]:
    cfgs = [CONFIG_BASELINE]
    if include_passthrough:
        cfgs.append(CONFIG_PASSTHROUGH)
    cfgs.append(CONFIG_DEFAULT)
    if include_nobypass:
        cfgs.append(CONFIG_NOBYPASS)
    return cfgs


# ---------------------------------------------------------------------------
# E3 Workloads
# ---------------------------------------------------------------------------


def bench_mb1(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """MB-1: Sequential large file write & read."""
    total_bytes = int(params["mb1_size_bytes"])
    chunk_bytes = int(params["mb1_chunk_bytes"])
    total_mib = total_bytes / (1024.0 * 1024.0)
    rng = random.Random(params["seed"] + 1)
    chunk_data = rng.randbytes(chunk_bytes)
    n_chunks = total_bytes // chunk_bytes

    configs = _e3_configs(params["include_passthrough"])
    runs = int(params["runs"])

    for cfg in configs:
        for idx in range(runs + 1):
            warmup = 1 if idx == 0 else 0
            iteration = 0 if warmup else idx
            cell_dir = scratch_root / "mb1" / cfg / f"iter_{idx}"
            with open_bench_workspace(cell_dir, cfg, bin_path) as (active, _, _, _):
                target = active / "seq_blob.bin"

                with eval_lib.Timer() as t_write:
                    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
                    try:
                        for _ in range(n_chunks):
                            written = 0
                            while written < len(chunk_data):
                                written += os.write(fd, memoryview(chunk_data)[written:])
                        os.fsync(fd)
                    finally:
                        os.close(fd)

                with eval_lib.Timer() as t_read:
                    fd = os.open(target, os.O_RDONLY)
                    read_total = 0
                    try:
                        while True:
                            buf = os.read(fd, chunk_bytes)
                            if not buf:
                                break
                            read_total += len(buf)
                    finally:
                        os.close(fd)

                if read_total != total_bytes:
                    raise RuntimeError(
                        f"MB-1 read mismatch for {cfg}: got {read_total}, expected {total_bytes}"
                    )

                write_ms = max(t_write.elapsed_ms, 1e-6)
                read_ms = max(t_read.elapsed_ms, 1e-6)
                write_mb_s = total_mib / (write_ms / 1000.0)
                read_mb_s = total_mib / (read_ms / 1000.0)
                note = "page_cache_not_dropped"
                perf_rows.extend(
                    [
                        _perf_row(run_id, "MB-1", cfg, iteration, warmup, "write_throughput", write_mb_s, "MB/s", note),
                        _perf_row(run_id, "MB-1", cfg, iteration, warmup, "write_latency_ms", write_ms, "ms", note),
                        _perf_row(run_id, "MB-1", cfg, iteration, warmup, "read_throughput", read_mb_s, "MB/s", note),
                        _perf_row(run_id, "MB-1", cfg, iteration, warmup, "read_latency_ms", read_ms, "ms", note),
                    ]
                )
            _clean_dir(cell_dir)


def bench_mb2(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """MB-2: Batch small file create, 3 updates each, delete."""
    num_files = int(params["mb2_files"])
    file_bytes = int(params["mb2_file_bytes"])
    updates = int(params["mb2_updates_per_file"])
    ops_per_file = 1 + updates + 1  # create + updates + unlink

    rng = random.Random(params["seed"] + 2)
    payloads = [rng.randbytes(file_bytes) for _ in range(updates + 1)]
    configs = _e3_configs(params["include_passthrough"])
    runs = int(params["runs"])

    for cfg in configs:
        for idx in range(runs + 1):
            warmup = 1 if idx == 0 else 0
            iteration = 0 if warmup else idx
            cell_dir = scratch_root / "mb2" / cfg / f"iter_{idx}"
            with open_bench_workspace(cell_dir, cfg, bin_path) as (active, _, _, _):
                work_sub = active / "mb2_files"
                work_sub.mkdir(parents=True, exist_ok=True)
                per_file_ms: list[float] = []

                with eval_lib.Timer() as t_total:
                    for f_i in range(num_files):
                        fp = work_sub / f"f_{f_i:04d}.txt"
                        with eval_lib.Timer() as t_file:
                            fd = os.open(fp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
                            try:
                                os.write(fd, payloads[0])
                            finally:
                                os.close(fd)
                            for u_i in range(updates):
                                fd = os.open(fp, os.O_WRONLY | os.O_TRUNC)
                                try:
                                    os.write(fd, payloads[u_i + 1])
                                finally:
                                    os.close(fd)
                            os.unlink(fp)
                        per_file_ms.append(t_file.elapsed_ms)

                per_file_ms.sort()
                total_ms = max(t_total.elapsed_ms, 1e-6)
                total_ops = num_files * ops_per_file
                ops_per_sec = total_ops / (total_ms / 1000.0)
                p50_ms = _percentile(per_file_ms, 50.0)
                p95_ms = _percentile(per_file_ms, 95.0)
                note = f"ops_per_file={ops_per_file}"
                perf_rows.extend(
                    [
                        _perf_row(run_id, "MB-2", cfg, iteration, warmup, "ops_per_sec", ops_per_sec, "ops/s", note),
                        _perf_row(run_id, "MB-2", cfg, iteration, warmup, "total_ms", total_ms, "ms", note),
                        _perf_row(run_id, "MB-2", cfg, iteration, warmup, "p50_ms", p50_ms, "ms", note),
                        _perf_row(run_id, "MB-2", cfg, iteration, warmup, "p95_ms", p95_ms, "ms", note),
                    ]
                )
            _clean_dir(cell_dir)


def _populate_tree_files(root: Path, count: int, file_bytes: int, seed: int) -> None:
    rng = random.Random(seed)
    subdirs = [root / f"dir_{d:02d}" for d in range(10)]
    for sd in subdirs:
        sd.mkdir(parents=True, exist_ok=True)
    for i in range(count):
        target = subdirs[i % len(subdirs)] / f"item_{i:04d}.rs"
        header = f"// file {i}\npub fn val_{i}() -> u64 {{ {i} }}\n".encode("utf-8")
        pad_len = max(0, file_bytes - len(header))
        pad = (b"//" + rng.randbytes(max(0, pad_len - 2)).hex().encode("ascii"))[:pad_len]
        target.write_bytes(header + pad)


def bench_mb3(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """MB-3: High-frequency metadata stat + partial read."""
    num_files = int(params["mb3_files"])
    file_bytes = int(params["mb3_file_bytes"])
    read_bytes = int(params["mb3_read_bytes"])

    template_dir = scratch_root / "mb3_template"
    _clean_dir(template_dir)
    _populate_tree_files(template_dir, num_files, file_bytes, params["seed"] + 3)

    configs = _e3_configs(params["include_passthrough"])
    runs = int(params["runs"])

    for cfg in configs:
        for idx in range(runs + 1):
            warmup = 1 if idx == 0 else 0
            iteration = 0 if warmup else idx
            cell_dir = scratch_root / "mb3" / cfg / f"iter_{idx}"

            def seed_fn(dst: Path) -> None:
                shutil.copytree(template_dir, dst, dirs_exist_ok=True)

            with open_bench_workspace(cell_dir, cfg, bin_path, seed_fn=seed_fn) as (active, _, _, _):
                rel_paths: list[Path] = []
                for root, _, files in os.walk(active):
                    for fn in sorted(files):
                        rel_paths.append(Path(root) / fn)
                rel_paths.sort()

                with eval_lib.Timer() as t_total:
                    bytes_read = 0
                    for fp in rel_paths:
                        st = os.stat(fp)
                        if st.st_size == 0:
                            continue
                        fd = os.open(fp, os.O_RDONLY)
                        try:
                            chunk = os.read(fd, read_bytes)
                            bytes_read += len(chunk)
                        finally:
                            os.close(fd)

                total_ms = max(t_total.elapsed_ms, 1e-6)
                perf_rows.append(
                    _perf_row(
                        run_id,
                        "MB-3",
                        cfg,
                        iteration,
                        warmup,
                        "total_ms",
                        total_ms,
                        "ms",
                        f"files={len(rel_paths)},bytes_read={bytes_read}",
                    )
                )
            _clean_dir(cell_dir)


def _create_git_template(template_dir: Path, num_files: int, seed: int) -> list[str]:
    _clean_dir(template_dir)
    _populate_tree_files(template_dir, num_files, 1024, seed)
    _run_cmd(["git", "init", "-q", "-b", "main"], cwd=template_dir)
    _run_cmd(["git", "config", "user.name", "EpochFS Eval"], cwd=template_dir)
    _run_cmd(["git", "config", "user.email", "eval@epochfs.local"], cwd=template_dir)
    _run_cmd(["git", "add", "-A"], cwd=template_dir)
    _run_cmd(["git", "commit", "-q", "-m", "init"], cwd=template_dir)
    files = sorted(
        str(p.relative_to(template_dir))
        for p in template_dir.rglob("item_*.rs")
    )
    return files


def bench_ma1(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """MA-1: Git workflow (status -> modify -> diff -> commit) on N-file repo."""
    num_files = int(params["ma1_files"])
    mod_count = int(params["ma1_modify_files"])
    template_dir = scratch_root / "ma1_template"
    rel_files = _create_git_template(template_dir, num_files, params["seed"] + 4)
    rng = random.Random(params["seed"] + 40)
    mod_targets = rng.sample(rel_files, min(mod_count, len(rel_files)))

    configs = _e3_configs(params["include_passthrough"])
    runs = int(params["runs"])

    for cfg in configs:
        for idx in range(runs + 1):
            warmup = 1 if idx == 0 else 0
            iteration = 0 if warmup else idx
            cell_dir = scratch_root / "ma1" / cfg / f"iter_{idx}"

            def seed_fn(dst: Path) -> None:
                shutil.copytree(template_dir, dst, dirs_exist_ok=True, symlinks=True)

            with open_bench_workspace(cell_dir, cfg, bin_path, seed_fn=seed_fn) as (active, _, _, _):
                with eval_lib.Timer() as t_status:
                    _run_cmd(["git", "status", "--porcelain"], cwd=active)

                for rel in mod_targets:
                    p = active / rel
                    with open(p, "a", encoding="utf-8") as fh:
                        fh.write(f"\n// modified in iter {idx}\n")

                with eval_lib.Timer() as t_diff:
                    _run_cmd(["git", "diff"], cwd=active)

                with eval_lib.Timer() as t_commit:
                    _run_cmd(["git", "commit", "-q", "-am", f"bench iter {idx}"], cwd=active)

                status_ms = t_status.elapsed_ms
                diff_ms = t_diff.elapsed_ms
                commit_ms = t_commit.elapsed_ms
                total_ms = status_ms + diff_ms + commit_ms
                note = f"files={num_files},modified={len(mod_targets)}"
                perf_rows.extend(
                    [
                        _perf_row(run_id, "MA-1", cfg, iteration, warmup, "git_status_ms", status_ms, "ms", note),
                        _perf_row(run_id, "MA-1", cfg, iteration, warmup, "git_diff_ms", diff_ms, "ms", note),
                        _perf_row(run_id, "MA-1", cfg, iteration, warmup, "git_commit_ms", commit_ms, "ms", note),
                        _perf_row(run_id, "MA-1", cfg, iteration, warmup, "total_ms", total_ms, "ms", note),
                    ]
                )
            _clean_dir(cell_dir)


def _prepare_bugfix_copy(dst: Path) -> None:
    fixture_src = eval_lib.REPO_ROOT / "fixtures" / "agent_bugfix_repo"
    if not fixture_src.is_dir():
        raise FileNotFoundError(f"Missing fixture repo: {fixture_src}")

    def _ignore(_dir: str, names: list[str]) -> set[str]:
        return {n for n in names if n in {"target", "__pycache__", ".pytest_cache"}}

    shutil.copytree(fixture_src, dst, dirs_exist_ok=True, ignore=_ignore)

    # Patch preset fixture bugs in the scratch copy so build+test gates pass cleanly.
    quota_rs = dst / "src" / "quota.rs"
    q_txt = quota_rs.read_text(encoding="utf-8")
    if "delta_ms < window_ms" in q_txt:
        quota_rs.write_text(
            q_txt.replace("delta_ms < window_ms", "delta_ms <= window_ms"),
            encoding="utf-8",
        )

    shared_core = dst / "py_audit" / "shared_core.py"
    sc_txt = shared_core.read_text(encoding="utf-8")
    if "ack_count > required" in sc_txt:
        shared_core.write_text(
            sc_txt.replace("ack_count > required", "ack_count >= required"),
            encoding="utf-8",
        )


def _run_ma2_workload(active: Path, idx: int) -> tuple[float, float, float]:
    with eval_lib.Timer() as t_cold:
        _run_cmd(["cargo", "build", "--offline"], cwd=active)
        _run_cmd(["cargo", "test", "--offline"], cwd=active)

    lib_rs = active / "src" / "lib.rs"
    with open(lib_rs, "a", encoding="utf-8") as fh:
        fh.write(f"\n// incremental touch iter {idx}\n")

    with eval_lib.Timer() as t_incr:
        _run_cmd(["cargo", "build", "--offline"], cwd=active)
        _run_cmd(["cargo", "test", "--offline"], cwd=active)

    with eval_lib.Timer() as t_pytest:
        _run_cmd(["pytest", "-q"], cwd=active)

    return t_cold.elapsed_s, t_incr.elapsed_s, t_pytest.elapsed_s


def bench_ma2(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """MA-2: Rust cold/incremental cargo build+test and pytest on agent_bugfix_repo."""
    configs = _e3_configs(params["include_passthrough"], include_nobypass=True)
    runs = int(params["ma2_runs"])

    for cfg in configs:
        for idx in range(runs + 1):
            warmup = 1 if idx == 0 else 0
            iteration = 0 if warmup else idx
            cell_dir = scratch_root / "ma2_e3" / cfg / f"iter_{idx}"

            with open_bench_workspace(
                cell_dir, cfg, bin_path, seed_fn=_prepare_bugfix_copy
            ) as (active, _, _, _):
                cold_s, incr_s, pytest_s = _run_ma2_workload(active, idx)
                total_s = cold_s + incr_s + pytest_s
                perf_rows.extend(
                    [
                        _perf_row(run_id, "MA-2", cfg, iteration, warmup, "cargo_cold_s", cold_s, "s"),
                        _perf_row(run_id, "MA-2", cfg, iteration, warmup, "cargo_incremental_s", incr_s, "s"),
                        _perf_row(run_id, "MA-2", cfg, iteration, warmup, "pytest_s", pytest_s, "s"),
                        _perf_row(run_id, "MA-2", cfg, iteration, warmup, "total_s", total_s, "s"),
                    ]
                )
            _clean_dir(cell_dir)


def _generate_ma3_payloads(num_variants: int, file_bytes: int, seed: int) -> list[bytes]:
    rng = random.Random(seed)
    variants: list[bytes] = []
    for v_i in range(num_variants):
        prefix = f"# trial variant {v_i}\ndef check_value() -> int:\n    return {v_i}\n".encode("utf-8")
        pad_len = max(0, file_bytes - len(prefix))
        pad_line = f"# pad_{v_i:02d}_".encode("ascii") + rng.randbytes(16).hex().encode("ascii") + b"\n"
        repeats = (pad_len // len(pad_line)) + 1
        body = (prefix + (pad_line * repeats))[:file_bytes]
        variants.append(body)
    return variants


def _run_ma3_rounds(
    active: Path,
    params: dict[str, Any],
    seed_offset: int,
) -> tuple[int, int]:
    """Execute MA-3 rounds; returns `(raw_write_syscalls, check_bytes_read)`."""
    rounds = int(params["ma3_rounds"])
    num_files = int(params["ma3_files"])
    file_bytes = int(params["ma3_file_bytes"])
    edits_per_round = int(params["ma3_edits_per_round"])
    reads_per_round = min(int(params["ma3_reads_per_round"]), num_files)

    rng = random.Random(params["seed"] + seed_offset)
    variants = _generate_ma3_payloads(8, file_bytes, params["seed"] + 55)

    files = [active / f"mod_{i:02d}.py" for i in range(num_files)]
    raw_write_syscalls = 0
    bytes_read = 0

    # Create initial files through active mount/workspace so writes are uniformly tracked.
    for i, fp in enumerate(files):
        payload = variants[i % 4]
        fd = os.open(fp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.write(fd, payload)
            raw_write_syscalls += 1
        finally:
            os.close(fd)

    half = file_bytes // 2
    for r_i in range(rounds):
        read_picks = rng.sample(files, reads_per_round)
        for rp in read_picks:
            fd = os.open(rp, os.O_RDONLY)
            try:
                bytes_read += len(os.read(fd, file_bytes))
            finally:
                os.close(fd)

        target_idx = r_i % num_files
        target = files[target_idx]
        for e_i in range(edits_per_round):
            if r_i >= rounds - num_files and e_i == edits_per_round - 1:
                # Converge final state onto variants 0..3 so intermediate variants 4..7 become GC-reclaimable.
                payload = variants[target_idx % 4]
            else:
                payload = variants[4 + ((r_i + e_i) % 4)]
            fd = os.open(target, os.O_WRONLY | os.O_TRUNC)
            try:
                os.write(fd, memoryview(payload)[:half])
                os.write(fd, memoryview(payload)[half:])
                raw_write_syscalls += 2
            finally:
                os.close(fd)

        # Lightweight check step: read back and compile Python syntax.
        src = target.read_text(encoding="utf-8", errors="replace")
        bytes_read += len(src)
        compile(src, str(target), "exec")

    return raw_write_syscalls, bytes_read


def bench_ma3(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """MA-3: Agent burst workload (read 5 files -> 4 trial edits -> check)."""
    configs = _e3_configs(params["include_passthrough"])
    runs = int(params["runs"])

    for cfg in configs:
        for idx in range(runs + 1):
            warmup = 1 if idx == 0 else 0
            iteration = 0 if warmup else idx
            cell_dir = scratch_root / "ma3_e3" / cfg / f"iter_{idx}"

            with open_bench_workspace(cell_dir, cfg, bin_path) as (active, _, state_dir, _):
                with eval_lib.Timer() as t_total:
                    raw_syscalls, bytes_read = _run_ma3_rounds(active, params, 500 + idx)

                total_s = max(t_total.elapsed_s, 1e-6)
                rounds_per_s = int(params["ma3_rounds"]) / total_s
                note = f"raw_write_syscalls={raw_syscalls},bytes_read={bytes_read}"
                perf_rows.extend(
                    [
                        _perf_row(run_id, "MA-3", cfg, iteration, warmup, "total_s", total_s, "s", note),
                        _perf_row(run_id, "MA-3", cfg, iteration, warmup, "rounds_per_s", rounds_per_s, "rounds/s", note),
                    ]
                )
                if state_dir is not None:
                    stats = eval_lib.run_cli(
                        ["stats", "--mount", str(active), "--json"],
                        bin_path=bin_path,
                        parse_json=True,
                    )
                    write_events = int(stats.get("write_events", 0))
                    events_per_s = write_events / total_s
                    perf_rows.append(
                        _perf_row(
                            run_id,
                            "MA-3",
                            cfg,
                            iteration,
                            warmup,
                            "events_per_s",
                            events_per_s,
                            "events/s",
                            f"write_events={write_events},raw_write_syscalls={raw_syscalls}",
                        )
                    )
            _clean_dir(cell_dir)


def _seed_op1_base_files(lower: Path, base_files: int, seed: int) -> None:
    """Seed fixed-size baseline files into `lower` before `epochfs init`."""
    rng = random.Random(seed)
    for i in range(base_files):
        header = f"base file {i:03d} rand={rng.randint(100000, 999999)}\n".encode("utf-8")
        body = (header + (b"x" * 1088))[:1088]
        (lower / f"op1_f_{i:03d}.txt").write_bytes(body)


def _populate_events_to_depth(
    mount: Path,
    base_files: int,
    target_events: int,
    seed: int,
    bin_path: Path,
) -> int:
    """Overwrite pre-seeded fixed-size files without O_TRUNC until `total_events == target_events`."""
    rng = random.Random(seed)
    files = [mount / f"op1_f_{i:03d}.txt" for i in range(base_files)]

    def _current_total() -> int:
        stats = eval_lib.run_cli(
            ["stats", "--mount", str(mount), "--json"],
            bin_path=bin_path,
            parse_json=True,
        )
        return int(stats.get("total_events", 0))

    ev_count = _current_total()
    step = 0
    while ev_count < target_events:
        needed = target_events - ev_count
        for _ in range(needed):
            fp = files[(ev_count + step) % base_files]
            header = f"upd seq~{ev_count:04d} step={step:04d} r={rng.randint(100000, 999999)}\n".encode("utf-8")
            body = (header + (b"y" * 1088))[:1088]
            fd = os.open(fp, os.O_WRONLY)
            try:
                os.write(fd, body)
            finally:
                os.close(fd)
            step += 1
        ev_count = _current_total()
    return ev_count


def bench_op1(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    perf_rows: list[dict[str, Any]],
) -> None:
    """OP-1: checkpoint, history, diff, restore, fork latency at target event depths."""
    depths = [int(d) for d in params["op1_depths"]]
    base_files = int(params["op1_base_files"])
    runs = int(params["runs"])

    for depth in depths:
        cell_dir = scratch_root / "op1" / f"depth_{depth}"
        _clean_dir(cell_dir)
        lower = cell_dir / "lower"
        mount = cell_dir / "mnt"
        state_dir = cell_dir / "state"
        ready_file = cell_dir / "mount.ready"
        lower.mkdir(parents=True, exist_ok=True)
        mount.mkdir(parents=True, exist_ok=True)
        state_dir.mkdir(parents=True, exist_ok=True)

        _seed_op1_base_files(lower, base_files, params["seed"] + depth + 100)

        # Populate exact distinct events quickly using --coalesce-ms 0.
        mid_target = max(2, depth // 2)
        with eval_lib.epochfs_mount(
            mount,
            lower=lower,
            state_dir=state_dir,
            ready_file=ready_file,
            coalesce_ms=0,
            auto_init=True,
            bin_path=bin_path,
        ):
            _populate_events_to_depth(
                mount, base_files, mid_target - 1, params["seed"] + depth, bin_path
            )
            eval_lib.run_cli(
                ["checkpoint", "create", "--mount", str(mount), "cp_mid", "--json"],
                bin_path=bin_path,
                parse_json=True,
            )
            _populate_events_to_depth(
                mount, base_files, depth - 1, params["seed"] + depth + 7, bin_path
            )
            eval_lib.run_cli(
                ["checkpoint", "create", "--mount", str(mount), "cp_end", "--json"],
                bin_path=bin_path,
                parse_json=True,
            )
            final_stats = eval_lib.run_cli(
                ["stats", "--mount", str(mount), "--json"],
                bin_path=bin_path,
                parse_json=True,
            )
            actual_events = int(final_stats.get("total_events", 0))
            if actual_events != depth:
                raise RuntimeError(
                    f"OP-1 depth mismatch: expected {depth} events, got {actual_events}"
                )

        # Remount with EpochFS-Default (--coalesce-ms 200) to measure OP-1 latencies.
        with eval_lib.epochfs_mount(
            mount,
            lower=lower,
            state_dir=state_dir,
            ready_file=ready_file,
            coalesce_ms=int(params["coalesce_ms_default"]),
            auto_init=False,
            bin_path=bin_path,
        ):
            for idx in range(runs + 1):
                warmup = 1 if idx == 0 else 0
                iteration = 0 if warmup else idx
                cp_name = f"cp_bench_w{idx}" if warmup else f"cp_bench_i{idx}"
                fork_name = f"fork_bench_w{idx}" if warmup else f"fork_bench_i{idx}"

                cp_ms, _ = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    ["checkpoint", "create", "--mount", str(mount), cp_name, "--json"],
                    bin_path=bin_path,
                    parse_json=True,
                )
                hist_ms, _ = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    ["history", "--mount", str(mount), "--limit", "50", "--json"],
                    bin_path=bin_path,
                    parse_json=True,
                )
                diff_ms, _ = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    ["diff", "--mount", str(mount), "cp_mid", "cp_end", "--json"],
                    bin_path=bin_path,
                    parse_json=True,
                )
                restore_ms, _ = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    ["restore", "--mount", str(mount), "cp_mid", "--force", "--json"],
                    bin_path=bin_path,
                    parse_json=True,
                )
                # Reset working tree back to cp_end (untimed) so each iteration restores the same delta.
                eval_lib.run_cli(
                    ["restore", "--mount", str(mount), "cp_end", "--force", "--json"],
                    bin_path=bin_path,
                    parse_json=True,
                )
                fork_ms, _ = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    ["fork", "--mount", str(mount), "cp_end", "--name", fork_name, "--json"],
                    bin_path=bin_path,
                    parse_json=True,
                )

                note = f"depth_events={depth}"
                for op_name, val in (
                    ("checkpoint", cp_ms),
                    ("history", hist_ms),
                    ("diff", diff_ms),
                    ("restore", restore_ms),
                    ("fork", fork_ms),
                ):
                    perf_rows.append(
                        _perf_row(
                            run_id,
                            "OP-1",
                            CONFIG_DEFAULT,
                            iteration,
                            warmup,
                            f"{op_name}_d{depth}_ms",
                            val,
                            "ms",
                            note,
                        )
                    )
        _clean_dir(cell_dir)


# ---------------------------------------------------------------------------
# E4 Storage Metrics & GC
# ---------------------------------------------------------------------------


def _sum_wal_sqlite_bytes(state_dir: Path) -> int:
    total = 0
    wal_dir = state_dir / "wal"
    if wal_dir.is_dir():
        for p in wal_dir.rglob("*"):
            if p.is_file() and not p.is_symlink():
                total += p.stat().st_size
    for p in state_dir.glob("wal.log*"):
        if p.is_file() and not p.is_symlink():
            total += p.stat().st_size
    for p in state_dir.glob("meta.db*"):
        if p.is_file() and not p.is_symlink():
            total += p.stat().st_size
    return total


def _collect_e4_metrics(
    run_id: str,
    workload: str,
    config: str,
    iteration: int,
    state_dir: Path,
    lower_dir: Path,
    bin_path: Path,
    raw_write_syscalls: int | None,
    params: dict[str, Any],
    storage_rows: list[dict[str, Any]],
    seed: dict[str, int],
) -> None:
    """Measure E4 storage metrics on an UNMOUNTED workspace and run epochfs gc."""
    eval_lib.assert_no_stale_mounts(state_dir.parent)

    _, recorded_version_events, v_naive_bytes = course.event_sizes(state_dir)
    if raw_write_syscalls is None:
        # Exclude bypass_raw_ops so coalescing_ratio reflects tracked writes only (matching epochfs stats).
        stats = eval_lib.run_cli(
            ["stats", "--state-dir", str(state_dir), "--json"],
            bin_path=bin_path, parse_json=True,
        )
        raw_write_syscalls = int(stats["raw_write_ops"])

    _, v_cas_apparent_bytes, v_cas_disk_bytes = course.cas_size(state_dir)
    v_wal_sqlite_bytes = _sum_wal_sqlite_bytes(state_dir)
    v_head_bytes, _ = eval_lib.dir_size_bytes(lower_dir)

    cas_before_gc_bytes = v_cas_apparent_bytes
    eval_lib.run_cli(
        [
            "gc",
            "--state-dir",
            str(state_dir),
            "--keep-events",
            str(int(params["gc_keep_events"])),
            "--grace-secs",
            str(int(params["gc_grace_secs"])),
            "--json",
        ],
        bin_path=bin_path,
        parse_json=True,
    )
    _, cas_after_gc_bytes, _ = course.cas_size(state_dir)

    metrics: list[tuple[str, float | int, str]] = [
        ("seed_logical_bytes", seed["seed_logical_bytes"], "bytes"),
        ("cas_after_init_bytes", seed["cas_after_init_bytes"], "bytes"),
        ("write_naive_bytes", v_naive_bytes, "bytes"),
        ("v_naive_bytes", v_naive_bytes, "bytes"),
        ("v_cas_apparent_bytes", v_cas_apparent_bytes, "bytes"),
        ("v_cas_disk_bytes", v_cas_disk_bytes, "bytes"),
        ("v_wal_sqlite_bytes", v_wal_sqlite_bytes, "bytes"),
        ("v_head_bytes", v_head_bytes, "bytes"),
        ("raw_write_syscalls", raw_write_syscalls, "count"),
        ("recorded_version_events", recorded_version_events, "count"),
        ("cas_before_gc_bytes", cas_before_gc_bytes, "bytes"),
        ("cas_after_gc_bytes", cas_after_gc_bytes, "bytes"),
    ]
    for metric_name, val, unit in metrics:
        storage_rows.append(
            _storage_row(run_id, workload, config, iteration, metric_name, val, unit)
        )


def bench_e4(
    run_id: str,
    scratch_root: Path,
    params: dict[str, Any],
    bin_path: Path,
    storage_rows: list[dict[str, Any]],
) -> None:
    """E4: Storage overhead, BLAKE3 dedup, coalescing ratio, and GC reclamation."""
    e4_runs = int(params["e4_runs"])

    # 1. MA-3 on EpochFS-Default
    for idx in range(e4_runs + 1):
        cell_dir = scratch_root / "e4_ma3" / f"iter_{idx}"
        with open_bench_workspace(cell_dir, CONFIG_DEFAULT, bin_path) as (active, lower, state_dir, _):
            assert lower is not None and state_dir is not None
            seed = course.seed_sizes(state_dir)
            raw_syscalls, _ = _run_ma3_rounds(active, params, 800 + idx)
        _collect_e4_metrics(
            run_id,
            "MA-3",
            CONFIG_DEFAULT,
            idx,
            state_dir,
            lower,
            bin_path,
            raw_syscalls,
            params,
            storage_rows,
            seed,
        )
        _clean_dir(cell_dir)

    # 2. MA-2 on EpochFS-Default vs EpochFS-NoBypass
    for cfg in (CONFIG_DEFAULT, CONFIG_NOBYPASS):
        for idx in range(e4_runs + 1):
            cell_dir = scratch_root / "e4_ma2" / cfg / f"iter_{idx}"
            with open_bench_workspace(
                cell_dir, cfg, bin_path, seed_fn=_prepare_bugfix_copy
            ) as (active, lower, state_dir, _):
                assert lower is not None and state_dir is not None
                seed = course.seed_sizes(state_dir)
                _run_ma2_workload(active, idx)
            _collect_e4_metrics(
                run_id,
                "MA-2",
                cfg,
                idx,
                state_dir,
                lower,
                bin_path,
                None,
                params,
                storage_rows,
                seed,
            )
            _clean_dir(cell_dir)

    # 3. 3-way parallel epochfs fork exploration
    base_files = int(params["fork3_base_files"])
    file_bytes = int(params["fork3_file_bytes"])
    main_updates = int(params["fork3_main_updates"])
    branch_edits = int(params["fork3_branch_edits"])
    variants = _generate_ma3_payloads(12, file_bytes, params["seed"] + 909)
    half = file_bytes // 2

    for idx in range(e4_runs + 1):
        cell_dir = scratch_root / "e4_fork3" / f"iter_{idx}"
        _clean_dir(cell_dir)
        lower = cell_dir / "lower"
        mount = cell_dir / "mnt"
        state_dir = cell_dir / "state"
        ready_file = cell_dir / "mount.ready"
        lower.mkdir(parents=True, exist_ok=True)
        mount.mkdir(parents=True, exist_ok=True)
        state_dir.mkdir(parents=True, exist_ok=True)

        raw_syscalls = 0
        # Populate main through FUSE (--coalesce-ms 10 so O_CREAT+write coalesces into 1 Create event).
        with eval_lib.epochfs_mount(
            mount,
            lower=lower,
            state_dir=state_dir,
            ready_file=ready_file,
            coalesce_ms=10,
            auto_init=True,
            bin_path=bin_path,
        ):
            seed = course.seed_sizes(state_dir)
            for f_i in range(base_files):
                fp = mount / f"src_{f_i:03d}.py"
                payload = variants[f_i % 4]
                fd = os.open(fp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
                try:
                    os.write(fd, memoryview(payload)[:half])
                    os.write(fd, memoryview(payload)[half:])
                    raw_syscalls += 2
                finally:
                    os.close(fd)

            eval_lib.run_cli(
                ["checkpoint", "create", "--mount", str(mount), "cp_fork_base", "--json"],
                bin_path=bin_path,
                parse_json=True,
            )

            for u_i in range(main_updates):
                time.sleep(0.015)
                fp = mount / f"src_{u_i % base_files:03d}.py"
                payload = variants[4 + (u_i % 4)]
                fd = os.open(fp, os.O_WRONLY | os.O_TRUNC)
                try:
                    os.write(fd, memoryview(payload)[:half])
                    os.write(fd, memoryview(payload)[half:])
                    raw_syscalls += 2
                finally:
                    os.close(fd)

        branches = ["fork-a", "fork-b", "fork-c"]
        for b_idx, b_name in enumerate(branches):
            eval_lib.run_cli(
                ["fork", "--state-dir", str(state_dir), "cp_fork_base", "--name", b_name, "--json"],
                bin_path=bin_path,
                parse_json=True,
            )
            branch_mnt = cell_dir / f"mnt_{b_name}"
            branch_ready = cell_dir / f"{b_name}.ready"
            with eval_lib.epochfs_mount(
                branch_mnt,
                lower=lower,
                state_dir=state_dir,
                ready_file=branch_ready,
                branch=b_name,
                coalesce_ms=10,
                auto_init=False,
                bin_path=bin_path,
            ):
                for e_i in range(branch_edits):
                    fp = branch_mnt / f"src_{(b_idx * 3 + e_i) % base_files:03d}.py"
                    # First write superseded variant 8..11, then flush window and write shared variant 0..3.
                    sup_payload = variants[8 + ((b_idx + e_i) % 4)]
                    fd = os.open(fp, os.O_WRONLY | os.O_TRUNC)
                    try:
                        os.write(fd, memoryview(sup_payload)[:half])
                        os.write(fd, memoryview(sup_payload)[half:])
                        raw_syscalls += 2
                    finally:
                        os.close(fd)
                    time.sleep(0.015)
                    fin_payload = variants[(e_i + b_idx) % 4]
                    fd = os.open(fp, os.O_WRONLY | os.O_TRUNC)
                    try:
                        os.write(fd, memoryview(fin_payload)[:half])
                        os.write(fd, memoryview(fin_payload)[half:])
                        raw_syscalls += 2
                    finally:
                        os.close(fd)

        _collect_e4_metrics(
            run_id,
            "fork-3way",
            CONFIG_DEFAULT,
            idx,
            state_dir,
            lower,
            bin_path,
            raw_syscalls,
            params,
            storage_rows,
            seed,
        )
        _clean_dir(cell_dir)


def bench_save_100(run_id, run_dir, scratch_root, params, bin_path, perf_rows):
    """Interleave configurations; keep recovery in separate fresh workspaces."""
    blocks = course.save_blocks()
    digest = hashlib.sha256(b"".join(blocks)).hexdigest()
    audit = run_dir / "save_100.jsonl"
    eval_lib.write_jsonl(audit, [])
    for idx in range(params["runs"] + 1):
        for ms in ((0, 200) if idx % 2 else (200, 0)):
            cfg = f"EpochFS-Coalesce-{ms}"
            for recovery in ([False, True] if idx else [False]):
                cell = scratch_root / f"save_{idx}_{ms}_{int(recovery)}"
                record = dict(iteration=idx, warmup=idx == 0, config=cfg, recovery=recovery,
                              sha256=digest, seed=course.SAVE_SEED)
                try:
                    with open_bench_workspace(
                        cell, CONFIG_DEFAULT, bin_path, coalesce_ms=ms,
                        seed_fn=lambda d: (d / "file").write_bytes(bytes(course.BLOCK_SIZE)),
                    ) as (active, _, state, _):
                        wal = state / "wal" / "wal.log"
                        before = wal.stat().st_size
                        metrics = course.run_saves(active / "file", blocks, bin_path, recovery)
                    record.update(metrics)
                    if recovery:
                        if not record["verified"]:
                            raise RuntimeError("cp-50 did not restore the exact 4096-byte sample")
                    else:
                        metrics["events"] = course.event_sizes(state)[0]
                        metrics["wal_delta_bytes"] = wal.stat().st_size - before
                        for stage in ("before", "after"):
                            if stage == "after":
                                eval_lib.run_cli(
                                    ["gc", "--state-dir", str(state), "--keep-events", "1",
                                     "--grace-secs", "0", "--json"],
                                    bin_path=bin_path, parse_json=True,
                                )
                            count, size, allocated = course.cas_size(state)
                            metrics[f"cas_{stage}_gc_objects"] = count
                            metrics[f"cas_{stage}_gc_bytes"] = size
                            metrics[f"cas_{stage}_gc_allocated_bytes"] = allocated
                        record.update(metrics)
                        for key, value in metrics.items():
                            unit = "bytes" if key.endswith("_bytes") else (
                                "ms" if key.endswith("_ms") else "count"
                            )
                            perf_rows.append(_perf_row(run_id, "SAVE-100", cfg, idx,
                                                       int(idx == 0), key, value, unit))
                        eval_lib.write_csv(run_dir / "perf_raw.csv", eval_lib.PERF_RAW_COLUMNS, perf_rows)
                except Exception as exc:
                    record["error"] = str(exc)
                    raise
                finally:
                    eval_lib.append_jsonl(audit, record)
                _clean_dir(cell)


def bench_sqlite(run_id, run_dir, scratch_root, params, perf_rows):
    """Replay one immutable cargo build snapshot and the same save blocks in both modes."""
    root = scratch_root / "sqlite"
    _clean_dir(root)
    fixture = root / "fixture"
    _prepare_bugfix_copy(fixture)
    target = fixture / "target"
    _run_cmd(["cargo", "build", "--offline", "--target-dir", str(target)], cwd=fixture)
    build = [(i, str(path.relative_to(target)), path.read_bytes())
             for i, path in enumerate(sorted(target.rglob("*")), 2) if path.is_file()]
    if not build:
        raise RuntimeError("no cargo artifacts available")
    saves = [(2, "file", block) for block in course.save_blocks()]
    sources = [("SQLite-Build", build, 0), ("SQLite-Save-100", saves, course.GAP_S)]
    audit = run_dir / "sqlite_4k.jsonl"
    eval_lib.write_jsonl(audit, [])
    for workload, files, gap in sources:
        digest = hashlib.sha256(b"".join(data for _, _, data in files)).hexdigest()
        for idx in range(params["runs"] + 1):
            for mode in (("OFF", "FULL") if idx % 2 else ("FULL", "OFF")):
                cfg = f"SQLite-4KiB-{mode}"
                db = root / f"{workload}_{mode}_{idx}.db"
                record = dict(workload=workload, config=cfg, iteration=idx,
                              warmup=idx == 0, sha256=digest, transactions=len(files))
                try:
                    metrics = course.sqlite_replay(db, mode, files, gap)
                    record.update(metrics)
                    for key, value in metrics.items():
                        unit = "ms" if key.endswith("_ms") else "bytes" if key.endswith("_bytes") else "x"
                        perf_rows.append(_perf_row(run_id, workload, cfg, idx, int(idx == 0),
                                                   key, value, unit, "offline SQLite replay"))
                    eval_lib.write_csv(run_dir / "perf_raw.csv", eval_lib.PERF_RAW_COLUMNS, perf_rows)
                except Exception as exc:
                    record["error"] = str(exc)
                    raise
                finally:
                    eval_lib.append_jsonl(audit, record)
                db.unlink()


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    """Run E3 performance and E4 storage benchmarks."""
    args = parse_args(argv)
    with eval_lib.isolated_epochfs_env():
        return _run(args)


def _scope_storage_archive(archive: Path) -> None:
    """Keep a replayable E3/E4 view and the unmodified records of the full run."""
    manifest_path = archive / "env_manifest.json"
    ledger = archive / "stage_binaries.jsonl"
    manifest = eval_lib.read_env_manifest(manifest_path) or {}
    snapshots = manifest.get("stage_snapshots", [])
    records = eval_lib.read_jsonl(ledger)
    # Only exclude stages we know are unrelated. Keep unnamed and unfamiliar
    # stages so an ambiguous or conflicting fingerprint still blocks reporting.
    other = ("e2", "e6", "metadata_cache", "shadow_git")
    if not any(isinstance(r, dict) and r.get("stage") in ("e3", "e4", "e3_e4")
               for r in snapshots + records):
        return
    kept = [s for s in snapshots if s.get("stage") not in other]
    rows = [r for r in records if not isinstance(r, dict) or r.get("stage") not in other]
    if kept == snapshots and rows == records:
        return
    original = archive / "full-run"
    original.mkdir()
    for path in (manifest_path, ledger):
        if path.is_file():
            shutil.copyfile(path, original / path.name)
    if kept != snapshots:
        # The top level describes the last snapshot. If it belongs to e.g.
        # a newer E2, only the retained snapshot can describe the old build.
        if snapshots[-1].get("stage") in other:
            manifest = dict(kept[-1]) if kept else {}
        manifest["stage_snapshots"] = kept
        commits = {str(s.get("git_commit", "")) for s in kept}
        matched, _ = eval_lib.verify_env_manifest_binary_consistency(manifest)
        manifest["provenance_consistent"] = len(commits) <= 1 and matched
        eval_lib.write_json_atomic(manifest_path, manifest)
    if rows != records:
        eval_lib.write_jsonl(ledger, rows)


def _archive_previous_samples(run_dir: Path) -> None:
    """Keep a partial rerun from relabelling old E3/E4 samples with a new binary."""
    names = ("perf_raw.csv", "storage_metrics.csv", "save_100.jsonl", "sqlite_4k.jsonl")
    previous = [run_dir / name for name in names if (run_dir / name).is_file()]
    if not previous:
        return
    archive = Path(tempfile.mkdtemp(prefix="previous-e3-e4-", dir=run_dir))
    for name in ("env_manifest.json", "bench_params.json", "stage_binaries.jsonl"):
        if (run_dir / name).is_file():
            shutil.copyfile(run_dir / name, archive / name)
    _scope_storage_archive(archive)
    for sample in previous:
        sample.rename(archive / sample.name)
    print(f"Archived earlier E3/E4 samples in {archive}", file=sys.stderr)


def _run(args: argparse.Namespace) -> int:
    params = build_workload_params(args)

    all_targets = ["MB-1", "MB-2", "MB-3", "MA-1", "MA-2", "MA-3", "OP-1", "E4", "SAVE-100", "SQLITE-4K"]
    if args.only:
        requested = [item.strip() for item in args.only.split(",") if item.strip()]
        unknown = [item for item in requested if item not in all_targets]
        if unknown:
            raise ValueError(f"Unknown --only targets {unknown}; valid: {all_targets}")
        if not requested:
            raise ValueError("--only requires at least one workload")
        selected = set(requested)
    else:
        selected = set(all_targets)

    needs_epochfs = selected != {"SQLITE-4K"}
    bin_path = None
    if needs_epochfs:
        bin_path = eval_lib.resolve_epochfs_bin(args.bin, build_if_missing=True)
    run_dir = eval_lib.ensure_run_dir(args.run_id)
    scratch_root = eval_lib.ensure_scratch_dir(args.run_id, "e3_e4")
    _archive_previous_samples(run_dir)
    params["selected_targets"] = sorted(selected)
    eval_lib.write_env_manifest(
        run_dir,
        workspace_dirs=[scratch_root],
        bin_path=bin_path,
        include_epochfs=needs_epochfs,
        stage="e3_e4",
    )
    eval_lib.write_bench_params(run_dir, {"e3_e4": params}, merge=True)

    perf_rows: list[dict[str, Any]] = []
    storage_rows: list[dict[str, Any]] = []

    try:
        if "SAVE-100" in selected:
            bench_save_100(args.run_id, run_dir, scratch_root, params, bin_path, perf_rows)
        if "SQLITE-4K" in selected:
            bench_sqlite(args.run_id, run_dir, scratch_root, params, perf_rows)
        if "MB-1" in selected:
            bench_mb1(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "MB-2" in selected:
            bench_mb2(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "MB-3" in selected:
            bench_mb3(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "MA-1" in selected:
            bench_ma1(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "MA-2" in selected:
            bench_ma2(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "MA-3" in selected:
            bench_ma3(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "OP-1" in selected:
            bench_op1(args.run_id, scratch_root, params, bin_path, perf_rows)
        if "E4" in selected:
            bench_e4(args.run_id, scratch_root, params, bin_path, storage_rows)

        if perf_rows:
            eval_lib.write_csv(
                run_dir / "perf_raw.csv", eval_lib.PERF_RAW_COLUMNS, perf_rows
            )
        if storage_rows:
            eval_lib.write_csv(
                run_dir / "storage_metrics.csv",
                eval_lib.STORAGE_METRICS_COLUMNS,
                storage_rows,
            )
    finally:
        for leftover_mp in eval_lib.list_active_fuse_mounts(prefix=scratch_root):
            try:
                eval_lib.force_unmount(Path(leftover_mp))
            except Exception:
                pass
        eval_lib.assert_no_stale_mounts(scratch_root)
        shutil.rmtree(scratch_root, ignore_errors=True)

    summary = {
        "run_id": args.run_id,
        "perf_rows": len(perf_rows),
        "storage_rows": len(storage_rows),
        "run_dir": str(run_dir),
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
