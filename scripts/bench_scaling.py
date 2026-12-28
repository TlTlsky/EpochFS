#!/usr/bin/env python3
"""E6 Scalability Benchmark across three orthogonal dimensions (`files`, `views`, `history`).

Implements E6 scaling benchmarks using shared helpers from
`scripts/eval_lib.py` and Python 3.10 stdlib only.

Outputs into `eval/raw_results/<run_id>/`:
- `scaling_raw.csv` (`run_id,dimension,tier,iteration,metric,value,unit`)
- `env_manifest.json` (updated via `eval_lib.write_env_manifest`)
- `bench_params.json` (merged under `e6_scaling` via `eval_lib.write_bench_params`)
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Sequence

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

import eval_lib  # noqa: E402


DEFAULT_SEED = 20261128
DEFAULT_RUNS = 3
QUICK_DEFAULT_RUNS = 2
FILES_PER_DIR = 100
FILE_SIZE_MIN = 4096
FILE_SIZE_MAX = 16384


def _tier_configs(quick: bool) -> dict[str, Any]:
    if quick:
        return {
            "files": {
                "file_counts": [50, 150],
                "file_size_min": FILE_SIZE_MIN,
                "file_size_max": FILE_SIZE_MAX,
                "history_depth": 10,
            },
            "views": {
                "view_counts": [1, 2, 4],
                "num_files": 100,
                "ops_per_view": 20,
            },
            "history": {
                "pairs": [(20, 4), (50, 10)],
                "num_files": 100,
            },
        }
    return {
        "files": {
            "file_counts": [1000, 5000, 20000],
            "file_size_min": FILE_SIZE_MIN,
            "file_size_max": FILE_SIZE_MAX,
            "history_depth": 100,
        },
        "views": {
            "view_counts": [1, 2, 4, 8],
            "num_files": 2000,
            "ops_per_view": 200,
        },
        "history": {
            "pairs": [(100, 10), (1000, 50), (10000, 200)],
            "num_files": 2000,
        },
    }


def _percentile(values: Sequence[float], pct: float) -> float:
    """Linear-interpolated percentile in [0, 100]."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (len(ordered) - 1) * (pct / 100.0)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    frac = rank - lo
    return float(ordered[lo] + (ordered[hi] - ordered[lo]) * frac)


def _deterministic_text_payload(file_idx: int, target_bytes: int, rng: random.Random) -> bytes:
    """Build deterministic line-oriented text of exact length `target_bytes`."""
    tag = rng.randint(100000, 999999)
    line = f"epochfs-e6 file={file_idx:05d} seedtag={tag} payload=0123456789abcdef\n".encode(
        "ascii"
    )
    repeats = (target_bytes // len(line)) + 1
    buf = (line * repeats)[:target_bytes]
    if target_bytes > 0 and not buf.endswith(b"\n"):
        buf = buf[:-1] + b"\n"
    return buf


def _populate_lower_dir(
    lower_dir: Path,
    num_files: int,
    size_min: int,
    size_max: int,
    rng: random.Random,
) -> list[str]:
    """Populate `lower_dir` directly on ext4 prior to `epochfs init`."""
    lower_dir.mkdir(parents=True, exist_ok=True)
    rel_paths: list[str] = []
    created_dirs: set[Path] = set()
    for i in range(num_files):
        dir_name = f"d_{i // FILES_PER_DIR:03d}"
        file_name = f"f_{i:05d}.txt"
        rel = f"{dir_name}/{file_name}"
        parent = lower_dir / dir_name
        if parent not in created_dirs:
            parent.mkdir(parents=True, exist_ok=True)
            created_dirs.add(parent)
        size = rng.randint(size_min, size_max)
        (parent / file_name).write_bytes(_deterministic_text_payload(i, size, rng))
        rel_paths.append(rel)
    return rel_paths


def _run_git(cwd: Path, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=300.0,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"git {' '.join(args)} failed in {cwd} (rc={proc.returncode}):\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc


def _init_git_repo(lower_dir: Path) -> None:
    _run_git(lower_dir, ["init", "-q"])
    _run_git(lower_dir, ["config", "user.name", "EpochFS Eval"])
    _run_git(lower_dir, ["config", "user.email", "eval@epochfs.local"])
    _run_git(lower_dir, ["add", "-A"])
    _run_git(lower_dir, ["commit", "-q", "-m", "baseline"])


def _cleanup_workspace_dir(ws_root: Path, keep_scratch: bool) -> None:
    """Force-unmount any lingering FUSE mounts under `ws_root` and delete scratch dir."""
    for mp in eval_lib.list_active_fuse_mounts(prefix=ws_root):
        try:
            eval_lib.force_unmount(Path(mp))
        except Exception:
            pass
    eval_lib.assert_no_stale_mounts(ws_root)
    if not keep_scratch and ws_root.exists():
        shutil.rmtree(ws_root, ignore_errors=False)


def _row(
    run_id: str,
    dimension: str,
    tier: str,
    iteration: int,
    metric: str,
    value: float | int,
    unit: str,
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "dimension": dimension,
        "tier": tier,
        "iteration": iteration,
        "metric": metric,
        "value": f"{value:.6f}" if isinstance(value, float) else str(value),
        "unit": unit,
    }


def _fixed_overwrite_payload(header: str, target_bytes: int = FILE_SIZE_MIN) -> bytes:
    """Build a deterministic fixed-length payload (default 4096 B) for O_WRONLY overwrites."""
    line = f"{header}\n".encode("ascii")
    if len(line) >= target_bytes:
        out = line[:target_bytes]
        if target_bytes > 0 and not out.endswith(b"\n"):
            out = out[:-1] + b"\n"
        return out
    pad_line = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n"
    rem = target_bytes - len(line)
    repeats = (rem // len(pad_line)) + 1
    out = line + (pad_line * repeats)[:rem]
    if target_bytes > 0 and not out.endswith(b"\n"):
        out = out[:-1] + b"\n"
    return out


def _write_fd_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("short os.write returned 0 bytes")
        written += n


def _create_file_full(path: Path, data: bytes) -> None:
    """Create a new file via O_CREAT|O_EXCL and write `data` (Create + Write at coalesce_ms=0)."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        _write_fd_all(fd, data)
    finally:
        os.close(fd)


def _overwrite_file_no_trunc(path: Path, data: bytes) -> None:
    """Overwrite an existing file without O_TRUNC so `--coalesce-ms 0` emits 1 Write event."""
    fd = os.open(path, os.O_WRONLY)
    try:
        _write_fd_all(fd, data)
    finally:
        os.close(fd)


def _read_file_full(path: Path) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


# ---------------------------------------------------------------------------
# Dimension 1: files
# ---------------------------------------------------------------------------


def run_dimension_files(
    *,
    run_id: str,
    runs: int,
    seed: int,
    cfg: dict[str, Any],
    scratch_root: Path,
    csv_path: Path,
    bin_path: Path,
    keep_scratch: bool,
) -> None:
    file_counts: list[int] = cfg["file_counts"]
    size_min: int = cfg["file_size_min"]
    size_max: int = cfg["file_size_max"]
    history_depth: int = cfg["history_depth"]

    for tier_idx, n_files in enumerate(file_counts):
        tier_label = str(n_files)
        for it in range(1, runs + 1):
            ws_name = f"files_{tier_label}_iter{it}"
            ws_root = scratch_root / ws_name
            _cleanup_workspace_dir(ws_root, keep_scratch=False)
            layout = eval_lib.workspace_layout(run_id, f"e6_scaling/{ws_name}")
            lower = layout["lower"]
            state_dir = layout["state_dir"]
            mountpoint = layout["mount"]
            ready_file = layout["ready_file"]

            rng = random.Random(seed + 10_000 * (tier_idx + 1) + it)
            try:
                rel_paths = _populate_lower_dir(lower, n_files, size_min, size_max, rng)
                _init_git_repo(lower)
                eval_lib.init_workspace(lower, state_dir=state_dir, name=ws_name, bin_path=bin_path)

                # Populate `history_depth` distinct write events prior to steady-state mount timing.
                with eval_lib.epochfs_mount(
                    mountpoint,
                    lower=lower,
                    state_dir=state_dir,
                    ready_file=ready_file,
                    coalesce_ms=0,
                    actor="user:bench",
                    session="files-setup",
                    auto_init=False,
                    bin_path=bin_path,
                    timeout_s=60.0,
                ):
                    target_count = min(10, len(rel_paths))
                    for step in range(history_depth):
                        rel = rel_paths[step % target_count]
                        payload = _fixed_overwrite_payload(
                            f"history-seed step={step} val={rng.randint(0, 999999)}",
                            size_min,
                        )
                        _overwrite_file_no_trunc(mountpoint / rel, payload)

                    setup_stats = eval_lib.run_cli(
                        ["stats", "--mount", str(mountpoint), "--json"],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=60.0,
                    )
                    if setup_stats.get("total_events") != history_depth:
                        raise RuntimeError(
                            f"files setup expected total_events={history_depth}, "
                            f"got {setup_stats.get('total_events')}"
                        )

                # Measure steady-state mount startup latency with N files + history_depth events.
                t_mount_start = eval_lib.now_ns()
                handle = eval_lib.spawn_mount(
                    mountpoint,
                    lower=lower,
                    state_dir=state_dir,
                    ready_file=ready_file,
                    coalesce_ms=0,
                    actor="user:bench",
                    session="files-measure",
                    auto_init=False,
                    bin_path=bin_path,
                    timeout_s=60.0,
                )
                try:
                    mount_startup_ms = (eval_lib.now_ns() - t_mount_start) / 1_000_000.0

                    checkpoint_ms, cp_out = eval_lib.measure_ms(
                        eval_lib.run_cli,
                        [
                            "checkpoint",
                            "create",
                            "--mount",
                            str(mountpoint),
                            "cp-scale",
                            "--json",
                        ],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=120.0,
                    )
                    if not cp_out or cp_out.get("name") != "cp-scale":
                        raise RuntimeError(f"unexpected checkpoint response: {cp_out}")

                    fork_ms, fork_out = eval_lib.measure_ms(
                        eval_lib.run_cli,
                        [
                            "fork",
                            "--mount",
                            str(mountpoint),
                            "@cp:cp-scale",
                            "--name",
                            "fork-scale",
                            "--json",
                        ],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=300.0,
                    )
                    if not fork_out or fork_out.get("branch_id") != "fork-scale":
                        raise RuntimeError(f"unexpected fork response: {fork_out}")

                    git_status_ms, _ = eval_lib.measure_ms(
                        _run_git,
                        mountpoint,
                        ["status", "--porcelain"],
                    )

                    mem = handle.read_memory()
                    vm_hwm_kb = mem["vm_hwm_kb"]
                    if vm_hwm_kb <= 0:
                        raise RuntimeError(
                            f"failed to read VmHWM for daemon pid={handle.pid}: {mem}"
                        )
                    vm_hwm_mb = vm_hwm_kb / 1024.0
                finally:
                    handle.close()

                rows = [
                    _row(run_id, "files", tier_label, it, "mount_startup_ms", mount_startup_ms, "ms"),
                    _row(run_id, "files", tier_label, it, "checkpoint_ms", checkpoint_ms, "ms"),
                    _row(run_id, "files", tier_label, it, "fork_ms", fork_ms, "ms"),
                    _row(run_id, "files", tier_label, it, "git_status_ms", git_status_ms, "ms"),
                    _row(run_id, "files", tier_label, it, "daemon_vm_hwm_kb", vm_hwm_kb, "KB"),
                    _row(run_id, "files", tier_label, it, "daemon_vm_hwm_mb", vm_hwm_mb, "MB"),
                ]
                eval_lib.append_csv_rows(csv_path, eval_lib.SCALING_RAW_COLUMNS, rows)
                print(
                    f"[E6 files tier={tier_label} iter={it}/{runs}] "
                    f"mount={mount_startup_ms:.1f}ms cp={checkpoint_ms:.1f}ms "
                    f"fork={fork_ms:.1f}ms git_status={git_status_ms:.1f}ms "
                    f"VmHWM={vm_hwm_mb:.1f}MB",
                    flush=True,
                )
            finally:
                _cleanup_workspace_dir(ws_root, keep_scratch=keep_scratch)


# ---------------------------------------------------------------------------
# Dimension 2: views
# ---------------------------------------------------------------------------


def _run_view_worker(
    *,
    view_idx: int,
    view_mount: Path,
    baseline_paths: Sequence[str],
    ops_per_view: int,
    barrier: threading.Barrier,
    seed: int,
) -> dict[str, Any]:
    rng = random.Random(seed)
    work_subdir = view_mount / "views_work" / f"v{view_idx}"
    work_subdir.mkdir(parents=True, exist_ok=True)
    # Pre-seed 4 owned files for in-place updates; folder create itself is outside timed loop.
    owned_files: list[Path] = []
    for k in range(4):
        p = work_subdir / f"owned_{k:02d}.txt"
        _create_file_full(p, _deterministic_text_payload(k, FILE_SIZE_MIN, rng))
        owned_files.append(p)

    ephemeral_files: list[Path] = []
    latencies_ms: list[float] = []
    expected_mutating_ops = 0
    create_seq = 0

    barrier.wait(timeout=30.0)
    t_start_ns = eval_lib.now_ns()
    for step in range(ops_per_view):
        mod = step % 5
        op_t0 = eval_lib.now_ns()
        if mod in (0, 1):
            # Write to view-owned file without O_TRUNC (emits 1 Write event)
            target = owned_files[step % len(owned_files)]
            payload = _fixed_overwrite_payload(
                f"v{view_idx} step={step} rnd={rng.randint(0, 1_000_000)}",
                FILE_SIZE_MIN,
            )
            _overwrite_file_no_trunc(target, payload)
            expected_mutating_ops += 1
        elif mod == 2:
            # Create a fresh file with data (under --coalesce-ms 0: 1 Create + 1 Write)
            new_path = work_subdir / f"ephem_{create_seq:04d}.txt"
            create_seq += 1
            payload = _fixed_overwrite_payload(f"v{view_idx} create step={step}", 1024)
            _create_file_full(new_path, payload)
            ephemeral_files.append(new_path)
            expected_mutating_ops += 2
        elif mod == 3:
            # Delete an ephemeral file if present, otherwise update an owned file
            if ephemeral_files:
                del_path = ephemeral_files.pop(0)
                del_path.unlink()
            else:
                target = owned_files[step % len(owned_files)]
                payload = _fixed_overwrite_payload(
                    f"v{view_idx} upd step={step} rnd={rng.randint(0, 1_000_000)}",
                    FILE_SIZE_MIN,
                )
                _overwrite_file_no_trunc(target, payload)
            expected_mutating_ops += 1
        else:
            # Read a baseline file
            rel = baseline_paths[(view_idx * 31 + step) % len(baseline_paths)]
            _ = _read_file_full(view_mount / rel)
        latencies_ms.append((eval_lib.now_ns() - op_t0) / 1_000_000.0)
    t_end_ns = eval_lib.now_ns()

    return {
        "view_idx": view_idx,
        "latencies_ms": latencies_ms,
        "expected_mutating_ops": expected_mutating_ops,
        "start_ns": t_start_ns,
        "end_ns": t_end_ns,
    }


def _evaluate_view_attribution(
    events: Sequence[dict[str, Any]],
    view_count: int,
    expected_mutating_total: int,
) -> tuple[float, int, int]:
    """Score per-view attribution accuracy on `views_work/v<idx>/...` events."""
    correct = 0
    observed = 0
    for ev in events:
        rel_path = ev.get("rel_path") or ""
        if not rel_path.startswith("views_work/v"):
            continue
        parts = rel_path.split("/")
        if len(parts) < 3 or not parts[1].startswith("v"):
            continue
        idx_str = parts[1][1:]
        if not idx_str.isdigit():
            continue
        v_idx = int(idx_str)
        if v_idx < 0 or v_idx >= view_count:
            continue
        # Only score file-level ops inside v<idx>/ (ignore mkdir on views_work/v<idx> itself if any).
        observed += 1
        expected_actor = f"agent:v{v_idx}"
        expected_session = f"view-{v_idx}"
        if ev.get("actor_id") == expected_actor and ev.get("session_id") == expected_session:
            correct += 1

    denom = max(observed, expected_mutating_total, 1)
    return correct / denom, correct, observed


def run_dimension_views(
    *,
    run_id: str,
    runs: int,
    seed: int,
    cfg: dict[str, Any],
    scratch_root: Path,
    csv_path: Path,
    bin_path: Path,
    keep_scratch: bool,
) -> None:
    view_counts: list[int] = cfg["view_counts"]
    num_files: int = cfg["num_files"]
    ops_per_view: int = cfg["ops_per_view"]

    for tier_idx, n_views in enumerate(view_counts):
        tier_label = str(n_views)
        for it in range(1, runs + 1):
            ws_name = f"views_{tier_label}_iter{it}"
            ws_root = scratch_root / ws_name
            _cleanup_workspace_dir(ws_root, keep_scratch=False)
            layout = eval_lib.workspace_layout(run_id, f"e6_scaling/{ws_name}")
            lower = layout["lower"]
            state_dir = layout["state_dir"]
            mountpoint = layout["mount"]
            views_dir = layout["views_dir"]
            ready_file = layout["ready_file"]

            rng = random.Random(seed + 20_000 * (tier_idx + 1) + it)
            try:
                baseline_paths = _populate_lower_dir(
                    lower, num_files, FILE_SIZE_MIN, FILE_SIZE_MAX, rng
                )
                eval_lib.init_workspace(lower, state_dir=state_dir, name=ws_name, bin_path=bin_path)

                with eval_lib.epochfs_mount(
                    mountpoint,
                    lower=lower,
                    state_dir=state_dir,
                    ready_file=ready_file,
                    coalesce_ms=0,
                    actor="agent:v0",
                    session="view-0",
                    auto_init=False,
                    bin_path=bin_path,
                    timeout_s=60.0,
                ) as handle:
                    view_mounts: list[Path] = [mountpoint]
                    for v_idx in range(1, n_views):
                        vp = handle.add_view(
                            actor=f"agent:v{v_idx}",
                            session=f"view-{v_idx}",
                            view_dir=views_dir / f"v{v_idx}",
                            view_id=f"view-{v_idx}",
                        )
                        view_mounts.append(vp)

                    barrier = threading.Barrier(n_views)
                    results: list[dict[str, Any]] = []
                    with ThreadPoolExecutor(max_workers=n_views) as pool:
                        futs = [
                            pool.submit(
                                _run_view_worker,
                                view_idx=v_idx,
                                view_mount=view_mounts[v_idx],
                                baseline_paths=baseline_paths,
                                ops_per_view=ops_per_view,
                                barrier=barrier,
                                seed=seed + 1000 * it + v_idx,
                            )
                            for v_idx in range(n_views)
                        ]
                        for fut in futs:
                            results.append(fut.result())

                    all_latencies: list[float] = []
                    expected_mutating_total = 0
                    min_start_ns = min(r["start_ns"] for r in results)
                    max_end_ns = max(r["end_ns"] for r in results)
                    for r in results:
                        all_latencies.extend(r["latencies_ms"])
                        # Each worker also pre-seeded 4 files via _create_file_full (2 events each at coalesce_ms=0).
                        expected_mutating_total += r["expected_mutating_ops"] + 8

                    wall_s = max((max_end_ns - min_start_ns) / 1_000_000_000.0, 1e-9)
                    total_ops = n_views * ops_per_view
                    agg_throughput = total_ops / wall_s
                    p95_ms = _percentile(all_latencies, 95.0)

                    stats_out = eval_lib.run_cli(
                        ["stats", "--mount", str(mountpoint), "--json"],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=60.0,
                    )
                    lock_metrics = stats_out.get("lock_metrics") or {}
                    wait_ns_total = float(lock_metrics.get("wait_ns_total", 0))
                    lock_wait_avg_us = float(lock_metrics.get("wait_avg_us", 0.0))
                    lock_wait_max_us = float(lock_metrics.get("wait_max_us", 0.0))
                    lock_contended_count = float(lock_metrics.get("contended_count", 0))
                    lock_wait_share = wait_ns_total / max(wall_s * 1_000_000_000.0 * n_views, 1.0)

                    history_limit = max(expected_mutating_total * 2 + 100, 1000)
                    events = eval_lib.run_cli(
                        [
                            "history",
                            "--mount",
                            str(mountpoint),
                            "--limit",
                            str(history_limit),
                            "--json",
                        ],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=120.0,
                    )
                    accuracy, correct_cnt, observed_cnt = _evaluate_view_attribution(
                        events, n_views, expected_mutating_total
                    )
                    if observed_cnt != expected_mutating_total:
                        raise RuntimeError(
                            f"views tier={tier_label} expected exactly {expected_mutating_total} "
                            f"mutating events, observed {observed_cnt}"
                        )

                rows = [
                    _row(
                        run_id,
                        "views",
                        tier_label,
                        it,
                        "agg_throughput_ops_s",
                        agg_throughput,
                        "ops/s",
                    ),
                    _row(run_id, "views", tier_label, it, "op_p95_ms", p95_ms, "ms"),
                    _row(run_id, "views", tier_label, it, "attribution_accuracy", accuracy, "ratio"),
                    _row(run_id, "views", tier_label, it, "lock_wait_share", lock_wait_share, "ratio"),
                    _row(run_id, "views", tier_label, it, "lock_wait_avg_us", lock_wait_avg_us, "us"),
                    _row(run_id, "views", tier_label, it, "lock_wait_max_us", lock_wait_max_us, "us"),
                    _row(
                        run_id,
                        "views",
                        tier_label,
                        it,
                        "lock_contended_count",
                        lock_contended_count,
                        "count",
                    ),
                ]
                eval_lib.append_csv_rows(csv_path, eval_lib.SCALING_RAW_COLUMNS, rows)
                print(
                    f"[E6 views tier={tier_label} iter={it}/{runs}] "
                    f"throughput={agg_throughput:.1f}ops/s p95={p95_ms:.2f}ms "
                    f"accuracy={accuracy:.4f} ({correct_cnt}/{observed_cnt}, "
                    f"expected_mut={expected_mutating_total}); "
                    f"lock_wait_share={lock_wait_share:.6f} "
                    f"(avg={lock_wait_avg_us:.1f}us max={lock_wait_max_us:.1f}us "
                    f"contended={int(lock_contended_count)})",
                    flush=True,
                )
            finally:
                _cleanup_workspace_dir(ws_root, keep_scratch=keep_scratch)


# ---------------------------------------------------------------------------
# Dimension 3: history
# ---------------------------------------------------------------------------


def run_dimension_history(
    *,
    run_id: str,
    runs: int,
    seed: int,
    cfg: dict[str, Any],
    scratch_root: Path,
    csv_path: Path,
    bin_path: Path,
    keep_scratch: bool,
) -> None:
    pairs: list[tuple[int, int]] = [tuple(p) for p in cfg["pairs"]]
    num_files: int = cfg["num_files"]

    for tier_idx, (target_events, target_checkpoints) in enumerate(pairs):
        if target_checkpoints < 2:
            raise ValueError(f"history tier needs >= 2 checkpoints, got {target_checkpoints}")
        if target_events <= target_checkpoints:
            raise ValueError(
                f"history tier events ({target_events}) must exceed checkpoints ({target_checkpoints})"
            )
        tier_label = f"{target_events}_{target_checkpoints}"

        for it in range(1, runs + 1):
            ws_name = f"history_{tier_label}_iter{it}"
            ws_root = scratch_root / ws_name
            _cleanup_workspace_dir(ws_root, keep_scratch=False)
            layout = eval_lib.workspace_layout(run_id, f"e6_scaling/{ws_name}")
            lower = layout["lower"]
            state_dir = layout["state_dir"]
            mountpoint = layout["mount"]
            ready_file = layout["ready_file"]

            rng = random.Random(seed + 30_000 * (tier_idx + 1) + it)
            try:
                rel_paths = _populate_lower_dir(
                    lower, num_files, FILE_SIZE_MIN, FILE_SIZE_MAX, rng
                )
                eval_lib.init_workspace(lower, state_dir=state_dir, name=ws_name, bin_path=bin_path)

                write_events = target_events - target_checkpoints
                # Distribute checkpoints evenly across the write stream; final checkpoint near the end.
                cp_schedule: set[int] = set()
                for c_idx in range(1, target_checkpoints + 1):
                    step_pos = max(1, round(c_idx * write_events / target_checkpoints))
                    while step_pos in cp_schedule and step_pos < write_events:
                        step_pos += 1
                    cp_schedule.add(step_pos)
                # Ensure exact checkpoint count even if rounding collided near the tail.
                while len(cp_schedule) < target_checkpoints:
                    for cand in range(write_events, 0, -1):
                        if cand not in cp_schedule:
                            cp_schedule.add(cand)
                            break

                hot_count = min(32, len(rel_paths))
                cp_names: list[str] = []

                with eval_lib.epochfs_mount(
                    mountpoint,
                    lower=lower,
                    state_dir=state_dir,
                    ready_file=ready_file,
                    coalesce_ms=0,
                    actor="agent:hist",
                    session="hist-main",
                    auto_init=False,
                    bin_path=bin_path,
                    timeout_s=60.0,
                ):
                    for step in range(1, write_events + 1):
                        rel = rel_paths[(step - 1) % hot_count]
                        payload = _fixed_overwrite_payload(
                            f"hist_tier={tier_label} step={step} val={rng.randint(0, 9_999_999)}",
                            FILE_SIZE_MIN,
                        )
                        _overwrite_file_no_trunc(mountpoint / rel, payload)

                        if step in cp_schedule:
                            cp_name = f"cp-{len(cp_names) + 1:04d}"
                            eval_lib.run_cli(
                                [
                                    "checkpoint",
                                    "create",
                                    "--mount",
                                    str(mountpoint),
                                    cp_name,
                                    "--json",
                                ],
                                bin_path=bin_path,
                                parse_json=True,
                                timeout_s=120.0,
                            )
                            cp_names.append(cp_name)

                    hist_stats = eval_lib.run_cli(
                        ["stats", "--mount", str(mountpoint), "--json"],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=60.0,
                    )
                    if hist_stats.get("total_events") != target_events:
                        raise RuntimeError(
                            f"history tier={tier_label} expected total_events={target_events}, "
                            f"got {hist_stats.get('total_events')}"
                        )

                    prev_cp = cp_names[-2]
                    last_cp = cp_names[-1]

                    history_limit20_ms, hist_out = eval_lib.measure_ms(
                        eval_lib.run_cli,
                        [
                            "history",
                            "--mount",
                            str(mountpoint),
                            "--limit",
                            "20",
                            "--json",
                        ],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=60.0,
                    )
                    if not isinstance(hist_out, list) or len(hist_out) != min(20, target_events):
                        raise RuntimeError(
                            f"expected {min(20, target_events)} events from history --limit 20, "
                            f"got {len(hist_out) if isinstance(hist_out, list) else type(hist_out)}"
                        )

                    diff_nearest_ms, _ = eval_lib.measure_ms(
                        eval_lib.run_cli,
                        [
                            "diff",
                            "--mount",
                            str(mountpoint),
                            f"@cp:{prev_cp}",
                            f"@cp:{last_cp}",
                            "--json",
                        ],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=120.0,
                    )

                    restore_ms, restore_out = eval_lib.measure_ms(
                        eval_lib.run_cli,
                        [
                            "restore",
                            "--mount",
                            str(mountpoint),
                            f"@cp:{prev_cp}",
                            "--force",
                            "--json",
                        ],
                        bin_path=bin_path,
                        parse_json=True,
                        timeout_s=180.0,
                    )
                    if not isinstance(restore_out, dict) or "target_seq" not in restore_out:
                        raise RuntimeError(f"unexpected restore response: {restore_out}")

                # Unmounted: run offline content-verified fsck and measure state_dir size.
                fsck_ms, fsck_out = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    [
                        "fsck",
                        "--state-dir",
                        str(state_dir),
                        "--check-only",
                        "--verify-content",
                        "--json",
                    ],
                    bin_path=bin_path,
                    parse_json=True,
                    timeout_s=180.0,
                )
                if not fsck_out.get("ok", False) or fsck_out.get("dangling_refs", -1) != 0:
                    raise RuntimeError(f"fsck failed after history benchmark: {fsck_out}")

                apparent_bytes, disk_bytes = eval_lib.dir_size_bytes(state_dir)

                # Seed verified watermark via full fsck (untimed), then measure incremental fsck.
                wm_seed_out = eval_lib.run_cli(
                    [
                        "fsck",
                        "--state-dir",
                        str(state_dir),
                        "--verify-content",
                        "--json",
                    ],
                    bin_path=bin_path,
                    parse_json=True,
                    timeout_s=180.0,
                )
                if not wm_seed_out.get("ok", False) or wm_seed_out.get("dangling_refs", -1) != 0:
                    raise RuntimeError(f"fsck watermark seed failed: {wm_seed_out}")

                fsck_inc_ms, fsck_inc_out = eval_lib.measure_ms(
                    eval_lib.run_cli,
                    [
                        "fsck",
                        "--state-dir",
                        str(state_dir),
                        "--incremental",
                        "--check-only",
                        "--verify-content",
                        "--json",
                    ],
                    bin_path=bin_path,
                    parse_json=True,
                    timeout_s=180.0,
                )
                if (
                    not fsck_inc_out.get("ok", False)
                    or fsck_inc_out.get("dangling_refs", -1) != 0
                    or not fsck_inc_out.get("incremental_used", False)
                ):
                    raise RuntimeError(f"incremental fsck failed after history benchmark: {fsck_inc_out}")

                rows = [
                    _row(
                        run_id,
                        "history",
                        tier_label,
                        it,
                        "history_limit20_ms",
                        history_limit20_ms,
                        "ms",
                    ),
                    _row(run_id, "history", tier_label, it, "diff_nearest_ms", diff_nearest_ms, "ms"),
                    _row(run_id, "history", tier_label, it, "restore_ms", restore_ms, "ms"),
                    _row(run_id, "history", tier_label, it, "fsck_ms", fsck_ms, "ms"),
                    _row(run_id, "history", tier_label, it, "fsck_incremental_ms", fsck_inc_ms, "ms"),
                    _row(run_id, "history", tier_label, it, "state_dir_bytes", disk_bytes, "bytes"),
                    _row(
                        run_id,
                        "history",
                        tier_label,
                        it,
                        "state_dir_apparent_bytes",
                        apparent_bytes,
                        "bytes",
                    ),
                ]
                eval_lib.append_csv_rows(csv_path, eval_lib.SCALING_RAW_COLUMNS, rows)
                print(
                    f"[E6 history tier={tier_label} iter={it}/{runs}] "
                    f"hist20={history_limit20_ms:.2f}ms diff={diff_nearest_ms:.2f}ms "
                    f"restore={restore_ms:.2f}ms fsck={fsck_ms:.2f}ms "
                    f"fsck_inc={fsck_inc_ms:.2f}ms "
                    f"state_dir={disk_bytes / (1024 * 1024):.2f}MB",
                    flush=True,
                )
            finally:
                _cleanup_workspace_dir(ws_root, keep_scratch=keep_scratch)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run EpochFS E6 scalability benchmarks across files, views, and history dimensions."
    )
    parser.add_argument(
        "--run-id",
        default="e6_scaling",
        help="Run identifier under eval/raw_results/<run_id>/ (default: e6_scaling).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=None,
        help=f"Measured iterations per tier (default: {DEFAULT_RUNS}; {QUICK_DEFAULT_RUNS} with --quick).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"Deterministic PRNG seed (default: {DEFAULT_SEED}).",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Run reduced tiers for fast smoke testing.",
    )
    parser.add_argument(
        "--dimensions",
        nargs="+",
        choices=["files", "views", "history"],
        default=["files", "views", "history"],
        help="Subset of dimensions to benchmark (default: files views history).",
    )
    parser.add_argument(
        "--bin",
        type=Path,
        default=None,
        help="Explicit path to epochfs binary (defaults to target/release/epochfs).",
    )
    parser.add_argument(
        "--keep-scratch",
        action="store_true",
        help="Retain scratch workspaces under $HOME/.cache/epochfs-eval/<run_id>/.",
    )
    args = parser.parse_args(argv)
    if args.runs is None:
        args.runs = QUICK_DEFAULT_RUNS if args.quick else DEFAULT_RUNS
    if args.runs < 1:
        parser.error("--runs must be >= 1")
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    bin_path = Path(args.bin) if args.bin is not None else eval_lib.get_epochfs_bin()
    if not bin_path.is_file():
        raise FileNotFoundError(f"epochfs binary not found: {bin_path}")

    run_dir = eval_lib.ensure_run_dir(args.run_id)
    scratch_root = eval_lib.ensure_scratch_dir(args.run_id, "e6_scaling")
    csv_path = run_dir / "scaling_raw.csv"
    if csv_path.exists():
        csv_path.unlink()

    tiers = _tier_configs(args.quick)
    eval_lib.write_env_manifest(run_dir, workspace_dirs=[scratch_root], bin_path=bin_path)
    eval_lib.write_bench_params(
        run_dir,
        {
            "seed": args.seed,
            "e6_scaling": {
                "runs": args.runs,
                "seed": args.seed,
                "quick": bool(args.quick),
                "dimensions": list(args.dimensions),
                "coalesce_ms": 0,
                "bypass_rules_default": True,
                "population_strategy": (
                    "Populate lower_dir directly on native ext4 before `epochfs init` for baseline "
                    "seeding; commit baseline git repository prior to `epochfs init` in `files` "
                    "dimension; mount with `--coalesce-ms 0` and overwrite existing files via "
                    "os.O_WRONLY without O_TRUNC on fixed-length payloads (1 Write event per "
                    "overwrite; 2 events [Create+Write] per O_CREAT|O_EXCL+write; 1 Unlink per "
                    "delete; 1 Checkpoint per checkpoint), verified via epochfs stats/history."
                ),
                "p95_method": "linear_interpolation",
                "state_dir_size_metric": "state_dir_bytes uses disk allocated bytes (du -s --block-size=1); state_dir_apparent_bytes uses apparent bytes (du -sb)",
                "lock_wait_share": {
                    "instrumented": True,
                    "formula": "lock_metrics.wait_ns_total / (wall_s * 1e9 * n_views)",
                    "source": "epochfs stats --mount <mnt> --json (JournalLockMetrics)",
                },
                "tiers": tiers,
            },
        },
        merge=True,
    )

    try:
        if "files" in args.dimensions:
            run_dimension_files(
                run_id=args.run_id,
                runs=args.runs,
                seed=args.seed,
                cfg=tiers["files"],
                scratch_root=scratch_root,
                csv_path=csv_path,
                bin_path=bin_path,
                keep_scratch=args.keep_scratch,
            )
        if "views" in args.dimensions:
            run_dimension_views(
                run_id=args.run_id,
                runs=args.runs,
                seed=args.seed,
                cfg=tiers["views"],
                scratch_root=scratch_root,
                csv_path=csv_path,
                bin_path=bin_path,
                keep_scratch=args.keep_scratch,
            )
        if "history" in args.dimensions:
            run_dimension_history(
                run_id=args.run_id,
                runs=args.runs,
                seed=args.seed,
                cfg=tiers["history"],
                scratch_root=scratch_root,
                csv_path=csv_path,
                bin_path=bin_path,
                keep_scratch=args.keep_scratch,
            )
    finally:
        for mp in eval_lib.list_active_fuse_mounts(prefix=scratch_root):
            try:
                eval_lib.force_unmount(Path(mp))
            except Exception:
                pass
        eval_lib.assert_no_stale_mounts(scratch_root)
        if not args.keep_scratch and scratch_root.exists():
            shutil.rmtree(scratch_root, ignore_errors=True)

    print(f"E6 scaling benchmark complete: {csv_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
