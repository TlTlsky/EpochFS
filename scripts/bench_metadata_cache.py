#!/usr/bin/env python3
"""Warm-cache git status and stat on identical tracked files, with a warm-up per fresh mount."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path

import eval_lib
from bench_perf_storage import _create_git_template
from calc_stats import compute_sample_stats


def measure(root, files, mode, args, iteration):
    cell = root / f"{mode}-{iteration}"
    lower = cell / "lower"
    shutil.copytree(root / "seed", lower)
    native = mode == "ext4"
    passthrough = mode == "passthrough"
    active = lower if native else cell / "mnt"
    env = {"XDG_STATE_HOME": str(cell / "xdg"), "EPOCHFS_RUNTIME_DIR": str(cell / "run")}
    ttl = 1000 if mode == "ttl1000" else 0
    mount = nullcontext() if native else eval_lib.epochfs_mount(
        active, lower=lower, state_dir=None if passthrough else cell / "state",
        bin_path=args.bin, env=env, passthrough=passthrough, coalesce_ms=0,
        extra_args=["--attr-ttl-ms", str(ttl)],
    )
    paths = [active / name for name in files]
    rows = []
    with mount:
        # A clean refresh once outside the timed loop avoids comparing an index rewrite
        # in one cell with a warm index in another. Disable optional writes in all samples.
        git = ["git", "-c", "core.fsmonitor=false", "status", "--porcelain"]
        subprocess.run(git, cwd=active, check=True, timeout=120, stdout=subprocess.PIPE)
        for index in range(2):
            start = time.perf_counter_ns()
            result = subprocess.run(git, cwd=active, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0"),
                                    capture_output=True, check=True, timeout=120)
            mid = time.perf_counter_ns()
            total = sum(p.stat().st_size for p in paths)
            end = time.perf_counter_ns()
            if result.stdout or total != args.files * 1024:
                raise RuntimeError(f"workload mismatch in {mode}: {total}, {result.stdout[:200]!r}")
            rows.append({
                "round_idx": iteration,
                "iteration": iteration,
                "warmup": index == 0,
                "git_ms": (mid - start) / 1e6,
                "stat_ms": (end - mid) / 1e6,
            })
    shutil.rmtree(cell)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bin",
        "--epochfs-bin",
        dest="bin",
        type=Path,
        default=None,
        help="Explicit path to epochfs binary (defaults to EPOCHFS_BIN or target/release/epochfs)",
    )
    parser.add_argument("--out", type=Path, default=Path("metadata_cache.json"))
    parser.add_argument("--scratch", type=Path, default=Path.home() / ".cache/epochfs-eval")
    parser.add_argument("--quick", action="store_true", help="smoke: 150 files, 2 runs")
    parser.add_argument("--files", type=int, default=None)
    parser.add_argument("--runs", type=int, default=None)
    args = parser.parse_args()
    if args.files is None:
        args.files = 150 if args.quick else 2000
    if args.runs is None:
        args.runs = 2 if args.quick else 5
    if args.files < 1 or args.runs < 1:
        parser.error("--files and --runs must be positive")
    args.bin = eval_lib.resolve_epochfs_bin(args.bin, build_if_missing=False)
    bin_sha256 = eval_lib._sha256_file(args.bin)
    # A caller may run inside a checkout or a Git hook. Never inherit an index,
    # worktree or repository while generating the disposable seed.
    for key in list(os.environ):
        if key.startswith("GIT_"):
            del os.environ[key]
    os.environ.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
    args.scratch.mkdir(exist_ok=True, parents=True)
    args.out.parent.mkdir(exist_ok=True, parents=True)
    results = {
        "files": args.files,
        "seed": 20261226,
        "runs": args.runs,
        "planned_rounds": args.runs,
        "completed_rounds": {},
        "paired_rounds": [],
        "completion_status": "INCOMPLETE",
        "epochfs_bin": str(args.bin),
        "epochfs_sha256": bin_sha256,
        "cells": {},
    }
    eval_lib.write_env_manifest(
        args.out.parent, workspace_dirs=[args.scratch], bin_path=args.bin, stage="metadata_cache"
    )
    with tempfile.TemporaryDirectory(dir=args.scratch.resolve()) as temp:
        root = Path(temp)
        eval_lib.check_ext4(root)
        files = _create_git_template(root / "seed", args.files, results["seed"])
        if len(files) != args.files:
            raise RuntimeError("incomplete seed")
        modes = ("ext4", "passthrough", "ttl0", "ttl1000")
        for iteration in range(1, args.runs + 1):
            for mode in modes if iteration % 2 else reversed(modes):
                cell = results["cells"].setdefault(mode, {"rows": []})
                cell["rows"].extend(measure(root, files, mode, args, iteration))
                for key in ("git_ms", "stat_ms"):
                    cell[key] = compute_sample_stats([r[key] for r in cell["rows"] if not r["warmup"]])
                completed = {
                    m: sorted({r["round_idx"] for r in c["rows"] if not r["warmup"]})
                    for m, c in results["cells"].items()
                }
                results["completed_rounds"] = {m: len(idxs) for m, idxs in completed.items()}
                paired = sorted(set(completed.get("ttl0", ())) & set(completed.get("ttl1000", ())))
                results["paired_rounds"] = paired
                results["completion_status"] = (
                    "COMPLETE" if len(paired) >= args.runs and len(paired) >= 2 else "INCOMPLETE"
                )
                print(iteration, mode, "git/stat median ms", cell["git_ms"]["median"],
                      cell["stat_ms"]["median"], flush=True)
                args.out.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
