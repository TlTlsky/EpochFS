#!/usr/bin/env python3
"""Fork latency per phase, and operation latency with several branches in use at once.

Fork: `main` is mounted while branches are forked from it. "first" forks run without the hashes
remembered by earlier forks (`fork_witness.bin`), "repeat" forks with them. The phases come from
`EPOCHFS_FORK_TIMING`; a binary that does not support it only reports the wall time. With
`--baseline-bin`, both binaries take turns on their own copies of the same workspace.

Branches: k branches are mounted by k daemons, and one process per branch edits the same file
names. Afterwards every branch must hold exactly its own content.

Every figure is reported with p50, p99 and the number of samples n. With n < 100 the p99 is simply
the largest sample.
"""
import argparse
import json
import math
import multiprocessing
import os
import random
import re
import shutil
import tempfile
import time
from pathlib import Path

import eval_lib

SEED = 20261230
FILES_PER_DIR = 100
OPS = ("stat", "read", "overwrite", "create")


def percentile(values, pct):
    """Nearest-rank percentile: always a value that was really measured."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(pct / 100 * len(ordered)) - 1)]


def summary(values):
    return {"n": len(values), "p50": percentile(values, 50), "p99": percentile(values, 99),
            "min": min(values), "max": max(values)}


def file_name(index):
    return f"pkg_{index // FILES_PER_DIR:04d}/mod_{index:05d}.py"


def populate(lower, count, seed):
    rng = random.Random(seed)
    for index in range(count):
        path = lower / file_name(index)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(rng.randbytes(rng.randint(4096, 16384)))


def parse_timing(stderr):
    found = re.search(r"^fork-timing: (\{.*\})$", stderr, re.M)
    return json.loads(found.group(1)) if found else {}


def fork(binary, state, name):
    start = time.perf_counter_ns()
    done = eval_lib.run_cli(["fork", "--state-dir", str(state), "@head", "--name", name, "--json"],
                            bin_path=binary, env={"EPOCHFS_FORK_TIMING": "1"})
    wall = (time.perf_counter_ns() - start) / 1e6
    return {"wall_ms": wall, **parse_timing(done.stderr)}


def check_fork(lower, forked, count):
    """The branch shares every file of `lower` and holds nothing else."""
    names = {file_name(i) for i in range(count)}
    found = {str(p.relative_to(forked)) for p in forked.rglob("*") if p.is_file()}
    if found != names:
        raise RuntimeError(f"fork holds {len(found)} files, expected {count}")
    shared = sum(os.path.samefile(lower / n, forked / n) for n in names)
    if shared != count:
        raise RuntimeError(f"fork shares {shared} of {count} files")


def bench_fork(root, binaries, args):
    rows = []
    mounts = {}
    try:
        for label, binary in binaries.items():
            cell = root / f"fork-{label}"
            populate(cell / "lower", args.files, SEED)
            eval_lib.init_workspace(cell / "lower", state_dir=cell / "state", bin_path=binary)
            mounts[label] = eval_lib.spawn_mount(cell / "mnt", lower=cell / "lower",
                                                 state_dir=cell / "state", bin_path=binary,
                                                 timeout_s=120)
        # Let the writeback caused by seeding finish, so that it does not run into the samples.
        os.sync()
        order = list(binaries)
        for index in range(args.warmup + args.forks):
            for label in order if index % 2 else reversed(order):
                state = root / f"fork-{label}" / "state"
                for kind in ("first", "repeat"):
                    if kind == "first":
                        (state / "fork_witness.bin").unlink(missing_ok=True)
                        # Files touched a moment ago (by the last fork) are never remembered.
                        time.sleep(0.2)
                    row = fork(binaries[label], state, f"{kind}-{index}")
                    row.update(bin=label, kind=kind, warmup=index < args.warmup)
                    rows.append(row)
                    if index == 0:
                        check_fork(root / f"fork-{label}" / "lower",
                                   state / "forks" / f"{kind}-{index}", args.files)
    finally:
        for mount in mounts.values():
            mount.close()
    cells = {}
    for label in binaries:
        for kind in ("first", "repeat"):
            kept = [r for r in rows if (r["bin"], r["kind"], r["warmup"]) == (label, kind, False)]
            fields = [k for k in kept[0] if k.endswith("_ms")]
            cells[f"{label}/{kind}"] = {
                **{f: summary([r[f] for r in kept]) for f in fields},
                "counts": {k: kept[-1][k] for k in ("linked", "copied", "hash_reused",
                                                    "hash_computed") if k in kept[-1]},
            }
    return {"files": args.files, "cells": cells, "rows": rows}


def payload(branch, index, step):
    head = f"# branch={branch} file={index} step={step}\n".encode()
    return head + b"x" * (4096 - len(head))


def branch_worker(mount, branch, args, barrier, results):
    """Edits its own view of files that every branch has, and records each operation."""
    try:
        rng = random.Random(f"{SEED}-{branch}")
        times = {op: [] for op in OPS}
        expected = {}

        def timed(op, action):
            start = time.perf_counter_ns()
            value = action()
            times[op].append((time.perf_counter_ns() - start) / 1e6)
            return value

        barrier.wait(timeout=60)
        for step in range(args.ops):
            index = rng.randrange(args.branch_files)
            path = mount / file_name(index)
            timed("stat", path.stat)
            data = timed("read", path.read_bytes)
            if path in expected and data != expected[path]:
                raise RuntimeError(f"{branch}: read other content than written: {path}")
            expected[path] = payload(branch, index, step)
            timed("overwrite", lambda: path.write_bytes(expected[path]))
            new = mount / f"new_{step:05d}.txt"
            expected[new] = payload(branch, "new", step)
            timed("create", lambda: new.write_bytes(expected[new]))
        barrier.wait(timeout=120)
        for path, data in expected.items():
            if path.read_bytes() != data:
                raise RuntimeError(f"{branch}: content of {path} changed by another branch")
        results.put((branch, times, None))
    except BaseException as err:  # the parent must hear about every failure
        barrier.abort()
        results.put((branch, {}, f"{type(err).__name__}: {err}"))


def bench_branches(root, binary, count, args):
    cell = root / f"branches-{count}"
    lower, state = cell / "lower", cell / "state"
    populate(lower, args.branch_files, SEED)
    eval_lib.init_workspace(lower, state_dir=state, bin_path=binary)
    names = [f"b{i}" for i in range(count)]
    for name in names:
        fork(binary, state, name)
    before = {i: (lower / file_name(i)).read_bytes() for i in range(args.branch_files)}
    mounts, workers = [], []
    try:
        for name in names:
            mounts.append(eval_lib.spawn_mount(
                cell / f"mnt-{name}", lower=lower, state_dir=state, branch=name, coalesce_ms=0,
                actor=f"agent:{name}", session=name, bin_path=binary, timeout_s=60))
        ctx = multiprocessing.get_context("spawn")
        barrier, results = ctx.Barrier(count), ctx.Queue()
        workers = [ctx.Process(target=branch_worker,
                               args=(cell / f"mnt-{name}", name, args, barrier, results))
                   for name in names]
        for worker in workers:
            worker.start()
        done = [results.get(timeout=600) for _ in workers]
        for worker in workers:
            worker.join(timeout=30)
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
        for mount in mounts:
            mount.close()
    errors = [f"{name}: {err}" for name, _, err in done if err]
    if errors:
        raise RuntimeError("; ".join(errors))
    for index, data in before.items():
        if (lower / file_name(index)).read_bytes() != data:
            raise RuntimeError(f"a branch changed main: {file_name(index)}")
    shutil.rmtree(cell)
    return {op: summary([t for _, times, _ in done for t in times[op]]) for op in OPS}


def show(name, stats):
    print(f"  {name:<14} p50 {stats['p50']:9.3f}  p99 {stats['p99']:9.3f}  n={stats['n']}",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin", type=Path, default=eval_lib.REPO_ROOT / "target/release/epochfs")
    parser.add_argument("--baseline-bin", type=Path, help="older binary to compare forks with")
    parser.add_argument("--out", type=Path, default=Path("multibranch.json"))
    parser.add_argument("--scratch", type=Path, default=Path.home() / ".cache/epochfs-eval")
    parser.add_argument("--quick", action="store_true", help="smoke: 500 files, few samples")
    parser.add_argument("--files", type=int, help="files in the forked workspace (20000)")
    parser.add_argument("--forks", type=int, help="measured forks per kind and binary (15)")
    parser.add_argument("--warmup", type=int, default=1, help="forks discarded per kind")
    parser.add_argument("--branches", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--branch-files", type=int, default=200)
    parser.add_argument("--ops", type=int, help="rounds of 4 operations per branch (500)")
    parser.add_argument("--only", choices=("fork", "branches"))
    args = parser.parse_args()
    args.files = args.files or (500 if args.quick else 20000)
    args.forks = args.forks or (3 if args.quick else 15)
    args.ops = args.ops or (20 if args.quick else 500)
    if min(args.files, args.forks, args.ops, args.branch_files, *args.branches) < 1:
        parser.error("counts must be positive")
    binaries = {"current": args.bin.resolve(strict=True)}
    if args.baseline_bin:
        binaries["baseline"] = args.baseline_bin.resolve(strict=True)
    args.scratch.mkdir(parents=True, exist_ok=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)

    out = {"seed": SEED, "cpus": os.cpu_count(),
           "binaries": {k: eval_lib._sha256_file(v) for k, v in binaries.items()}}
    with eval_lib.isolated_epochfs_env(), \
            tempfile.TemporaryDirectory(dir=args.scratch.resolve()) as temp:
        root = Path(temp)
        eval_lib.check_ext4(root)
        if args.only != "branches":
            out["fork"] = bench_fork(root, binaries, args)
            for name, cell in out["fork"]["cells"].items():
                print(f"fork {args.files} files, {name}, ms {cell['counts']}")
                for field, stats in cell.items():
                    if field != "counts":
                        show(field, stats)
            args.out.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
        if args.only != "fork":
            out["branches"] = {}
            for count in args.branches:
                cell = bench_branches(root, binaries["current"], count, args)
                out["branches"][str(count)] = cell
                print(f"{count} branch(es) edited at once, ms per operation")
                for op in OPS:
                    show(op, cell[op])
                args.out.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
