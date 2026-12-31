#!/usr/bin/env python3
"""Warm-cache git status and stat on identical tracked files, with a warm-up per fresh mount.

Also checks what a longer `--attr-ttl-ms` costs: after a change made through one view, through the
mount's bypass area, by `epochfs restore`, or directly in the lower directory, how long does
another view of the same branch keep showing the old state? `stat` and `open`+`read` are asked
separately, because opening a file refreshes its attributes. In the "busy" cells the other view
is calling `stat` all the while, so that lookups race with the change. Cells give p50, p99 and n.
"""
import argparse
import os
import shutil
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager, nullcontext
from pathlib import Path

import eval_lib
from bench_perf_storage import _create_git_template
from bench_multibranch import summary
from calc_stats import compute_sample_stats

TTLS_MS = (0, 100, 1000)
# How a change is made. Only "lower" bypasses the daemon, which then cannot invalidate anything.
VIA = ("view", "busy", "bypassed", "lower")
CHANGES = ("overwrite", "same_size", "chmod", "create", "unlink", "rename", "replace")


def measure(root, files, mode, args, iteration):
    cell = root / f"{mode}-{iteration}"
    lower = cell / "lower"
    shutil.copytree(root / "seed", lower)
    native = mode == "ext4"
    passthrough = mode == "passthrough"
    active = lower if native else cell / "mnt"
    env = {"XDG_STATE_HOME": str(cell / "xdg"), "EPOCHFS_RUNTIME_DIR": str(cell / "run")}
    ttl = int(mode.removeprefix("ttl")) if mode.startswith("ttl") else 0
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
            rows.append({"iteration": iteration, "round_idx": iteration, "warmup": index == 0,
                         "git_ms": (mid - start) / 1e6, "stat_ms": (end - mid) / 1e6})
        # The cases above run within the TTL of the one before. After a pause everything has
        # expired, and only lookups repeated within one command can still gain.
        idle = []
        for _ in range(3):
            time.sleep(1.2 * max(TTLS_MS) / 1000)
            start = time.perf_counter_ns()
            subprocess.run(git, cwd=active, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0"),
                           capture_output=True, check=True, timeout=120)
            idle.append((time.perf_counter_ns() - start) / 1e6)
        # Single calls, timed apart from the loops above so that the clock does not slow those.
        single = []
        for path in paths:
            start = time.perf_counter_ns()
            path.stat()
            single.append((time.perf_counter_ns() - start) / 1e6)
    shutil.rmtree(cell)
    return rows, single, idle


def look_stat(path):
    """Size and mode as `stat` tells them, or None if absent."""
    try:
        info = path.stat()
        return info.st_size, info.st_mode & 0o7777
    except FileNotFoundError:
        return None


def look_read(path):
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


PROBES = {"stat": look_stat, "read": look_read}
# Changes that a probe cannot see.
BLIND = {("stat", "same_size"), ("read", "chmod")}


def visibility_case(change, path, step):
    """Returns (setup, act, final content or None, final mode) for one change of `path`."""
    old = b"old %06d\n" % step
    new = b"new %06d\n" % step
    long = new * 3
    other = path.with_name(path.name + ".other")

    def write(target, data):
        target.write_bytes(data)
        target.chmod(0o644)

    if change == "overwrite":
        return lambda: write(path, old), lambda: path.write_bytes(long), long, 0o644
    if change == "same_size":
        return lambda: write(path, old), lambda: path.write_bytes(new), new, 0o644
    if change == "chmod":
        return lambda: write(path, old), lambda: path.chmod(0o600), old, 0o600
    if change == "create":
        return lambda: None, lambda: write(path, new), new, 0o644
    if change == "unlink":
        return lambda: write(path, old), path.unlink, None, 0
    if change == "rename":
        return lambda: write(path, old), lambda: path.rename(other), None, 0
    if change == "replace":
        def setup():
            write(path, old)
            write(other, long)
        return setup, lambda: other.rename(path), long, 0o644
    raise ValueError(change)


def wait_until_visible(look, path, wanted, limit_s):
    """Milliseconds until a reader sees `wanted`, and whether the very first look was stale."""
    start = time.perf_counter()
    stale = False
    while True:
        begun = time.perf_counter()
        if look(path) == wanted:
            return ((begun - start) * 1e3 if stale else 0.0), stale
        stale = True
        if time.perf_counter() - start > limit_s:
            raise RuntimeError(f"{path} still shows the old state after {limit_s} s")


def visibility_cell(delays, stale):
    return {"stale_first_look": stale, **summary(delays)}


@contextmanager
def busy_reader(path):
    """Calls `stat` on `path` without pause until the block ends."""
    stop = threading.Event()
    started = threading.Event()

    def spin():
        while not stop.is_set():
            look_stat(path)
            started.set()

    thread = threading.Thread(target=spin)
    thread.start()
    try:
        started.wait(timeout=10)
        yield
    finally:
        stop.set()
        thread.join()


def measure_visibility(root, ttl, args):
    """Changes files in one place and watches them through a second view of the same branch."""
    base = root / f"visibility-{ttl}"
    lower, state, main = base / "lower", base / "state", base / "mnt"
    lower.mkdir(parents=True)
    (lower / ".epochfsignore").write_text("skipped/\n")
    (lower / "skipped").mkdir()
    (lower / "tracked").mkdir()
    env = {"XDG_STATE_HOME": str(base / "xdg"), "EPOCHFS_RUNTIME_DIR": str(base / "run")}
    cells = {}
    slow_samples = max(3, args.samples // 20)
    limit = ttl / 1000 + 5

    def run(name, samples, probe, one):
        """`one(step)` prepares and makes a change; returns the reader's path and final state."""
        delays, stale = [], 0
        for step in range(samples):
            path, content, mode = one(step)
            wanted = content if probe == "read" or content is None else (len(content), mode)
            delay, was_stale = wait_until_visible(PROBES[probe], path, wanted, limit)
            delays.append(delay)
            stale += was_stale
        cells[f"{name}/{probe}"] = visibility_cell(delays, stale)

    with eval_lib.epochfs_mount(main, lower=lower, state_dir=state, bin_path=args.bin, env=env,
                                coalesce_ms=0, extra_args=["--attr-ttl-ms", str(ttl)]) as handle:
        writer = handle.add_view("agent:writer", "writer", base / "writer")
        reader = handle.add_view("agent:reader", "reader", base / "reader")

        def warm(path):
            # Fill the reader's caches with the old state, absence included.
            look_read(path)
            look_stat(path)
            look_stat(path)

        for via in VIA:
            where = lower if via == "lower" else writer
            folder = "skipped" if via == "bypassed" else "tracked"
            for change in CHANGES:
                for probe in PROBES:
                    if (probe, change) in BLIND or (via == "busy" and probe == "read"):
                        continue

                    def one(step):
                        name = f"{folder}/{via}-{change}-{probe}-{step}"
                        setup, act, content, mode = visibility_case(change, where / name, step)
                        setup()
                        warm(reader / name)
                        if via == "busy":
                            with busy_reader(reader / name):
                                act()
                        else:
                            act()
                        return reader / name, content, mode

                    # A change behind the daemon can stay hidden for a full TTL: fewer samples.
                    run(f"{via}/{change}", slow_samples if via == "lower" else args.samples,
                        probe, one)

        for probe in PROBES:
            def restore(step):
                name = f"tracked/restore-{probe}-{step}"
                point = f"cp-{probe}-{step}"
                (writer / name).write_bytes(b"before\n")
                (writer / name).chmod(0o644)
                eval_lib.run_cli(["checkpoint", "create", "--mount", str(main), point],
                                 bin_path=args.bin, env=env)
                (writer / name).write_bytes(b"after, longer\n")
                warm(reader / name)
                eval_lib.run_cli(["restore", "--mount", str(main), point],
                                 bin_path=args.bin, env=env)
                return reader / name, b"before\n", 0o644

            run("restore/overwrite", slow_samples, probe, restore)
    shutil.rmtree(base)
    return cells


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", "--epochfs-bin", type=Path)
    parser.add_argument("--out", type=Path, default=Path("metadata_cache.json"))
    parser.add_argument("--scratch", type=Path, default=Path.home() / ".cache/epochfs-eval")
    parser.add_argument("--quick", action="store_true", help="smoke: 150 files, 2 runs")
    parser.add_argument("--files", type=int, default=None)
    parser.add_argument("--runs", type=int, default=None)
    parser.add_argument("--samples", type=int, default=None,
                        help="visibility samples per change (200; a twentieth for slow ones)")
    parser.add_argument("--only", choices=("speed", "visibility"))
    args = parser.parse_args()
    if args.files is None:
        args.files = 150 if args.quick else 2000
    if args.runs is None:
        args.runs = 2 if args.quick else 5
    if args.samples is None:
        args.samples = 10 if args.quick else 200
    if min(args.files, args.runs, args.samples) < 1:
        parser.error("--files, --runs and --samples must be positive")
    args.bin = eval_lib.resolve_epochfs_bin(args.bin, build_if_missing=False)
    # A caller may run inside a checkout or a Git hook. Never inherit an index,
    # worktree or repository while generating the disposable seed.
    for key in list(os.environ):
        if key.startswith("GIT_"):
            del os.environ[key]
    os.environ.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
    args.out.parent.mkdir(exist_ok=True, parents=True)
    results = {
        "files": args.files, "seed": 20261226, "runs": args.runs,
        "planned_rounds": args.runs, "cells": {},
        **eval_lib.binary_fingerprints(args.bin),
    }
    # An interrupted rerun must not leave an older, complete set of cells here.
    eval_lib.write_json_atomic(args.out, results)
    args.scratch.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=args.scratch.resolve()) as temp:
        root = Path(temp)
        eval_lib.check_ext4(root)
        if args.only != "visibility":
            run_speed(root, results, args)
        if args.only != "speed":
            results["visibility"] = {}
            for ttl in TTLS_MS:
                cells = results["visibility"][f"ttl{ttl}"] = measure_visibility(root, ttl, args)
                for name, cell in cells.items():
                    print(f"ttl{ttl} {name:<24} stale {cell['stale_first_look']}/{cell['n']}"
                          f"  visible after ms p50 {cell['p50']:.3f} p99 {cell['p99']:.3f}",
                          flush=True)
                eval_lib.write_json_atomic(args.out, results)


def run_speed(root, results, args):
    files = _create_git_template(root / "seed", args.files, results["seed"])
    if len(files) != args.files:
        raise RuntimeError("incomplete seed")
    modes = ("ext4", "passthrough", *(f"ttl{ttl}" for ttl in TTLS_MS))
    singles = {mode: [] for mode in modes}
    idles = {mode: [] for mode in modes}
    for iteration in range(1, args.runs + 1):
        for mode in modes if iteration % 2 else reversed(modes):
            cell = results["cells"].setdefault(mode, {"rows": []})
            rows, single, idle = measure(root, files, mode, args, iteration)
            cell["rows"].extend(rows)
            singles[mode].extend(single)
            idles[mode].extend(idle)
            for key in ("git_ms", "stat_ms"):
                kept = [r[key] for r in cell["rows"] if not r["warmup"]]
                cell[key] = {**compute_sample_stats(kept), "p99": summary(kept)["p99"]}
            cell["single_stat_ms"] = summary(singles[mode])
            cell["git_after_pause_ms"] = summary(idles[mode])
            print(iteration, mode, "git/stat median ms", cell["git_ms"]["median"],
                  cell["stat_ms"]["median"], "git after pause",
                  cell["git_after_pause_ms"]["p50"], "one stat p50/p99 ms",
                  cell["single_stat_ms"]["p50"], cell["single_stat_ms"]["p99"], flush=True)
            eval_lib.write_json_atomic(args.out, results)


if __name__ == "__main__":
    main()
