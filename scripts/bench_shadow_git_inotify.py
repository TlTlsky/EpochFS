#!/usr/bin/env python3
"""Compare real Linux inotify + external Git with mounted EpochFS.

--quick runs one smaller smoke trial. Default: 2,000 files, 100 saves and
50 pipe-controlled races. Supply --out DIR for raw JSONL and summary.json.
No user work tree is used. Each fresh trial owns all of its files.
"""
from __future__ import annotations

import argparse
import copy
import ctypes
import json
import multiprocessing as mp
import os
import select
import signal
import struct
import subprocess
import tempfile
import time
from pathlib import Path

from calc_stats import compute_sample_stats
from eval_lib import binary_fingerprints, blake3_bytes
from exp_pipe_twoproc import (STEP_TIMEOUT_SEC, claim, cli, mounted, options,
                              overwrite, record, require, run_pair)

OPEN, CLOSE_WRITE, MOVED_TO, CREATE, DELETE = 0x20, 0x08, 0x80, 0x100, 0x200
OVERFLOW = 0x4000
EVENT = struct.Struct("iIII")
CLOCK = time.monotonic_ns
# Leave some headroom for kernel and scheduler latency at the 2ms upper limit.
DELAYS_US = (500, 900, 1300, 1700)


def filename(i):
    return f"input-{i:04d}.txt"


def version(i, stage):
    return f"{i:04d}/v{stage}\n".encode()


class Shadow:
    def __init__(self, root, out):
        self.work = root / "ws"
        self.requests = root / "requests"
        self.requests.mkdir()
        self.gitdir = root / "shadow.git"
        self.out = out
        self.work.mkdir()
        # Keep ambient GIT_DIR, index, global hooks and signing out of this run.
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(GIT_DIR=str(self.gitdir), GIT_WORK_TREE=str(self.work),
                        GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                        GIT_AUTHOR_NAME="shadow", GIT_COMMITTER_NAME="shadow",
                        GIT_AUTHOR_EMAIL="shadow@example.invalid",
                        GIT_COMMITTER_EMAIL="shadow@example.invalid")
        self.git("init", "-q")

    def git(self, *args, allowed=(0,)):
        p = subprocess.run(["git", *args], cwd=self.work, env=self.env, text=True,
                           capture_output=True, timeout=STEP_TIMEOUT_SEC)
        record(self.out / "git.jsonl", ns=CLOCK(), cmd=args, rc=p.returncode,
               stdout=p.stdout, stderr=p.stderr)
        if p.returncode not in allowed:
            p.check_returncode()
        return p

    def snapshot(self):
        self.git("add", "-A")
        if self.git("diff", "--cached", "--quiet", allowed=(0, 1)).returncode:
            self.git("commit", "-q", "-m", "auto", "--no-gpg-sign")

    def archived(self):
        # Examine reachable commit deltas, never loose uncommitted index objects.
        raw = self.git("log", "--raw", "--no-abbrev", "--format=", "--no-renames").stdout
        hashes = set()
        for line in raw.splitlines():
            if line.startswith(":"):
                meta, path = line.split("\t")
                if path.startswith("input-") and meta.split()[-1] == "M":
                    blob = self.git("cat-file", "blob", meta.split()[3]).stdout.encode()
                    hashes.add((path, blake3_bytes(blob)))
        return hashes


def watches(work, reads, requests):
    """Route opens by directory entry. Both links point to the same inode.

    Linux inotify lacks PID/access mode. Only A opens reads/*; B, Git and
    the hashing observer use ws/*. Fixed-size, in-place writes preserve links.
    A git add or hash-read can never feed a new reader event back into the queue.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "inotify_init1")
    try:
        for directory, mask in ((reads, OPEN), (work, CLOSE_WRITE | MOVED_TO | CREATE | DELETE)):
            if libc.inotify_add_watch(fd, os.fsencode(directory), mask) < 0:
                raise OSError(ctypes.get_errno(), "inotify_add_watch")
        request_wd = libc.inotify_add_watch(fd, os.fsencode(requests), CREATE)
        if request_wd < 0:
            raise OSError(ctypes.get_errno(), "inotify_add_watch")
        return fd, request_wd
    except BaseException:
        os.close(fd)
        raise


def consume(fd, request_wd, shadow, stop):
    os.setsid()
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    readset = {}
    while True:
        # Once producers have exited and stop is set, still drain every event.
        stopped = stop.is_set()
        if not select.select([fd], [], [], 0 if stopped else 0.05)[0]:
            if stopped:
                return
            continue
        buf = os.read(fd, 65536)
        pos = 0
        while pos < len(buf):
            wd, mask, _, length = EVENT.unpack_from(buf, pos)
            pos += EVENT.size
            path = os.fsdecode(buf[pos:pos+length].rstrip(b"\0"))
            pos += length
            if mask & OVERFLOW:
                raise RuntimeError("inotify queue overflow")
            if wd == request_wd:
                # The registration token follows B's close in the same kernel
                # queue. Compare now; never synthesize an answer from the oracle.
                bound = readset.get(path)
                current = blake3_bytes((shadow.work / path).read_bytes())
                status = ("Fresh" if bound == current else "Stale") if bound else "Missing"
                record(shadow.out / "decisions.jsonl", ns=CLOCK(), path=path,
                       status=status, current=current, bound=bound)
                continue
            if mask & OPEN:
                digest = blake3_bytes((shadow.work / path).read_bytes())
                readset[path] = digest
            elif mask & (CLOSE_WRITE | MOVED_TO | CREATE | DELETE):
                shadow.snapshot()
                digest = None
            else:
                raise RuntimeError(f"unexpected inotify mask {mask}")
            record(shadow.out / "inotify.jsonl", ns=CLOCK(), mask=mask, path=path, digest=digest)


def races(peer, views, out, count, h, requests=None):
    for i in range(count):
        name = filename(i)
        path = views[peer.index] / name
        if peer.index == 1:
            overwrite(path, version(i, 1))
            peer.send("V1")
            token, read_ns = peer.reader.recv()
            require(token, "READ")
            delay_us = DELAYS_US[i % len(DELAYS_US)]
            remaining = read_ns + delay_us*1000 - CLOCK()
            if remaining > 0:
                time.sleep(remaining / 1e9)
            start = CLOCK()
            overwrite(path, version(i, 2))
            peer.step("OVERWRITE", path=name, start_ns=start, target_us=delay_us)
            peer.send("V2")
            peer.expect("REGISTERED")
        else:
            peer.expect("V1")
            actual = path.read_bytes()
            read_ns = CLOCK()
            require(actual, version(i, 1))
            peer.step("READ", path=name, read_ns=read_ns)
            peer.writer.send(("READ", read_ns))
            peer.expect("V2")
            requested = CLOCK()
            if requests is not None:
                (requests / name).touch(exist_ok=False)
            result = claim(h, out, f"trial {i}", name) if h else None
            record(out / "requests.jsonl", path=name, read_ns=read_ns, request_ns=requested,
                   read=actual.decode(), result=result)
            peer.send("REGISTERED")


def read_rows(path):
    if not path.exists():
        return []
    with path.open() as file:
        return [json.loads(line) for line in file]


def summarize(out, count, archived, observer=None):
    """Report live decisions separately from availability at request time."""
    reads = {}
    decisions = {}
    if observer is not None:
        for decision in read_rows(out / "decisions.jsonl"):
            decisions.setdefault(decision["path"], []).append(decision)
        for event in observer:
            if event["mask"] & OPEN:
                reads.setdefault(event["path"], []).append(event)
    starts = {r["path"]: r for r in read_rows(out / "trace.jsonl") if r["step"] == "OVERWRITE"}
    requests = read_rows(out / "requests.jsonl")
    require([r["path"] for r in requests], [filename(i) for i in range(count)])
    false_fresh = missing = late = lost = drift = false_fresh_late = 0
    gaps = []
    for i, req in enumerate(requests):
        name = req["path"]
        v1, v2 = (blake3_bytes(version(i, stage)) for stage in (1, 2))
        missed = [digest for digest in (v1, v2) if (name, digest) not in archived]
        lost += len(missed)
        pending, latency_us = False, None
        if observer is None:
            result = req["result"]
            deps = [d["bound_hash"] for d in result["dependencies"] if d["rel_path"] == name]
            bound = deps[0] if len(deps) == 1 else None
            status = result["status"] if bound else "Missing"
        else:
            rows = reads.get(name, [])
            verdicts = decisions.get(name, [])
            pending = len(rows) == 1 and rows[0]["ns"] > req["request_ns"]
            late += pending
            bound, status = None, "Missing"
            if len(verdicts) == len(rows) == 1:
                verdict = verdicts[0]
                require(verdict["current"], v2)
                require(verdict["bound"], rows[0]["digest"])
                latency_us = (verdict["ns"] - req["request_ns"]) / 1000
                bound, status = verdict["bound"], verdict["status"]
        missing += status not in ("Fresh", "Stale")
        false_fresh += status == "Fresh"
        false_fresh_late += pending and status == "Fresh"
        drift += bool(bound and bound != v1)
        start = starts[name]
        gaps.append((start["start_ns"]-req["read_ns"])/1000)
        record(out / "rounds.jsonl", path=name, actual=v1, current=v2, bound=bound,
               status=status, late_read=pending, async_latency_us=latency_us,
               missing_versions=missed, target_us=start["target_us"],
               measured_us=gaps[-1])
    return dict(rounds=count, false_fresh=false_fresh, false_fresh_pct=100*false_fresh/count,
                missing_claims=missing, read_drift=drift, late_reads=late,
                false_fresh_with_late_read=false_fresh_late,
                min_gap_us=min(gaps), max_gap_us=max(gaps),
                gaps_outside_window=sum(not 500 <= t <= 2000 for t in gaps),
                written_versions=2*count, missed_versions=lost, missed_version_pct=100*lost/(2*count))


def monitored(shadow, reads, action):
    fd, request_wd = watches(shadow.work, reads, shadow.requests)
    ctx = mp.get_context("fork")
    stop = ctx.Event()
    watcher = ctx.Process(target=consume, args=(fd, request_wd, shadow, stop))
    try:
        watcher.start()
        action()
        end = CLOCK()
        stop.set()
        watcher.join(timeout=60)
        if watcher.exitcode is None:
            raise TimeoutError("inotify drain exceeded 60s")
        require(watcher.exitcode, 0)
        return (CLOCK() - end) / 1e6
    finally:
        os.close(fd)
        for sig in (signal.SIGTERM, signal.SIGKILL):
            if watcher.is_alive():
                try:
                    os.killpg(watcher.pid, sig)
                except ProcessLookupError:
                    watcher.kill()
                watcher.join(timeout=1)
        record(shadow.out / "workers.jsonl", watcher_exit=watcher.exitcode)


def size(root):
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def speed(work, snapshot, saves, measure):
    path = work / "counter"
    overwrite(path, b"0000")
    start = CLOCK()
    snapshot()
    measure["checkpoint_ms"] = (CLOCK()-start)/1e6

    def burst():
        start = CLOCK()
        for n in range(1, saves+1):
            overwrite(path, f"{n:04d}".encode())
        measure["save_ms"] = (CLOCK()-start)/1e6

    return burst


def check_final(work, count):
    for i in range(count):
        require((work / filename(i)).read_bytes(), version(i, 2))


def shadow_trial(args, inputs, count, saves):
    out = args.out / "shadow"
    out.mkdir()
    with tempfile.TemporaryDirectory(dir=args.scratch) as dirname:
        root = Path(dirname)
        repo = Shadow(root, out)
        reads = root / "reads"
        reads.mkdir()
        for name, data in inputs.items():
            (repo.work / name).write_bytes(data)
        for i in range(count):
            (reads / filename(i)).hardlink_to(repo.work / filename(i))
        repo.snapshot()
        metrics = {"initial_git_bytes": size(repo.gitdir)}
        burst = speed(repo.work, repo.snapshot, saves, metrics)
        metrics["save_drain_ms"] = monitored(repo, reads, burst)
        metrics["after_saves_git_bytes"] = size(repo.gitdir)
        metrics["race_drain_ms"] = monitored(
            repo, reads, lambda: run_pair(out, races, [reads, repo.work], out, count,
                                          None, repo.requests))
        check_final(repo.work, count)
        events = read_rows(out / "inotify.jsonl")
        metrics.update(summarize(out, count, repo.archived(), events))
        metrics["write_notifications"] = sum(r["mask"] == CLOSE_WRITE and r["path"] != "counter"
                                             for r in events)
        metrics["read_notifications"] = sum(bool(r["mask"] & OPEN) for r in events)
        return metrics


def epoch_trial(args, inputs, count, saves):
    out = args.out / "epochfs"
    out.mkdir()
    with mounted(args, out, inputs) as (h, views):
        metrics = {"initial_state_bytes": size(h.state_dir)}
        burst = speed(h.mountpoint, lambda: cli(h, out, "checkpoint", "create", "single"),
                      saves, metrics)
        burst()
        metrics["after_saves_state_bytes"] = size(h.state_dir)
        run_pair(out, races, views, out, count, h)
        check_final(h.mountpoint, count)
        history = cli(h, out, "history", "--session", "sess-beta", "--limit", str(4*count))
        archived = {(e["rel_path"], e["after_state"]["content_hash"]) for e in history}
        metrics.update(summarize(out, count, archived))
        return metrics


def trial(args):
    files, saves, count = (100, 10, 10) if args.quick else (2000, 100, 50)
    inputs = {filename(i): version(i, 0) for i in range(files-1)}
    inputs["counter"] = b"init"
    result = dict(files=files, saves=saves, rounds=count, quick=args.quick, coalesce_ms=0,
                  binary=str(args.bin), attr_ttl_ms=args.attr_ttl_ms, delay_us=DELAYS_US,
                  **args.fingerprints)
    for label, trial in (("shadow", shadow_trial), ("epochfs", epoch_trial)):
        result[label] = trial(args, inputs, count, saves)
        print(label, json.dumps(result[label]), flush=True)
        (args.out / "summary.json").write_text(json.dumps(result, indent=2)+"\n")
    return result


def aggregate(trials):
    """Sum event counts; time intervals use independent runs, never individual events."""
    summary = {"runs": len(trials), "warmups_excluded": 1}
    for name in ("shadow", "epochfs"):
        rows = [item[name] for item in trials]
        counts = {k: sum(row[k] for row in rows) for k in (
            "rounds", "false_fresh", "missing_claims", "late_reads", "written_versions",
            "missed_versions", "read_drift", "gaps_outside_window",
        )}
        counts["false_fresh_pct"] = 100 * counts["false_fresh"] / counts["rounds"]
        counts["missed_version_pct"] = 100 * counts["missed_versions"] / counts["written_versions"]
        for key in (
            "checkpoint_ms",
            "save_ms",
            "save_drain_ms",
            "race_drain_ms",
            "false_fresh_pct",
            "missed_version_pct",
            "initial_git_bytes",
            "after_saves_git_bytes",
            "initial_state_bytes",
            "after_saves_state_bytes",
        ):
            if key in rows[0]:
                counts[key + "_stats"] = compute_sample_stats([row[key] for row in rows])
        summary[name] = counts
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true", help="smoke: 100 files, 10 saves, 10 races")
    parser.add_argument("--runs", type=int, help="repeat on fresh trees, plus one excluded warm-up")
    args = options(parser)
    args.fingerprints = binary_fingerprints(args.bin)
    if args.runs is None:
        result = trial(args)
    else:
        if args.runs < 1:
            parser.error("--runs must be positive")
        measured = []
        for i in range(args.runs + 1):
            cell = copy.copy(args)
            cell.out = args.out / str(i)
            cell.out.mkdir()
            sample = trial(cell)
            if i:
                measured.append(sample)
        result = aggregate(measured)
        result.update(args.fingerprints)
        (args.out / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    return int(any(result["epochfs"][k] for k in
                   ("false_fresh", "missed_versions", "missing_claims", "read_drift"))
               or result["shadow"]["missing_claims"] != 0)


if __name__ == "__main__":
    raise SystemExit(main())
