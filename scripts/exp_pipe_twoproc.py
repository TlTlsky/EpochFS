#!/usr/bin/env python3
"""Course tables 1 and 2 driven by fixtures/course_design_samples/ (WHL-02 + LMZ-04).

Run python3 scripts/exp_pipe_twoproc.py --all [--bin PATH] [--out DIR].
Each case gets clean views, standard WHL-02 fixture inputs, and an independent trace.
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
import traceback
from contextlib import contextmanager, suppress
from itertools import islice
from multiprocessing.connection import wait
from pathlib import Path

from eval_lib import REPO_ROOT, blake3_bytes, check_ext4, epochfs_mount

STEP_TIMEOUT_SEC = 10
CONFIG = "limit.conf"
SESSIONS = ("sess-alpha", "sess-beta")
FIXTURE_DIR = REPO_ROOT / "fixtures" / "course_design_samples"
MANIFEST = json.loads((FIXTURE_DIR / "expected_manifest.json").read_text(encoding="utf-8"))
LOG = (FIXTURE_DIR / "access_120.log").read_bytes()
NOTES = (FIXTURE_DIR / "notes.md").read_bytes()
LIMIT_VARIANTS = {
    int(k): meta["content"].encode("utf-8")
    for k, meta in MANIFEST["limit_conf_variants"].items()
}


def require(value, expected):
    if value != expected:
        raise AssertionError(f"expected {expected!r}, got {value!r}")


def parse_batch_limit(raw: bytes) -> int:
    match = re.search(rb"^\s*batch_limit\s*=\s*(\d+)\s*$", raw, re.MULTILINE)
    if match is None:
        raise ValueError(f"missing batch_limit in limit.conf: {raw!r}")
    limit = int(match.group(1))
    expected_meta = MANIFEST["limit_conf_variants"].get(str(limit))
    if expected_meta is not None:
        require(blake3_bytes(raw), expected_meta["blake3"])
    return limit


def record(path, /, **data):
    with path.open("a", encoding="utf-8") as file:
        print(json.dumps(data, ensure_ascii=False), file=file)


def options(parser):
    parser.add_argument("--bin", "--epochfs-bin", type=Path, default=os.getenv("EPOCHFS_BIN") or None)
    parser.add_argument("--attr-ttl-ms", type=int, default=1000)
    parser.add_argument("--out", "--output-dir", "--out-dir", type=Path)
    parser.add_argument("--scratch", type=Path, default=Path.home() / ".cache/epochfs-eval")
    args = parser.parse_args()
    if args.attr_ttl_ms < 0:
        parser.error("--attr-ttl-ms must be nonnegative")
    if args.bin is None:
        candidates = [REPO_ROOT / "target" / profile / "epochfs" for profile in ("release", "debug")]
        args.bin = next((p for p in candidates if p.is_file()), candidates[0])
    args.bin = args.bin.resolve()
    if not args.bin.is_file() or not os.access(args.bin, os.X_OK):
        parser.error(f"build epochfs or supply --bin, missing executable {args.bin}")
    args.scratch = args.scratch.expanduser().resolve()
    args.scratch.mkdir(parents=True, exist_ok=True)
    check_ext4(args.scratch)
    if args.out is None:
        args.out = args.scratch / f"{parser.prog}-{time.time_ns()}"
    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    if any(args.out.iterdir()):
        args.out = Path(tempfile.mkdtemp(dir=args.out, prefix="run-"))
    print(f"Results: {args.out}", flush=True)

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    return args


@contextmanager
def mounted(args, out, inputs):
    """Private state/runtime and short socket path even with a long result path."""
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.scratch, prefix="ep-") as dirname:
        root = Path(dirname)
        lower = root / "lower"
        lower.mkdir()
        for name, data in inputs.items():
            (lower / name).write_bytes(data)
        record(out / "inputs.jsonl", binary=str(args.bin), attr_ttl_ms=args.attr_ttl_ms,
               hashes={n: blake3_bytes(v) for n, v in inputs.items()})
        env = {"XDG_STATE_HOME": str(root / "xdg"), "EPOCHFS_RUNTIME_DIR": str(root / "run")}
        try:
            extra = ["--attr-ttl-ms", str(args.attr_ttl_ms)]
            with epochfs_mount(root / "mnt", lower=lower, state_dir=root / "state", extra_args=extra,
                               coalesce_ms=0, bin_path=args.bin, env=env,
                               timeout_s=STEP_TIMEOUT_SEC) as h:
                views = [h.add_view("agent:" + name[5:], name, root / name) for name in SESSIONS]
                yield h, views
        finally:
            for path in root.glob(".mnt.*.log"):
                shutil.copyfile(path, out / path.name[1:])


def cli(h, out, *cmd):
    proc = subprocess.run([h.bin_path, *cmd, "--mount", h.mountpoint, "--json"],
                          env=h.env, capture_output=True, text=True, timeout=STEP_TIMEOUT_SEC)
    record(out / "cli.jsonl", ns=time.monotonic_ns(), cmd=cmd, rc=proc.returncode,
           stdout=proc.stdout, stderr=proc.stderr)
    if cmd[:2] != ("claim", "verify") or proc.returncode != 3:
        proc.check_returncode()
    return json.loads(proc.stdout)


def claim(h, out, summary, *paths):
    return cli(h, out, "claim", "add", "--session", SESSIONS[0], "--kind", "TestResult",
               "--summary", summary, "--paths", *paths)


class Peer:
    def __init__(self, index, reader, writer, log):
        self.index, self.reader, self.writer, self.log = index, reader, writer, log

    def step(self, event, **data):
        self.log.send(dict(ns=time.monotonic_ns(), pid=os.getpid(),
                           session=SESSIONS[self.index], step=event, **data))

    def send(self, token):
        self.step(token)
        self.writer.send(token)

    def expect(self, token):
        require(self.reader.recv(), token)


def worker(peer, fn, args):
    os.setsid()
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    try:
        fn(peer, *args)
        peer.step("DONE")
    except BaseException:
        peer.step("ERROR", error=traceback.format_exc())
        raise


def run_pair(out, fn, *args):
    """Two one-way anonymous pipes plus side channels for parent supervision."""
    ctx = mp.get_context("fork")
    ab, ba = ctx.Pipe(False), ctx.Pipe(False)
    logs = [ctx.Pipe(False), ctx.Pipe(False)]
    children = []
    completed = set()
    last = None
    started = time.monotonic()
    try:
        for index, (reader, writer) in enumerate(((ba[0], ab[1]), (ab[0], ba[1]))):
            peer = Peer(index, reader, writer, logs[index][1])
            child = ctx.Process(target=worker, args=(peer, fn, args))
            child.start()
            children.append(child)
        pending = {p.sentinel: p for p in children}
        deadline = time.monotonic() + STEP_TIMEOUT_SEC
        while pending:
            ready = wait([*pending, logs[0][0], logs[1][0]], max(0, deadline - time.monotonic()))
            if not ready:
                raise TimeoutError(f"No progress for {STEP_TIMEOUT_SEC}s. Last step {last}")
            for stream, _ in logs:
                while stream.poll():
                    event = stream.recv()
                    record(out / "trace.jsonl", **event)
                    if event["step"] == "ERROR":
                        raise RuntimeError(event["error"])
                    if event["step"] == "DONE":
                        completed.add(event["pid"])
                    last = event
                    deadline = time.monotonic() + STEP_TIMEOUT_SEC
            for sentinel in list(pending):
                if sentinel in ready:
                    child = pending.pop(sentinel)
                    child.join()
                    if child.exitcode or child.pid not in completed:
                        raise RuntimeError(f"{child.pid} exited {child.exitcode}, last step {last}")
    finally:
        for sig in (signal.SIGTERM, signal.SIGKILL):
            for child in children:
                if child.is_alive():
                    with suppress(ProcessLookupError):
                        os.killpg(child.pid, sig)
                    if sig == signal.SIGKILL and child.is_alive():
                        child.kill()
            for child in children:
                child.join(timeout=1)
        for pipe in (ab, ba, *logs):
            for endpoint in pipe:
                endpoint.close()
        record(out / "workers.jsonl", last=last, elapsed_s=time.monotonic() - started,
               exits={p.pid: p.exitcode for p in children})


def overwrite(path, data):
    with path.open("r+b", buffering=0) as file:
        file.seek(0)
        require(file.write(data), len(data))
        file.truncate()
        os.fsync(file.fileno())


def table1(peer, h, views, out, case):
    view = views[peer.index]
    path = view / CONFIG
    if peer.index == 1:
        if case == "1C":
            peer.expect("CLAIM_READY")
            overwrite(view / "notes.md", NOTES + b"\n<!-- unrelated note edit -->\n")
            peer.send("NOTES_DONE")
        if case != "1B":
            peer.expect("READ_DONE")
        overwrite(path, LIMIT_VARIANTS[200])
        peer.send("WRITE_DONE")
        if case == "1C":
            peer.expect("REVERT")
            overwrite(path, LIMIT_VARIANTS[100])
            peer.send("REVERT_DONE")
        return

    def batch(limit_bytes, status):
        limit_val = parse_batch_limit(limit_bytes)
        with (view / "access_120.log").open("rb") as log:
            lines = list(islice(log, limit_val))
        require(len(lines), min(120, limit_val))
        batch_raw = b"".join(lines)
        require(batch_raw, b"".join(LOG.splitlines(True)[:len(lines)]))
        slice_key = "first_100_lines" if len(lines) == 100 else "full_120_lines"
        require(blake3_bytes(batch_raw), MANIFEST["access_120_slices"][slice_key]["blake3"])
        item = claim(h, out, f"通过 — 首批读出 {len(lines)} 行", CONFIG, "access_120.log")
        peer.step("CLAIM", lines=len(lines), status=item["status"], claim_id=item["display_id"])
        require(item["status"], status)
        require({d["rel_path"]: d["bound_hash"] for d in item["dependencies"]},
                {CONFIG: blake3_bytes(limit_bytes), "access_120.log": blake3_bytes(LOG)})
        if status == "Stale":
            reason = item["stale_reasons"][0]
            require((reason["path"], reason["changed_by_session"]), (CONFIG, SESSIONS[1]))
        return item["display_id"]

    if case == "1B":
        peer.expect("WRITE_DONE")
    else:
        initial = path.read_bytes()
        require(initial, LIMIT_VARIANTS[100])
        if case == "1C":
            cid = batch(initial, "Fresh")

            def verify(status):
                item, = cli(h, out, "claim", "verify", cid)["claims"]
                require(item["status"], status)
                peer.step("VERIFY", status=status)
                return item

            peer.send("CLAIM_READY")
            peer.expect("NOTES_DONE")
            verify("Fresh")
        peer.send("READ_DONE")
        peer.expect("WRITE_DONE")
        if case == "1C":
            # No intermediate verification: the write itself must invalidate
            # the claim even if no observer checks it until after the revert.
            peer.send("REVERT")
            peer.expect("REVERT_DONE")
            final = verify("Stale")["stale_reasons"][0]
            events = sorted(cli(h, out, "history", "--path", CONFIG), key=lambda e: e["seq"])
            require([e["after_state"]["content_hash"] for e in events],
                    [blake3_bytes(LIMIT_VARIANTS[200]), blake3_bytes(LIMIT_VARIANTS[100])])
            require((final["path"], final["changed_by_session"], final["changed_at_seq"]),
                    (CONFIG, SESSIONS[1], events[0]["seq"]))
            require(path.read_bytes(), LIMIT_VARIANTS[100])
            return
        batch(initial, "Stale")
    current = path.read_bytes()
    require(current, LIMIT_VARIANTS[200])
    batch(current, "Fresh")


def table2(peer, views, case):
    i = peer.index
    first = int(case == "2B")
    if case == "2C" and i == 1:
        peer.expect("COMMIT")
    with (views[i] / CONFIG).open("r+b", buffering=0) as file:
        value = file.read()
        expected_open = LIMIT_VARIANTS[150] if case == "2C" and i == 1 else LIMIT_VARIANTS[100]
        require(value, expected_open)
        peer.step("OPEN", batch_limit=parse_batch_limit(value))
        if case != "2C":
            if i == first:
                peer.expect("OPENED")
            else:
                peer.send("OPENED")
                peer.expect("COMMIT")
        target_bytes = (LIMIT_VARIANTS[150], LIMIT_VARIANTS[200])[i]
        file.seek(0)
        require(file.write(target_bytes), len(target_bytes))
        file.truncate()
        os.fsync(file.fileno())
    if i == first:
        peer.send("COMMIT")


def conflicts(h, out, case):
    path = h.mountpoint / CONFIG
    rows = cli(h, out, "conflicts", "list", "--status", "all")
    copies = list(h.mountpoint.glob("*.epochfs-conflict.*"))
    if case == "2C":
        require((path.read_bytes(), rows, copies), (LIMIT_VARIANTS[200], [], []))
        return
    row, = rows
    copy, = copies
    first = int(case == "2B")
    prev, curr = (LIMIT_VARIANTS[200], LIMIT_VARIANTS[150]) if first else (LIMIT_VARIANTS[150], LIMIT_VARIANTS[200])
    require((path.read_bytes(), copy.read_bytes()), (curr, prev))
    require((row["status"], row["rel_path"], row["sidecar_path"]), ("Open", CONFIG, copy.name))
    require(bool(re.fullmatch(r"limit\.conf\.epochfs-conflict\." + SESSIONS[first] + r"\.\d+",
                              copy.name)), True)
    require((row["prev_session"], row["curr_session"]), (SESSIONS[first], SESSIONS[1-first]))
    require([row[k + "_hash"] for k in ("base", "prev", "curr")],
            [blake3_bytes(x) for x in (LIMIT_VARIANTS[100], prev, curr)])
    cli(h, out, "conflicts", "resolve", row["conflict_id"], "--keep", "curr" if first else "prev")
    resolved, = cli(h, out, "conflicts", "list", "--status", "all")
    require((resolved["conflict_id"], resolved["status"]), (row["conflict_id"], "Resolved"))
    require((path.read_bytes(), copy.exists()), (curr if first else prev, False))
    record(out / "checks.jsonl", main=curr.decode("utf-8"), copy=prev.decode("utf-8"),
           resolved=path.read_text(encoding="utf-8"), sidecar_removed=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--scenario", choices=("table1", "table2"))
    group.add_argument("--all", action="store_true")
    args = options(parser)
    require((FIXTURE_DIR / CONFIG).read_bytes(), LIMIT_VARIANTS[100])
    require(blake3_bytes(LOG), MANIFEST["fixtures"]["access_120.log"]["blake3"])
    require(blake3_bytes(NOTES), MANIFEST["fixtures"]["notes.md"]["blake3"])
    failed = 0
    for case in ("1A", "1B", "1C", "2A", "2B", "2C"):
        if args.scenario and not args.scenario.endswith(case[0]):
            continue
        out = args.out / case
        out.mkdir()
        error = None
        try:
            with mounted(args, out, {CONFIG: LIMIT_VARIANTS[100], "access_120.log": LOG, "notes.md": NOTES}) as (h, views):
                if case.startswith("1"):
                    run_pair(out, table1, h, views, out, case)
                else:
                    run_pair(out, table2, views, case)
                    conflicts(h, out, case)
        except Exception:
            failed += 1
            error = traceback.format_exc()
        record(args.out / "summary.jsonl", case=case, passed=error is None, error=error)
        print(case, error or "PASS", flush=True)
    return int(failed != 0)


if __name__ == "__main__":
    raise SystemExit(main())
