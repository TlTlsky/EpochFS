#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

ORIG_PWD="$(pwd -P)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"

BIN="${EPOCHFS_BIN:-}"
WORK_PARENT="${CRASH_MATRIX_WORKDIR:-$HOME/.cache/epochfs-eval}"
OUTPUT="$REPO_ROOT/target/crash_matrix"
PASS_ARGS=()

usage() {
    cat <<'USAGE'
Usage: scripts/crash_matrix.sh [OPTIONS]

Randomized crash-consistency matrix over a real FUSE mount. Each case is a seeded operation
sequence that ends in a crash; afterwards the workspace must
  1. mount again,
  2. hold every fsynced file with its exact content (also across rename),
  3. hold only complete old or complete new versions of everything that was not fsynced,
  4. pass `fsck --check-only --verify-content` with no drift and no dangling reference,
  5. accept a new fsynced write, and look the same after one more clean mount.

Fault models:
  sigkill     SIGKILL of the daemon. Data the kernel already accepted survives, so this mode
              cannot see a missing fsync.
  powerloss   lower directory and state live on a private loop-mounted ext4, shut down with
              EXT4_IOC_SHUTDOWN (no journal flush) and mounted again: everything that was not
              fsynced is dropped. Needs root for the mount; daemon and workload run as --run-as.

Crash points: after an operation, in the middle of one, at every EPOCHFS_FAILPOINT, after a clean
unmount, and a second crash during recovery.

Options:
  --mode <m>         sigkill | powerloss | both (default: sigkill)
  --cases <N>        Cases per mode (default: 100)
  --seed <S>         First seed; case i uses S+i (default: 1)
  --scenario <s>     small | big (files above the 64 MiB CAS limit) (default: small)
  --format <2|3>     Workspace format. 3 also starts a new log segment every 4 KiB, takes snapshots
                     while mounted, and finally rebuilds meta.db from the log (default: 2)
  --jobs <N>         Parallel cases (default: 4, or 2 for big)
  --replay <file>    Run one saved case instead of random ones
  --no-shrink        Report failures without shrinking them
  --plant <bug>      drop-fsync: make fsync a no-op inside the daemon (proves detection power)
  --self-test        Check that --plant drop-fsync is caught by powerloss, then exit
  --strict-ext4      powerloss: mount with noauto_da_alloc, which turns off ext4's own rescue of
                     rename-without-fsync and so exposes every fsync EpochFS leaves out
  --run-as <user>    Unprivileged user when started as root (default: $SUDO_USER, else nobody)
  --bin <path>       epochfs binary (default: $EPOCHFS_BIN, else a debug build)
  --workdir <dir>    Scratch parent on a native Linux filesystem (default: ~/.cache/epochfs-eval)
  --output <dir>     Report and failing cases (default: target/crash_matrix)
  -h, --help         Show this help

Exit status: 0 all invariants held, 1 violations found, 2 usage or setup error.
USAGE
}

absolute() { if [[ "$1" = /* ]]; then printf '%s\n' "$1"; else printf '%s/%s\n' "$ORIG_PWD" "$1"; fi; }

while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --no-shrink|--self-test|--strict-ext4) PASS_ARGS+=("$1"); shift; continue ;;
    esac
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "error: $1 is unknown or needs a value" >&2
        usage >&2
        exit 2
    fi
    case "$1" in
        --mode|--format|--cases|--seed|--scenario|--jobs|--plant|--run-as) PASS_ARGS+=("$1" "$2") ;;
        --replay) PASS_ARGS+=("$1" "$(absolute "$2")") ;;
        --bin) BIN="$(absolute "$2")" ;;
        --workdir) WORK_PARENT="$(absolute "$2")" ;;
        --output) OUTPUT="$(absolute "$2")" ;;
        *) echo "error: unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
    shift 2
done

if [[ -z "$BIN" ]]; then
    (cd "$REPO_ROOT" && cargo build --bin epochfs --locked)
    BIN="$REPO_ROOT/target/debug/epochfs"
fi
[[ -x "$BIN" ]] || { echo "error: epochfs binary not executable at $BIN" >&2; exit 2; }

mkdir -p -- "$WORK_PARENT" "$OUTPUT"
WORKDIR="$(mktemp -d -- "$(realpath -e -- "$WORK_PARENT")/cm.XXXXXXXX")"

cleanup() {
    local rc=$? target
    set +e
    # Deepest mounts first: FUSE views live next to the loop-mounted disks.
    awk -v dir="$WORKDIR/" 'index($5, dir) == 1 { print $5 }' /proc/self/mountinfo | sort -r |
        while read -r target; do
            umount -l -- "$target" 2>/dev/null || fusermount3 -uz -- "$target"
        done
    rm -rf --one-file-system -- "$WORKDIR" || echo "error: scratch left in $WORKDIR" >&2
    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup EXIT

# A private copy keeps the binary readable for --run-as and stable while the tree is rebuilt.
install -m 0755 -- "$BIN" "$WORKDIR/epochfs"
chmod 0755 "$WORKDIR"
cat > "$WORKDIR/crash_matrix.py" <<'PYEOF'
"""Driver (possibly root) and per-case worker (always the unprivileged user) of crash_matrix.sh."""

import argparse
import collections
import concurrent.futures
import ctypes
import faulthandler
import fcntl
import json
import os
import pathlib
import pwd
import random
import shutil
import signal
import stat
import struct
import subprocess
import sys
import threading
import time

MIB = 1 << 20
FAILPOINTS = (
    "cas_tmp_partial",
    "before_wal_commit",
    "checkpoint_mid_write",
    "restore_mid_apply",
    "after_wal_commit_before_sqlite",
)
FAILPOINTS_V3 = (
    "segment_tmp_written",
    "segment_renamed",
    "segment_seal_written",
    "segment_sealed",
    "snapshot_cut",
    "snapshot_copied",
    "snapshot_file_written",
    "snapshot_file_ready",
    "snapshot_barrier",
    "snapshot_committed",
    "snapshot_mid_delete",
)
CASE_TIMEOUT = 90
SHRINK_SECONDS = 90
EXT4_IOC_SHUTDOWN = 0x8004587D
SHUTDOWN_NO_LOG_FLUSH = 2


# ---------------------------------------------------------------------------- cases

class Case:
    """Text form: `key value` header lines, then one operation per line. The crash happens at the
    end, or earlier when a failpoint or `crash-in <us>` fires."""

    HEADER = {"scenario": "small", "coalesce-ms": "50", "failpoint": "", "recovery-crash-ms": "",
              "format": ""}

    def __init__(self, header=None, ops=()):
        self.header = {**self.HEADER, **(header or {})}
        self.ops = [tuple(op) for op in ops]

    def __str__(self):
        head = [f"{k} {v}" for k, v in self.header.items() if v]
        return "\n".join(head + [" ".join(op) for op in self.ops]) + "\n"

    @classmethod
    def parse(cls, text):
        header, ops = {}, []
        for raw in text.splitlines():
            words = raw.split("#")[0].split()
            if not words:
                continue
            if words[0] in cls.HEADER:
                header[words[0]] = words[1]
            else:
                ops.append(words)
        return cls(header, ops)


def content(spec):
    tag, size = map(int, spec.split(":"))
    unit = bytes(97 + (tag * 7 + i) % 26 for i in range(26 * 97))
    return (unit * (size // len(unit) + 1))[:size]


SEEDS = {"seed.txt": "1:20", "dir/a": "2:5000", "dir/b": "3:0", "keep/x": "4:40"}
BIG_SEED = {"big": f"5:{65 * MIB}"}


def seed_files(scenario):
    return {**SEEDS, **(BIG_SEED if scenario == "big" else {})}


class Model:
    """What may be on disk after a crash.

    `versions[path]` starts with the last durable state and continues with every later state.
    A state is None (absent), ("d", mode) or ("f", bytes, mode).
    `kept` holds fsynced contents that were only renamed since: they must survive somewhere.
    """

    def __init__(self, scenario):
        self.versions = {}
        self.kept = []  # [bytes, set(paths), current path]
        self.checkpoints = {}
        for path, spec in seed_files(scenario).items():
            for parent in list(pathlib.PurePosixPath(path).parents)[:-1]:
                self.versions[str(parent)] = [("d", 0o755)]
            self.versions[path] = [("f", content(spec), 0o644)]

    def now(self, path):
        return ("d", 0o755) if path == "." else self.versions.get(path, [None])[-1]

    def is_file(self, path):
        return (self.now(path) or "?")[0] == "f"

    def is_dir(self, path):
        return (self.now(path) or "?")[0] == "d"

    def parent_ok(self, path):
        return self.is_dir(str(pathlib.PurePosixPath(path).parent))

    def children(self, path):
        return [p for p in self.versions if p.startswith(path + "/") and self.now(p)]

    def set(self, path, state):
        self.versions.setdefault(path, [None]).append(state)

    def durable(self, path):
        self.versions[path] = [self.now(path)]
        if self.is_file(path):
            self.kept = [k for k in self.kept if k[2] != path]
            self.kept.append([self.now(path)[1], {path}, path])

    def everything_durable(self):
        for path in list(self.versions):
            self.durable(path)

    def possible(self, op):
        """False for operations whose precondition vanished while shrinking."""
        verb, args = op[0], op[1:]
        if verb in ("save", "save-fsync", "append", "append-fsync"):
            return self.parent_ok(args[0]) and not self.is_dir(args[0])
        if verb in ("unlink", "truncate", "chmod", "fsync"):
            return self.is_file(args[0])
        if verb == "mkdir":
            return self.parent_ok(args[0]) and self.now(args[0]) is None
        if verb == "rmdir":
            return self.is_dir(args[0]) and not self.children(args[0])
        if verb == "fsyncdir":
            return self.is_dir(args[0])
        if verb == "rename":
            src, dst = args
            if self.now(src) is None or not self.parent_ok(dst) or src == dst:
                return False
            if self.is_file(src):
                return not self.is_dir(dst)
            return self.now(dst) is None and not dst.startswith(src + "/")
        if verb == "checkpoint":
            return args[0] not in self.checkpoints
        if verb == "restore":
            return args[0] in self.checkpoints
        return True

    def begin(self, op):
        """Adds the states `op` can produce, before it runs: it may be cut off half-way."""
        verb, args = op[0], op[1:]
        path = args[0] if args else None
        old = self.now(path) if path else None
        if verb in ("save", "save-fsync", "append", "append-fsync"):
            self.kept = [k for k in self.kept if k[2] != path]
            if old is None:
                self.set(path, ("f", b"", 0o644))  # creation and write are separate syscalls
            data = content(args[1])
            if verb.startswith("append") and old:
                data = old[1] + data
            self.set(path, ("f", data, old[2] if old else 0o644))
        elif verb == "truncate":
            size = int(args[1])
            self.kept = [k for k in self.kept if k[2] != path]
            self.set(path, ("f", old[1][:size].ljust(size, b"\0"), old[2]))
        elif verb == "chmod":
            self.set(path, ("f", old[1], int(args[1], 8)))
        elif verb == "mkdir":
            self.set(path, ("d", 0o755))
        elif verb in ("unlink", "rmdir"):
            self.kept = [k for k in self.kept if k[2] != path]
            self.set(path, None)
        elif verb == "rename":
            dst = args[1]
            self.kept = [k for k in self.kept if k[2] != dst]
            for p in [path] + self.children(path):
                target = dst + p[len(path):]
                self.set(target, self.now(p))
                self.set(p, None)
                for k in self.kept:
                    if k[2] == p:
                        k[1].add(target)
                        k[2] = target
        elif verb == "restore":
            self.kept = []
            goal = self.checkpoints[path]
            for p in set(self.versions) | set(goal):
                if self.now(p) != goal.get(p):
                    self.set(p, goal.get(p))

    def done(self, op, mode):
        """Applies the durability promised by a successful return."""
        verb, args = op[0], op[1:]
        if verb in ("save-fsync", "append-fsync", "fsync"):
            self.durable(args[0])
        elif verb == "fsyncdir":
            base = "" if args[0] == "." else args[0] + "/"
            for p in list(self.versions):
                # The entries become durable, not the content of files behind them.
                if p.startswith(base) and "/" not in p[len(base):]:
                    if self.now(p) is None or self.is_dir(p):
                        self.durable(p)
                    else:
                        kept = [v for v in self.versions[p] if v is not None]
                        self.versions[p] = kept
        elif verb == "checkpoint":
            self.everything_durable()
            self.checkpoints[args[0]] = {p: self.now(p) for p in self.versions if self.now(p)}
        elif verb == "remount" and mode == "sigkill":
            self.everything_durable()

    def violations(self, tree):
        """Compares the recovered `tree` with everything the model allows."""
        out = []
        for path in sorted(set(self.versions) | set(tree)):
            allowed, got = self.versions.get(path, [None]), tree.get(path)
            if path not in self.versions:
                out.append(("extra path", f"{path}: {show(got)} was never created"))
            elif got is None and None not in allowed:
                lost = "fsynced file missing" if len(allowed) == 1 else "file missing"
                out.append((lost, f"{path}: expected {options(allowed)}"))
            elif got is not None:
                same = [v for v in allowed if v and v[:-1] == got[:-1]]
                if not same:
                    lost = "fsynced content wrong" if len(allowed) == 1 else "neither old nor new"
                    out.append((lost, f"{path}: got {show(got)}, expected {options(allowed)}"))
                elif got[-1] not in [v[-1] for v in allowed if v and v[0] == got[0]]:
                    out.append(("wrong mode", f"{path}: got {show(got)}, expected {options(allowed)}"))
        for data, paths, _ in self.kept:
            if not any(tree.get(p, ("?",))[0] == "f" and tree[p][1] == data for p in paths):
                where = ", ".join(sorted(paths))
                out.append(("fsynced content lost by rename", f"{short(data)} is at none of: {where}"))
        return out


def short(data):
    return f"{len(data)} bytes '{data[:12].decode('ascii', 'replace')}'"


def show(state):
    if state is None:
        return "absent"
    if state[0] == "f":
        return f"file {state[2]:o} {short(state[1])}"
    return f"{state[0]} {state[1]:o}" if state[0] == "d" else str(state)


def options(states):
    return " | ".join(dict.fromkeys(show(s) for s in states))


def generate(seed, scenario, fmt="2"):
    rng = random.Random(f"{scenario}-{seed}")
    model = Model(scenario)
    header = {"scenario": scenario, "coalesce-ms": rng.choice(["0", "20", "200"]),
              "format": "3" if fmt == "3" else ""}
    names = ["n1", "n2", "dir/n3", "dir/n4", "keep/n5"]
    length = rng.randint(3, 9 if scenario == "big" else 28)
    ops = []

    def data():
        if scenario == "big" and rng.random() < 0.4:
            return f"{rng.randrange(26)}:{65 * MIB + rng.randrange(3)}"
        return f"{rng.randrange(26)}:{rng.choice([0, 1, 30, 30, 700, 4096, 9000, 200000])}"

    verbs = {
        "save": 18, "save-fsync": 14, "append": 8, "append-fsync": 5, "unlink": 7, "rename": 14,
        "mkdir": 5, "rmdir": 3, "truncate": 5, "chmod": 4, "fsync": 5, "fsyncdir": 4,
        "checkpoint": 4, "restore": 3, "settle": 4, "writeback": 4, "remount": 2,
    }
    failing = rng.random() < 0.3
    if failing:
        point = rng.choice(FAILPOINTS_V3 if header["format"] and rng.random() < 0.7 else FAILPOINTS)
        header["failpoint"] = f"{point}@{rng.choice([1, 1, 2, 3, 5])}"
        for verb, name in (("restore", "restore_mid_apply"), ("checkpoint", "checkpoint_mid_write")):
            if point == name:
                verbs[verb] = verbs["checkpoint"] = 14
    while len(ops) < length:
        files = [p for p in model.versions if model.is_file(p)]
        dirs = [p for p in model.versions if model.is_dir(p)]
        if scenario == "big" and model.is_file("big") and rng.random() < 0.4:
            files = ["big"]
        verb = rng.choices(list(verbs), list(verbs.values()))[0]
        pick = lambda pool: rng.choice(pool) if pool else "none"
        target = rng.choice([pick(names), pick(files)])
        if verb in ("save", "save-fsync", "append", "append-fsync"):
            op = (verb, target, data())
        elif verb == "truncate":
            op = (verb, pick(files), str(rng.choice([0, 3, 5000])))
        elif verb == "chmod":
            op = (verb, pick(files), rng.choice(["600", "755", "644"]))
        elif verb in ("unlink", "fsync"):
            op = (verb, pick(files))
        elif verb == "rename":
            op = (verb, pick(files + dirs), target if rng.random() < 0.8 else pick(["d2", "dir/d3"]))
        elif verb == "mkdir":
            op = (verb, pick(["d1", "d2", "dir/d3", "d1/d4"]))
        elif verb == "rmdir":
            op = (verb, pick(dirs))
        elif verb == "fsyncdir":
            op = (verb, pick(dirs + ["."]))
        elif verb == "checkpoint":
            op = (verb, f"cp{len(model.checkpoints)}")
        elif verb == "restore":
            op = (verb, pick(list(model.checkpoints)))
        else:
            op = (verb,)
        if model.possible(op):
            model.begin(op)
            model.done(op, "powerloss")
            ops.append(op)
    how = rng.random()
    if not failing and how < 0.4:
        at = rng.randint(max(0, len(ops) - 4), len(ops) - 1)
        ops.insert(at, ("crash-in", str(int(10 ** rng.uniform(1.5, 4)))))
    elif not failing and how < 0.55:
        ops.append(("unmount",))
    if rng.random() < 0.25:
        header["recovery-crash-ms"] = str(rng.randint(1, 40))
    return Case(header, ops)


# ---------------------------------------------------------------------------- worker

class Violation(Exception):
    def __init__(self, kind, detail):
        super().__init__(f"{kind}: {detail}")
        self.kind, self.detail = kind, detail


class Worker:
    """Runs one case as the unprivileged user. Privileged steps are requested from the driver."""

    def __init__(self, case, args):
        self.case, self.args = case, args
        self.root = pathlib.Path(args.case_dir)
        self.disk = self.root / "disk"
        self.lower, self.state = self.disk / "lower", self.disk / "state"
        self.mnt = self.root / "mnt"
        self.log = self.root / "daemon.log"
        self.daemon = None
        self.fuse_id = ""
        self.crashed = threading.Event()
        self.rpc_lock = threading.Lock()
        self.env = {
            "PATH": os.environ["PATH"],
            "HOME": str(self.root),
            "XDG_STATE_HOME": str(self.disk / "xdg"),
            "EPOCHFS_RUNTIME_DIR": str(self.root / "run"),
            "EPOCHFS_LANG": "en",
        }

    def ask_driver(self, what):
        with self.rpc_lock:
            print(json.dumps({"request": what}), flush=True)
            if sys.stdin.readline().strip() != "ok":
                raise RuntimeError(f"driver could not {what}")

    def cli(self, *args, check=True):
        p = subprocess.run([self.args.bin, *map(str, args)], env=self.env, text=True,
                           capture_output=True, timeout=CASE_TIMEOUT)
        if check and p.returncode:
            raise RuntimeError(f"epochfs {args[0]} exited {p.returncode}: {p.stderr[-400:]}")
        return p

    def spawn(self, failpoint=""):
        ready = self.root / "ready"
        ready.unlink(missing_ok=True)
        env = dict(self.env)
        if self.case.header["format"]:
            failpoint = ",".join(filter(None, ["segment_small", failpoint]))
        if failpoint:
            env["EPOCHFS_FAILPOINT"] = failpoint
        if self.args.preload:
            env["LD_PRELOAD"] = self.args.preload
        with open(self.log, "ab") as log:
            self.daemon = subprocess.Popen(
                [self.args.bin, "mount", "--lower", self.lower, "--state-dir", self.state,
                 "--mountpoint", self.mnt, "--ready-file", ready,
                 "--coalesce-ms", self.case.header["coalesce-ms"]],
                env=env, stdout=log, stderr=log)
        return ready

    def mount(self, kind, failpoint=""):
        ready = self.spawn(failpoint)
        deadline = time.monotonic() + 30
        while not (ready.exists() and ready.stat().st_size):
            if self.daemon.poll() is not None or time.monotonic() > deadline:
                code = self.daemon.poll()
                self.kill()
                if failpoint and code == -signal.SIGKILL:
                    self.crashed.set()
                    return
                tail = self.log.read_text(errors="replace").strip().splitlines()[-3:]
                raise Violation(kind, f"exit {code}: " + " / ".join(tail))
            time.sleep(0.003)
        for line in pathlib.Path("/proc/self/mountinfo").read_text().splitlines():
            if line.split()[4] == str(self.mnt):
                self.fuse_id = line.split()[2].split(":")[1]

    def kill(self):
        if self.daemon and self.daemon.poll() is None:
            self.daemon.kill()
            try:
                self.daemon.wait(5)
            except subprocess.TimeoutExpired:
                # A thread blocked on the daemon's own mount keeps the process, and with it the
                # workspace lock, alive. Find out what gets rid of it, then report.
                self.detach()
                try:
                    self.daemon.wait(3)
                    cure = "it exits after fusermount3 -uz"
                except subprocess.TimeoutExpired:
                    cure = "fusermount3 -uz does not help"
                    self.ask_driver(f"abort {self.fuse_id}")
                    self.daemon.wait()
                raise Violation("daemon survives SIGKILL", f"still alive after 5 s; {cure}") from None
        self.detach()

    def detach(self):
        subprocess.run(["fusermount3", "-uz", str(self.mnt)], capture_output=True)

    def crash(self):
        """The fault itself. For power loss the disk goes first, so nothing more reaches it."""
        self.crashed.set()
        if self.args.mode == "powerloss":
            self.ask_driver("cut power")
        if self.daemon and self.daemon.poll() is None:
            self.daemon.kill()

    def unmount(self):
        for _ in range(100):  # the kernel may still be releasing a just-closed handle
            p = self.cli("unmount", "--mountpoint", self.mnt, check=False)
            if p.returncode == 0 or self.daemon.poll() is not None:
                break
            time.sleep(0.02)
        code = self.daemon.wait(30)
        if code:
            raise Violation("clean unmount failed", f"daemon exited {code}")

    def write(self, path, flags, data, sync):
        fd = os.open(self.mnt / path, os.O_WRONLY | os.O_CREAT | flags, 0o644)
        try:
            view = memoryview(data)
            while view:
                view = view[os.write(fd, view):]
            if sync:
                os.fsync(fd)
        finally:
            os.close(fd)

    def run_op(self, op):
        verb, args = op[0], op[1:]
        at = self.mnt / args[0] if args else None
        if verb in ("save", "save-fsync"):
            self.write(args[0], os.O_TRUNC, content(args[1]), verb == "save-fsync")
        elif verb in ("append", "append-fsync"):
            self.write(args[0], os.O_APPEND, content(args[1]), verb == "append-fsync")
        elif verb == "unlink":
            os.unlink(at)
        elif verb == "truncate":
            os.truncate(at, int(args[1]))
        elif verb == "chmod":
            os.chmod(at, int(args[1], 8))
        elif verb == "mkdir":
            os.mkdir(at, 0o755)
        elif verb == "rmdir":
            os.rmdir(at)
        elif verb == "rename":
            os.rename(at, self.mnt / args[1])
        elif verb in ("fsync", "fsyncdir"):
            fd = os.open(at, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        elif verb == "checkpoint":
            self.cli("checkpoint", "create", args[0], "--mount", self.mnt)
        elif verb == "restore":
            for attempt in range(40):  # refused while the kernel still releases a handle
                p = self.cli("restore", args[0], "--mount", self.mnt, check=False)
                if p.returncode == 0:
                    return
                if self.crashed.is_set() or self.daemon.poll() is not None:
                    break
                time.sleep(0.05)
            raise RuntimeError(f"restore exited {p.returncode}: {p.stderr[-300:]}")
        elif verb == "settle":
            time.sleep(int(self.case.header["coalesce-ms"]) / 1000 + 0.03)
        elif verb == "writeback":
            # The kernel may write dirty data back at any time; this makes it happen now.
            fd = os.open(self.disk, os.O_RDONLY)
            try:
                if ctypes.CDLL(None, use_errno=True).syncfs(fd):
                    raise OSError(ctypes.get_errno(), "syncfs")
            finally:
                os.close(fd)
        elif verb == "remount":
            self.unmount()
            self.mount("remount failed", self.case.header["failpoint"])
        else:
            raise ValueError(f"unknown operation {verb}")

    def tree(self, root):
        out = {}
        for base, dirs, files in os.walk(root, onerror=self.walk_error):
            for name in dirs + files:
                path = os.path.join(base, name)
                st = os.lstat(path)
                mode = stat.S_IMODE(st.st_mode)
                rel = os.path.relpath(path, root)
                if stat.S_ISDIR(st.st_mode):
                    out[rel] = ("d", mode)
                elif stat.S_ISREG(st.st_mode):
                    out[rel] = ("f", pathlib.Path(path).read_bytes(), mode)
                else:
                    out[rel] = ("other", mode)
        return out

    @staticmethod
    def walk_error(err):
        raise err

    def check_tree(self, model, root, when):
        found = model.violations(self.tree(root))
        if found:
            where = self.quarantined(model)
            raise Violation(found[0][0], f"{when}: " + "; ".join(d for _, d in found[:6]) + where)

    def quarantined(self, model):
        """Names expected contents that recovery moved aside: misplaced rather than destroyed."""
        wanted = {v[1] for states in model.versions.values() for v in states if v and v[0] == "f"}
        files = (p for p in (self.state / "lost+found").rglob("*") if p.is_file())
        kept = [f"{p.relative_to(self.state)} ({short(data)})" for p in files
                if (data := p.read_bytes()) and data in wanted]
        return "; in quarantine: " + ", ".join(sorted(kept)) if kept else "; nothing in quarantine"

    def workload(self, model):
        timer = None
        for op in self.case.ops:
            if self.crashed.is_set():
                break
            if op[0] == "crash-in":
                timer = threading.Timer(int(op[1]) / 1e6, self.crash)
                timer.start()
                continue
            if op[0] == "unmount":
                self.unmount()
                break
            if not model.possible(op):
                continue
            model.begin(op)
            try:
                self.run_op(op)
            except (OSError, RuntimeError, Violation, subprocess.TimeoutExpired) as err:
                for _ in range(100):  # a failpoint kills the daemon slightly before we notice
                    if self.crashed.is_set() or self.daemon.poll() == -signal.SIGKILL:
                        break
                    time.sleep(0.01)
                else:
                    kind = err.kind if isinstance(err, Violation) else f"{op[0]} failed"
                    raise Violation(kind, f"{' '.join(op)}: {err}") from err
                break
            # A syscall that returned was answered by a live daemon. The CLI is different: with the
            # daemon gone it works offline, so its success says nothing about the mounted state.
            if op[0] in ("checkpoint", "restore") and (
                    self.crashed.is_set() or self.daemon.poll() is not None):
                break
            model.done(op, self.args.mode)
        if timer:
            timer.join()

    def run(self):
        for path, spec in seed_files(self.case.header["scenario"]).items():
            (self.lower / path).parent.mkdir(parents=True, exist_ok=True)
            (self.lower / path).write_bytes(content(spec))
        for extra in (self.mnt, self.root / "run"):
            extra.mkdir()
        self.cli("init", "--lower", self.lower, "--state-dir", self.state, "--name", "crash")
        if self.case.header["format"]:
            self.cli("migrate", "--state-dir", self.state)
        model = Model(self.case.header["scenario"])
        self.mount("first mount failed")
        self.unmount()
        self.run_op(("writeback",))  # the starting state is durable by definition

        self.mount("first mount failed", self.case.header["failpoint"])
        self.workload(model)
        if not self.crashed.is_set():
            self.crash()
        self.kill()
        if self.args.mode == "powerloss":
            self.ask_driver("restore power")

        if self.case.header["recovery-crash-ms"]:
            self.spawn()
            time.sleep(int(self.case.header["recovery-crash-ms"]) / 1000)
            self.crash()
            self.kill()
            # The daemon may have died while its fusermount3 child was still mounting.
            for _ in range(10):
                time.sleep(0.01)
                self.detach()
            if self.args.mode == "powerloss":
                self.ask_driver("restore power")

        self.mount("workspace cannot be mounted")
        self.check_tree(model, self.mnt, "after recovery")
        first = self.tree(self.mnt)
        known = {c["name"] for c in json.loads(
            self.cli("checkpoint", "list", "--mount", self.mnt, "--json").stdout)}
        if missing := set(model.checkpoints) - known:
            raise Violation("checkpoint lost", ", ".join(sorted(missing)))
        try:
            self.write("probe", os.O_EXCL, b"probe", True)
        except OSError as err:
            raise Violation("not writable after recovery", str(err)) from err
        first["probe"] = ("f", b"probe", 0o644)
        self.unmount()
        self.fsck()
        if self.tree(self.lower) != first:
            raise Violation("lower differs from mount", self.changed(first, self.tree(self.lower)))
        if self.case.header["format"]:
            for leftover in self.state.glob("meta.db*"):
                leftover.unlink()
        self.mount("second mount failed")
        if (again := self.tree(self.mnt)) != first:
            raise Violation("changed by a clean remount", self.changed(first, again))
        self.unmount()
        if self.case.header["format"]:
            self.fsck()

    @staticmethod
    def changed(a, b):
        return "; ".join(f"{p}: {show(a.get(p))} -> {show(b.get(p))}"
                         for p in sorted(set(a) | set(b)) if a.get(p) != b.get(p))

    def fsck(self):
        p = self.cli("fsck", "--state-dir", self.state, "--check-only", "--verify-content", "--json",
                     check=False)
        try:
            r = json.loads(p.stdout)
        except ValueError:
            raise Violation("fsck failed", p.stderr[-300:]) from None
        drift = r["lower_sync"]["drifted_paths"]
        if not r["ok"] or drift or r["dangling_refs"]:
            raise Violation("fsck inconsistent", f"ok={r['ok']} drifted={drift} "
                            f"dangling={r['dangling_refs']} errors={r['errors']} {r['warnings']}")


def worker_main(args):
    os.umask(0o022)
    trace = open(pathlib.Path(args.case_dir) / "worker.trace", "w")
    faulthandler.register(signal.SIGUSR1, file=trace)
    worker = Worker(Case.parse(pathlib.Path(args.worker).read_text()), args)
    result = {"result": "ok"}
    try:
        worker.run()
    except Violation as v:
        result = {"result": "violation", "kind": v.kind, "detail": v.detail}
    except Exception as err:  # reported as a setup error, never as a pass
        result = {"result": "error", "detail": f"{type(err).__name__}: {err}"}
    finally:
        worker.kill()
    print(json.dumps(result), flush=True)


# ---------------------------------------------------------------------------- driver

class Driver:
    def __init__(self, args):
        self.args = args
        self.work = pathlib.Path(__file__).parent
        self.counter = iter(range(1 << 30))
        self.user = None
        if os.geteuid() == 0:
            self.user = pwd.getpwnam(args.run_as or os.environ.get("SUDO_USER") or "nobody")
        self.preload = self.build_shim() if args.plant else ""

    def build_shim(self):
        src, lib = self.work / "shim.c", self.work / "shim.so"
        src.write_text("int fsync(int fd){(void)fd;return 0;}\n"
                       "int fdatasync(int fd){(void)fd;return 0;}\n")
        subprocess.run(["cc", "-shared", "-fPIC", "-o", lib, src], check=True)
        return str(lib)

    @staticmethod
    def root_cmd(*cmd):
        subprocess.run([str(c) for c in cmd], check=True, capture_output=True, text=True)

    def attach(self, image, disk):
        # The long commit interval keeps the journal from flushing by itself during a case.
        strict = ",noauto_da_alloc" if self.args.strict_ext4 else ""
        self.root_cmd("mount", "-o", f"loop,commit=600{strict}", image, disk)

    @staticmethod
    def cut_power(disk):
        fd = os.open(disk, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.ioctl(fd, EXT4_IOC_SHUTDOWN, struct.pack("I", SHUTDOWN_NO_LOG_FLUSH))
        finally:
            os.close(fd)

    def abort_fuse(self, connection):
        control = pathlib.Path("/sys/fs/fuse/connections")
        if os.geteuid() == 0 and not any(control.iterdir()):
            self.root_cmd("mount", "-t", "fusectl", "none", control)
        (control / connection / "abort").write_text("1")

    def reattach(self, image, disk):
        for _ in range(100):
            if subprocess.run(["umount", str(disk)], capture_output=True).returncode == 0:
                break
            time.sleep(0.02)
        else:
            holders = subprocess.run(["fuser", "-vm", str(disk)], capture_output=True, text=True)
            raise RuntimeError(f"cannot unmount {disk}: {holders.stderr}")
        self.attach(image, disk)

    def run_case(self, case, mode):
        """Returns None, or (kind, detail) of the first violated invariant."""
        root = self.work / f"case-{next(self.counter)}"
        disk, image = root / "disk", root / "disk.img"
        disk.mkdir(parents=True)
        (root / "case.txt").write_text(str(case))
        loop = mode == "powerloss"
        proc = None
        try:
            if loop:
                size = "1500M" if case.header["scenario"] == "big" else "128M"
                self.root_cmd("truncate", "-s", size, image)
                self.root_cmd("mkfs.ext4", "-q", "-F", "-E", "lazy_itable_init=1", image)
                self.attach(image, disk)
            if self.user:
                for d in (root, disk):
                    os.chown(d, self.user.pw_uid, self.user.pw_gid)
            as_user = {}
            if self.user:
                as_user = {"user": self.user.pw_uid, "group": self.user.pw_gid, "extra_groups": []}
            # start_new_session: writes must not be attributed to whatever agent runs this script.
            proc = subprocess.Popen(
                [sys.executable, "-I", __file__, "--worker", root / "case.txt", "--mode", mode,
                 "--case-dir", root, "--bin", self.work / "epochfs", "--preload", self.preload],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, cwd="/",
                start_new_session=True, **as_user)
            stuck = []

            def give_up():
                stuck.append(self.describe_hang(proc, root))
                os.killpg(proc.pid, signal.SIGKILL)

            timer = threading.Timer(CASE_TIMEOUT, give_up)
            timer.start()
            try:
                for line in proc.stdout:
                    msg = json.loads(line)
                    if "request" not in msg:
                        if msg["result"] == "error":
                            raise RuntimeError(f"SETUP: {msg['detail']}\n{case}")
                        return None if msg["result"] == "ok" else (msg["kind"], msg["detail"])
                    if msg["request"].startswith("abort"):
                        self.abort_fuse(msg["request"].split()[1])
                    elif msg["request"] == "cut power":
                        self.cut_power(disk)
                    else:
                        self.reattach(image, disk)
                    proc.stdin.write("ok\n")
                    proc.stdin.flush()
                if not stuck:
                    raise RuntimeError(f"SETUP: worker died without a result\n{case}")
                return ("hang", f"no result within {CASE_TIMEOUT} s\n{stuck[0]}")
            finally:
                timer.cancel()
        finally:
            if proc:
                if sys.exc_info()[0]:  # the worker may be waiting for a reply that never comes
                    os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
                proc.stdin.close()
                proc.stdout.close()
            subprocess.run(["fusermount3", "-uz", str(root / "mnt")], capture_output=True)
            if loop:
                subprocess.run(["umount", "-l", str(disk)], capture_output=True)
            shutil.rmtree(root, ignore_errors=True)

    @staticmethod
    def describe_hang(proc, root):
        """Where the worker is stuck, and what the kernel says about the daemon's threads."""
        os.kill(proc.pid, signal.SIGUSR1)
        time.sleep(0.5)
        lines = (root / "worker.trace").read_text().splitlines()
        for stat_file in pathlib.Path("/proc").glob("[0-9]*/stat"):
            try:
                if os.getpgid(int(stat_file.parent.name)) != proc.pid:
                    continue
                for task in (stat_file.parent / "task").iterdir():
                    name = (task / "comm").read_text().strip()
                    lines.append(f"  {name}: {(task / 'wchan').read_text()}")
            except OSError:
                continue
        return "\n".join(lines)

    def shrink(self, case, mode, kind):
        """Removes operations while the same kind of violation still occurs."""
        deadline = time.monotonic() + SHRINK_SECONDS
        hits = sum((self.run_case(case, mode) or ("",))[0] == kind for _ in range(3))
        if not hits:
            return case, None
        tries = 1 if hits == 3 else 4

        def fails(candidate):
            for _ in range(tries):
                if time.monotonic() > deadline:
                    return None
                found = self.run_case(candidate, mode)
                if found and found[0] == kind:
                    return found
            return None

        best = None
        for key in ("recovery-crash-ms", "failpoint"):
            if case.header[key]:
                candidate = Case({**case.header, key: ""}, case.ops)
                if found := fails(candidate):
                    case, best = candidate, found
        chunk = max(1, len(case.ops) // 2)
        while True:
            start, removed = 0, False
            while start < len(case.ops):
                candidate = Case(case.header, case.ops[:start] + case.ops[start + chunk:])
                if found := fails(candidate):
                    case, best, removed = candidate, found, True
                else:
                    start += chunk
            if chunk == 1 and not removed or time.monotonic() > deadline:
                return case, best
            chunk = max(1, chunk // 2)

    def matrix(self, mode, cases):
        """Runs `cases` = [(label, Case)]; returns {kind: [(label, case, detail)]}."""
        jobs = self.args.jobs or (2 if self.args.scenario == "big" else 4)
        failures = collections.defaultdict(list)
        with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
            for (label, case), found in zip(cases, pool.map(lambda c: self.run_case(c[1], mode), cases)):
                if found:
                    failures[found[0]].append((label, case, found[1]))
        return failures

    def report(self, mode, total, failures, seconds):
        print(f"{mode}: {total} cases, {sum(map(len, failures.values()))} failed, {seconds:.1f} s")
        out = pathlib.Path(self.args.output)
        with concurrent.futures.ThreadPoolExecutor(self.args.jobs or 4) as pool:
            work = {k: pool.submit(self.shrink, v[0][1], mode, k)
                    for k, v in failures.items() if not self.args.no_shrink}
        groups = []
        strict = " --strict-ext4" if self.args.strict_ext4 and mode == "powerloss" else ""
        for kind, items in failures.items():
            label, case, detail = items[0]
            note = ""
            if kind in work:
                case, found = work[kind].result()
                if found:
                    detail = found[1]
                else:
                    note = " (not shrunk: timing-dependent or already minimal)"
            path = out / f"{mode}-{kind.replace(' ', '-')}-{label}.case"
            path.write_text(f"# {mode}: {kind}\n{case}")
            labels = [i[0] for i in items]
            print(f"\n[{kind}] {len(items)} of {total}, seeds {labels[:12]}{note}\n  {detail}\n"
                  f"  replay: --mode {mode}{strict} --replay {path}")
            print("".join(f"    {line}\n" for line in str(case).splitlines()), end="")
            groups.append({"kind": kind, "count": len(items), "seeds": labels, "detail": detail,
                           "case": str(case)})
        return {"mode": mode, "cases": total, "seconds": round(seconds, 1), "failures": groups}

    def run(self):
        args = self.args
        modes = ["sigkill", "powerloss"] if args.mode == "both" else [args.mode]
        if args.replay:
            cases = [("replay", Case.parse(pathlib.Path(args.replay).read_text()))]
        else:
            seeds = range(args.seed, args.seed + args.cases)
            cases = [(str(s), generate(s, args.scenario, args.format)) for s in seeds]
        results = []
        for mode in modes:
            start = time.monotonic()
            failures = self.matrix(mode, cases)
            results.append(self.report(mode, len(cases), failures, time.monotonic() - start))
        summary = {"scenario": args.scenario, "first_seed": args.seed, "plant": args.plant,
                   "strict_ext4": args.strict_ext4,
                   "results": results}
        out = pathlib.Path(args.output) / "crash_matrix_report.json"
        out.write_text(json.dumps(summary, indent=2) + "\n")
        print(f"\nreport: {out}")
        return any(r["failures"] for r in results)

    def self_test(self):
        """A daemon that never fsyncs must be caught by power loss."""
        cases = [(str(s), generate(s, "small")) for s in range(1, 41)]
        failures = self.matrix("powerloss", cases)
        n = sum(map(len, failures.values()))
        print(f"self-test: planted drop-fsync found in {n} of {len(cases)} power-loss cases: "
              + ", ".join(f"{k} x{len(v)}" for k, v in failures.items()))
        return n == 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("sigkill", "powerloss", "both"), default="sigkill")
    ap.add_argument("--format", choices=("2", "3"), default="2")
    ap.add_argument("--cases", type=int, default=100)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--scenario", choices=("small", "big"), default="small")
    ap.add_argument("--jobs", type=int, default=0)
    ap.add_argument("--replay")
    ap.add_argument("--no-shrink", action="store_true")
    ap.add_argument("--plant", choices=("drop-fsync",), default="")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--run-as")
    ap.add_argument("--strict-ext4", action="store_true")
    ap.add_argument("--output")
    for internal in ("--worker", "--case-dir", "--bin", "--preload"):
        ap.add_argument(internal, default="", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.worker:
        worker_main(args)
        return 0
    if args.self_test:
        args.mode, args.plant = "powerloss", "drop-fsync"
    if args.mode != "sigkill" and os.geteuid() != 0:
        print("error: power-loss mode mounts a loop device and needs root (use sudo)", file=sys.stderr)
        return 2
    if not os.access("/dev/fuse", os.R_OK | os.W_OK) or not shutil.which("fusermount3"):
        print("error: /dev/fuse and fusermount3 are required", file=sys.stderr)
        return 2
    driver = Driver(args)
    try:
        return int(driver.self_test() if args.self_test else driver.run())
    except (RuntimeError, subprocess.CalledProcessError, KeyError) as err:
        print(f"error: {err} {getattr(err, 'stderr', '') or ''}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
PYEOF

python3 -I "$WORKDIR/crash_matrix.py" --output "$OUTPUT" "${PASS_ARGS[@]}"
