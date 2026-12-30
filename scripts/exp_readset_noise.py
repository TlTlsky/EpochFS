#!/usr/bin/env python3
"""S3-1: measure how noisy a ReadSet is when it is used to validate merges.

Linux only, needs root (fanotify permission events), /dev/fuse and a release build.

  setup    create one EpochFS workspace per task from a base git repo and mount it
  monitor  log every open(2) on the mounts with the calling process (source ground truth)
  collect  export ReadSet, history and the task's patch, then unmount
  merge    merge every pair of patches and run the project's checks on the result
  inject   per task, rename a symbol its patch uses, to measure missed stale premises
  behave   click only: change the behaviour of a function its new tests execute
  analyze  apply filter rules to the collected data and print the report tables

Base repos are expected at the paths in BASES. Set core.checkstat=default and core.trustctime=true
in them if the machine overrides git's defaults, otherwise `git status` reads no file content.

The agents themselves are started by hand (or by an agent harness) between `monitor` and
`collect`; this script never launches one.
"""

from __future__ import annotations

import argparse
import ast
import ctypes
import json
import math
import os
import random
import re
import shutil
import struct
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
EPOCHFS = os.environ.get("EPOCHFS_BIN", str(REPO / "target/release/epochfs"))
MONITOR_SESSION = "exp-monitor"


def sh(cmd, cwd=None, check=True, timeout=None, env=None):
    r = subprocess.run(cmd, cwd=cwd, text=True, capture_output=True, timeout=timeout,
                       env=env, errors="replace")
    if check and r.returncode:
        raise RuntimeError(f"{cmd} -> {r.returncode}\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r


# --------------------------------------------------------------------------- setup / collect


def cmd_setup(a):
    """Each task gets a private copy of the same base, so tasks cannot see each other."""
    root, mnt = Path(a.root), Path(a.mounts)
    for task in a.tasks:
        d = root / task
        if d.exists():
            sys.exit(f"{d} already exists")
        d.mkdir(parents=True)
        sh(["cp", "-a", a.base, str(d / "lower")])
        m = mnt / task
        m.mkdir(parents=True, exist_ok=True)
        log = open(d / "daemon.log", "w")
        clean = {"PATH": os.environ["PATH"], "HOME": os.environ.get("HOME", "/root"),
                 "XDG_RUNTIME_DIR": os.environ.get("XDG_RUNTIME_DIR", "/tmp")}
        sh([EPOCHFS, "init", "--lower", str(d / "lower"), "--state-dir", str(d / "state")], env=clean)
        subprocess.Popen([EPOCHFS, "mount", "--lower", str(d / "lower"), "--state-dir", str(d / "state"),
                          "--mountpoint", str(m), "--ready-file", str(d / "ready")],
                         stdout=log, stderr=log, env=clean, start_new_session=True)
        for _ in range(300):
            if (d / "ready").exists():
                break
            time.sleep(0.05)
        else:
            sys.exit(f"{task}: mount not ready, see {d}/daemon.log")
        print(f"{task} {m}")


def cmd_collect(a):
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for task in a.tasks:
        d, m = Path(a.root) / task, Path(a.mounts) / task
        rs = sh([EPOCHFS, "readset", "show", "--state-dir", str(d / "state"), "--all-versions", "--json"]).stdout
        hist = sh([EPOCHFS, "history", "--state-dir", str(d / "state"), "--limit", "100000", "--json"]).stdout
        sh([EPOCHFS, "unmount", "--mountpoint", str(m)], check=False)
        for _ in range(100):
            if not os.path.ismount(m):
                break
            time.sleep(0.1)
        lower = d / "lower"
        sh(["git", "add", "-A"], cwd=lower)
        patch = sh(["git", "diff", "--cached", "--binary", "HEAD"], cwd=lower).stdout
        (out / f"{task}.patch").write_text(patch)
        (out / f"{task}.readset.json").write_text(rs)
        (out / f"{task}.history.json").write_text(hist)
        files = sh(["git", "diff", "--cached", "--name-only", "HEAD"], cwd=lower).stdout.split()
        print(task, "readset rows", len(json.loads(rs)), "changed", files)


# --------------------------------------------------------------------------- monitor

FAN_OPEN_PERM = 0x00010000
FAN_CLASS_CONTENT, FAN_CLOEXEC = 0x4, 0x1
FAN_UNLIMITED_QUEUE, FAN_UNLIMITED_MARKS = 0x10, 0x20
FAN_MARK_ADD, FAN_MARK_MOUNT = 0x1, 0x10
FAN_ALLOW = 1
META = struct.Struct("=IBBHQii")


def proc_info(pid):
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            raw = f.read().decode(errors="replace")
        comm = raw[raw.index("(") + 1: raw.rindex(")")]
        ppid = int(raw[raw.rindex(")") + 2:].split()[1])
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            cmd = f.read(4000).replace(b"\0", b" ").decode(errors="replace").strip()
        return comm, ppid, cmd
    except (OSError, ValueError):
        return "?", 0, ""


def cmd_monitor(a):
    """Permission events block the opener until we answer, so short-lived processes are still
    alive when /proc is read. Run under `epochfs run --session exp-monitor`: the kernel opens
    each file once more for us, and those opens must be told apart in the ReadSet."""
    libc = ctypes.CDLL(None, use_errno=True)
    fan = libc.fanotify_init(FAN_CLASS_CONTENT | FAN_CLOEXEC | FAN_UNLIMITED_QUEUE | FAN_UNLIMITED_MARKS,
                             os.O_RDONLY | os.O_LARGEFILE | os.O_CLOEXEC)
    if fan < 0:
        sys.exit(f"fanotify_init: {os.strerror(ctypes.get_errno())}")
    mounts = [Path(a.mounts) / t for t in a.tasks]
    for m in mounts:
        if not os.path.ismount(m):
            sys.exit(f"{m} is not a mount")
        rc = libc.fanotify_mark(fan, FAN_MARK_ADD | FAN_MARK_MOUNT, ctypes.c_uint64(FAN_OPEN_PERM),
                                -100, str(m).encode())
        if rc:
            sys.exit(f"fanotify_mark {m}: {os.strerror(ctypes.get_errno())}")
    me = os.getpid()
    prefix = str(Path(a.mounts)) + "/"
    print("monitor ready", flush=True)
    with open(a.log, "a", buffering=1) as log:
        while True:
            buf = os.read(fan, 65536)
            off = 0
            while off < len(buf):
                size, _v, _r, _ml, _mask, fd, pid = META.unpack_from(buf, off)
                off += size
                if fd < 0:
                    continue
                try:
                    path = os.readlink(f"/proc/self/fd/{fd}")
                    rel = path[len(prefix):] if path.startswith(prefix) else path
                    task, _, name = rel.partition("/")
                    if pid != me and not name.startswith(".git/"):
                        comm, ppid, cmd = proc_info(pid)
                        chain, p = [], ppid
                        for _ in range(4):
                            if p <= 1:
                                break
                            c, pp, cl = proc_info(p)
                            chain.append([c, cl[:600]])
                            p = pp
                        log.write(json.dumps({"t": time.time_ns(), "task": task, "path": name, "pid": pid,
                                              "comm": comm, "cmd": cmd[:1500], "chain": chain}) + "\n")
                finally:
                    os.write(fan, struct.pack("=iI", fd, FAN_ALLOW))
                    os.close(fd)


# --------------------------------------------------------------------------- merge / inject

BASES = {"click": "/exp/base/click", "epochfs": "/exp/base/epochfs"}
GIT_ID = ["-c", "user.name=exp", "-c", "user.email=exp@localhost"]
# Test selection per EpochFS task: the suite takes minutes, so each pair runs only the tests its
# two tasks added or changed. Click pairs run the whole suite.
RUST_TESTS = {
    "epochfs-01": [["-p", "epochfs-cli", "--bin", "epochfs", "offline_"]],
    "epochfs-02": [["-p", "epochfs-cli", "--test", "readset_claims", "handoff"]],
    "epochfs-03": [["-p", "epochfs-core", "--test", "gc_purge"]],
    "epochfs-04": [["-p", "epochfs-linux", "--test", "write_interception", "rdonly_o_trunc"]],
    "epochfs-05": [["-p", "epochfs-cli", "--test", "ui_workbench", "host"]],
    "epochfs-06": [["-p", "epochfs-core", "--test", "recovery_fsck"], ["-p", "epochfs-cli", "--bin", "epochfs", "fsck"]],
    "epochfs-07": [["-p", "epochfs-core", "--lib", "version::"]],
    "epochfs-08": [["-p", "epochfs-core", "--test", "readset_claims"]],
}


def project(task):
    return task.split("-")[0]


def fresh(base, where):
    shutil.rmtree(where, ignore_errors=True)
    sh(["git", "clone", "-q", "--shared", base, str(where)])
    # Every click task adds a line to the same new changelog section; a real team would keep both.
    (Path(where) / ".git/info/attributes").write_text("CHANGES.rst merge=union\n")
    return Path(where)


def commit_patch(wt, branch, patch):
    sh(["git", "checkout", "-q", "-B", branch, "origin/main"], cwd=wt)
    if patch:
        subprocess.run(["git", "apply", "--index", "-"], cwd=wt, input=patch, text=True, check=True)
    sh(["git", *GIT_ID, "commit", "-q", "--allow-empty", "-am", branch], cwd=wt)


def merge(wt, a, b):
    """Returns the conflicting paths of merging b into a ([] when the text merge is clean)."""
    sh(["git", "checkout", "-q", "-B", "merged", a], cwd=wt)
    r = sh(["git", *GIT_ID, "merge", "-q", "--no-edit", b], cwd=wt, check=False)
    if r.returncode == 0:
        return []
    files = sh(["git", "diff", "--name-only", "--diff-filter=U"], cwd=wt).stdout.split()
    sh(["git", "merge", "--abort"], cwd=wt)
    return files


def run_checks(wt, tasks, target=None, check_only=False):
    """Returns (ok, tail of output)."""
    if project(tasks[0]) == "click":
        env = {**os.environ, "PYTHONPATH": "src", "PYTHONDONTWRITEBYTECODE": "1"}
        r = sh([sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", "tests"], cwd=wt,
               check=False, env=env, timeout=300)
        return r.returncode == 0, r.stdout[-600:]
    env = {k: v for k, v in os.environ.items() if not k.startswith("CLAUDE")}
    env["CARGO_TARGET_DIR"] = str(target)
    cmds = [["cargo", "check", "--offline", "-q", "--workspace", "--all-targets"]]
    if not check_only:
        cmds = [["cargo", "test", "--offline", "-q", *sel] for t in tasks for sel in RUST_TESTS[t]]
    for c in cmds:
        r = sh(c, cwd=wt, check=False, env=env, timeout=900)
        if r.returncode:
            return False, (" ".join(c) + "\n" + r.stdout[-900:] + r.stderr[-900:])
        if c[1] == "test" and not re.search(r"\b[1-9]\d* passed", r.stdout):
            return False, " ".join(c) + ": no test ran"
    return True, ""


def cmd_merge(a):
    """Every task alone (control), then every pair. Writes one JSON line per run."""
    data = Path(a.data)
    todo = [(t,) for t in a.tasks]
    todo += [(x, y) for i, x in enumerate(a.tasks) for y in a.tasks[i + 1:]]
    todo = [p for i, p in enumerate(todo) if i % a.shards == a.shard]
    wt = Path(a.work) / f"m{project(a.tasks[0])}{a.shard}"
    with open(a.log, "a", buffering=1) as log:
        for p in todo:
            fresh(BASES[project(p[0])], wt)
            for t in p:
                commit_patch(wt, t, (data / f"{t}.patch").read_text())
            conflict = merge(wt, p[0], p[1]) if len(p) == 2 else []
            row = {"tasks": p, "text_conflict": conflict}
            if not conflict:
                row["ok"], row["detail"] = run_checks(wt, p, a.target)
            log.write(json.dumps(row) + "\n")


DEF = {"click": re.compile(r"^\s*(?:async\s+)?(?:def|class)\s+(\w+)|^(\w+)\s*(?::[^=]+)?="),
       "epochfs": re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+|async\s+|unsafe\s+)*"
                             r"(?:fn|struct|enum|trait|type|const|static|mod)\s+(\w+)")}
SRC = {"click": ".py", "epochfs": ".rs"}


def defs_in(proj, text):
    """[(line number, indent, name)] of definitions, in file order."""
    out = []
    for i, line in enumerate(text.splitlines(), 1):
        m = DEF[proj].match(line)
        if m:
            out.append((i, len(line) - len(line.lstrip()), next(g for g in m.groups() if g)))
    return out


def enclosing(spots, lineno):
    """Names of the definitions around a line: innermost first, then its outer ones."""
    names, limit = [], None
    for ln, ind, name in reversed(spots):
        if ln <= lineno and (limit is None or ind < limit):
            names.append(name)
            limit = ind
            if ind == 0:
                break
    return names


def base_files(proj):
    names = sh(["git", "ls-files"], cwd=BASES[proj]).stdout.splitlines()
    return {n: (Path(BASES[proj]) / n).read_text(errors="replace") for n in names if n.endswith(SRC[proj])}


def parse_patch(proj, patch, files):
    """file -> added lines, symbols whose body the hunks touch, and identifiers the patch retires"""
    out, cur, old, spots = {}, None, 0, []
    for line in patch.splitlines():
        if line.startswith("diff --git "):
            name = line.split(" b/", 1)[1]
            cur = out[name] = {"added": "", "removed": "", "symbols": set()}
            spots = defs_in(proj, files.get(name, ""))
        elif cur is None or line.startswith(("--- ", "+++ ", "index ", "new file", "deleted file")):
            continue
        elif line.startswith("@@"):
            old = int(re.match(r"@@ -(\d+)", line).group(1))
        elif line[:1] in ("+", "-", " "):
            if line[0] != " ":
                cur["symbols"].update(enclosing(spots, old if line[0] == "-" else old - 1))
                m = DEF[proj].match(line[1:])
                if m:
                    cur["symbols"].add(next(g for g in m.groups() if g))
            if line[0] == "+":
                cur["added"] += line[1:] + "\n"
            else:
                if line[0] == "-":
                    cur["removed"] += line[1:] + "\n"
                old += 1
    for name, p in out.items():
        # Retired: named on a removed line and nowhere in the lines that replace it.
        p["retired"] = idents(p["removed"]) - idents(p["added"])
    return out


def idents(text):
    return set(re.findall(r"[A-Za-z_]\w{3,}", text))


def cmd_inject(a):
    """For symbols that a task's added lines use, play a teammate who renames the symbol across the
    base. Keep the case only if base+rename still passes, the text merge is clean, and the merged
    checks fail: that is a stale premise the text merge cannot see."""
    data = Path(a.data)
    with open(a.log, "a", buffering=1) as log:
        for task in [t for i, t in enumerate(a.tasks) if i % a.shards == a.shard]:
            proj = project(task)
            files = base_files(proj)
            where = {}
            for f, text in files.items():
                for _, _, n in defs_in(proj, text):
                    where.setdefault(n, set()).add(f)
            patch = (data / f"{task}.patch").read_text()
            mine = parse_patch(proj, patch, files)
            used = idents("\n".join(p["added"] for f, p in mine.items() if f.endswith(SRC[proj])))
            own = set()
            for p in mine.values():
                own |= {n for _, _, n in defs_in(proj, p["added"])}
            cands = sorted(n for n in used - own if len(where.get(n, ())) == 1 and len(n) > 4)
            # Symbols from files the task did not edit first: those are what a text merge never sees.
            cands.sort(key=lambda n: (next(iter(where[n])) in mine, n))
            kept = 0
            wt = Path(a.work) / f"i{proj}{a.shard}"
            for name in cands[: a.tries]:
                if kept >= a.keep:
                    break
                home = next(iter(where[name]))
                fresh(BASES[proj], wt)
                sh(["git", "checkout", "-q", "-B", "rename", "origin/main"], cwd=wt)
                for f, text in files.items():
                    new = re.sub(rf"\b{re.escape(name)}\b", name + "_renamed", text)
                    if new != text:
                        (wt / f).write_text(new)
                sh(["git", *GIT_ID, "commit", "-qam", "rename"], cwd=wt)
                changed = sh(["git", "diff", "--name-only", "origin/main", "rename"], cwd=wt).stdout.split()
                row = {"task": task, "symbol": name, "home": home, "home_edited_by_task": home in mine,
                       "changed": changed}
                ok, _ = run_checks(wt, [task], a.target, check_only=True)
                if not ok:
                    row["result"] = "rename alone breaks base"
                else:
                    commit_patch(wt, task, patch)
                    if merge(wt, "rename", task):
                        row["result"] = "text conflict"
                    else:
                        ok, _ = run_checks(wt, [task], a.target, check_only=True)
                        row["result"] = "merged passes" if ok else "stale premise"
                        kept += not ok
                log.write(json.dumps(row) + "\n")


TRACER = """
import sys, os, json, pytest
seen = set()
@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item):
    root = os.path.realpath('src') + os.sep
    def prof(frame, event, arg):
        if event == 'call':
            f = os.path.realpath(frame.f_code.co_filename)
            if f.startswith(root):
                seen.add(('src/' + f[len(root):], frame.f_code.co_name, frame.f_code.co_firstlineno))
    sys.setprofile(prof)
    yield
    sys.setprofile(None)
def pytest_sessionfinish():
    json.dump(sorted(seen), open(os.environ['TRACE_OUT'], 'w'))
"""


def cmd_behave(a):
    """click only: change the behaviour (not the name) of a function that the task's own new tests
    execute, chosen at random and regardless of whether the task's patch mentions it. Keep the case
    if the text merge is clean and the task's new tests now fail."""
    data, rng = Path(a.data), random.Random(20261230)
    files = base_files("click")
    counts = {}
    for f, text in files.items():
        for _, _, n in defs_in("click", text):
            counts[n] = counts.get(n, 0) + 1
    plug = Path(a.work) / "plug"
    plug.mkdir(parents=True, exist_ok=True)
    (plug / "exp_tracer.py").write_text(TRACER)
    env = {**os.environ, "PYTHONPATH": f"src:{plug}", "PYTHONDONTWRITEBYTECODE": "1", "TRACE_OUT": str(plug / "trace.json")}
    wt = Path(a.work) / "b"
    with open(a.log, "a", buffering=1) as log:
        for task in a.tasks:
            patch = (data / f"{task}.patch").read_text()
            mine = parse_patch("click", patch, files)
            tests = sorted({t for p in mine.values() for t in re.findall(r"def (test_\w+)", p["added"])})
            tfiles = [f for f in mine if f.startswith("tests/") and "def test_" in mine[f]["added"]]
            cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *tfiles, "-k", " or ".join(tests)]
            fresh(BASES["click"], wt)
            commit_patch(wt, task, patch)
            r = sh([*cmd, "-p", "exp_tracer"], cwd=wt, env=env, check=False)
            if r.returncode or not tests:
                log.write(json.dumps({"task": task, "result": "no usable new tests", "detail": r.stdout[-300:]}) + "\n")
                continue
            touched = {s for p in mine.values() for s in p["symbols"]}
            cands = sorted({(f, n) for f, n, _ in json.load(open(plug / "trace.json"))
                            if counts.get(n) == 1 and n not in touched})
            rng.shuffle(cands)
            kept = 0
            for f, n in cands[:16]:
                if kept == a.keep:
                    break
                sh(["git", "checkout", "-q", "-B", "change", "origin/main"], cwd=wt)
                node = next((x for x in ast.walk(ast.parse(files[f])) if isinstance(x, ast.FunctionDef) and x.name == n), None)
                if node is None:
                    continue
                body = node.body[1] if ast.get_docstring(node) and len(node.body) > 1 else node.body[0]
                lines = files[f].splitlines()
                at = min([body.lineno] + [d.lineno for d in getattr(body, "decorator_list", [])]) - 1
                lines.insert(at, " " * body.col_offset + "raise RuntimeError('behaviour changed')")
                (wt / f).write_text("\n".join(lines) + "\n")
                sh(["git", *GIT_ID, "commit", "-qam", "change"], cwd=wt)
                spots = defs_in("click", files[f])
                row = {"task": task, "symbol": n, "home": f, "home_edited_by_task": f in mine, "changed": [f],
                       "touched": sorted(set(enclosing(spots, body.lineno)) | {n})}
                if merge(wt, "change", task):
                    row["result"] = "text conflict"
                else:
                    ok = sh(cmd, cwd=wt, env=env, check=False).returncode == 0
                    row["result"] = "merged passes" if ok else "stale premise"
                    kept += not ok
                log.write(json.dumps(row) + "\n")


# --------------------------------------------------------------------------- analyze

TOOLING = re.compile(r"pytest|mypy|\bruff\b|flake8|rustfmt|rustc|/cargo\b|\bcargo |clippy")


def load_opens(data):
    """task -> list of opens with a source label. Labels need the full command line and the number
    of files one process opened, neither of which the product's ReadSet keeps."""
    by_task, per_pid = {}, {}
    for line in open(Path(data) / "opens.jsonl"):
        e = json.loads(line)
        by_task.setdefault(e["task"], []).append(e)
        per_pid.setdefault((e["task"], e["pid"], e["cmd"]), set()).add(e["path"])
    for evs in by_task.values():
        for e in evs:
            n = len(per_pid[(e["task"], e["pid"], e["cmd"])])
            around = e["cmd"][:300] + " " + " ".join(c[1][:300] for c in e["chain"] if c[0] not in ("bash", "sh", "claude"))
            if e["comm"] == "git":
                e["src"] = "git"
            elif re.match(r"(ugrep|rg|grep)\b", e["cmd"]):
                e["src"] = "search" if n > 3 else "view"
            elif TOOLING.search(around):
                e["src"] = "tooling"
            elif e["comm"].startswith("python"):
                e["src"] = "tooling" if n > 6 else "view"   # imports the package, or edits a few files
            else:
                e["src"] = "view"
    return by_task


def pct(n, d):
    return f"{n}/{d} ({100 * n / d:.0f}%)" if d else "0/0"


def interface_of(proj, patch, before, after):
    """What callers of a changed file can notice by name: definitions whose own line changed, and
    identifiers that no longer occur anywhere in the file."""
    out = idents(before) - idents(after)
    new_lines = set(after.splitlines())
    lines = before.splitlines()
    for ln, _, name in defs_in(proj, before):
        if lines[ln - 1] not in new_lines:
            out.add(name)
    return out


def cmd_analyze(a):
    data = Path(a.data)
    rows = lambda n: [json.loads(x) for x in open(data / n)] if (data / n).exists() else []
    merges = rows("merge-click.jsonl") + rows("merge-epochfs.jsonl")
    renamed = [x for x in rows("inject-click.jsonl") + rows("inject-epochfs.jsonl") if x["result"] == "stale premise"]
    behaved = [x for x in rows("behave-click.jsonl") if x["result"] == "stale premise"]
    opens = load_opens(data)
    files = {p: base_files(p) for p in BASES}
    tracked = {p: set(sh(["git", "ls-files"], cwd=BASES[p]).stdout.splitlines()) for p in BASES}
    T = {}
    for t, evs in sorted(opens.items()):
        proj = project(t)
        raw = (data / f"{t}.patch").read_text()
        patch = parse_patch(proj, raw, files[proj])
        wt = fresh(BASES[proj], Path(a.work) / "an")
        commit_patch(wt, t, raw)
        for f, p in patch.items():
            code = f in files[proj]
            p["interface"] = interface_of(proj, p, files[proj][f], (wt / f).read_text()) if code else set()
        rs = [r for r in json.loads((data / f"{t}.readset.json").read_text()) if r["session_id"] != MONITOR_SESSION]
        src, first = {}, {}
        for e in evs:
            if e["path"] in tracked[proj]:
                src.setdefault(e["path"], set()).add(e["src"])
        for r in sorted(rs, key=lambda r: r["last_read_ns"]):
            first.setdefault(r["rel_path"], r["last_tool_name"])
        T[t] = {"patch": patch, "changed": set(patch), "stored": {r["rel_path"] for r in rs} & tracked[proj], "src": src,
                "toolname": {p for p, n in first.items() if n != "git" and p in tracked[proj]},
                "used": idents("\n".join(p["added"] for f, p in patch.items() if f.endswith(SRC[proj])))}

    def seen(t, *kinds):
        return {p for p, s in T[t]["src"].items() if s & set(kinds)}

    sets = {
        "全部 ReadSet": lambda t: T[t]["stored"],
        "去 git": lambda t: seen(t, "search", "tooling", "view"),
        "去 git、搜索": lambda t: seen(t, "tooling", "view"),
        "去 git、编译测试": lambda t: seen(t, "search", "view"),
        "只留直接查看": lambda t: seen(t, "view"),
        "只留直接查看,去掉自己改过的": lambda t: seen(t, "view") - T[t]["changed"],
        "按现有 last_tool_name 去 git": lambda t: T[t]["toolname"],
    }
    modes = {"文件": "file", "代码文件": "code", "改到的符号": "symbols", "接口": "interface"}

    def hits(rs, change, t, mode):
        """change: file -> facts. Returns the files the alert would name."""
        code = {f for f in rs & set(change) if f.endswith((".py", ".rs"))}
        if mode == "file":
            return rs & set(change)
        if mode == "code":
            return code
        return {f for f in code if T[t]["used"] & {s for s in change[f][mode] if len(s) > 3}}

    def synthetic(x):
        pj, ch = project(x["task"]), {}
        for f in x["changed"]:
            text = files[pj].get(f, "")
            if "touched" in x:
                ch[f] = {"symbols": set(x["touched"]), "interface": set()}
            else:
                spots = defs_in(pj, text)
                at = [i for i, l in enumerate(text.splitlines(), 1) if re.search(rf"\b{x['symbol']}\b", l)]
                ch[f] = {"symbols": {n for i in at for n in enclosing(spots, i)}, "interface": {x["symbol"]}}
        return ch

    print("| 任务 | ReadSet | git | 搜索 | 编译测试 | 直接查看 | 改动 |\n|---|---|---|---|---|---|---|")
    for t in T:
        cells = [len(seen(t, k)) for k in ("git", "search", "tooling", "view")]
        print(f"| {t} | {len(T[t]['stored'])} | " + " | ".join(map(str, cells)) + f" | {len(T[t]['changed'])} |")
    for proj in ("click", "epochfs", None):
        mine = lambda xs, k: [x for x in xs if proj in (None, project(k(x)))]
        ms = mine(merges, lambda m: m["tasks"][0])
        alone, ms = [m for m in ms if len(m["tasks"]) == 1], [m for m in ms if len(m["tasks"]) == 2]
        clean = [m["tasks"] for m in ms if not m["text_conflict"] and m["ok"]]
        broken = [m["tasks"] for m in ms if not m["text_conflict"] and not m["ok"]]
        inj, beh = mine(renamed, lambda x: x["task"]), mine(behaved, lambda x: x["task"])
        print(f"\n## {proj or 'both'}: alone ok {sum(m['ok'] for m in alone)}/{len(alone)}; pairs {len(ms)}: clean {len(clean)}, "
              f"text conflict {len(ms) - len(clean) - len(broken)}, semantic {broken}; renames {len(inj)}; behaviour {len(beh)}")
        print("| 读取过滤 | 比对粒度 | 无冲突却提醒 | 真实语义冲突 | 改名:提醒 | 改名:点名定义文件 | 行为改变:提醒 |\n|---|---|---|---|---|---|---|")
        for name, rs in sets.items():
            for label, mode in modes.items():
                fp = sum(bool(hits(rs(b), T[x]["patch"], b, mode)) for p in clean for x, b in (p, p[::-1]))
                nat = sum(any(hits(rs(b), T[x]["patch"], b, mode) for x, b in (p, p[::-1])) for p in broken)
                h = [hits(rs(x["task"]), synthetic(x), x["task"], mode) for x in inj]
                g = [hits(rs(x["task"]), synthetic(x), x["task"], mode) for x in beh]
                print(f"| {name} | {label} | {pct(fp, 2 * len(clean))} | {nat}/{len(broken)} | {pct(sum(map(bool, h)), len(h))} "
                      f"| {pct(sum(x['home'] in k for x, k in zip(inj, h)), len(h))} | {pct(sum(map(bool, g)), len(g))} |")

    # A branch is usually merged after several others. Chance of any alert when the k branches merged
    # before it are all cleanly mergeable with it (exact, by averaging over all k-subsets).
    print("\n| 之前已合入的分支数 | " + " | ".join(f"{p} k={k}" for p in BASES for k in (1, 3, 5)) + " |\n|---" + "|---" * 6 + "|")
    for name, mode in (("全部 ReadSet", "code"), ("全部 ReadSet", "interface"), ("去 git、编译测试", "interface")):
        cells = []
        for proj in BASES:
            ok = {frozenset(m["tasks"]) for m in merges if len(m["tasks"]) == 2 and not m["text_conflict"] and m["ok"]}
            for k in (1, 3, 5):
                vals = []
                for b in (t for t in T if project(t) == proj):
                    peers = [x for x in T if frozenset((x, b)) in ok]
                    quiet = sum(not hits(sets[name](b), T[x]["patch"], b, mode) for x in peers)
                    if len(peers) >= k:
                        vals.append(1 - math.comb(quiet, k) / math.comb(len(peers), k))
                cells.append(f"{100 * sum(vals) / len(vals):.0f}%" if vals else "-")
        print(f"| {name} / {mode} | " + " | ".join(cells) + " |")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = p.add_subparsers(dest="cmd", required=True)
    for name, fn, extra in (
        ("setup", cmd_setup, ["base"]),
        ("monitor", cmd_monitor, ["log"]),
        ("collect", cmd_collect, ["out"]),
    ):
        q = s.add_parser(name)
        q.add_argument("--root", default="/exp")
        q.add_argument("--mounts", default="/work")
        for e in extra:
            q.add_argument(f"--{e}", required=True)
        q.add_argument("tasks", nargs="+")
        q.set_defaults(fn=fn)
    for name, fn in (("merge", cmd_merge), ("inject", cmd_inject), ("behave", cmd_behave)):
        q = s.add_parser(name)
        q.set_defaults(fn=fn)
        q.add_argument("--data", default="/exp/data")
        q.add_argument("--work", default="/exp/merge")
        q.add_argument("--log", required=True)
        q.add_argument("--target", help="cargo target dir (one per shard)")
        q.add_argument("--shard", type=int, default=0)
        q.add_argument("--shards", type=int, default=1)
        q.add_argument("tasks", nargs="+")
        if name != "merge":
            q.add_argument("--keep", type=int, default=4, help="stale premises to keep per task")
            q.add_argument("--tries", type=int, default=12)
    q = s.add_parser("analyze")
    q.add_argument("--data", default="/exp/data")
    q.add_argument("--work", default="/exp/merge")
    q.set_defaults(fn=cmd_analyze)
    a = p.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
