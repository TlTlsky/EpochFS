#!/usr/bin/env python3
"""E2 Benchmark: Ground Truth multi-subject attribution & ReadSet stale detection.

Implements E2 attribution and ReadSet probe evaluation:
1. Isolated Views Scenario (`isolated_views`):
   - Single workspace with 3 views: `ws` (`user:local` / `user-main`),
     `ws_agy_a` (`agent:antigravity` / `agy-s1`), `ws_agy_b` (`agent:antigravity` / `agy-s2`).
   - Exercises >=5 tools (`python3`, `bash`, `git`, `static_patcher`, plus short-lived
     <5ms subprocesses `touch`/`rm`/`mv`/`cat`) across all 5 op types
     (`create`, `write`, `delete`, `rename`, `read`).
   - Writes each Ground Truth record to `attribution_gt.jsonl` BEFORE issuing the op.
2. Shared-Mount Boundary Control (`shared_mount_boundary`):
   - Two pseudo-sessions operating on `ws` without MCP session hints; `expected_session`
     is the view default (`user-main`), verifying honest degradation without fabricating IDs.
3. 10 ReadSet Probes (`readset_probes.jsonl`):
   - Registers ReadSet-bound claims on `{f1, f2}` via `epochfs claim add`.
   - Control probes mutate unrelated `f3` -> `claim verify` must stay `Fresh`.
   - Experiment probes mutate 1 byte of `f1` -> `claim verify` must become `Stale` and
     report `f1` in `stale_paths_reported`.
4. Exports `attribution_pred.jsonl` normalized from `epochfs history --json` and
   `epochfs readset show --all-versions --json`.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import eval_lib  # noqa: E402

COALESCE_MS = 50
SAME_KEY_SPACING_NS = 75_000_000  # 75 ms > 50 ms coalesce_ms so distinct ops do not fold

OP_MAP: dict[str, str] = {
    "Create": "create",
    "Write": "write",
    "Truncate": "write",
    "Unlink": "delete",
    "Rename": "rename",
    "Read": "read",
}

VIEW_SPECS: tuple[tuple[str, str, str], ...] = (
    ("ws", "user:local", "user-main"),
    ("ws_agy_a", "agent:antigravity", "agy-s1"),
    ("ws_agy_b", "agent:antigravity", "agy-s2"),
)


@dataclass
class TrackedFile:
    rel_path: str
    exists: bool
    blake3: str | None
    size: int
    git_tracked: bool = False
    read_by: set[tuple[str, str]] = field(default_factory=set)


class AttributionModel:
    """Thread-safe ground-truth state tracker for concurrent multi-view ops."""

    def __init__(self, initial_files: list[TrackedFile]) -> None:
        self.lock = threading.Lock()
        self.files: dict[str, TrackedFile] = {f.rel_path: f for f in initial_files}
        self.in_use: set[str] = set()
        self.last_touch_ns: dict[tuple[str, str], int] = {}
        self.next_gen_id: int = 0
        self.op_counter: int = 0

    def next_op_id(self, prefix: str) -> str:
        with self.lock:
            self.op_counter += 1
            return f"{prefix}_{self.op_counter:04d}"

    def acquire_for_op(
        self,
        rng: random.Random,
        desired_op: str,
        session: str,
        allow_git: bool,
    ) -> tuple[str, str, str | None, str, TrackedFile, str | None] | None:
        """Select and lock path(s) and tool for an operation.

        Returns `(op_type, rel_path, dst_path, tool, src_snapshot, dst_snapshot_placeholder)`
        or `None` if no valid target is currently free.
        """
        with self.lock:
            candidates = self._order_ops(desired_op, rng)
            for op_type in candidates:
                picked = self._try_pick_locked(rng, op_type, session, allow_git)
                if picked is not None:
                    return picked
            return None

    def _order_ops(self, desired_op: str, rng: random.Random) -> list[str]:
        all_ops = ["write", "read", "create", "rename", "delete"]
        rest = [op for op in all_ops if op != desired_op]
        rng.shuffle(rest)
        return [desired_op, *rest]

    def _try_pick_locked(
        self,
        rng: random.Random,
        op_type: str,
        session: str,
        allow_git: bool,
    ) -> tuple[str, str, str | None, str, TrackedFile, str | None] | None:
        existing = [
            f for f in self.files.values() if f.exists and f.rel_path not in self.in_use
        ]
        absent = [
            f
            for f in self.files.values()
            if not f.exists and not f.git_tracked and f.rel_path not in self.in_use
        ]

        if op_type == "create":
            tools = ["python3", "bash", "static_patcher", "touch"]
            tool = rng.choice(tools)
            if absent:
                target = rng.choice(absent)
                rel = target.rel_path
            else:
                self.next_gen_id += 1
                rel = f"iso/gen_{self.next_gen_id:04d}.txt"
                target = TrackedFile(
                    rel_path=rel,
                    exists=False,
                    blake3=None,
                    size=0,
                    git_tracked=False,
                )
                self.files[rel] = target
            self.in_use.add(rel)
            return ("create", rel, None, tool, self._snapshot(target), None)

        if op_type == "write":
            if not existing:
                return None
            target = rng.choice(existing)
            tool = rng.choice(["python3", "bash", "static_patcher"])
            self.in_use.add(target.rel_path)
            return ("write", target.rel_path, None, tool, self._snapshot(target), None)

        if op_type == "read":
            unread = [
                f
                for f in existing
                if f.size > 0
                and f.blake3 is not None
                and (session, f.blake3) not in f.read_by
            ]
            if not unread:
                return None
            target = rng.choice(unread)
            tools = ["python3", "bash", "cat"]
            if allow_git and target.git_tracked:
                tools.append("git")
            tool = rng.choice(tools)
            self.in_use.add(target.rel_path)
            return ("read", target.rel_path, None, tool, self._snapshot(target), None)

        if op_type == "delete":
            # Keep at least 6 existing files and preserve git-tracked slots so git_mv stays healthy
            deletable = [f for f in existing if not f.git_tracked]
            if len(existing) <= 6 or not deletable:
                return None
            target = rng.choice(deletable)
            tool = rng.choice(["python3", "rm"])
            self.in_use.add(target.rel_path)
            return ("delete", target.rel_path, None, tool, self._snapshot(target), None)

        if op_type == "rename":
            if not existing:
                return None
            # Try git mv on git-tracked files when selected, otherwise python3/mv on non-git files
            git_existing = [f for f in existing if f.git_tracked]
            non_git_existing = [f for f in existing if not f.git_tracked]
            use_git = bool(
                allow_git
                and git_existing
                and (not non_git_existing or rng.random() < 0.4)
            )
            if use_git:
                src = rng.choice(git_existing)
                git_absent = [f for f in absent if f.rel_path.startswith("iso/git_")]
                if git_absent:
                    dst = rng.choice(git_absent)
                else:
                    self.next_gen_id += 1
                    dst_rel = f"iso/git_mv_{self.next_gen_id:04d}.txt"
                    dst = TrackedFile(
                        rel_path=dst_rel,
                        exists=False,
                        blake3=None,
                        size=0,
                        git_tracked=False,
                    )
                    self.files[dst_rel] = dst
                tool = "git"
            else:
                if not non_git_existing:
                    return None
                src = rng.choice(non_git_existing)
                non_git_absent = [f for f in absent if not f.rel_path.startswith("iso/git_")]
                if non_git_absent:
                    dst = rng.choice(non_git_absent)
                else:
                    self.next_gen_id += 1
                    dst_rel = f"iso/mv_{self.next_gen_id:04d}.txt"
                    dst = TrackedFile(
                        rel_path=dst_rel,
                        exists=False,
                        blake3=None,
                        size=0,
                        git_tracked=False,
                    )
                    self.files[dst_rel] = dst
                tool = rng.choice(["python3", "mv"])

            if src.rel_path == dst.rel_path:
                return None
            self.in_use.add(src.rel_path)
            self.in_use.add(dst.rel_path)
            return ("rename", src.rel_path, dst.rel_path, tool, self._snapshot(src), dst.rel_path)

        return None

    @staticmethod
    def _snapshot(f: TrackedFile) -> TrackedFile:
        return TrackedFile(
            rel_path=f.rel_path,
            exists=f.exists,
            blake3=f.blake3,
            size=f.size,
            git_tracked=f.git_tracked,
            read_by=set(f.read_by),
        )

    def wait_coalesce_spacing(self, rel_path: str, session: str) -> None:
        with self.lock:
            prev_ns = self.last_touch_ns.get((rel_path, session), 0)
        if prev_ns > 0:
            elapsed = time.monotonic_ns() - prev_ns
            if elapsed < SAME_KEY_SPACING_NS:
                time.sleep((SAME_KEY_SPACING_NS - elapsed) / 1_000_000_000.0)

    def finish_op(
        self,
        op_type: str,
        rel_path: str,
        dst_path: str | None,
        session: str,
        post_blake3: str | None,
        post_size: int,
        succeeded: bool,
    ) -> None:
        now_mono = time.monotonic_ns()
        with self.lock:
            try:
                if succeeded:
                    self.last_touch_ns[(rel_path, session)] = now_mono
                    if dst_path is not None:
                        self.last_touch_ns[(dst_path, session)] = now_mono

                    src = self.files[rel_path]
                    if op_type in ("create", "write"):
                        src.exists = True
                        src.blake3 = post_blake3
                        src.size = post_size
                    elif op_type == "delete":
                        src.exists = False
                        src.blake3 = None
                        src.size = 0
                    elif op_type == "read":
                        if src.blake3 is not None:
                            src.read_by.add((session, src.blake3))
                    elif op_type == "rename" and dst_path is not None:
                        dst = self.files[dst_path]
                        dst.exists = True
                        dst.blake3 = src.blake3
                        dst.size = src.size
                        dst.git_tracked = src.git_tracked
                        src.exists = False
                        src.blake3 = None
                        src.size = 0
                        src.git_tracked = False
            finally:
                self.in_use.discard(rel_path)
                if dst_path is not None:
                    self.in_use.discard(dst_path)


def compile_static_patcher(scratch_root: Path) -> Path:
    """Compile `fixtures/static_patcher.c` statically into scratch (never repo)."""
    src = eval_lib.REPO_ROOT / "fixtures" / "static_patcher.c"
    if not src.is_file():
        raise FileNotFoundError(f"static_patcher.c missing: {src}")
    out_dir = scratch_root / "bin"
    out_dir.mkdir(parents=True, exist_ok=True)
    eval_lib.check_ext4(out_dir)
    out_bin = out_dir / "static_patcher"
    subprocess.run(
        [
            "gcc",
            "-std=c11",
            "-static",
            "-O2",
            "-Wall",
            "-Wextra",
            "-o",
            str(out_bin),
            str(src),
        ],
        check=True,
    )
    return out_bin


def init_git_repo(lower_dir: Path) -> None:
    """Initialize a baseline git repository in `lower_dir`."""
    git_cmds = [
        ["git", "init", "-b", "main"],
        ["git", "config", "user.name", "EpochFS E2"],
        ["git", "config", "user.email", "e2@epochfs.local"],
        ["git", "config", "commit.gpgsign", "false"],
        ["git", "add", "."],
        ["git", "commit", "-m", "chore: seed E2 attribution baseline"],
    ]
    for cmd in git_cmds:
        subprocess.run(
            cmd,
            cwd=str(lower_dir),
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )


def execute_fs_op(
    view_dir: Path,
    op_type: str,
    rel_path: str,
    dst_path: str | None,
    tool: str,
    payload: bytes,
    patcher_bin: Path,
    git_lock: threading.Lock,
) -> None:
    """Execute one filesystem operation using the designated tool."""
    abs_src = view_dir / rel_path
    abs_src.parent.mkdir(parents=True, exist_ok=True)

    if op_type in ("create", "write"):
        if tool == "python3":
            with open(abs_src, "wb") as fh:
                fh.write(payload)
        elif tool == "bash":
            subprocess.run(
                [
                    "bash",
                    "-c",
                    'printf "%s" "$1" > "$2"',
                    "_",
                    payload.decode("utf-8"),
                    str(abs_src),
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
        elif tool == "static_patcher":
            subprocess.run(
                [str(patcher_bin), str(abs_src), payload.decode("utf-8"), "--fsync"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
        elif tool == "touch" and op_type == "create":
            subprocess.run(
                ["touch", str(abs_src)],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
        else:
            raise ValueError(f"unsupported tool {tool!r} for {op_type!r}")
        return

    if op_type == "read":
        if tool == "python3":
            _ = abs_src.read_bytes()
        elif tool == "bash":
            subprocess.run(
                [
                    "bash",
                    "-c",
                    'read -r -d "" _ < "$1" || true',
                    "_",
                    str(abs_src),
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
        elif tool == "cat":
            subprocess.run(
                ["cat", str(abs_src)],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
        elif tool == "git":
            with git_lock:
                subprocess.run(
                    ["git", "-C", str(view_dir), "hash-object", rel_path],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
        else:
            raise ValueError(f"unsupported tool {tool!r} for read")
        return

    if op_type == "delete":
        if tool == "python3":
            os.unlink(abs_src)
        elif tool == "rm":
            subprocess.run(
                ["rm", "-f", str(abs_src)],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
        else:
            raise ValueError(f"unsupported tool {tool!r} for delete")
        return

    if op_type == "rename":
        assert dst_path is not None
        abs_dst = view_dir / dst_path
        abs_dst.parent.mkdir(parents=True, exist_ok=True)
        if tool == "python3":
            os.replace(abs_src, abs_dst)
        elif tool == "mv":
            subprocess.run(
                ["mv", str(abs_src), str(abs_dst)],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
        elif tool == "git":
            with git_lock:
                subprocess.run(
                    ["git", "-C", str(view_dir), "mv", rel_path, dst_path],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
        else:
            raise ValueError(f"unsupported tool {tool!r} for rename")
        return

    raise ValueError(f"unknown op_type: {op_type!r}")


def export_predictions(
    mountpoint: Path,
    run_label: str,
    pred_path: Path,
    bin_path: Path,
) -> tuple[int, int]:
    """Query `history --json` and `readset show --all-versions --json` and append to pred JSONL."""
    history_events: list[dict[str, Any]] = eval_lib.run_cli(
        ["history", "--mount", str(mountpoint), "--limit", "100000", "--json"],
        bin_path=bin_path,
        parse_json=True,
    )
    readset_entries: list[dict[str, Any]] = eval_lib.run_cli(
        ["readset", "show", "--mount", str(mountpoint), "--all-versions", "--json"],
        bin_path=bin_path,
        parse_json=True,
    )

    records: list[dict[str, Any]] = []

    # Sort history ascending by (seq, timestamp_ns) for order-preserving matching
    sorted_hist = sorted(
        history_events,
        key=lambda e: (int(e.get("seq", 0)), int(e.get("timestamp_ns", 0))),
    )
    for ev in sorted_hist:
        raw_op = str(ev.get("op", ""))
        norm_op = OP_MAP.get(raw_op)
        if norm_op is None:
            continue
        before_state = ev.get("before_state") or {}
        after_state = ev.get("after_state") or {}
        tool_obj = ev.get("tool") or {}
        records.append(
            {
                "run": run_label,
                "source": "history",
                "event_seq": int(ev.get("seq", 0)),
                "actor": ev.get("actor_id"),
                "session": ev.get("session_id"),
                "tool": tool_obj.get("tool_name"),
                "trust_level": ev.get("trust_level"),
                "op_type": norm_op,
                "rel_path": ev.get("rel_path", ""),
                "pre_blake3": before_state.get("content_hash"),
                "post_blake3": after_state.get("content_hash"),
                "ts": int(ev.get("timestamp_ns", 0)),
            }
        )

    sorted_rs = sorted(
        readset_entries,
        key=lambda r: (int(r.get("last_read_ns", 0)), int(r.get("first_seq", 0)), r.get("rel_path", "")),
    )
    for entry in sorted_rs:
        chash = entry.get("content_hash")
        raw_actor = entry.get("actor_id")
        raw_tool = entry.get("last_tool_name")
        raw_trust = entry.get("trust_level")
        records.append(
            {
                "run": run_label,
                "source": "readset",
                "event_seq": int(entry.get("first_seq", 0)),
                "actor": raw_actor.strip() if isinstance(raw_actor, str) and raw_actor.strip() else None,
                "session": entry.get("session_id"),
                "tool": raw_tool.strip() if isinstance(raw_tool, str) and raw_tool.strip() else None,
                "trust_level": raw_trust.strip() if isinstance(raw_trust, str) and raw_trust.strip() else None,
                "op_type": "read",
                "rel_path": entry.get("rel_path", ""),
                "pre_blake3": chash,
                "post_blake3": chash,
                "ts": int(entry.get("last_read_ns", 0)),
            }
        )

    eval_lib.append_jsonl_many(pred_path, records)
    return len([r for r in records if r["source"] == "history"]), len(
        [r for r in records if r["source"] == "readset"]
    )


def run_isolated_views_scenario(
    run_idx: int,
    ops_count: int,
    seed: int,
    scratch_root: Path,
    patcher_bin: Path,
    bin_path: Path,
    gt_path: Path,
    pred_path: Path,
) -> None:
    """Run Scenario 1: 3 isolated L3 views with concurrent multi-tool operations."""
    run_label = f"r{run_idx}_isolated"
    ws_dir = scratch_root / f"run{run_idx}_isolated"
    shutil.rmtree(ws_dir, ignore_errors=True)
    lower = ws_dir / "lower"
    state_dir = ws_dir / "state"
    mnt_ws = ws_dir / "ws"
    mnt_agy_a = ws_dir / "ws_agy_a"
    mnt_agy_b = ws_dir / "ws_agy_b"
    for d in (lower / "iso", state_dir, mnt_ws, mnt_agy_a, mnt_agy_b):
        d.mkdir(parents=True, exist_ok=True)
        eval_lib.check_ext4(d)

    initial_files: list[TrackedFile] = []
    seed_specs = [
        ("iso/shared_core.py", b"def core_sum(a, b):\n    return a + b\n", False),
        ("iso/config.toml", b"[service]\nmode = \"eval\"\n", False),
        ("iso/module_a.py", b"def mod_a():\n    return 'a'\n", False),
        ("iso/module_b.py", b"def mod_b():\n    return 'b'\n", False),
        ("iso/shared_notes.md", b"# Shared Notes\nInitial baseline.\n", False),
    ]
    for i in range(12):
        seed_specs.append(
            (
                f"iso/work_{i:02d}.txt",
                f"initial work item {i:02d} seed={seed}\n".encode("utf-8"),
                False,
            )
        )
    for i in range(8):
        seed_specs.append(
            (
                f"iso/git_{i:02d}.txt",
                f"initial git tracked {i:02d} seed={seed}\n".encode("utf-8"),
                True,
            )
        )

    for rel, content, is_git in seed_specs:
        fpath = lower / rel
        fpath.parent.mkdir(parents=True, exist_ok=True)
        fpath.write_bytes(content)
        initial_files.append(
            TrackedFile(
                rel_path=rel,
                exists=True,
                blake3=eval_lib.blake3_bytes(content),
                size=len(content),
                git_tracked=is_git,
            )
        )

    # Pre-declare absent dynamic slots
    for i in range(10):
        initial_files.append(
            TrackedFile(
                rel_path=f"iso/dyn_{i:02d}.txt",
                exists=False,
                blake3=None,
                size=0,
                git_tracked=False,
            )
        )
    for i in range(6):
        initial_files.append(
            TrackedFile(
                rel_path=f"iso/git_alt_{i:02d}.txt",
                exists=False,
                blake3=None,
                size=0,
                git_tracked=False,
            )
        )

    init_git_repo(lower)
    eval_lib.init_workspace(
        lower, state_dir=state_dir, name=f"e2-iso-r{run_idx}", bin_path=bin_path
    )

    model = AttributionModel(initial_files)
    gt_lock = threading.Lock()
    git_lock = threading.Lock()
    errors: list[BaseException] = []

    op_schedule_pool = [
        "create",
        "write",
        "read",
        "rename",
        "delete",
        "write",
        "read",
        "create",
        "write",
        "rename",
    ]

    # Split ops across the 3 views
    base_ops = ops_count // 3
    rem_ops = ops_count % 3
    per_view_counts = [
        base_ops + (1 if i < rem_ops else 0) for i in range(len(VIEW_SPECS))
    ]

    with eval_lib.epochfs_mount(
        mnt_ws,
        lower=lower,
        state_dir=state_dir,
        coalesce_ms=COALESCE_MS,
        actor="user:local",
        session="user-main",
        bin_path=bin_path,
    ) as handle:
        va = handle.add_view("agent:antigravity", "agy-s1", mnt_agy_a)
        vb = handle.add_view("agent:antigravity", "agy-s2", mnt_agy_b)
        view_dirs = {
            "ws": mnt_ws,
            "ws_agy_a": va,
            "ws_agy_b": vb,
        }

        def worker(view_idx: int, view_name: str, actor: str, session: str, n_ops: int) -> None:
            rng = random.Random(seed * 1009 + run_idx * 97 + view_idx * 17)
            vdir = view_dirs[view_name]
            try:
                for step in range(n_ops):
                    desired = op_schedule_pool[(step + view_idx) % len(op_schedule_pool)]
                    picked = None
                    for _ in range(25):
                        picked = model.acquire_for_op(
                            rng, desired, session, allow_git=True
                        )
                        if picked is not None:
                            break
                        time.sleep(0.005)
                    if picked is None:
                        raise RuntimeError(
                            f"failed to acquire op in {view_name} at step {step}"
                        )

                    op_type, rel_path, dst_path, tool, src_snap, _ = picked
                    succeeded = False
                    post_hash: str | None = None
                    post_size = 0
                    try:
                        model.wait_coalesce_spacing(rel_path, session)
                        if dst_path is not None:
                            model.wait_coalesce_spacing(dst_path, session)

                        if op_type in ("create", "write"):
                            if tool == "touch":
                                payload = b""
                            else:
                                nonce = rng.randint(100000, 999999)
                                payload = (
                                    f"run={run_idx} view={view_name} session={session} "
                                    f"tool={tool} step={step} nonce={nonce}\n"
                                ).encode("utf-8")
                            pre_hash = None if op_type == "create" else src_snap.blake3
                            post_hash = eval_lib.blake3_bytes(payload)
                            post_size = len(payload)
                        elif op_type == "read":
                            payload = b""
                            pre_hash = src_snap.blake3
                            post_hash = src_snap.blake3
                            post_size = src_snap.size
                        elif op_type == "delete":
                            payload = b""
                            pre_hash = src_snap.blake3
                            post_hash = None
                            post_size = 0
                        elif op_type == "rename":
                            payload = b""
                            pre_hash = None  # dst did not exist before rename
                            post_hash = src_snap.blake3
                            post_size = src_snap.size
                        else:
                            raise AssertionError(f"unexpected op_type {op_type}")

                        op_id = model.next_op_id(f"r{run_idx}_iso")
                        gt_rec = {
                            "run": run_label,
                            "op_id": op_id,
                            "scenario": "isolated_views",
                            "view": view_name,
                            "expected_actor": actor,
                            "expected_session": session,
                            "expected_tool": tool,
                            "op_type": op_type,
                            "rel_path": rel_path,
                            "pre_blake3": pre_hash,
                            "post_blake3": post_hash,
                            "issue_ts_ns": eval_lib.wall_ns(),
                        }
                        # Write GT ledger BEFORE issuing the filesystem op
                        with gt_lock:
                            eval_lib.append_jsonl(gt_path, gt_rec)

                        execute_fs_op(
                            vdir,
                            op_type,
                            rel_path,
                            dst_path,
                            tool,
                            payload,
                            patcher_bin,
                            git_lock,
                        )
                        succeeded = True
                    finally:
                        model.finish_op(
                            op_type,
                            rel_path,
                            dst_path,
                            session,
                            post_hash,
                            post_size,
                            succeeded,
                        )
            except BaseException as exc:  # pragma: no cover - captured for main thread
                errors.append(exc)

        threads = [
            threading.Thread(
                target=worker,
                args=(idx, vname, actor, sess, per_view_counts[idx]),
                daemon=True,
            )
            for idx, (vname, actor, sess) in enumerate(VIEW_SPECS)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        if errors:
            raise RuntimeError(f"worker failure in {run_label}: {errors[0]}") from errors[0]

        # Wait slightly past coalesce_ms and export normalized predictions
        time.sleep((COALESCE_MS + 30) / 1000.0)
        export_predictions(mnt_ws, run_label, pred_path, bin_path)

    eval_lib.assert_no_stale_mounts(ws_dir)
    shutil.rmtree(ws_dir, ignore_errors=True)


def run_shared_mount_boundary_scenario(
    run_idx: int,
    ops_count: int,
    seed: int,
    scratch_root: Path,
    patcher_bin: Path,
    bin_path: Path,
    gt_path: Path,
    pred_path: Path,
) -> None:
    """Run Scenario 2: Two pseudo-sessions sharing `ws` without MCP hints.

    Verifies honest degradation to view default (`user:local` / `user-main`)
    without fabricating fake per-session IDs.
    """
    run_label = f"r{run_idx}_shared"
    ws_dir = scratch_root / f"run{run_idx}_shared"
    shutil.rmtree(ws_dir, ignore_errors=True)
    lower = ws_dir / "lower"
    state_dir = ws_dir / "state"
    mnt_ws = ws_dir / "ws"
    for d in (lower / "boundary", state_dir, mnt_ws):
        d.mkdir(parents=True, exist_ok=True)
        eval_lib.check_ext4(d)

    initial_files: list[TrackedFile] = []
    for i in range(6):
        rel = f"boundary/shared_{i:02d}.txt"
        content = f"boundary seed {i:02d} seed={seed}\n".encode("utf-8")
        (lower / rel).write_bytes(content)
        initial_files.append(
            TrackedFile(
                rel_path=rel,
                exists=True,
                blake3=eval_lib.blake3_bytes(content),
                size=len(content),
                git_tracked=False,
            )
        )
    for i in range(4):
        initial_files.append(
            TrackedFile(
                rel_path=f"boundary/new_{i:02d}.txt",
                exists=False,
                blake3=None,
                size=0,
                git_tracked=False,
            )
        )

    eval_lib.init_workspace(
        lower, state_dir=state_dir, name=f"e2-shared-r{run_idx}", bin_path=bin_path
    )
    model = AttributionModel(initial_files)
    gt_lock = threading.Lock()
    git_lock = threading.Lock()
    errors: list[BaseException] = []

    pseudo_sessions = ("pseudo-s1", "pseudo-s2")
    op_pool = ["write", "read", "create", "rename", "delete"]

    with eval_lib.epochfs_mount(
        mnt_ws,
        lower=lower,
        state_dir=state_dir,
        coalesce_ms=COALESCE_MS,
        actor="user:local",
        session="user-main",
        bin_path=bin_path,
    ):
        def pseudo_worker(p_idx: int, pseudo_label: str, n_ops: int) -> None:
            rng = random.Random(seed * 3001 + run_idx * 53 + p_idx * 19)
            # Both pseudo-sessions share `ws`, so EpochFS sees view default `user-main`
            effective_session = "user-main"
            try:
                for step in range(n_ops):
                    desired = op_pool[(step + p_idx) % len(op_pool)]
                    picked = None
                    for _ in range(25):
                        picked = model.acquire_for_op(
                            rng, desired, effective_session, allow_git=False
                        )
                        if picked is not None:
                            break
                        time.sleep(0.005)
                    if picked is None:
                        raise RuntimeError(
                            f"failed to acquire boundary op for {pseudo_label} at {step}"
                        )

                    op_type, rel_path, dst_path, tool, src_snap, _ = picked
                    succeeded = False
                    post_hash: str | None = None
                    post_size = 0
                    try:
                        model.wait_coalesce_spacing(rel_path, effective_session)
                        if dst_path is not None:
                            model.wait_coalesce_spacing(dst_path, effective_session)

                        if op_type in ("create", "write"):
                            if tool == "touch":
                                payload = b""
                            else:
                                nonce = rng.randint(100000, 999999)
                                payload = (
                                    f"boundary run={run_idx} pseudo={pseudo_label} "
                                    f"tool={tool} step={step} nonce={nonce}\n"
                                ).encode("utf-8")
                            pre_hash = None if op_type == "create" else src_snap.blake3
                            post_hash = eval_lib.blake3_bytes(payload)
                            post_size = len(payload)
                        elif op_type == "read":
                            payload = b""
                            pre_hash = src_snap.blake3
                            post_hash = src_snap.blake3
                            post_size = src_snap.size
                        elif op_type == "delete":
                            payload = b""
                            pre_hash = src_snap.blake3
                            post_hash = None
                            post_size = 0
                        elif op_type == "rename":
                            payload = b""
                            pre_hash = None
                            post_hash = src_snap.blake3
                            post_size = src_snap.size
                        else:
                            raise AssertionError(f"unexpected op_type {op_type}")

                        op_id = model.next_op_id(f"r{run_idx}_shared")
                        gt_rec = {
                            "run": run_label,
                            "op_id": op_id,
                            "scenario": "shared_mount_boundary",
                            "view": "ws",
                            "expected_actor": "user:local",
                            "expected_session": "user-main",
                            "expected_tool": tool,
                            "op_type": op_type,
                            "rel_path": rel_path,
                            "pre_blake3": pre_hash,
                            "post_blake3": post_hash,
                            "issue_ts_ns": eval_lib.wall_ns(),
                        }
                        with gt_lock:
                            eval_lib.append_jsonl(gt_path, gt_rec)

                        execute_fs_op(
                            mnt_ws,
                            op_type,
                            rel_path,
                            dst_path,
                            tool,
                            payload,
                            patcher_bin,
                            git_lock,
                        )
                        succeeded = True
                    finally:
                        model.finish_op(
                            op_type,
                            rel_path,
                            dst_path,
                            effective_session,
                            post_hash,
                            post_size,
                            succeeded,
                        )
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        half = ops_count // 2
        counts = [half + (ops_count % 2), half]
        threads = [
            threading.Thread(
                target=pseudo_worker,
                args=(idx, label, counts[idx]),
                daemon=True,
            )
            for idx, label in enumerate(pseudo_sessions)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        if errors:
            raise RuntimeError(f"boundary worker failure in {run_label}: {errors[0]}") from errors[0]

        time.sleep((COALESCE_MS + 30) / 1000.0)
        export_predictions(mnt_ws, run_label, pred_path, bin_path)

    eval_lib.assert_no_stale_mounts(ws_dir)
    shutil.rmtree(ws_dir, ignore_errors=True)


def run_readset_probes(
    run_idx: int,
    num_probes: int,
    seed: int,
    scratch_root: Path,
    bin_path: Path,
    probes_path: Path,
) -> list[str]:
    """Run ReadSet invalidation probes (control=Fresh, experiment=Stale).

    Returns list of assertion failure messages (empty if all pass).
    """
    ws_dir = scratch_root / f"run{run_idx}_probes"
    shutil.rmtree(ws_dir, ignore_errors=True)
    lower = ws_dir / "lower"
    state_dir = ws_dir / "state"
    mnt_ws = ws_dir / "ws"
    mnt_agy_a = ws_dir / "ws_agy_a"
    mnt_agy_b = ws_dir / "ws_agy_b"
    for d in (lower / "probes", state_dir, mnt_ws, mnt_agy_a, mnt_agy_b):
        d.mkdir(parents=True, exist_ok=True)
        eval_lib.check_ext4(d)

    for p in range(1, num_probes + 1):
        for tag in ("f1", "f2", "f3"):
            (lower / "probes" / f"p{p:02d}_{tag}.txt").write_text(
                f"probe {p:02d} {tag} initial seed={seed} run={run_idx}\n",
                encoding="utf-8",
            )

    eval_lib.init_workspace(
        lower, state_dir=state_dir, name=f"e2-probes-r{run_idx}", bin_path=bin_path
    )
    failures: list[str] = []
    probe_records: list[dict[str, Any]] = []

    with eval_lib.epochfs_mount(
        mnt_ws,
        lower=lower,
        state_dir=state_dir,
        coalesce_ms=COALESCE_MS,
        actor="user:local",
        session="user-main",
        bin_path=bin_path,
    ) as handle:
        va = handle.add_view("agent:antigravity", "agy-s1", mnt_agy_a)
        vb = handle.add_view("agent:antigravity", "agy-s2", mnt_agy_b)

        for p in range(1, num_probes + 1):
            group = "control" if (p % 2 == 1) else "experiment"
            f1 = f"probes/p{p:02d}_f1.txt"
            f2 = f"probes/p{p:02d}_f2.txt"
            f3 = f"probes/p{p:02d}_f3.txt"

            # agy-s1 reads {f1, f2}
            _ = (va / f1).read_bytes()
            _ = (va / f2).read_bytes()

            claim = eval_lib.run_cli(
                [
                    "claim",
                    "add",
                    "--mount",
                    str(mnt_ws),
                    "--session",
                    "agy-s1",
                    "--actor",
                    "agent:antigravity",
                    "--kind",
                    "TestResult",
                    "--summary",
                    f"run{run_idx} probe {p:02d} ({group})",
                    "--paths",
                    f"{f1},{f2}",
                    "--json",
                ],
                bin_path=bin_path,
                parse_json=True,
            )
            claim_id = str(claim["display_id"])

            v_before = eval_lib.run_cli(
                ["claim", "verify", "--mount", str(mnt_ws), claim_id, "--json"],
                bin_path=bin_path,
                parse_json=True,
            )
            status_before = str(v_before["status"])

            # Mutate via ws (user-main) or ws_agy_b (agy-s2)
            mutator_dir = mnt_ws if (p % 4 < 2) else vb
            mutated_path = f3 if group == "control" else f1
            target = mutator_dir / mutated_path
            orig = target.read_bytes()
            # Mutate exactly 1 byte (flip first byte between 'p' and 'P', or append '!')
            first_byte = b"P" if orig[:1] == b"p" else b"p"
            target.write_bytes(first_byte + orig[1:])

            v_after_proc = eval_lib.run_cli(
                ["claim", "verify", "--mount", str(mnt_ws), claim_id, "--json"],
                bin_path=bin_path,
                check=False,
            )
            if v_after_proc.returncode not in (0, 3):
                raise RuntimeError(
                    f"claim verify failed unexpectedly (rc={v_after_proc.returncode}): "
                    f"{v_after_proc.stderr}"
                )
            v_after = json.loads(v_after_proc.stdout)
            status_after = str(v_after["status"])
            expected_after = "Fresh" if group == "control" else "Stale"
            claims_list = v_after.get("claims") or []
            stale_reasons = claims_list[0].get("stale_reasons", []) if claims_list else []
            stale_paths_reported = [str(r["path"]) for r in stale_reasons if "path" in r]

            probe_id = f"r{run_idx}_probe_{p:02d}"
            probe_records.append(
                {
                    "run": f"r{run_idx}",
                    "probe_id": probe_id,
                    "group": group,
                    "claim_id": claim_id,
                    "files": [f1, f2],
                    "mutated_path": mutated_path,
                    "status_before": status_before,
                    "status_after": status_after,
                    "expected_after": expected_after,
                    "stale_paths_reported": stale_paths_reported,
                }
            )

            if status_before != "Fresh":
                failures.append(f"{probe_id}: status_before={status_before} != Fresh")
            if status_after != expected_after:
                failures.append(
                    f"{probe_id} ({group}): status_after={status_after} != {expected_after}"
                )
            if group == "experiment" and f1 not in stale_paths_reported:
                failures.append(
                    f"{probe_id} (experiment): {f1} missing from stale_paths_reported={stale_paths_reported}"
                )

    eval_lib.append_jsonl_many(probes_path, probe_records)
    eval_lib.assert_no_stale_mounts(ws_dir)
    shutil.rmtree(ws_dir, ignore_errors=True)
    return failures


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="EpochFS E2 Benchmark: Multi-Subject Attribution & ReadSet Probes."
    )
    parser.add_argument(
        "--run-id",
        default="e2_attribution",
        help="Run identifier under eval/raw_results/<run_id>/ (default: e2_attribution)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=20261128,
        help="Deterministic PRNG seed (default: 20261128)",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=None,
        help="Number of repeated runs (default: 3, or 2 with --quick)",
    )
    parser.add_argument(
        "--ops",
        type=int,
        default=None,
        help="Isolated-view ops per run (default: 300, or 30 with --quick)",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Run small counts for fast smoke testing",
    )
    parser.add_argument(
        "--bin",
        "--epochfs-bin",
        dest="bin",
        type=Path,
        default=None,
        help="Explicit path to epochfs binary (defaults to EPOCHFS_BIN or target/release/epochfs)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    with eval_lib.isolated_epochfs_env():
        return _run(args)


def _run(args: argparse.Namespace) -> int:
    runs = args.runs if args.runs is not None else (2 if args.quick else 3)
    ops_per_run = args.ops if args.ops is not None else (30 if args.quick else 300)
    boundary_ops_per_run = max(10, ops_per_run // 6) if not args.quick else 12
    probes_per_run = 10

    if runs < 1 or ops_per_run < 5:
        print("error: --runs must be >= 1 and --ops must be >= 5", file=sys.stderr)
        return 2

    run_dir = eval_lib.ensure_run_dir(args.run_id)
    scratch_root = eval_lib.ensure_scratch_dir(args.run_id, "e2")
    bin_path = eval_lib.resolve_epochfs_bin(args.bin, build_if_missing=True)

    gt_path = run_dir / "attribution_gt.jsonl"
    pred_path = run_dir / "attribution_pred.jsonl"
    probes_path = run_dir / "readset_probes.jsonl"
    for p in (gt_path, pred_path, probes_path):
        if p.exists():
            p.unlink()

    eval_lib.write_env_manifest(
        run_dir, workspace_dirs=[scratch_root], bin_path=bin_path, stage="e2"
    )
    eval_lib.write_bench_params(
        run_dir,
        {
            "e2": {
                "seed": args.seed,
                "runs": runs,
                "ops_per_run": ops_per_run,
                "boundary_ops_per_run": boundary_ops_per_run,
                "probes_per_run": probes_per_run,
                "quick": bool(args.quick),
                "coalesce_ms": COALESCE_MS,
                "same_key_spacing_ms": SAME_KEY_SPACING_NS // 1_000_000,
                "alignment_rule": (
                    f"Mount with --coalesce-ms {COALESCE_MS}; per-(rel_path, session) ops "
                    f"are spaced >= {SAME_KEY_SPACING_NS // 1_000_000}ms so each Open-Write-Seal "
                    "emits exactly 1 history event, create folds Create+Seal into 1 Create event, "
                    "and reads are recorded in readset (--all-versions) once per unique (session, path, hash)."
                ),
                "views": [
                    {"view": v, "actor": a, "session": s} for v, a, s in VIEW_SPECS
                ],
                "tools": [
                    "python3",
                    "bash",
                    "git",
                    "static_patcher",
                    "touch",
                    "rm",
                    "mv",
                    "cat",
                ],
                "op_types": ["create", "write", "delete", "rename", "read"],
            }
        },
        merge=True,
    )

    patcher_bin = compile_static_patcher(scratch_root)
    all_probe_failures: list[str] = []

    try:
        for run_idx in range(1, runs + 1):
            print(
                f"[E2] run {run_idx}/{runs}: isolated_views ({ops_per_run} ops)...",
                flush=True,
            )
            run_isolated_views_scenario(
                run_idx,
                ops_per_run,
                args.seed,
                scratch_root,
                patcher_bin,
                bin_path,
                gt_path,
                pred_path,
            )

            print(
                f"[E2] run {run_idx}/{runs}: shared_mount_boundary ({boundary_ops_per_run} ops)...",
                flush=True,
            )
            run_shared_mount_boundary_scenario(
                run_idx,
                boundary_ops_per_run,
                args.seed,
                scratch_root,
                patcher_bin,
                bin_path,
                gt_path,
                pred_path,
            )

            print(
                f"[E2] run {run_idx}/{runs}: readset_probes ({probes_per_run} probes)...",
                flush=True,
            )
            failures = run_readset_probes(
                run_idx,
                probes_per_run,
                args.seed,
                scratch_root,
                bin_path,
                probes_path,
            )
            all_probe_failures.extend(failures)
    finally:
        # Guarantee zero stray FUSE mounts under scratch_root
        for mp in eval_lib.list_active_fuse_mounts(prefix=scratch_root):
            try:
                eval_lib.force_unmount(Path(mp))
            except Exception as exc:
                print(f"warning: failed cleanup unmount {mp}: {exc}", file=sys.stderr)
        eval_lib.assert_no_stale_mounts(scratch_root)

    if all_probe_failures:
        for msg in all_probe_failures:
            print(f"PROBE FAILURE: {msg}", file=sys.stderr)
        return 1

    gt_count = len(eval_lib.read_jsonl(gt_path))
    pred_count = len(eval_lib.read_jsonl(pred_path))
    probe_count = len(eval_lib.read_jsonl(probes_path))
    print(
        f"[E2] complete: gt={gt_count}, pred={pred_count}, probes={probe_count} -> {run_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
