#!/usr/bin/env python3
"""Real-FUSE E1.1 compatibility & E5.1 concurrency runner for scripts/test_all.sh.

Strictly Python 3.10 standard library only. Every metric, event sequence number,
BLAKE3 digest, conflict record, and log line is produced by real `epochfs`,
`static_patcher`, `git`, `cargo`, and `pytest` executions on native Linux ext4.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import errno
import hashlib
import json
import mmap
import os
import re
import shutil
import sqlite3
import stat
import struct
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_lib  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


_ALLOWED_OUTPUT_FS_TYPES: frozenset[str] = frozenset({"ext2/ext3", "ext4", "tmpfs"})
_FORBIDDEN_OUTPUT_FS_TYPES: frozenset[str] = frozenset({"9p", "v9fs", "drvfs"})
_ALLOWED_CONC3_RACE_ERRNOS: frozenset[int] = frozenset(
    {errno.ENOENT, errno.EEXIST, errno.ENOTEMPTY}
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def check_output_dir_fs(path: Path) -> str:
    """Validate `--output-dir`: allow native Linux ext4 or tmpfs; forbid /mnt/* & 9p/v9fs/drvfs."""
    resolved = Path(path).expanduser().resolve()
    resolved_str = str(resolved)
    if re.match(r"^/mnt/[a-zA-Z](/|$)", resolved_str) or resolved_str.startswith("/mnt/"):
        fs_type = eval_lib.get_fs_type(resolved)
        raise RuntimeError(
            f"Output path {resolved} resides under /mnt ({fs_type!r}); "
            "must be native Linux ext4 or tmpfs (never /mnt/c)."
        )
    fs_type = eval_lib.get_fs_type(resolved)
    if fs_type in _FORBIDDEN_OUTPUT_FS_TYPES or fs_type not in _ALLOWED_OUTPUT_FS_TYPES:
        raise RuntimeError(
            f"Output path {resolved} has disallowed filesystem {fs_type!r}; "
            "expected native Linux ext4 ('ext2/ext3') or 'tmpfs'."
        )
    return fs_type


def collect_provenance(
    output_dir: Path,
    bin_path: Path,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Collect live repository & binary provenance excluding `output_dir` self-artifacts."""
    repo = Path(repo_root if repo_root is not None else eval_lib.REPO_ROOT).expanduser().resolve()
    out_resolved = Path(output_dir).expanduser().resolve()
    git_dirty, git_dirty_paths, git_err = eval_lib.collect_git_dirty_status(
        repo_root=repo,
        run_dir=out_resolved,
    )
    git_commit = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    git_branch = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--abbrev-ref", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    exe_resolved = Path(bin_path).expanduser().resolve()
    exe_sha256 = (
        hashlib.sha256(exe_resolved.read_bytes()).hexdigest()
        if exe_resolved.is_file()
        else ""
    )
    prov: dict[str, Any] = {
        "collected_at_utc": _utc_now(),
        "git_commit": git_commit,
        "git_branch": git_branch,
        "git_dirty": git_dirty,
        "git_dirty_paths": git_dirty_paths,
        "epochfs_bin": str(exe_resolved),
        "epochfs_sha256": exe_sha256,
    }
    if git_err is not None:
        prov["git_status_error"] = git_err
    return prov


def _isolated_env(state_home: Path, runtime_dir: Path) -> dict[str, str]:
    env = os.environ.copy()
    extra_bins = [
        str(Path.home() / ".cargo" / "bin"),
        str(Path.home() / ".gemini" / "antigravity" / "bin"),
        str(Path.home() / ".local" / "bin"),
    ]
    env["PATH"] = ":".join([*extra_bins, env.get("PATH", "")])
    env["XDG_STATE_HOME"] = str(state_home)
    env["EPOCHFS_RUNTIME_DIR"] = str(runtime_dir)
    env.pop("EPOCHFS_FAILPOINT", None)
    return env


def _git_env(base_env: dict[str, str] | None = None) -> dict[str, str]:
    env = (base_env or os.environ).copy()
    env["GIT_CONFIG_GLOBAL"] = "/dev/null"
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    return env


def _resolve_pytest_invocation(env: dict[str, str]) -> list[str]:
    """Return a `<python> -m pytest` command list using stdlib probe."""
    probe = subprocess.run(
        [sys.executable, "-c", "import pytest"],
        env=env,
        capture_output=True,
        text=True,
    )
    if probe.returncode == 0:
        return [sys.executable, "-m", "pytest"]

    pytest_exe = shutil.which("pytest", path=env.get("PATH"))
    if pytest_exe:
        p = Path(pytest_exe)
        try:
            first_line = p.read_bytes().splitlines()[0].decode("utf-8", errors="ignore")
            if first_line.startswith("#!"):
                shebang_parts = first_line[2:].strip().split()
                if shebang_parts:
                    interp = shebang_parts[0]
                    if Path(interp).is_file():
                        probe2 = subprocess.run(
                            [interp, "-c", "import pytest"],
                            env=env,
                            capture_output=True,
                            text=True,
                        )
                        if probe2.returncode == 0:
                            return [interp, "-m", "pytest"]
        except OSError:
            pass
        return [pytest_exe]

    raise RuntimeError("pytest not found on system (neither `python3 -m pytest` nor `pytest` in PATH)")


def _is_elf_static_binary(path: Path) -> bool:
    """Inspect ELF64 program headers with stdlib `struct` to verify no PT_INTERP exists."""
    data = path.read_bytes()
    if len(data) < 64 or data[:4] != b"\x7fELF" or data[4] != 2 or data[5] != 1:
        return False
    e_phoff, = struct.unpack_from("<Q", data, 32)
    e_phentsize, e_phnum = struct.unpack_from("<HH", data, 54)
    PT_INTERP = 3
    for i in range(e_phnum):
        off = e_phoff + i * e_phentsize
        if off + 4 > len(data):
            break
        p_type, = struct.unpack_from("<I", data, off)
        if p_type == PT_INTERP:
            return False
    return e_phnum > 0


def _summarize_event(ev: dict[str, Any]) -> dict[str, Any]:
    before_st = ev.get("before_state") or {}
    after_st = ev.get("after_state") or {}
    meta = ev.get("meta") or {}
    tool = ev.get("tool") or {}
    return {
        "seq": ev.get("seq"),
        "tx_id": ev.get("tx_id"),
        "op": ev.get("op"),
        "branch_id": ev.get("branch_id"),
        "rel_path": ev.get("rel_path"),
        "dst_path": ev.get("dst_path"),
        "actor_id": ev.get("actor_id"),
        "session_id": ev.get("session_id"),
        "trust_level": ev.get("trust_level"),
        "evidence": ev.get("evidence"),
        "tool_name": tool.get("tool_name"),
        "pid": tool.get("pid"),
        "pre_exists": before_st.get("exists"),
        "pre_blake3": before_st.get("content_hash"),
        "post_exists": after_st.get("exists"),
        "post_blake3": after_st.get("content_hash"),
        "coalesced_count": meta.get("coalesced_count"),
        "conflict_status": meta.get("conflict_status"),
        "audit_reason": meta.get("audit_reason"),
        "concurrency": meta.get("concurrency"),
    }


def _new_env_box(workdir: Path, name: str) -> tuple[Path, Path, Path, Path, Path, dict[str, str]]:
    box = workdir / name
    if box.exists():
        shutil.rmtree(box)
    lower = box / "lower"
    ws = box / "ws"
    ws_a = box / "ws_agy_a"
    ws_b = box / "ws_agy_b"
    state_home = box / "state_home"
    runtime_dir = box / "runtime"
    for d in (lower, ws, ws_a, ws_b, state_home, runtime_dir):
        d.mkdir(parents=True, exist_ok=True)
        eval_lib.check_ext4(d)
    os.chmod(state_home, 0o700)
    os.chmod(runtime_dir, 0o700)
    env = _isolated_env(state_home, runtime_dir)
    return box, lower, ws, ws_a, ws_b, env


# ---------------------------------------------------------------------------
# Stage 2: E1.1 Compatibility & Git Coexistence Suite
# ---------------------------------------------------------------------------


def _run_e1_posix_semantics(
    ws: Path, ws_a: Path, ws_b: Path, bin_path: Path, env: dict[str, str]
) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        checks: dict[str, Any] = {}

        # 1. open(O_CREAT | O_EXCL | O_WRONLY) + EEXIST on duplicate O_EXCL
        p_excl = ws_a / "posix_excl.txt"
        fd = os.open(p_excl, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        try:
            os.write(fd, b"hello-posix")
            os.fsync(fd)
        finally:
            os.close(fd)

        excl_err = None
        try:
            fd_dup = os.open(p_excl, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            os.close(fd_dup)
        except OSError as exc:
            excl_err = exc.errno
        assert excl_err == errno.EEXIST, f"expected EEXIST on duplicate O_EXCL, got {excl_err}"
        checks["open_creat_excl_eexist"] = True

        # 2. O_TRUNC and O_APPEND
        fd_tr = os.open(p_excl, os.O_WRONLY | os.O_TRUNC)
        try:
            os.write(fd_tr, b"line1\n")
        finally:
            os.close(fd_tr)

        fd_ap = os.open(p_excl, os.O_WRONLY | os.O_APPEND)
        try:
            os.write(fd_ap, b"line2\n")
            os.fsync(fd_ap)
        finally:
            os.close(fd_ap)
        assert (ws / "posix_excl.txt").read_bytes() == b"line1\nline2\n"
        checks["open_trunc_append"] = True

        # 3. read / write / pread / pwrite
        p_rw = ws_a / "pread_pwrite.bin"
        fd_rw = os.open(p_rw, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
        try:
            os.write(fd_rw, b"0123456789ABCDEF")
            written_pw = os.pwrite(fd_rw, b"WXYZ", 4)
            assert written_pw == 4
            slice_pr = os.pread(fd_rw, 8, 2)
            assert slice_pr == b"23WXYZ89", f"unexpected pread bytes: {slice_pr!r}"
            os.lseek(fd_rw, 0, os.SEEK_SET)
            full_rd = os.read(fd_rw, 64)
            assert full_rd == b"0123WXYZ89ABCDEF"
            os.fsync(fd_rw)
        finally:
            os.close(fd_rw)
        assert (ws_b / "pread_pwrite.bin").read_bytes() == b"0123WXYZ89ABCDEF"
        checks["read_write_pread_pwrite"] = True

        # 4. truncate (shrink + zero-extend)
        os.truncate(p_rw, 6)
        assert p_rw.read_bytes() == b"0123WX"
        os.truncate(p_rw, 10)
        assert p_rw.read_bytes() == b"0123WX\x00\x00\x00\x00"
        checks["truncate_shrink_and_extend"] = True

        # 5. mkdir / rmdir / ENOTEMPTY / rename across dirs & overwrite existing
        dir_x = ws_a / "dir_x"
        dir_y = ws_a / "dir_y"
        os.mkdir(dir_x, 0o755)
        os.mkdir(dir_y, 0o755)
        (dir_x / "moving.txt").write_bytes(b"moving-payload\n")
        (dir_y / "target.txt").write_bytes(b"old-target\n")

        notempty_err = None
        try:
            os.rmdir(dir_x)
        except OSError as exc:
            notempty_err = exc.errno
        assert notempty_err == errno.ENOTEMPTY, f"expected ENOTEMPTY, got {notempty_err}"

        # Cross-directory rename & atomic overwrite of existing destination file
        os.rename(dir_x / "moving.txt", dir_y / "moved_step1.txt")
        assert not (dir_x / "moving.txt").exists()
        os.rmdir(dir_x)
        assert not dir_x.exists()

        os.rename(dir_y / "moved_step1.txt", dir_y / "target.txt")
        assert not (dir_y / "moved_step1.txt").exists()
        assert (ws / "dir_y" / "target.txt").read_bytes() == b"moving-payload\n"
        checks["mkdir_rmdir_rename_overwrite"] = True

        # 6. symlink / readlink / unlink
        sym_path = ws_a / "dir_y" / "target_link.lnk"
        os.symlink("target.txt", sym_path)
        assert os.readlink(sym_path) == "target.txt"
        assert sym_path.read_bytes() == b"moving-payload\n"
        os.unlink(sym_path)
        assert not sym_path.exists() and (dir_y / "target.txt").exists()
        checks["symlink_readlink_unlink"] = True

        # 7. chmod & utimensat (os.utime)
        os.chmod(p_excl, 0o750)
        mode_after = stat.S_IMODE(os.stat(p_excl).st_mode)
        assert mode_after == 0o750, f"expected mode 0o750, got {oct(mode_after)}"
        target_mtime = 1_700_000_123
        target_atime = 1_700_000_456
        os.utime(p_excl, (target_atime, target_mtime))
        st_after = os.stat(p_excl)
        assert int(st_after.st_mtime) == target_mtime, st_after.st_mtime
        checks["chmod_utimensat"] = True

        # 8. readdir (os.scandir / os.listdir)
        entries = {e.name: e.is_dir(follow_symlinks=False) for e in os.scandir(ws)}
        assert entries.get("posix_excl.txt") is False, entries
        assert entries.get("pread_pwrite.bin") is False, entries
        assert entries.get("dir_y") is True, entries
        checks["readdir"] = True

        # 9. Known boundaries: os.link -> EPERM, cross-view rename -> EXDEV
        hardlink_errno = None
        try:
            os.link(p_excl, ws_a / "hardlink_attempt.txt")
        except OSError as exc:
            hardlink_errno = exc.errno
        assert hardlink_errno == errno.EPERM, f"expected EPERM for hard link, got {hardlink_errno}"

        exdev_errno = None
        try:
            os.rename(ws_a / "posix_excl.txt", ws_b / "cross_view_renamed.txt")
        except OSError as exc:
            exdev_errno = exc.errno
        assert exdev_errno == errno.EXDEV, f"expected EXDEV across mount views, got {exdev_errno}"

        hist = eval_lib.run_cli(
            ["history", "--mount", str(ws), "--limit", "50", "--json"],
            bin_path=bin_path,
            env=env,
            parse_json=True,
        )
        ops_seen = sorted({e["op"] for e in hist})

    return {
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "checks": checks,
        "hardlink_errno": errno.errorcode.get(hardlink_errno, str(hardlink_errno)),
        "cross_view_rename_errno": errno.errorcode.get(exdev_errno, str(exdev_errno)),
        "recorded_ops": ops_seen,
    }


def _run_e1_static_binary(
    ws: Path,
    ws_a: Path,
    bin_path: Path,
    patcher_bin: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        assert patcher_bin.is_file() and os.access(patcher_bin, os.X_OK), patcher_bin
        is_static = _is_elf_static_binary(patcher_bin)
        assert is_static, f"{patcher_bin} is not a statically-linked ELF64 binary (has PT_INTERP)"

        target = ws_a / "static_patched.txt"
        p1 = "chunked-static-payload-v1-alpha-bravo\n"
        p2 = "overwritten-static-payload-v2-delta\n"
        h_empty = eval_lib.blake3_bytes(b"")
        h1 = eval_lib.blake3_bytes(p1.encode("utf-8"))
        h2 = eval_lib.blake3_bytes(p2.encode("utf-8"))

        # Run 1: create + 4 write() chunks + fsync
        r1 = subprocess.run(
            [str(patcher_bin), str(target), p1, "--chunks", "4", "--fsync"],
            cwd=str(ws_a),
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert r1.returncode == 0
        assert (ws / "static_patched.txt").read_text(encoding="utf-8") == p1
        # Wait past 50ms coalesce window so Run 1 and Run 2 emit distinct version events
        time.sleep(0.12)

        # Run 2: overwrite + 3 write() chunks + fsync
        r2 = subprocess.run(
            [str(patcher_bin), str(target), p2, "--chunks", "3", "--fsync"],
            cwd=str(ws_a),
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert r2.returncode == 0
        assert (ws / "static_patched.txt").read_text(encoding="utf-8") == p2
        time.sleep(0.12)

        events = eval_lib.run_cli(
            ["history", "--mount", str(ws), "--path", "static_patched.txt", "--json"],
            bin_path=bin_path,
            env=env,
            parse_json=True,
        )
        events_sorted = sorted(events, key=lambda e: e["seq"])
        mut_events = [e for e in events_sorted if e["op"] in {"Create", "Write"}]
        assert len(mut_events) >= 2, f"expected >=2 static_patcher events, got {events_sorted}"

        for ev in mut_events:
            assert ev["tool"]["tool_name"] == "static_patcher", ev
            assert ev["actor_id"] == "agent:antigravity", ev
            assert ev["session_id"] == "agy-s1", ev
            assert ev["trust_level"] == "L3", ev

        ev_v1 = next(
            (e for e in mut_events if (e.get("after_state") or {}).get("content_hash") == h1),
            None,
        )
        ev_v2 = next(
            (e for e in mut_events if (e.get("after_state") or {}).get("content_hash") == h2),
            None,
        )
        assert ev_v1 is not None, f"missing event with post_blake3={h1}: {mut_events}"
        assert ev_v2 is not None, f"missing event with post_blake3={h2}: {mut_events}"
        assert ev_v1["meta"]["coalesced_count"] >= 4, ev_v1
        assert ev_v2["before_state"]["content_hash"] == h1, ev_v2
        assert ev_v2["after_state"]["content_hash"] == h2, ev_v2
        assert ev_v2["meta"]["coalesced_count"] == 3, ev_v2
        if ev_v1["before_state"].get("exists"):
            assert ev_v1["before_state"]["content_hash"] == h_empty, ev_v1

    return {
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "elf_static_no_pt_interp": is_static,
        "events_captured": len(mut_events),
        "tool_name_exact_rate": 1.0,
        "verified_events": [_summarize_event(ev_v1), _summarize_event(ev_v2)],
    }


def _run_e1_shell_subprocess_chain(
    ws: Path,
    ws_b: Path,
    bin_path: Path,
    patcher_bin: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        # 1. Multi-layer nested bash -c "sh -c '...'" with pipe redirection inside isolated L3 view
        nested_cmd = (
            "sh -c 'echo layer1-pipe | cat > nested_chain.txt && "
            "sh -c \"echo layer2-redirect >> nested_chain.txt\"'"
        )
        subprocess.run(
            ["bash", "-c", nested_cmd],
            cwd=str(ws_b),
            env=env,
            check=True,
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        assert (ws / "nested_chain.txt").read_text(encoding="utf-8") == (
            "layer1-pipe\nlayer2-redirect\n"
        )

        # 2. Multi-layer nested shell via `epochfs run` (default cgroup/subreaper + explicit --no-cgroup L2)
        eval_lib.run_cli(
            [
                "run",
                "--actor",
                "agent:codex",
                "--session",
                "chain-cg",
                "--cwd",
                str(ws),
                "--",
                "bash",
                "-c",
                "sh -c 'printf \"from-run-cg\\n\" > run_cg_chain.txt'",
            ],
            bin_path=bin_path,
            env=env,
            check=True,
        )
        eval_lib.run_cli(
            [
                "run",
                "--no-cgroup",
                "--actor",
                "agent:claude",
                "--session",
                "chain-l2",
                "--cwd",
                str(ws),
                "--",
                "bash",
                "-c",
                "sh -c 'printf \"from-run-l2\\n\" > run_l2_chain.txt'",
            ],
            bin_path=bin_path,
            env=env,
            check=True,
        )

        # 3. Ultra-short-lived (<5ms) subprocess probes inside isolated view ws_b & epochfs run
        short_probe_count = 12
        short_durations_ms: list[float] = []
        for idx in range(short_probe_count):
            target = ws_b / f"short_probe_{idx}.txt"
            t0 = time.monotonic_ns()
            subprocess.run(
                [str(patcher_bin), str(target), f"sp-{idx}\n"],
                cwd=str(ws_b),
                env=env,
                check=True,
            )
            short_durations_ms.append((time.monotonic_ns() - t0) / 1_000_000.0)

        time.sleep(0.12)
        events = eval_lib.run_cli(
            ["history", "--mount", str(ws), "--limit", "200", "--json"],
            bin_path=bin_path,
            env=env,
            parse_json=True,
        )

        def latest_ev(rel: str) -> dict[str, Any]:
            matches = [e for e in events if e["rel_path"] == rel]
            assert matches, f"missing event for {rel}"
            return max(matches, key=lambda e: e["seq"])

        ev_nested = latest_ev("nested_chain.txt")
        assert ev_nested["actor_id"] == "agent:antigravity", ev_nested
        assert ev_nested["session_id"] == "agy-s2", ev_nested
        assert ev_nested["trust_level"] == "L3" and ev_nested["evidence"] == "MountView", ev_nested

        ev_cg = latest_ev("run_cg_chain.txt")
        assert ev_cg["actor_id"] == "agent:codex" and ev_cg["session_id"] == "chain-cg", ev_cg
        assert ev_cg["trust_level"] in {"L3", "L2"}, ev_cg

        ev_l2 = latest_ev("run_l2_chain.txt")
        assert ev_l2["actor_id"] == "agent:claude" and ev_l2["session_id"] == "chain-l2", ev_l2
        assert ev_l2["trust_level"] == "L2" and ev_l2["evidence"] == "ProcLineage", ev_l2

        short_session_accurate = 0
        short_tool_recognized = 0
        sub_5ms_count = sum(1 for d in short_durations_ms if d < 5.0)
        for idx in range(short_probe_count):
            ev_sp = latest_ev(f"short_probe_{idx}.txt")
            if (
                ev_sp["actor_id"] == "agent:antigravity"
                and ev_sp["session_id"] == "agy-s2"
                and ev_sp["trust_level"] == "L3"
            ):
                short_session_accurate += 1
            tname = (ev_sp.get("tool") or {}).get("tool_name") or ""
            if tname and tname != "unknown":
                short_tool_recognized += 1

        assert short_session_accurate == short_probe_count, (
            short_session_accurate,
            short_probe_count,
        )

    return {
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "nested_view_trust": f"{ev_nested['trust_level']}({ev_nested['evidence']})",
        "epochfs_run_default_trust": f"{ev_cg['trust_level']}({ev_cg['evidence']})",
        "epochfs_run_subreaper_trust": f"{ev_l2['trust_level']}({ev_l2['evidence']})",
        "short_lived_probes": {
            "total": short_probe_count,
            "sub_5ms_samples": sub_5ms_count,
            "median_duration_ms": round(sorted(short_durations_ms)[short_probe_count // 2], 3),
            "min_duration_ms": round(min(short_durations_ms), 3),
            "session_attribution_accuracy": short_session_accurate / short_probe_count,
            "tool_name_recognized": short_tool_recognized,
            "tool_name_recognition_rate": round(short_tool_recognized / short_probe_count, 4),
        },
    }


def _run_e1_toolchain_integration(
    workdir: Path,
    bin_path: Path,
) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        fixture_dir = eval_lib.REPO_ROOT / "fixtures" / "agent_bugfix_repo"
        box, lower, ws, ws_a, _ws_b, env = _new_env_box(workdir, "e1_toolchain")

        # Stage fixture into lower before init so baseline files exist cleanly
        skip_names = {".git", "target", "__pycache__", ".pytest_cache"}
        for item in fixture_dir.rglob("*"):
            rel = item.relative_to(fixture_dir)
            if any(part in skip_names for part in rel.parts) or rel.name.endswith(".pyc"):
                continue
            dst = lower / rel
            if item.is_dir():
                dst.mkdir(parents=True, exist_ok=True)
            else:
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(item, dst)

        ws_name = f"e1-tc-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(
                    actor="agent:antigravity",
                    session="agy-s1",
                    view_dir=ws_a,
                )

                # Apply the 2 preset bugfixes INSIDE the live FUSE mount so source edits are tracked!
                py_src = ws_a / "py_audit" / "shared_core.py"
                py_before = py_src.read_text(encoding="utf-8")
                assert "return ack_count > required" in py_before
                py_after = py_before.replace(
                    "return ack_count > required", "return ack_count >= required", 1
                )
                py_src.write_text(py_after, encoding="utf-8")

                rs_src = ws_a / "src" / "quota.rs"
                rs_before = rs_src.read_text(encoding="utf-8")
                assert "delta_ms < window_ms" in rs_before
                rs_after = rs_before.replace(
                    "delta_ms < window_ms", "delta_ms <= window_ms", 1
                )
                rs_src.write_text(rs_after, encoding="utf-8")

                tc_env = env.copy()
                tc_env["CARGO_TARGET_DIR"] = str(ws_a / "target")
                tc_env.pop("PYTHONDONTWRITEBYTECODE", None)

                cargo_build = subprocess.run(
                    ["cargo", "build", "--offline"],
                    cwd=str(ws_a),
                    env=tc_env,
                    capture_output=True,
                    text=True,
                    timeout=180.0,
                )
                assert cargo_build.returncode == 0, (
                    f"cargo build failed ({cargo_build.returncode}):\n{cargo_build.stderr}"
                )

                cargo_test = subprocess.run(
                    ["cargo", "test", "--offline"],
                    cwd=str(ws_a),
                    env=tc_env,
                    capture_output=True,
                    text=True,
                    timeout=180.0,
                )
                assert cargo_test.returncode == 0, (
                    f"cargo test failed ({cargo_test.returncode}):\n{cargo_test.stdout}\n{cargo_test.stderr}"
                )
                assert "4 passed; 0 failed" in cargo_test.stdout, cargo_test.stdout

                pytest_cmd = [*_resolve_pytest_invocation(tc_env), "-q"]
                pytest_proc = subprocess.run(
                    pytest_cmd,
                    cwd=str(ws_a),
                    env=tc_env,
                    capture_output=True,
                    text=True,
                    timeout=60.0,
                )
                assert pytest_proc.returncode == 0, (
                    f"pytest failed ({pytest_proc.returncode}):\n{pytest_proc.stdout}\n{pytest_proc.stderr}"
                )
                assert "4 passed" in pytest_proc.stdout, pytest_proc.stdout

                time.sleep(0.15)
                status = eval_lib.run_cli(
                    ["status", "--mount", str(ws), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                stats = eval_lib.run_cli(
                    ["stats", "--mount", str(ws), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                bypass_evs = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--op", "BypassWrite", "--limit", "200", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                py_hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "py_audit/shared_core.py", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                rs_hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "src/quota.rs", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )

                bypass_paths = sorted({e["rel_path"] for e in bypass_evs})
                bypass_reasons = sorted(
                    {
                        (e.get("meta") or {}).get("audit_reason") or ""
                        for e in bypass_evs
                    }
                )
                has_target_bypass = any(
                    p == "target" or p.startswith("target/") for p in bypass_paths
                )
                has_pycache_bypass = any(
                    "__pycache__" in p or "__pycache__" in r
                    for p in bypass_paths
                    for r in bypass_reasons
                )
                assert has_target_bypass, f"expected target BypassWrite, got {bypass_evs}"
                assert has_pycache_bypass, f"expected __pycache__ BypassWrite, got {bypass_evs}"

                # Verify controlled source edits are 100% tracked with exact post BLAKE3
                exp_py_b3 = eval_lib.blake3_bytes(py_after.encode("utf-8"))
                exp_rs_b3 = eval_lib.blake3_bytes(rs_after.encode("utf-8"))
                assert any(
                    (e.get("after_state") or {}).get("content_hash") == exp_py_b3
                    for e in py_hist
                ), py_hist
                assert any(
                    (e.get("after_state") or {}).get("content_hash") == exp_rs_b3
                    for e in rs_hist
                ), rs_hist

                # Verify zero target/ or __pycache__/ entries leaked into controlled tree_entries
                state_dir = Path(status["state_dir"])
                conn = sqlite3.connect(f"file:{state_dir / 'meta.db'}?mode=ro", uri=True)
                try:
                    leaked_rows = conn.execute(
                        "SELECT rel_path FROM tree_entries WHERE branch_id = 'main' AND "
                        "(rel_path = 'target' OR rel_path LIKE 'target/%' "
                        "OR rel_path LIKE '%__pycache__%' OR rel_path LIKE '%.pyc')"
                    ).fetchall()
                finally:
                    conn.close()
                assert leaked_rows == [], f"bypassed artifacts leaked into tree_entries: {leaked_rows}"
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    return {
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "cargo_build_exit": cargo_build.returncode,
        "cargo_test_exit": cargo_test.returncode,
        "pytest_command": pytest_cmd,
        "pytest_exit": pytest_proc.returncode,
        "bypass_events_count": stats["bypass_events"],
        "bypass_group_paths": bypass_paths,
        "bypass_audit_reasons": bypass_reasons,
        "leaked_bypass_in_tree_entries": 0,
        "tracked_source_edits_verified": ["py_audit/shared_core.py", "src/quota.rs"],
    }


def _run_e1_git_coexistence(
    workdir: Path,
    bin_path: Path,
    git_log_path: Path,
    provenance: dict[str, Any],
) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        box, lower, ws, ws_a, _ws_b, env = _new_env_box(workdir, "e1_git_coexist")
        ws_name = f"e1-git-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)

        log_lines: list[str] = [
            f"# provenance: {json.dumps(provenance, sort_keys=True)}",
            f"# EpochFS E1.1 Git Coexistence & Audit Rescue Log ({_utc_now()})",
            "",
        ]
        git_cmd_count = 0

        def run_logged(cmd: Sequence[str], cwd: Path, cmd_env: dict[str, str]) -> subprocess.CompletedProcess[str]:
            nonlocal git_cmd_count
            git_cmd_count += 1
            proc = subprocess.run(
                list(cmd),
                cwd=str(cwd),
                env=cmd_env,
                capture_output=True,
                text=True,
                timeout=30.0,
            )
            log_lines.append(f"## [{git_cmd_count}] cwd={cwd}")
            log_lines.append(f"$ {' '.join(cmd)}")
            log_lines.append(f"exit_code={proc.returncode}")
            if proc.stdout.strip():
                log_lines.append("--- stdout ---")
                log_lines.append(proc.stdout.rstrip())
            if proc.stderr.strip():
                log_lines.append("--- stderr ---")
                log_lines.append(proc.stderr.rstrip())
            log_lines.append("")
            if proc.returncode != 0:
                git_log_path.parent.mkdir(parents=True, exist_ok=True)
                git_log_path.write_text("\n".join(log_lines) + "\n", encoding="utf-8")
                raise RuntimeError(
                    f"command failed (rc={proc.returncode}): {cmd}\n{proc.stdout}\n{proc.stderr}"
                )
            return proc

        g_env = _git_env(env)
        git_base = [
            "git",
            "-c",
            "user.name=EpochFS E1",
            "-c",
            "user.email=e1@epochfs.local",
            "-c",
            "commit.gpgsign=false",
        ]

        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)

                # 1. git init -> add -> commit (c1 on main)
                run_logged([*git_base, "init", "-b", "main"], ws, g_env)
                (ws / "app.txt").write_text("main-v1\n", encoding="utf-8")
                run_logged([*git_base, "add", "app.txt"], ws, g_env)
                run_logged([*git_base, "commit", "-m", "feat: initial commit c1 on main"], ws, g_env)

                # 2. git switch -c feature -> modify & commit (f1 on feature)
                run_logged([*git_base, "switch", "-c", "feature"], ws, g_env)
                (ws_a / "feature.txt").write_text("feature-v1\n", encoding="utf-8")
                run_logged([*git_base, "add", "feature.txt"], ws, g_env)
                run_logged([*git_base, "commit", "-m", "feat: add feature.txt on feature"], ws, g_env)

                # 3. git switch main -> modify another file & commit (c2 on main)
                run_logged([*git_base, "switch", "main"], ws, g_env)
                (ws / "main_extra.txt").write_text("main-extra-v1\n", encoding="utf-8")
                run_logged([*git_base, "add", "main_extra.txt"], ws, g_env)
                run_logged([*git_base, "commit", "-m", "feat: add main_extra.txt on main"], ws, g_env)
                sha_main_c2 = run_logged([*git_base, "rev-parse", "HEAD"], ws, g_env).stdout.strip()

                # 4. git switch feature -> git rebase main
                run_logged([*git_base, "switch", "feature"], ws, g_env)
                run_logged([*git_base, "rebase", "main"], ws, g_env)

                # 5. Modify working-tree files (uncommitted draft), checkpoint cp-draft, then git reset --hard HEAD~1
                draft_app = "main-v1\nuncommitted-precious-draft-line\n"
                draft_feat = "feature-v1\nuncommitted-feature-draft\n"
                (ws_a / "app.txt").write_text(draft_app, encoding="utf-8")
                (ws_a / "feature.txt").write_text(draft_feat, encoding="utf-8")
                run_logged(
                    [
                        str(bin_path),
                        "checkpoint",
                        "create",
                        "--mount",
                        str(ws),
                        "cp-draft",
                        "--note",
                        "pre-reset working tree draft",
                        "--json",
                    ],
                    ws,
                    env,
                )

                # `git reset --hard HEAD~1` both wipes uncommitted draft edits AND moves HEAD to trigger GitTransition Reset
                run_logged([*git_base, "reset", "--hard", "HEAD~1"], ws, g_env)
                assert (ws / "app.txt").read_text(encoding="utf-8") == "main-v1\n"
                assert not (ws / "feature.txt").exists()

                # 6. Rescue working-tree draft via `epochfs restore` and verify `.git/**` untouched
                run_logged(
                    [
                        str(bin_path),
                        "restore",
                        "--mount",
                        str(ws),
                        "@cp:cp-draft",
                        "--actor",
                        "user:local",
                        "--session",
                        "user-main",
                        "--json",
                    ],
                    ws,
                    env,
                )
                rescued_app = (ws / "app.txt").read_text(encoding="utf-8")
                rescued_feat = (ws / "feature.txt").read_text(encoding="utf-8")
                draft_rescued = (rescued_app == draft_app) and (rescued_feat == draft_feat)
                assert draft_rescued, (rescued_app, rescued_feat)
                head_after_restore = run_logged([*git_base, "rev-parse", "HEAD"], ws, g_env).stdout.strip()
                assert head_after_restore == sha_main_c2, (head_after_restore, sha_main_c2)

                # 7. Verify `git fsck --full --strict` inside mount AND on lower_dir
                fsck_mnt = run_logged([*git_base, "fsck", "--full", "--strict"], ws, g_env)
                fsck_lower = run_logged([*git_base, "fsck", "--full", "--strict"], lower, g_env)
                for out in (fsck_mnt.stdout + fsck_mnt.stderr, fsck_lower.stdout + fsck_lower.stderr):
                    low = out.lower()
                    assert "error" not in low and "missing" not in low and "broken" not in low, out

                sidecars = [
                    str(p.relative_to(lower))
                    for p in lower.rglob("*")
                    if ".epochfs-conflict." in p.name
                ]
                assert sidecars == [], f"unexpected conflict sidecars in git workflow: {sidecars}"
                git_untouched = (
                    head_after_restore == sha_main_c2
                    and fsck_mnt.returncode == 0
                    and fsck_lower.returncode == 0
                    and len(sidecars) == 0
                )

                # 8. Query `epochfs history --op GitTransition --json`
                tr_proc = run_logged(
                    [
                        str(bin_path),
                        "history",
                        "--mount",
                        str(ws),
                        "--op",
                        "GitTransition",
                        "--limit",
                        "100",
                        "--json",
                    ],
                    ws,
                    env,
                )
                transitions = json.loads(tr_proc.stdout)
                reasons = [
                    (e.get("meta") or {}).get("audit_reason") or "" for e in transitions
                ]
                op_counts = {
                    op_name: sum(1 for r in reasons if r.startswith(f"git_op={op_name};"))
                    for op_name in ("Commit", "Switch", "Rebase", "Reset")
                }
                for req_op in ("Commit", "Switch", "Rebase", "Reset"):
                    assert op_counts[req_op] >= 1, (
                        f"expected GitTransition {req_op} >= 1, got {op_counts} (reasons={reasons})"
                    )
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

        git_log_path.parent.mkdir(parents=True, exist_ok=True)
        git_log_path.write_text("\n".join(log_lines) + "\n", encoding="utf-8")

    return {
        "pass": bool(draft_rescued and git_untouched),
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "commands_executed": git_cmd_count,
        "git_coexist_log": str(git_log_path),
        "git_fsck_strict_exit": fsck_mnt.returncode,
        "draft_rescued_by_epochfs_restore": draft_rescued,
        "git_dir_untouched_by_restore": git_untouched,
        "git_transition_counts": op_counts,
        "git_transition_reasons": reasons,
    }


def _run_e1_boundary_probes(
    workdir: Path,
    bin_path: Path,
    posix_res: dict[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    with eval_lib.Timer() as timer:
        box, lower, ws, ws_a, _ws_b, env = _new_env_box(workdir, "e1_boundaries")
        (lower / "mmap_target.bin").write_bytes(b"A" * 64)
        (lower / "oob_tracked.txt").write_bytes(b"tracked-committed-v0\n")

        ws_name = f"e1-bnd-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)

        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)
                eval_lib.run_cli(
                    ["checkpoint", "create", "--mount", str(ws), "cp-bnd0", "--json"],
                    bin_path=bin_path,
                    env=env,
                )

                # Probe A: mmap(PROT_WRITE, MAP_SHARED) + msync + close
                mmap_path = ws_a / "mmap_target.bin"
                mmap_payload = b"M" * 64
                expected_mmap_b3 = eval_lib.blake3_bytes(mmap_payload)

                fd = os.open(mmap_path, os.O_RDWR)
                try:
                    mm = mmap.mmap(
                        fd, 64, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ | mmap.PROT_WRITE
                    )
                    try:
                        mm[0:64] = mmap_payload
                        evs_before_msync = eval_lib.run_cli(
                            ["history", "--mount", str(ws), "--path", "mmap_target.bin", "--json"],
                            bin_path=bin_path,
                            env=env,
                            parse_json=True,
                        )
                        mm.flush()  # msync(MS_SYNC)
                        evs_after_msync = eval_lib.run_cli(
                            ["history", "--mount", str(ws), "--path", "mmap_target.bin", "--json"],
                            bin_path=bin_path,
                            env=env,
                            parse_json=True,
                        )
                    finally:
                        mm.close()
                finally:
                    os.close(fd)

                time.sleep(0.12)
                evs_after_close = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "mmap_target.bin", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert (ws / "mmap_target.bin").read_bytes() == mmap_payload
                assert len(evs_after_close) >= 1, evs_after_close
                latest_mmap_ev = max(evs_after_close, key=lambda e: e["seq"])
                actual_mmap_b3 = (latest_mmap_ev.get("after_state") or {}).get("content_hash")
                post_b3_matches = actual_mmap_b3 == expected_mmap_b3
                assert post_b3_matches, latest_mmap_ev

                mmap_probe = {
                    "events_before_msync": len(evs_before_msync),
                    "events_after_msync_while_open": len(evs_after_msync),
                    "events_after_close": len(evs_after_close),
                    "post_blake3_matches": post_b3_matches,
                    "observed_actor_id": latest_mmap_ev["actor_id"],
                    "observed_session_id": latest_mmap_ev["session_id"],
                    "observed_trust_level": latest_mmap_ev["trust_level"],
                    "observed_evidence": latest_mmap_ev["evidence"],
                    "observed_tool_name": (latest_mmap_ev.get("tool") or {}).get("tool_name"),
                }

                # Probe B: Out-of-band direct write to lower_dir (bypassing /dev/fuse)
                (lower / "oob_tracked.txt").write_bytes(b"tampered-directly-in-lower\n")
                (lower / "oob_untracked.txt").write_bytes(b"created-directly-in-lower\n")

                oob_hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "oob_tracked.txt", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                status_online = eval_lib.run_cli(
                    ["status", "--mount", str(ws), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                fsck_online = eval_lib.run_cli(
                    ["fsck", "--mount", str(ws), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert len(oob_hist) == 0, f"direct lower write should bypass FUSE: {oob_hist}"
                assert fsck_online["ok"] is True, fsck_online
                assert fsck_online["lower_sync"]["drifted_paths"] >= 1, fsck_online

            fsck_offline = eval_lib.run_cli(
                ["fsck", "--lower", str(lower), "--check-only", "--json"],
                bin_path=bin_path,
                env=env,
                parse_json=True,
                check=False,
            )
            # Unmounted drift is an inconsistency (ok=false, exit 1) without any damaged reference.
            assert fsck_offline["ok"] is False and not fsck_offline["errors"], fsck_offline
            assert fsck_offline["lower_sync"]["drifted_paths"] >= 1, fsck_offline
            assert fsck_offline["dangling_refs"] == 0, fsck_offline
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    oob_probe = {
        "fuse_events_captured_on_direct_lower_write": len(oob_hist),
        "status_tail_while_mounted": status_online.get("tail"),
        "online_fsck_ok": fsck_online["ok"],
        "online_fsck_drifted_paths_detected": fsck_online["lower_sync"]["drifted_paths"],
        "online_fsck_warnings": fsck_online.get("warnings", []),
        "offline_fsck_ok": fsck_offline["ok"],
        "offline_fsck_drifted_paths_detected": fsck_offline["lower_sync"]["drifted_paths"],
        "offline_fsck_dangling_refs": fsck_offline["dangling_refs"],
    }

    if mmap_probe["events_after_msync_while_open"] >= 1:
        mmap_behavior = (
            f"In-memory MAP_SHARED writes emit {mmap_probe['events_before_msync']} events prior to msync; "
            f"invoking msync(MS_SYNC) flushes dirty kernel pages through FUSE and seals "
            f"{mmap_probe['events_after_msync_while_open']} event(s) while the file descriptor is still open; "
            f"closing the handle with no further writes keeps total events at {mmap_probe['events_after_close']} "
            f"(post_blake3_matches={mmap_probe['post_blake3_matches']}, "
            f"trust={mmap_probe['observed_trust_level']}/{mmap_probe['observed_evidence']}, "
            f"actor={mmap_probe['observed_actor_id']}, session={mmap_probe['observed_session_id']}, "
            f"tool={mmap_probe['observed_tool_name']})."
        )
    else:
        mmap_behavior = (
            f"In-memory MAP_SHARED writes emit {mmap_probe['events_before_msync']} events prior to msync "
            f"and {mmap_probe['events_after_msync_while_open']} while open, sealing "
            f"{mmap_probe['events_after_close']} event(s) on handle close "
            f"(post_blake3_matches={mmap_probe['post_blake3_matches']}, "
            f"trust={mmap_probe['observed_trust_level']}/{mmap_probe['observed_evidence']}, "
            f"actor={mmap_probe['observed_actor_id']}, session={mmap_probe['observed_session_id']}, "
            f"tool={mmap_probe['observed_tool_name']})."
        )

    posix_link_metrics = {
        "hardlink_errno": posix_res["hardlink_errno"],
        "cross_view_rename_errno": posix_res["cross_view_rename_errno"],
    }
    attr_boundary = status_online.get("attribution_boundary") or {}

    disclosures = [
        {
            "boundary_id": "BND-MMAP-SHARED",
            "surface": "mmap(PROT_READ|PROT_WRITE, MAP_SHARED)",
            "observed_behavior": mmap_behavior,
            "probe_metrics": mmap_probe,
        },
        {
            "boundary_id": "BND-DIRECT-LOWER-BYPASS",
            "surface": "Direct out-of-band writes to backing lower_dir",
            "observed_behavior": (
                "Mutations applied directly to lower_dir bypass /dev/fuse VFS interception "
                f"(fuse_events_captured={oob_probe['fuse_events_captured_on_direct_lower_write']}), "
                f"but `epochfs fsck --mount` detects tree drift "
                f"(drifted_paths={oob_probe['online_fsck_drifted_paths_detected']}) and emits warnings "
                f"without corrupting CAS/WAL invariants (dangling_refs={oob_probe['offline_fsck_dangling_refs']})."
            ),
            "probe_metrics": oob_probe,
        },
        {
            "boundary_id": "BND-POSIX-LINK-AND-CROSS-VIEW-RENAME",
            "surface": "Hard links (`link(2)`) and cross-view `rename(2)`",
            "observed_behavior": (
                f"Measured `os.link` inside EpochFS returns {posix_link_metrics['hardlink_errno']} "
                "so per-path logical tree tracking stays unambiguous; measured `os.rename` across "
                f"distinct FUSE mount views returns {posix_link_metrics['cross_view_rename_errno']} "
                "at the VFS superblock boundary."
            ),
            "probe_metrics": posix_link_metrics,
        },
        {
            "boundary_id": "BND-SHARED-MOUNT-PID",
            "surface": "Shared single-mountpoint multi-session daemon PID",
            "observed_behavior": (
                f"Active isolated L3 views={attr_boundary.get('isolated_views_count', 0)}; "
                f"{attr_boundary.get('shared_mount_pid_note', '')}"
            ),
            "probe_metrics": attr_boundary,
        },
    ]

    return (
        {
            # Drift must be reported (ok=false) while every reference stays intact.
            "pass": bool(
                mmap_probe["post_blake3_matches"]
                and not oob_probe["offline_fsck_ok"]
                and oob_probe["offline_fsck_drifted_paths_detected"] >= 1
                and oob_probe["offline_fsck_dangling_refs"] == 0
            ),
            "elapsed_ms": round(timer.elapsed_ms, 3),
            "mmap_shared_probe": mmap_probe,
            "direct_lower_bypass_probe": oob_probe,
            "posix_boundary_probe": posix_link_metrics,
        },
        disclosures,
    )


def run_stage_e1(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir).resolve()
    out_dir = Path(args.output_dir).resolve()
    bin_path = Path(args.bin).resolve()
    patcher_bin = Path(args.patcher).resolve()
    stage1_summary = json.loads(Path(args.stage1_json).read_text(encoding="utf-8"))

    eval_lib.check_ext4(workdir)
    check_output_dir_fs(out_dir)

    git_log_path = out_dir / "git_coexist.log"
    compat_report_path = out_dir / "compat_report.json"
    initial_prov = collect_provenance(out_dir, bin_path)

    with eval_lib.Timer() as total_timer:
        box, lower, ws, ws_a, ws_b, env = _new_env_box(workdir, "e1_main_views")
        ws_name = f"e1-main-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)
                handle.add_view(actor="agent:antigravity", session="agy-s2", view_dir=ws_b)

                print("  [E1.1 1/6] posix_semantics ...")
                posix_res = _run_e1_posix_semantics(ws, ws_a, ws_b, bin_path, env)

                print("  [E1.1 2/6] static_binary ...")
                static_res = _run_e1_static_binary(ws, ws_a, bin_path, patcher_bin, env)

                print("  [E1.1 3/6] shell_subprocess_chain ...")
                shell_res = _run_e1_shell_subprocess_chain(ws, ws_b, bin_path, patcher_bin, env)
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

        print("  [E1.1 4/6] toolchain_integration (cargo build/test + pytest) ...")
        toolchain_res = _run_e1_toolchain_integration(workdir, bin_path)

        print("  [E1.1 5/6] git_coexistence (init/commit/switch/rebase/reset/restore/fsck) ...")
        git_res = _run_e1_git_coexistence(workdir, bin_path, git_log_path, initial_prov)

        print("  [E1.1 6/6] boundary_probes (mmap MAP_SHARED + direct lower_dir) ...")
        boundary_res, disclosures = _run_e1_boundary_probes(workdir, bin_path, posix_res)

    suites = {
        "posix_semantics": posix_res,
        "static_binary": static_res,
        "shell_subprocess_chain": shell_res,
        "toolchain_integration": toolchain_res,
        "git_coexistence": git_res,
        "boundary_probes": boundary_res,
    }
    all_e1_passed = all(s["pass"] for s in suites.values())
    stage1_passed = bool(stage1_summary.get("pass", False))
    final_prov = collect_provenance(out_dir, bin_path)

    report = {
        "schema_version": "1",
        "generated_at_utc": _utc_now(),
        "provenance": final_prov,
        "mode": args.mode,
        "all_passed": stage1_passed and all_e1_passed,
        "elapsed_ms": round(total_timer.elapsed_ms, 3),
        "stage1_unit_and_integration_tests": stage1_summary,
        "e1_1_compatibility_suites": suites,
        "boundary_disclosures": disclosures,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    compat_report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {compat_report_path} and {git_log_path}")
    return 0 if report["all_passed"] else 1


# ---------------------------------------------------------------------------
# Stage 3: E5.1 Five-Scenario Concurrency Matrix
# ---------------------------------------------------------------------------


def _conc1_round(round_idx: int, workdir: Path, bin_path: Path) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        box, lower, ws, ws_a, ws_b, env = _new_env_box(workdir, f"conc1_r{round_idx}")
        v1_bytes = f"V1-CLEAN-R{round_idx}\n".encode() * 1024
        v2_bytes = f"V2-STREAM-R{round_idx}\n".encode() * 1200
        h_v1 = eval_lib.blake3_bytes(v1_bytes)
        h_v2 = eval_lib.blake3_bytes(v2_bytes)
        (lower / "shared.txt").write_bytes(v1_bytes)

        ws_name = f"conc1-r{round_idx}-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)
                handle.add_view(actor="agent:antigravity", session="agy-s2", view_dir=ws_b)

                dirty_ready = threading.Event()
                reader_sampled = threading.Event()
                writer_closed = threading.Event()

                def writer() -> None:
                    fd = os.open(ws_a / "shared.txt", os.O_WRONLY | os.O_TRUNC)
                    try:
                        half = len(v2_bytes) // 2
                        first_part = v2_bytes[:half]
                        second_part = v2_bytes[half:]
                        for pos in range(0, len(first_part), 4096):
                            os.write(fd, first_part[pos : pos + 4096])
                            time.sleep(0.004)
                        dirty_ready.set()
                        assert reader_sampled.wait(timeout=10.0)
                        for pos in range(0, len(second_part), 4096):
                            os.write(fd, second_part[pos : pos + 4096])
                            time.sleep(0.004)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                        writer_closed.set()

                wt = threading.Thread(target=writer, daemon=True)
                wt.start()
                assert dirty_ready.wait(timeout=10.0)

                torn_reads = 0
                reads_v1 = 0
                reads_v2 = 0
                for _ in range(8):
                    sample = (ws_b / "shared.txt").read_bytes()
                    if sample != v1_bytes:
                        torn_reads += 1
                    else:
                        reads_v1 += 1
                    time.sleep(0.005)
                reader_sampled.set()

                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    sample = (ws_b / "shared.txt").read_bytes()
                    if sample == v2_bytes:
                        reads_v2 += 1
                        if writer_closed.is_set() and reads_v2 >= 4:
                            break
                    elif sample == v1_bytes:
                        reads_v1 += 1
                    else:
                        torn_reads += 1
                    time.sleep(0.008)

                wt.join(timeout=10.0)
                assert torn_reads == 0, f"detected {torn_reads} torn reads!"
                assert reads_v1 >= 8 and reads_v2 >= 4, (reads_v1, reads_v2)

                readset_entries = eval_lib.run_cli(
                    [
                        "readset",
                        "show",
                        "--mount",
                        str(ws),
                        "--session",
                        "agy-s2",
                        "--all-versions",
                        "--json",
                    ],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                rs_hashes = sorted(
                    {
                        e["content_hash"]
                        for e in readset_entries
                        if e["rel_path"] == "shared.txt"
                    }
                )
                assert set(rs_hashes) == {h_v1, h_v2}, (rs_hashes, h_v1, h_v2)

                hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "shared.txt", "--limit", "50", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                active_writer_reads = [
                    e
                    for e in hist
                    if e["op"] == "Read"
                    and ((e.get("meta") or {}).get("concurrency") or {}).get(
                        "concurrent_active_writer"
                    )
                    is True
                ]
                assert active_writer_reads, f"expected concurrent_active_writer Read event: {hist}"
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    return {
        "round": round_idx,
        "scenario": "CONC-1",
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "torn_reads": torn_reads,
        "reads_v1_while_dirty": reads_v1,
        "reads_v2_after_seal": reads_v2,
        "readset_hashes_agy_s2": rs_hashes,
        "concurrent_active_writer_events": len(active_writer_reads),
        "events": [_summarize_event(e) for e in sorted(hist, key=lambda x: x["seq"])],
    }


def _conc2_round(round_idx: int, workdir: Path, bin_path: Path) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        box, lower, ws, ws_a, ws_b, env = _new_env_box(workdir, f"conc2_r{round_idx}")
        base_b = f"// base-r{round_idx}\n".encode()
        prev_b = f"// prev-s1-r{round_idx}\n".encode()
        curr_b = f"// curr-s2-r{round_idx}\n".encode()
        h0 = eval_lib.blake3_bytes(base_b)
        h1 = eval_lib.blake3_bytes(prev_b)
        h2 = eval_lib.blake3_bytes(curr_b)
        (lower / "shared.rs").write_bytes(base_b)

        ws_name = f"conc2-r{round_idx}-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            # Part A: sidecar conflict + list/inspect/resolve
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                conflict_mode="sidecar",
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)
                handle.add_view(actor="agent:antigravity", session="agy-s2", view_dir=ws_b)

                fd1 = os.open(ws_a / "shared.rs", os.O_RDWR)
                fd2 = os.open(ws_b / "shared.rs", os.O_RDWR)
                try:
                    os.ftruncate(fd1, 0)
                    os.write(fd1, prev_b)
                    os.fsync(fd1)
                finally:
                    os.close(fd1)
                try:
                    os.ftruncate(fd2, 0)
                    os.write(fd2, curr_b)
                    os.fsync(fd2)
                finally:
                    os.close(fd2)

                assert (ws / "shared.rs").read_bytes() == curr_b
                open_conflicts = eval_lib.run_cli(
                    ["conflicts", "list", "--mount", str(ws), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert len(open_conflicts) == 1, open_conflicts
                cfl = open_conflicts[0]
                assert cfl["base_hash"] == h0 and cfl["prev_hash"] == h1 and cfl["curr_hash"] == h2, cfl
                sidecar_rel = cfl["sidecar_path"]
                assert sidecar_rel and ".epochfs-conflict.agy-s1." in sidecar_rel, cfl
                assert (ws / sidecar_rel).read_bytes() == prev_b

                resolve_rep = eval_lib.run_cli(
                    [
                        "conflicts",
                        "resolve",
                        "--mount",
                        str(ws),
                        str(cfl["conflict_id"]),
                        "--keep",
                        "prev",
                        "--json",
                    ],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert (ws / "shared.rs").read_bytes() == prev_b
                assert not (ws / sidecar_rel).exists()

                resolved_list = eval_lib.run_cli(
                    ["conflicts", "list", "--mount", str(ws), "--status", "resolved", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert len(resolved_list) == 1 and resolved_list[0]["status"] == "Resolved", resolved_list

                sidecar_hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--limit", "50", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert any(
                    isinstance((e.get("meta") or {}).get("conflict_status"), dict)
                    and "WriteWriteConflict" in (e.get("meta") or {}).get("conflict_status", {})
                    for e in sidecar_hist
                ), sidecar_hist

            # Part B: reject mode -> EAGAIN
            ws_rej = box / "ws_reject"
            ws_r1 = box / "ws_r1"
            ws_r2 = box / "ws_r2"
            with eval_lib.epochfs_mount(
                ws_rej,
                workspace=ws_name,
                coalesce_ms=50,
                conflict_mode="reject",
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as h_rej:
                h_rej.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_r1)
                h_rej.add_view(actor="agent:antigravity", session="agy-s2", view_dir=ws_r2)

                (ws_r1 / "reject.rs").write_bytes(b"// rej-base\n")
                rfd1 = os.open(ws_r1 / "reject.rs", os.O_RDWR)
                rfd2 = os.open(ws_r2 / "reject.rs", os.O_RDWR)
                try:
                    os.ftruncate(rfd1, 0)
                    os.write(rfd1, b"// winner-v1\n")
                    os.fsync(rfd1)
                finally:
                    os.close(rfd1)

                eagain_observed = False
                try:
                    os.ftruncate(rfd2, 0)
                    os.write(rfd2, b"// loser-v2\n")
                    try:
                        os.fsync(rfd2)
                    except OSError as exc:
                        assert exc.errno == errno.EAGAIN, exc
                        eagain_observed = True
                finally:
                    try:
                        os.close(rfd2)
                    except OSError as exc:
                        assert exc.errno == errno.EAGAIN, exc
                        eagain_observed = True

                assert eagain_observed, "expected EAGAIN in --conflict-mode reject"
                assert (ws_rej / "reject.rs").read_bytes() == b"// winner-v1\n"
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    return {
        "round": round_idx,
        "scenario": "CONC-2",
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "conflict_record": cfl,
        "resolve_report": resolve_rep,
        "reject_mode_errno": "EAGAIN",
        "events": [_summarize_event(e) for e in sorted(sidecar_hist, key=lambda x: x["seq"])],
    }


def _conc3_round(round_idx: int, workdir: Path, bin_path: Path) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        box, lower, ws, ws_a, ws_b, env = _new_env_box(workdir, f"conc3_r{round_idx}")
        (lower / "doc.rs").write_bytes(b"// doc-initial\n")
        (lower / "old_name.rs").write_bytes(b"// old-initial\n")
        for s in range(6):
            (lower / f"slot_{s}.rs").write_bytes(f"// slot-{s}\n".encode())

        ws_name = f"conc3-r{round_idx}-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)
                handle.add_view(actor="agent:antigravity", session="agy-s2", view_dir=ws_b)

                # A: Open handle -> concurrent unlink -> orphan write -> reincarnate
                fd_doc = os.open(ws_a / "doc.rs", os.O_RDWR)
                os.unlink(ws_b / "doc.rs")
                os.ftruncate(fd_doc, 0)
                os.write(fd_doc, f"// orphan-r{round_idx}\n".encode())
                os.close(fd_doc)
                time.sleep(0.15)
                assert not (ws / "doc.rs").exists()

                fd_re = os.open(ws_b / "doc.rs", os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
                os.write(fd_re, f"// reincarnated-r{round_idx}\n".encode())
                os.fsync(fd_re)
                os.close(fd_re)
                assert (ws / "doc.rs").read_bytes() == f"// reincarnated-r{round_idx}\n".encode()

                # B: Open handle -> concurrent rename -> ENOENT on old path -> seals to new_name.rs
                fd_mv = os.open(ws_a / "old_name.rs", os.O_RDWR)
                os.rename(ws_b / "old_name.rs", ws_b / "new_name.rs")
                enoent_ok = False
                try:
                    os.stat(ws / "old_name.rs")
                except FileNotFoundError:
                    enoent_ok = True
                assert enoent_ok
                moved_bytes = f"// moved-r{round_idx}\n".encode()
                os.ftruncate(fd_mv, 0)
                os.write(fd_mv, moved_bytes)
                os.fsync(fd_mv)
                os.close(fd_mv)
                assert (ws / "new_name.rs").read_bytes() == moved_bytes

                doc_hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "doc.rs", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                moved_hist = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--path", "new_name.rs", "--op", "Write", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )

                orphan_evs = [
                    e
                    for e in doc_hist
                    if ((e.get("meta") or {}).get("concurrency") or {}).get(
                        "orphaned_write_after_unlink"
                    )
                    is True
                ]
                reincarnated_evs = [
                    e
                    for e in doc_hist
                    if ((e.get("meta") or {}).get("concurrency") or {}).get(
                        "reincarnated_after_unlink"
                    )
                    is True
                ]
                moved_evs = [
                    e
                    for e in moved_hist
                    if ((e.get("meta") or {}).get("concurrency") or {}).get("moved_from_path")
                    == "old_name.rs"
                    and ((e.get("meta") or {}).get("concurrency") or {}).get("moved_to_path")
                    == "new_name.rs"
                ]
                assert len(orphan_evs) >= 1, doc_hist
                assert len(reincarnated_evs) >= 1, doc_hist
                assert len(moved_evs) >= 1, moved_hist

                # C: Multi-thread cyclic rename/unlink/write stress across 3 views
                views = [ws, ws_a, ws_b]
                bar = threading.Barrier(6)

                def stress_worker(tid: int) -> tuple[int, int, int, dict[str, int]]:
                    v = views[tid % 3]
                    bar.wait(timeout=10.0)
                    attempted = 0
                    succeeded = 0
                    expected_race = 0
                    errno_counts: dict[str, int] = {}
                    for step in range(25):
                        attempted += 1
                        s_path = v / f"slot_{(tid + step) % 6}.rs"
                        d_path = v / f"slot_{(tid + step + 1) % 6}.rs"
                        try:
                            if step % 3 == 0:
                                os.rename(s_path, d_path)
                            elif step % 3 == 1:
                                fd_s = os.open(s_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
                                try:
                                    os.write(fd_s, f"// t{tid}-s{step}\n".encode())
                                finally:
                                    os.close(fd_s)
                            else:
                                os.unlink(s_path)
                            succeeded += 1
                        except OSError as exc:
                            if exc.errno not in _ALLOWED_CONC3_RACE_ERRNOS:
                                raise RuntimeError(
                                    f"unexpected CONC-3 stress OSError (errno={exc.errno} "
                                    f"{errno.errorcode.get(exc.errno, '')}): {exc}"
                                ) from exc
                            expected_race += 1
                            ename = errno.errorcode.get(exc.errno, str(exc.errno))
                            errno_counts[ename] = errno_counts.get(ename, 0) + 1
                    return attempted, succeeded, expected_race, errno_counts

                with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                    worker_stats = list(pool.map(stress_worker, range(6)))

                stress_attempted = sum(w[0] for w in worker_stats)
                stress_succeeded = sum(w[1] for w in worker_stats)
                stress_race_errors = sum(w[2] for w in worker_stats)
                stress_errno_breakdown: dict[str, int] = {}
                for _, _, _, ec in worker_stats:
                    for k, v_cnt in ec.items():
                        stress_errno_breakdown[k] = stress_errno_breakdown.get(k, 0) + v_cnt

                assert stress_succeeded > 0, (stress_attempted, stress_succeeded, stress_race_errors)
                assert stress_attempted == stress_succeeded + stress_race_errors, (
                    stress_attempted,
                    stress_succeeded,
                    stress_race_errors,
                )

                # Flush post-stress coalescer window, then verify online fsck invariants
                time.sleep(0.12)
                eval_lib.run_cli(["stats", "--mount", str(ws), "--json"], bin_path=bin_path, env=env)
                online_fsck = eval_lib.run_cli(
                    ["fsck", "--mount", str(ws), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert online_fsck["ok"] is True and online_fsck["dangling_refs"] == 0, online_fsck

                combined_evs = sorted(
                    {e["seq"]: e for e in [*doc_hist, *moved_hist]}.values(),
                    key=lambda x: x["seq"],
                )

            # Verify offline read-only + content-hash fsck invariants after clean unmount
            offline_fsck = eval_lib.run_cli(
                ["fsck", "--lower", str(lower), "--check-only", "--verify-content", "--json"],
                bin_path=bin_path,
                env=env,
                parse_json=True,
            )
            assert (
                offline_fsck["ok"] is True
                and offline_fsck["dangling_refs"] == 0
                and offline_fsck["cas"]["hash_mismatches"] == 0
                and offline_fsck["temp"]["residue_remaining"] == 0
            ), offline_fsck
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    return {
        "round": round_idx,
        "scenario": "CONC-3",
        "pass": bool(
            stress_succeeded > 0
            and online_fsck["ok"]
            and offline_fsck["ok"]
            and len(orphan_evs) >= 1
            and len(reincarnated_evs) >= 1
            and len(moved_evs) >= 1
        ),
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "stress_threads": 6,
        "stress_ops_attempted": stress_attempted,
        "stress_ops_succeeded": stress_succeeded,
        "stress_expected_race_errors": stress_race_errors,
        "stress_race_errno_breakdown": stress_errno_breakdown,
        "orphaned_write_events": len(orphan_evs),
        "reincarnated_after_unlink_events": len(reincarnated_evs),
        "inode_moved_to_events": len(moved_evs),
        "online_fsck": {
            "ok": online_fsck["ok"],
            "dangling_refs": online_fsck["dangling_refs"],
            "drifted_paths": online_fsck["lower_sync"]["drifted_paths"],
        },
        "offline_fsck": {
            "ok": offline_fsck["ok"],
            "dangling_refs": offline_fsck["dangling_refs"],
            "objects_verified": offline_fsck["cas"]["objects_verified"],
            "hash_mismatches": offline_fsck["cas"]["hash_mismatches"],
            "residue_remaining": offline_fsck["temp"]["residue_remaining"],
        },
        "events": [_summarize_event(e) for e in combined_evs],
    }


def _conc4_round(round_idx: int, workdir: Path, bin_path: Path) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        box, lower, ws, ws_a, _ws_b, env = _new_env_box(workdir, f"conc4_r{round_idx}")
        stable_v0 = b"// stable-v0\n"
        live_v0 = b"// live-v0\n"
        (lower / "stable.rs").write_bytes(stable_v0)
        (lower / "live.rs").write_bytes(live_v0)

        ws_name = f"conc4-r{round_idx}-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            with eval_lib.epochfs_mount(
                ws,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as handle:
                handle.add_view(actor="agent:antigravity", session="agy-s1", view_dir=ws_a)

                cp_base = eval_lib.run_cli(
                    ["checkpoint", "create", "--mount", str(ws), "cp-base", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert cp_base["in_flight_handles"] == [], cp_base

                (ws_a / "stable.rs").write_bytes(b"// stable-mutated\n")
                (ws_a / "extra.rs").write_bytes(b"// extra-added\n")
                time.sleep(0.10)

                dirty_ready = threading.Event()
                stop_streaming = threading.Event()
                forced_done = threading.Event()
                estale_results: dict[str, int | None] = {
                    "write_errno": None,
                    "fsync_errno": None,
                    "close_errno": None,
                }

                def bg_holder() -> None:
                    fd = os.open(ws_a / "live.rs", os.O_RDWR | os.O_TRUNC)
                    os.write(fd, b"// in-flight-chunk-0\n")
                    dirty_ready.set()
                    seq = 1
                    while not stop_streaming.is_set():
                        try:
                            os.write(fd, f"// in-flight-chunk-{seq}\n".encode())
                        except OSError as exc:
                            estale_results["write_errno"] = exc.errno
                            break
                        seq += 1
                        time.sleep(0.01)

                    assert forced_done.wait(timeout=10.0)
                    try:
                        os.write(fd, b"// post-force-restore\n")
                    except OSError as exc:
                        estale_results["write_errno"] = exc.errno
                    try:
                        os.fsync(fd)
                    except OSError as exc:
                        estale_results["fsync_errno"] = exc.errno
                    try:
                        os.close(fd)
                    except OSError as exc:
                        estale_results["close_errno"] = exc.errno

                bt = threading.Thread(target=bg_holder, daemon=True)
                bt.start()
                assert dirty_ready.wait(timeout=10.0)

                cp_live = eval_lib.run_cli(
                    ["checkpoint", "create", "--mount", str(ws), "cp-live", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert len(cp_live["in_flight_handles"]) == 1, cp_live
                inf = cp_live["in_flight_handles"][0]
                assert (
                    inf["rel_path"] == "live.rs"
                    and inf["dirty"] is True
                    and inf["session_id"] == "agy-s1"
                ), inf

                # Non-force restore MUST block safely without mutating tree
                blocked = eval_lib.run_cli(
                    ["restore", "--mount", str(ws), "cp-base", "--json"],
                    bin_path=bin_path,
                    env=env,
                    check=False,
                )
                assert blocked.returncode != 0, "expected restore without --force to be refused"
                assert "live.rs" in (blocked.stdout + blocked.stderr), (blocked.stdout, blocked.stderr)
                assert (ws / "stable.rs").read_bytes() == b"// stable-mutated\n"

                # Pause streaming while keeping handle open, then --force restore
                stop_streaming.set()
                time.sleep(0.03)
                forced_rep = eval_lib.run_cli(
                    ["restore", "--mount", str(ws), "cp-base", "--force", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert forced_rep["detached_handles"] >= 1, forced_rep
                forced_done.set()
                bt.join(timeout=10.0)

                assert estale_results["write_errno"] == errno.ESTALE, estale_results
                assert estale_results["fsync_errno"] == errno.ESTALE, estale_results
                assert estale_results["close_errno"] == errno.ESTALE, estale_results

                assert (ws / "stable.rs").read_bytes() == stable_v0
                assert (ws / "live.rs").read_bytes() == live_v0
                assert not (ws / "extra.rs").exists()

                restore_evs = eval_lib.run_cli(
                    ["history", "--mount", str(ws), "--op", "Restore", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                assert any(e["actor_id"] == "system:epochfs" for e in restore_evs), restore_evs
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    return {
        "round": round_idx,
        "scenario": "CONC-4",
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "in_flight_handles_recorded": cp_live["in_flight_handles"],
        "safe_restore_refused_rc": blocked.returncode,
        "forced_restore_report": forced_rep,
        "detached_handle_errnos": {
            k: errno.errorcode.get(v, str(v)) for k, v in estale_results.items()
        },
        "events": [_summarize_event(e) for e in sorted(restore_evs, key=lambda x: x["seq"])],
    }


def _count_cas_blobs(state_dir: Path) -> int:
    cas_dir = state_dir / "cas"
    if not cas_dir.is_dir():
        return 0
    total = 0
    for shard in cas_dir.iterdir():
        if shard.name == "tmp" or not shard.is_dir():
            continue
        total += sum(1 for f in shard.iterdir() if f.is_file())
    return total


def _conc5_round(round_idx: int, workdir: Path, bin_path: Path) -> dict[str, Any]:
    with eval_lib.Timer() as timer:
        box, lower, ws_main, _ws_a, _ws_b, env = _new_env_box(workdir, f"conc5_r{round_idx}")
        ws_ba = box / "ws_branch_a"
        ws_bb = box / "ws_branch_b"
        ws_ba.mkdir(parents=True, exist_ok=True)
        ws_bb.mkdir(parents=True, exist_ok=True)
        (lower / "shared.rs").write_bytes(b"// cp-init-shared\n")

        ws_name = f"conc5-r{round_idx}-{os.getpid()}"
        eval_lib.run_cli(["init", "--lower", str(lower), "--name", ws_name], bin_path=bin_path, env=env)
        try:
            with eval_lib.epochfs_mount(
                ws_main,
                lower=lower,
                coalesce_ms=50,
                auto_init=False,
                bin_path=bin_path,
                env=env,
            ) as h_main:
                cp_init = eval_lib.run_cli(
                    ["checkpoint", "create", "--mount", str(ws_main), "cp-init", "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                status = eval_lib.run_cli(
                    ["status", "--mount", str(ws_main), "--json"],
                    bin_path=bin_path,
                    env=env,
                    parse_json=True,
                )
                state_dir = Path(status["state_dir"])

                # Parallel fork of branch-a and branch-b from cp-init
                fork_bar = threading.Barrier(2)

                def do_fork(bname: str) -> Any:
                    fork_bar.wait(timeout=10.0)
                    return eval_lib.run_cli(
                        ["fork", "--mount", str(ws_main), "cp-init", "--name", bname, "--json"],
                        bin_path=bin_path,
                        env=env,
                        parse_json=True,
                    )

                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    futs = [pool.submit(do_fork, b) for b in ("branch-a", "branch-b")]
                    for f in futs:
                        f.result()

                with (
                    eval_lib.epochfs_mount(
                        ws_ba,
                        workspace=ws_name,
                        branch="branch-a",
                        coalesce_ms=50,
                        auto_init=False,
                        bin_path=bin_path,
                        env=env,
                    ) as _h_ba,
                    eval_lib.epochfs_mount(
                        ws_bb,
                        workspace=ws_name,
                        branch="branch-b",
                        coalesce_ms=50,
                        auto_init=False,
                        bin_path=bin_path,
                        env=env,
                    ) as _h_bb,
                ):
                    open_bar = threading.Barrier(3)
                    seal_bar = threading.Barrier(3)
                    specs = [
                        ("main", ws_main, f"// main-r{round_idx}\n".encode()),
                        ("branch-a", ws_ba, f"// branch-a-r{round_idx}\n".encode()),
                        ("branch-b", ws_bb, f"// branch-b-r{round_idx}\n".encode()),
                    ]

                    def branch_writer(item: tuple[str, Path, bytes]) -> None:
                        _b, mp, payload = item
                        fd = os.open(mp / "shared.rs", os.O_WRONLY | os.O_TRUNC)
                        try:
                            os.write(fd, payload)
                            open_bar.wait(timeout=10.0)
                            seal_bar.wait(timeout=10.0)
                            os.fsync(fd)
                        finally:
                            os.close(fd)

                    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                        list(pool.map(branch_writer, specs))

                    for _b, mp, expected in specs:
                        assert (mp / "shared.rs").read_bytes() == expected

                    # Cross-branch CAS deduplication check
                    for mp in (ws_main, ws_ba, ws_bb):
                        eval_lib.run_cli(["stats", "--mount", str(mp), "--json"], bin_path=bin_path, env=env)
                    cas_before = _count_cas_blobs(state_dir)
                    dedup_payload = f"// identical-dedup-blob-r{round_idx}\n".encode() * 128
                    for mp in (ws_main, ws_ba, ws_bb):
                        (mp / "dedup.rs").write_bytes(dedup_payload)
                    time.sleep(0.12)
                    for mp in (ws_main, ws_ba, ws_bb):
                        eval_lib.run_cli(["stats", "--mount", str(mp), "--json"], bin_path=bin_path, env=env)
                    cas_after = _count_cas_blobs(state_dir)
                    new_cas_objects = cas_after - cas_before
                    assert 1 <= new_cas_objects <= 2, (cas_before, cas_after)

                    branch_events: list[dict[str, Any]] = []
                    for mp in (ws_main, ws_ba, ws_bb):
                        evs = eval_lib.run_cli(
                            ["history", "--mount", str(mp), "--limit", "20", "--json"],
                            bin_path=bin_path,
                            env=env,
                            parse_json=True,
                        )
                        branch_events.extend(_summarize_event(e) for e in evs)
        finally:
            eval_lib.assert_no_stale_mounts(box)
            shutil.rmtree(box, ignore_errors=True)

    return {
        "round": round_idx,
        "scenario": "CONC-5",
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "ancestor_checkpoint_seq": cp_init["seq"],
        "cas_objects_before_dedup_write": cas_before,
        "cas_objects_after_3branch_identical_write": cas_after,
        "new_cas_objects_for_3_writes": new_cas_objects,
        "events": branch_events,
    }


def _run_rust_e5_1_suite(workdir: Path) -> dict[str, Any]:
    env = os.environ.copy()
    env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{env.get('PATH', '')}"
    with eval_lib.Timer() as timer:
        proc = subprocess.run(
            [
                "cargo",
                "test",
                "-p",
                "epochfs-linux",
                "--test",
                "concurrency_matrix",
                "--locked",
            ],
            cwd=str(eval_lib.REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=300.0,
        )
    combined = proc.stdout + "\n" + proc.stderr
    if proc.returncode != 0:
        raise RuntimeError(
            f"concurrency_matrix failed (rc={proc.returncode}):\n{combined}"
        )
    passed = 0
    failed = 0
    ignored = 0
    for m in re.finditer(
        r"test result:\s+\w+\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored;",
        combined,
    ):
        passed += int(m.group(1))
        failed += int(m.group(2))
        ignored += int(m.group(3))
    assert passed >= 6 and failed == 0 and ignored == 0, combined
    return {
        "pass": True,
        "elapsed_ms": round(timer.elapsed_ms, 3),
        "passed": passed,
        "failed": failed,
        "ignored": ignored,
    }


def run_stage_e5(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir).resolve()
    out_dir = Path(args.output_dir).resolve()
    bin_path = Path(args.bin).resolve()
    rounds = int(args.rounds)

    eval_lib.check_ext4(workdir)
    check_output_dir_fs(out_dir)

    scenarios = [
        ("CONC-1", _conc1_round),
        ("CONC-2", _conc2_round),
        ("CONC-3", _conc3_round),
        ("CONC-4", _conc4_round),
        ("CONC-5", _conc5_round),
    ]

    with eval_lib.Timer() as total_timer:
        print("  [E5.1] Running cargo test -p epochfs-linux --test concurrency_matrix --locked ...")
        rust_e5_1 = _run_rust_e5_1_suite(workdir)

        round_traces: list[dict[str, Any]] = []
        per_scenario: dict[str, list[dict[str, Any]]] = {name: [] for name, _ in scenarios}

        for r in range(1, rounds + 1):
            print(f"  [E5.1] Concurrency Matrix Round {r}/{rounds} ...")
            r_items: list[dict[str, Any]] = []
            for name, fn in scenarios:
                res = fn(r, workdir, bin_path)
                print(f"    {name} [round {r}]: PASS ({res['elapsed_ms']:.1f} ms)")
                r_items.append(res)
                per_scenario[name].append(res)
            round_traces.append(
                {
                    "round": r,
                    "all_passed": all(item["pass"] for item in r_items),
                    "scenarios": r_items,
                }
            )

    scenario_summary = {}
    for name, _ in scenarios:
        items = per_scenario[name]
        scenario_summary[name] = {
            "rounds_run": len(items),
            "rounds_passed": sum(1 for x in items if x["pass"]),
            "mean_elapsed_ms": round(sum(x["elapsed_ms"] for x in items) / len(items), 3),
            "pass": all(x["pass"] for x in items),
        }

    all_passed = rust_e5_1["pass"] and all(
        s["pass"] and s["rounds_run"] == rounds for s in scenario_summary.values()
    )
    provenance = collect_provenance(out_dir, bin_path)
    trace_doc = {
        "schema_version": "1",
        "generated_at_utc": _utc_now(),
        "provenance": provenance,
        "mode": args.mode,
        "rounds": rounds,
        "all_passed": all_passed,
        "elapsed_ms": round(total_timer.elapsed_ms, 3),
        "rust_e5_1_integration_test": rust_e5_1,
        "scenario_summary": scenario_summary,
        "round_traces": round_traces,
    }
    out_path = out_dir / "concurrency_trace.json"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(trace_doc, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {out_path}")
    return 0 if all_passed else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="EpochFS E1.1 & E5.1 verification runner.")
    sub = parser.add_subparsers(dest="subcmd", required=True)

    p_e1 = sub.add_parser("e1", help="Run E1.1 compatibility & Git coexistence suite")
    p_e1.add_argument("--mode", choices=("quick", "full"), required=True)
    p_e1.add_argument("--workdir", required=True)
    p_e1.add_argument("--output-dir", required=True)
    p_e1.add_argument("--bin", required=True)
    p_e1.add_argument("--patcher", required=True)
    p_e1.add_argument("--stage1-json", required=True)

    p_e5 = sub.add_parser("e5", help="Run E5.1 5-scenario concurrency matrix")
    p_e5.add_argument("--mode", choices=("quick", "full"), required=True)
    p_e5.add_argument("--rounds", type=int, required=True)
    p_e5.add_argument("--workdir", required=True)
    p_e5.add_argument("--output-dir", required=True)
    p_e5.add_argument("--bin", required=True)

    args = parser.parse_args(argv)
    if args.subcmd == "e1":
        return run_stage_e1(args)
    if args.subcmd == "e5":
        return run_stage_e5(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
