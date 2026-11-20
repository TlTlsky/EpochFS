#!/usr/bin/env bash
# Emit an M1 environment manifest. Full mode adds formal preflight gates.
set -euo pipefail
exec "${EPOCHFS_PREFLIGHT_PYTHON:-python3}" -B - "${BASH_SOURCE[0]}" "$@" <<'PY'
import argparse
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import sqlite3
import subprocess
import sys

sys.path.insert(0, str(Path(sys.argv.pop(1)).resolve().parent))
from m1_tools import find_pytest, probe_version, pytest_environment


MIN_FREE_BYTES = 20 * 1024**3
TOML_STRING_ESCAPES = {code: f"\\u{code:04X}" for code in (*range(0x20), 0x7F)}
TOML_STRING_ESCAPES.update({ord('"'): '\\"', ord("\\"): "\\\\"})


def format_toml_value(value):
    if isinstance(value, str):
        return '"' + value.translate(TOML_STRING_ESCAPES) + '"'
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    raise ValueError(f"unsupported TOML value type: {type(value).__name__}")


def find_mount(path):
    result = subprocess.run(
        ["findmnt", "--json", "--first-only", "--target", str(path), "--output", "TARGET,FSTYPE,OPTIONS"],
        check=True, capture_output=True, text=True, timeout=10,
    )
    try:
        mount = json.loads(result.stdout)["filesystems"][0]
        if not all(isinstance(mount[key], str) for key in ("target", "fstype", "options")):
            raise ValueError("expected string target, fstype and options")
    except (ValueError, TypeError, KeyError, IndexError) as error:
        raise ValueError(f"invalid findmnt report for {path}: {error}") from error
    return mount


def check_directory(label, candidate, report, errors, *, live=False, formal=False):
    path = candidate.resolve(strict=True)
    if not path.is_dir():
        raise ValueError(f"{label} must be an existing directory: {path}")
    if re.match(r"^/mnt/[a-zA-Z](?:/|$)", path.as_posix()):
        errors.append(f"{label} must use native ext4; Windows drive path: {path}")
        return

    mount = find_mount(path)
    filesystem = mount["fstype"]
    report[f"{label}_fs"] = filesystem
    report[f"{label}_mount_options"] = mount["options"]
    if live:
        if Path(mount["target"]) != path or not (filesystem == "fuse" or filesystem.startswith("fuse.")):
            errors.append(f"mountpoint must be a live FUSE mount: {path}")
            return
    else:
        magic = subprocess.run(
            ["stat", "-f", "-c", "%t", "--", str(path)],
            check=True, capture_output=True, text=True, timeout=10,
        ).stdout.strip()
        report[f"{label}_fs_magic"] = magic
        if filesystem != "ext4" or magic != "ef53":
            errors.append(f"{label} must use native ext4, found {filesystem} (0x{magic}): {path}")

    free_bytes = shutil.disk_usage(path).free
    report[f"{label}_free_bytes"] = free_bytes
    if formal and free_bytes < MIN_FREE_BYTES:
        errors.append(f"{label} needs at least 20 GiB free, found {free_bytes} bytes: {path}")


def main():
    parser = argparse.ArgumentParser(prog="check_env.sh", description="Verify native ext4 and emit an M1 TOML environment manifest")
    parser.add_argument("--workdir", required=True, type=Path, help="existing backing or bare benchmark directory")
    parser.add_argument("--store", required=True, type=Path, help="existing side store directory or its intended parent")
    parser.add_argument("--mode", choices=("baseline", "full"), default="baseline",
                        help="full adds required tool, FUSE, free-space and load checks")
    mountpoint_args = parser.add_mutually_exclusive_group()
    mountpoint_args.add_argument("--pre-mountpoint", type=Path, help="verify the native ext4 directory before mounting")
    mountpoint_args.add_argument("--mountpoint", type=Path, help="verify a live FUSE mount at this exact path")
    cpu_count = os.cpu_count() or 1
    parser.add_argument("--max-load1", type=float, default=max(1.0, cpu_count / 2),
                        help="exclusive 1-minute load limit in full mode (default: half the CPU count, at least 1)")
    args = parser.parse_args()
    if not math.isfinite(args.max_load1) or args.max_load1 < 0:
        parser.error("--max-load1 must be a finite nonnegative number")

    formal = args.mode == "full"
    report = {"mode": args.mode, "kernel": platform.release(), "arch": platform.machine(), "uid": os.getuid()}
    errors = []
    check_directory("workdir", args.workdir, report, errors, formal=formal)
    check_directory("store", args.store, report, errors, formal=formal)
    if args.pre_mountpoint is not None:
        report["mountpoint_state"] = "pre-mount"
        check_directory("mountpoint", args.pre_mountpoint, report, errors, formal=formal)
    elif args.mountpoint is not None:
        report["mountpoint_state"] = "live"
        check_directory("mountpoint", args.mountpoint, report, errors, live=True, formal=formal)

    if formal:
        load1 = float(Path("/proc/loadavg").read_text().split()[0])
        report.update(cpu_count=cpu_count, min_free_bytes=MIN_FREE_BYTES, load1=load1, max_load1=args.max_load1)
        if load1 >= args.max_load1:
            errors.append(f"1-minute load {load1:g} must be below {args.max_load1:g} for full mode")

    commands = {"git": ["git", "--version"], "rustc": ["rustc", "--version"],
                "cargo": ["cargo", "--version"], "fusermount3": ["fusermount3", "--version"]}
    report.update({tool: probe_version(command) for tool, command in commands.items()})
    _, report["pytest"] = find_pytest(pytest_environment())
    report["python"] = platform.python_version()
    report["sqlite"] = sqlite3.sqlite_version
    # The pure-Rust FUSE backend uses fusermount3 without linking libfuse3.
    report["fuse3_pkg_config"] = probe_version(["pkg-config", "--modversion", "fuse3"])
    device = Path("/dev/fuse")
    report["fuse_device_access"] = device.is_char_device() and os.access(device, os.R_OK | os.W_OK)
    report["btf_readable"] = os.access("/sys/kernel/btf/vmlinux", os.R_OK)
    scope = Path("/proc/sys/kernel/yama/ptrace_scope")
    report["ptrace_scope"] = int(scope.read_text().strip()) if scope.exists() else "unavailable"
    report["procfs_mount_options"] = next(
        (line.split()[3] for line in Path("/proc/self/mounts").read_text().splitlines()
         if line.split()[1:3] == ["/proc", "proc"]), "unavailable",
    )
    caps = next(line.split()[1] for line in Path("/proc/self/status").read_text().splitlines() if line.startswith("CapEff:"))
    report["cap_bpf"] = bool(int(caps, 16) & (1 << 39))
    report["cap_perfmon"] = bool(int(caps, 16) & (1 << 38))
    report["cgroup_v2"] = Path("/sys/fs/cgroup/cgroup.controllers").is_file()

    required = (*commands, "pytest") if formal else ("git",)
    for tool in required:
        if report[tool] == "unavailable":
            errors.append(f"missing {tool} for {args.mode} mode")
    if formal and not report["fuse_device_access"]:
        errors.append("/dev/fuse is missing or inaccessible")
    print("\n".join(f"{key} = {format_toml_value(value)}" for key, value in report.items()))
    for error in errors:
        print(f"check_env: {error}", file=sys.stderr)
    return 1 if errors else 0


try:
    raise SystemExit(main())
except (OSError, ValueError, subprocess.SubprocessError) as error:
    print(f"check_env: {error}", file=sys.stderr)
    raise SystemExit(1)
PY
