#!/usr/bin/env python3
"""Measure the M1 bare ext4 smoke workloads and emit raw JSONL trials."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import sys
import tempfile
import time

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from m1_tools import find_pytest, pytest_environment


def seq_io(root, payload):
    path = root / "sequential.bin"
    start = time.monotonic_ns()
    with path.open("wb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    write_ns = time.monotonic_ns() - start
    start = time.monotonic_ns()
    observed = path.read_bytes()
    read_ns = time.monotonic_ns() - start
    if observed != payload:
        raise ValueError("sequential payload did not round-trip")
    return {"elapsed_ns": write_ns + read_ns, "write_ns": write_ns, "read_ns": read_ns, "bytes_written": len(payload),
            "cache_condition": "warm_read_after_write", "payload_sha256": hashlib.sha256(payload).hexdigest()}


def metadata(root, count):
    folder = root / "metadata"
    folder.mkdir()
    start = time.monotonic_ns()
    for index in range(count):
        path = folder / f"file-{index}"
        path.write_bytes(bytes(4096))
        target = path.with_suffix(".renamed")
        path.rename(target)
        target.unlink()
    return {"elapsed_ns": time.monotonic_ns() - start, "files": count, "bytes_written": count * 4096}


def run_command(command, folder, env, timeout):
    subprocess.run(command, cwd=folder, env=env, check=True, stdout=subprocess.DEVNULL,
                   stderr=subprocess.PIPE, text=True, timeout=timeout)


def git_workflow(root):
    folder = root / "git"
    folder.mkdir()
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)

    def git(*args):
        command = ["git", f"--git-dir={folder / '.git'}", f"--work-tree={folder}",
                   "-c", "user.name=EpochFS benchmark", "-c", "user.email=epochfs@example.invalid",
                   "-c", f"core.hooksPath={os.devnull}", "-c", "commit.gpgsign=false", *args]
        run_command(command, folder, env, timeout=30)

    start = time.monotonic_ns()
    git("init", "--quiet", "--template=", "--initial-branch=main")
    (folder / "fixture.txt").write_text("baseline\n", encoding="utf-8")
    git("add", "fixture.txt")
    git("commit", "--quiet", "-m", "Baseline fixture")
    git("status", "--porcelain")
    git("fsck", "--full", "--strict")
    return {"elapsed_ns": time.monotonic_ns() - start, "scenario": "init_add_commit_status_fsck"}


def cargo_workflow(root):
    folder = root / "cargo"
    (folder / "src").mkdir(parents=True)
    (folder / "Cargo.toml").write_text(
        '[package]\nname = "epochfs-m1-smoke"\nversion = "0.1.0"\nedition = "2021"\n',
        encoding="utf-8",
    )
    (folder / "Cargo.lock").write_text(
        'version = 3\n\n[[package]]\nname = "epochfs-m1-smoke"\nversion = "0.1.0"\n',
        encoding="utf-8",
    )
    (folder / "src/lib.rs").write_text(
        "pub fn double(value: u32) -> u32 { value * 2 }\n"
        "#[test]\nfn doubles() { assert_eq!(double(21), 42); }\n",
        encoding="utf-8",
    )
    env = {key: value for key, value in os.environ.items() if not key.startswith("CARGO_")}
    env.update(CARGO_HOME=str(folder / "cargo-home"), CARGO_TARGET_DIR=str(folder / "target"),
               RUSTUP_AUTO_INSTALL="0")
    start = time.monotonic_ns()
    run_command(["cargo", "check", "--offline", "--locked"], folder, env, timeout=120)
    run_command(["cargo", "test", "--offline", "--locked"], folder, env, timeout=120)
    return {"elapsed_ns": time.monotonic_ns() - start, "scenario": "offline_locked_check_test"}


def pytest_workflow(root, command, env):
    if command is None:
        raise ValueError("pytest is unavailable as a Python module and as a command")
    folder = root / "pytest"
    folder.mkdir()
    (folder / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    (folder / "test_fixture.py").write_text(
        "def test_round_trip(tmp_path):\n"
        "    fixture = tmp_path / 'fixture.txt'\n"
        "    fixture.write_text('baseline', encoding='utf-8')\n"
        "    assert fixture.read_text(encoding='utf-8') == 'baseline'\n",
        encoding="utf-8",
    )
    start = time.monotonic_ns()
    run_command([*command, "-q", "-c", "pytest.ini", "--confcutdir=.",
                 "--basetemp", str(folder / "tmp"), "test_fixture.py"], folder, env, timeout=120)
    return {"elapsed_ns": time.monotonic_ns() - start, "scenario": "pytest_file_round_trip"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", required=True, type=Path)
    parser.add_argument("--seed", type=int, default=19)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seq-mib", type=int, default=16)
    parser.add_argument("--files", type=int, default=128)
    parser.add_argument("--toolchain", action="store_true", help="include offline Cargo and Pytest smoke fixtures")
    args = parser.parse_args()
    if min(args.repeats, args.seq_mib, args.files) < 1:
        parser.error("--repeats, --seq-mib and --files must be positive")

    workdir = args.workdir.resolve(strict=True)
    subprocess.run(["bash", SCRIPTS / "check_env.sh", "--workdir", workdir, "--store", workdir],
                   env={**os.environ, "EPOCHFS_PREFLIGHT_PYTHON": sys.executable},
                   stdout=subprocess.DEVNULL, check=True, timeout=60)
    payload = random.Random(args.seed).randbytes(args.seq_mib * 1024 * 1024)
    workloads = (
        ("MB-SEQ-IO", lambda root: seq_io(root, payload)),
        ("MB-META-SMALL", lambda root: metadata(root, args.files)),
        ("MB-MACRO-GIT", git_workflow),
    )
    if args.toolchain:
        pytest_env = pytest_environment()
        pytest_command, _ = find_pytest(pytest_env)
        workloads += (("MB-MACRO-CARGO", cargo_workflow),
                      ("MB-MACRO-PYTEST", lambda root: pytest_workflow(root, pytest_command, pytest_env)))
    failed = False
    for trial in range(args.repeats + 1):
        with tempfile.TemporaryDirectory(prefix="epochfs-bare-", dir=workdir) as folder:
            for name, workload in workloads:
                result = {"benchmark_id": name, "profile": "bare_ext4", "phase": "m1_smoke",
                          "trial": trial, "warmup": trial == 0, "seed": args.seed,
                          "seq_mib": args.seq_mib, "files": args.files, "workdir": str(workdir),
                          "kernel": platform.release(), "filesystem": "ext4", "status": "ok",
                          "exit_code": 0, "mono_start_ns": time.monotonic_ns()}
                try:
                    result.update(workload(Path(folder)))
                except subprocess.CalledProcessError as error:
                    result.update(status="failed", exit_code=error.returncode, error=str(error))
                    if error.stderr:
                        result["stderr"] = error.stderr
                    failed = True
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    result.update(status="failed", exit_code=None, error=str(error))
                    failed = True
                result["mono_end_ns"] = time.monotonic_ns()
                result.setdefault("elapsed_ns", result["mono_end_ns"] - result["mono_start_ns"])
                print(json.dumps(result), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"bare_ext4: {error}", file=sys.stderr)
        raise SystemExit(1)
