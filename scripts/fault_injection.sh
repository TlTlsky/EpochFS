#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT"

REPORT_PATH="${FAULT_INJECTION_REPORT:-$REPO_ROOT/fault_injection_report.json}"
BIN="${EPOCHFS_BIN:-}"

if [[ -z "$BIN" ]]; then
    if [[ "${EPOCHFS_PROFILE:-debug}" == "release" ]]; then
        cargo build --release --bin epochfs --locked
        BIN="$REPO_ROOT/target/release/epochfs"
    else
        cargo build --bin epochfs --locked
        BIN="$REPO_ROOT/target/debug/epochfs"
    fi
fi

if [[ ! -x "$BIN" ]]; then
    echo "error: epochfs binary not executable at $BIN" >&2
    exit 1
fi

WORKDIR="$REPO_ROOT/target/fault-injection-$$"
mkdir -p "$WORKDIR"

cleanup() {
    set +e
    if [[ -d "$WORKDIR" ]]; then
        while IFS= read -r mp; do
            [[ -n "$mp" ]] && fusermount3 -uz "$mp" 2>/dev/null || true
        done < <(awk -v prefix="$WORKDIR" 'index($2, prefix) == 1 { print $2 }' /proc/mounts 2>/dev/null)
        rm -rf "$WORKDIR"
    fi
}
trap cleanup EXIT

python3 - "$BIN" "$WORKDIR" "$REPORT_PATH" <<'PYEOF'
import hashlib
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import time

BIN = sys.argv[1]
WORKDIR = pathlib.Path(sys.argv[2])
REPORT_PATH = pathlib.Path(sys.argv[3])


def base_env(state_home: pathlib.Path, runtime_dir: pathlib.Path, failpoint: str | None = None):
    env = os.environ.copy()
    env["XDG_STATE_HOME"] = str(state_home)
    env["EPOCHFS_RUNTIME_DIR"] = str(runtime_dir)
    env.pop("EPOCHFS_FAILPOINT", None)
    if failpoint:
        env["EPOCHFS_FAILPOINT"] = failpoint
    return env


def run_cli(args, env, check=True):
    proc = subprocess.run(
        [BIN, *args],
        env=env,
        capture_output=True,
        text=True,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {[BIN, *args]}\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc


def run_cli_json(args, env):
    proc = run_cli(args, env, check=True)
    return json.loads(proc.stdout)


def run_git(cwd: pathlib.Path, args):
    env = os.environ.copy()
    env["GIT_CONFIG_GLOBAL"] = "/dev/null"
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    proc = subprocess.run(
        ["git", "-C", str(cwd), *args],
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"git {args} failed ({proc.returncode}) in {cwd}:\n{proc.stdout}\n{proc.stderr}"
        )
    return proc


def is_mounted(mnt: pathlib.Path) -> bool:
    target = os.path.realpath(mnt)
    with open("/proc/self/mountinfo", "r", encoding="utf-8") as fh:
        for line in fh:
            parts = line.split()
            if len(parts) >= 5 and parts[4] == target:
                return True
    return False


def force_unmount(mnt: pathlib.Path):
    subprocess.run(
        ["fusermount3", "-uz", str(mnt)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 3.0
    while is_mounted(mnt) and time.monotonic() < deadline:
        time.sleep(0.02)
    if is_mounted(mnt):
        raise RuntimeError(f"mountpoint {mnt} still mounted after fusermount3 -uz")


def spawn_mount(lower, mnt, ready_file, coalesce_ms, env):
    if ready_file.exists():
        ready_file.unlink()
    proc = subprocess.Popen(
        [
            BIN,
            "mount",
            "--lower",
            str(lower),
            "--mountpoint",
            str(mnt),
            "--ready-file",
            str(ready_file),
            "--coalesce-ms",
            str(coalesce_ms),
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if ready_file.exists() and ready_file.stat().st_size > 0:
            return proc
        rc = proc.poll()
        if rc is not None:
            out, err = proc.communicate()
            raise RuntimeError(
                f"epochfs mount exited early ({rc}):\nstdout:\n{out}\nstderr:\n{err}"
            )
        time.sleep(0.02)
    proc.kill()
    proc.wait()
    raise RuntimeError(f"timed out waiting for ready file {ready_file}")


def wait_for_sigkill(proc: subprocess.Popen, mnt: pathlib.Path):
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            if rc != -signal.SIGKILL:
                out, err = proc.communicate()
                raise RuntimeError(
                    f"expected SIGKILL (-9), got {rc}\nstdout:\n{out}\nstderr:\n{err}"
                )
            force_unmount(mnt)
            return
        time.sleep(0.02)
    proc.kill()
    proc.wait()
    force_unmount(mnt)
    raise RuntimeError("timed out waiting for daemon SIGKILL")


def unmount_clean(proc: subprocess.Popen, mnt: pathlib.Path, env):
    run_cli(["unmount", "--mountpoint", str(mnt)], env, check=True)
    rc = proc.wait(timeout=10)
    if rc != 0:
        raise RuntimeError(f"daemon exited with non-zero status {rc} on unmount")


def write_file(path: pathlib.Path, data: bytes, do_fsync: bool):
    fd = os.open(str(path), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    try:
        os.write(fd, data)
        if do_fsync:
            os.fsync(fd)
    finally:
        os.close(fd)


def manifest_item_count(fsck_json: dict) -> int:
    lf_dir = (fsck_json.get("lower_sync") or {}).get("lost_found_dir")
    if not lf_dir:
        return 0
    manifest_path = pathlib.Path(lf_dir) / "manifest.json"
    if not manifest_path.exists():
        return 0
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    if isinstance(data, list):
        return len(data)
    if isinstance(data, dict) and isinstance(data.get("items"), list):
        return len(data["items"])
    return 0


def summarize_fsck(fsck_json: dict) -> dict:
    return {
        "dangling_refs": int(fsck_json["dangling_refs"]),
        "residue_remaining": int(fsck_json["temp"]["residue_remaining"]),
        "aborted_txs": int(fsck_json["wal"]["aborted_txs"]),
        "lost_found_items": manifest_item_count(fsck_json),
        "ok": bool(fsck_json["ok"]),
    }


def setup_workspace(tag: str, seed_files: dict[str, bytes]):
    root = WORKDIR / tag
    lower = root / "lower"
    mnt = root / "mnt"
    state_home = root / "state"
    runtime_dir = root / "runtime"
    ready_file = root / "ready"
    for d in (lower, mnt, state_home, runtime_dir):
        d.mkdir(parents=True, exist_ok=True)
    for rel, content in seed_files.items():
        p = lower / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(content)
    run_git(lower, ["init", "-q"])
    run_git(lower, ["add", "."])
    run_git(
        lower,
        ["-c", "user.name=fi", "-c", "user.email=fi@local", "commit", "-qm", "seed"],
    )
    env = base_env(state_home, runtime_dir)
    run_cli(["init", "--lower", str(lower), "--name", f"{tag}-ws"], env)
    return root, lower, mnt, state_home, runtime_dir, ready_file, env


def verify_continue_working(lower, mnt, ready_file, env, suffix: str) -> bool:
    proc = spawn_mount(lower, mnt, ready_file, 50, env)
    try:
        write_file(mnt / f"after_{suffix}.txt", f"continue-{suffix}\n".encode(), True)
        run_cli(["checkpoint", "create", "--mount", str(mnt), f"cp_{suffix}", "--json"], env)
        run_git(mnt, ["status", "--short"])
        online = run_cli_json(["fsck", "--mount", str(mnt), "--json"], env)
        assert online["ok"] is True and online["dangling_refs"] == 0, online
        unmount_clean(proc, mnt, env)
        proc = None
        offline = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert offline["ok"] is True and offline["dangling_refs"] == 0, offline
        return True
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def run_fi1():
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        "fi1", {"a.txt": b"baseline-fi1\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "cas_tmp_partial")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        try:
            write_file(mnt / "fi1_new.txt", b"fi1-partial-cas-payload\n", True)
        except OSError:
            pass
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert fsck["ok"] is True, fsck
        assert fsck["dangling_refs"] == 0, fsck
        assert fsck["temp"]["cas_tmp_removed"] >= 1, fsck
        assert fsck["temp"]["residue_remaining"] == 0, fsck
        cas_tmp = pathlib.Path(fsck["state_dir"]) / "cas" / "tmp"
        assert not cas_tmp.exists() or list(cas_tmp.iterdir()) == [], f"cas/tmp not empty: {cas_tmp}"
        run_cli(["diff", "--lower", str(lower), "@cp:cp0"], env)

        cont = verify_continue_working(lower, mnt, ready, env, "fi1")
        return {
            "scenario": "FI-1",
            "failpoint": "cas_tmp_partial",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "continue_ok": cont,
            "notes": "cas/tmp/*.part cleaned, cp0 intact, remount + cp_fi1 + git status ok",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def run_fi2():
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        "fi2", {"a.txt": b"committed-v0\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "before_wal_commit")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        dirty = b"dirty-uncommitted-fi2\n"
        try:
            write_file(mnt / "a.txt", dirty, True)
        except OSError:
            pass
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert fsck["ok"] is True, fsck
        assert fsck["dangling_refs"] == 0, fsck
        assert fsck["wal"]["aborted_txs"] >= 1, fsck
        assert fsck["lower_sync"]["triggered"] is True, fsck
        assert (lower / "a.txt").read_bytes() == b"committed-v0\n"
        lf_dir = pathlib.Path(fsck["lower_sync"]["lost_found_dir"])
        assert (lf_dir / "lower" / "a.txt").read_bytes() == dirty
        hist = run_cli_json(
            ["history", "--lower", str(lower), "--op", "recoverysync", "--json"], env
        )
        assert any(ev.get("op") == "RecoverySync" for ev in hist), hist

        cont = verify_continue_working(lower, mnt, ready, env, "fi2")
        return {
            "scenario": "FI-2",
            "failpoint": "before_wal_commit",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "continue_ok": cont,
            "notes": "incomplete tx aborted, dirty a.txt quarantined to lost+found and reverted, RecoverySync logged",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def run_fi3():
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        "fi3", {"a.txt": b"cp0-base\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "checkpoint_mid_write")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        write_file(mnt / "b.txt", b"before-cpX\n", True)
        time.sleep(0.12)
        cp_proc = run_cli(
            ["checkpoint", "create", "--mount", str(mnt), "cpX", "--json"], env, check=False
        )
        assert cp_proc.returncode != 0, "expected checkpoint create cpX to fail when daemon crashes"
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert fsck["ok"] is True, fsck
        assert fsck["dangling_refs"] == 0, fsck
        assert fsck["wal"]["aborted_txs"] >= 1, fsck
        cps = run_cli_json(["checkpoint", "list", "--lower", str(lower), "--json"], env)
        names = [c["name"] for c in cps]
        assert "cp0" in names and "cpX" not in names, cps

        proc = spawn_mount(lower, mnt, ready, 50, env)
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cpX", "--json"], env)
        run_cli(["checkpoint", "inspect", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        cont = verify_continue_working(lower, mnt, ready, env, "fi3")
        return {
            "scenario": "FI-3",
            "failpoint": "checkpoint_mid_write",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "continue_ok": cont,
            "notes": "partial cpX aborted and absent from list, cp0 intact, retry cpX succeeded",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def run_fi4():
    seed = {f"f{i}.txt": f"v0-{i}\n".encode() for i in range(1, 7)}
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace("fi4", seed)
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "restore_mid_apply")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        for i in range(1, 7):
            write_file(mnt / f"f{i}.txt", f"v1-{i}\n".encode(), True)
        time.sleep(0.12)
        rest_proc = run_cli(
            ["restore", "--mount", str(mnt), "cp0", "--json"], env, check=False
        )
        assert rest_proc.returncode != 0, "expected restore cp0 to fail on restore_mid_apply"
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert fsck["ok"] is True, fsck
        assert fsck["dangling_refs"] == 0, fsck
        assert fsck["wal"]["aborted_txs"] >= 1, fsck
        assert fsck["lower_sync"]["triggered"] is True, fsck
        for i in range(1, 7):
            assert (lower / f"f{i}.txt").read_text(encoding="utf-8") == f"v1-{i}\n"

        proc = spawn_mount(lower, mnt, ready, 50, env)
        run_cli(["restore", "--mount", str(mnt), "cp0", "--json"], env)
        for i in range(1, 7):
            assert (mnt / f"f{i}.txt").read_text(encoding="utf-8") == f"v0-{i}\n"
        unmount_clean(proc, mnt, env)
        proc = None

        cont = verify_continue_working(lower, mnt, ready, env, "fi4")
        return {
            "scenario": "FI-4",
            "failpoint": "restore_mid_apply",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "continue_ok": cont,
            "notes": "RestorePrepare aborted, pre-restore tree restored, retry restore cp0 converged",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def run_fi5():
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        "fi5", {"tracked.txt": b"initial-committed\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 5000, env)
    try:
        write_file(mnt / "committed.txt", b"committed-durable\n", True)
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        dirty = b"uncommitted-coalesce-window\n"
        write_file(mnt / "tracked.txt", dirty, False)

        proc.kill()
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert fsck["ok"] is True, fsck
        assert fsck["dangling_refs"] == 0, fsck
        assert fsck["lower_sync"]["triggered"] is True, fsck
        assert (lower / "committed.txt").read_bytes() == b"committed-durable\n"
        assert (lower / "tracked.txt").read_bytes() == b"initial-committed\n"
        lf_dir = pathlib.Path(fsck["lower_sync"]["lost_found_dir"])
        assert (lf_dir / "lower" / "tracked.txt").read_bytes() == dirty
        cps = run_cli_json(["checkpoint", "list", "--lower", str(lower), "--json"], env)
        assert any(c["name"] == "cp0" for c in cps), cps
        hist = run_cli_json(["history", "--lower", str(lower), "--limit", "50", "--json"], env)
        assert len(hist) > 0, hist

        cont = verify_continue_working(lower, mnt, ready, env, "fi5")
        return {
            "scenario": "FI-5",
            "failpoint": "SIGKILL",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "continue_ok": cont,
            "notes": "plain kill -9 inside 5000ms coalesce window: committed survived, dirty quarantined/reverted",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def main():
    runners = [
        ("FI-1", "cas_tmp_partial", run_fi1),
        ("FI-2", "before_wal_commit", run_fi2),
        ("FI-3", "checkpoint_mid_write", run_fi3),
        ("FI-4", "restore_mid_apply", run_fi4),
        ("FI-5", "SIGKILL", run_fi5),
    ]
    results = []
    any_failed = False
    for name, fp, fn in runners:
        print(f"=== Running {name} ({fp}) ===")
        try:
            res = fn()
            print(f"{name}: PASS")
            results.append(res)
        except Exception as exc:
            any_failed = True
            print(f"{name}: FAIL: {exc}", file=sys.stderr)
            results.append(
                {
                    "scenario": name,
                    "failpoint": fp,
                    "pass": False,
                    "fsck": {
                        "dangling_refs": -1,
                        "residue_remaining": -1,
                        "aborted_txs": -1,
                        "lost_found_items": -1,
                        "ok": False,
                    },
                    "continue_ok": False,
                    "notes": str(exc),
                }
            )

    report = {
        "schema_version": "1",
        "all_passed": not any_failed,
        "scenarios": results,
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {REPORT_PATH}")
    if any_failed:
        sys.exit(1)
    print("FAULT INJECTION PASS (FI-1..FI-5)")


if __name__ == "__main__":
    main()
PYEOF
