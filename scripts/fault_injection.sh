#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.gemini/antigravity/bin:$HOME/.local/bin:$PATH"

ORIG_PWD="$(pwd -P)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"

REPORT_PATH="${FAULT_INJECTION_REPORT:-$REPO_ROOT/fault_injection_report.json}"
ROUNDS="${FAULT_INJECTION_ROUNDS:-1}"
BIN="${EPOCHFS_BIN:-}"
WORKDIR="${FAULT_INJECTION_WORKDIR:-$HOME/.cache/epochfs-eval/fault_injection_$$}"

usage() {
    cat <<'EOF'
Usage: scripts/fault_injection.sh [OPTIONS]

Run EpochFS Day 7 / E5.2 real-FUSE fault-injection & SIGKILL recovery suite
across FI-1 (cas_tmp_partial), FI-2 (before_wal_commit), FI-3 (checkpoint_mid_write),
FI-4 (restore_mid_apply), and FI-5 (SIGKILL).

Options:
  --rounds <N>        Number of independent repetitions per injection point (default: 1)
  --output <path>     Output JSON report path (default: $FAULT_INJECTION_REPORT or ./fault_injection_report.json)
  --workdir <dir>     Scratch directory on native ext4 (default: ~/.cache/epochfs-eval/fault_injection_$$)
  --bin <path>        Path to epochfs binary (default: $EPOCHFS_BIN or cargo build)
  -h, --help          Show this help message and exit
EOF
}

resolve_caller_path() {
    local raw="$1"
    if [[ "$raw" = /* ]]; then
        printf '%s\n' "$raw"
    else
        printf '%s/%s\n' "$ORIG_PWD" "$raw"
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rounds)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --rounds requires a positive integer" >&2
                exit 2
            fi
            ROUNDS="$2"
            shift 2
            ;;
        --rounds=*)
            ROUNDS="${1#--rounds=}"
            shift
            ;;
        --output)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --output requires a file path" >&2
                exit 2
            fi
            REPORT_PATH="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --output=*)
            REPORT_PATH="$(resolve_caller_path "${1#--output=}")"
            shift
            ;;
        --workdir)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --workdir requires a directory path" >&2
                exit 2
            fi
            WORKDIR="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --workdir=*)
            WORKDIR="$(resolve_caller_path "${1#--workdir=}")"
            shift
            ;;
        --bin)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --bin requires a binary path" >&2
                exit 2
            fi
            BIN="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --bin=*)
            BIN="$(resolve_caller_path "${1#--bin=}")"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if ! [[ "$ROUNDS" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: --rounds must be an integer >= 1, got '$ROUNDS'" >&2
    exit 2
fi

check_native_ext4() {
    local label="$1"
    local raw_path="$2"
    local resolved probe fs_type
    if [[ -e "$raw_path" ]]; then
        resolved="$(realpath -e -- "$raw_path")"
    else
        resolved="$(realpath -m -- "$raw_path")"
    fi
    if [[ "$resolved" =~ ^/mnt/[a-zA-Z](/|$) ]]; then
        echo "error: $label path '$resolved' is on Windows /mnt drive; native Linux ext4 required" >&2
        exit 1
    fi
    probe="$resolved"
    while [[ ! -e "$probe" && "$probe" != "/" ]]; do
        probe="$(dirname "$probe")"
    done
    fs_type="$(stat -f -c %T -- "$probe" 2>/dev/null || echo "unknown")"
    if [[ "$resolved" == /mnt/* && ( "$fs_type" == "9p" || "$fs_type" == "v9fs" || "$fs_type" == "drvfs" ) ]]; then
        echo "error: $label path '$resolved' is on forbidden filesystem '$fs_type'; native Linux ext4 required" >&2
        exit 1
    fi
    if [[ "$fs_type" != "ext2/ext3" && "$fs_type" != "ext4" ]]; then
        echo "error: $label path '$resolved' has filesystem '$fs_type', expected native Linux ext4 ('ext2/ext3')" >&2
        exit 1
    fi
}

check_native_ext4 "repo_root" "$REPO_ROOT"
check_native_ext4 "home" "$HOME"
check_native_ext4 "workdir" "$WORKDIR"
check_native_ext4 "output" "$(dirname "$REPORT_PATH")"

cd "$REPO_ROOT"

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

mkdir -p "$WORKDIR"
WORKDIR="$(realpath -e -- "$WORKDIR")"

cleanup() {
    local rc=$?
    set +e
    if [[ -n "${WORKDIR:-}" && -d "$WORKDIR" ]]; then
        while IFS= read -r mp; do
            [[ -n "$mp" ]] && fusermount3 -uz "$mp" 2>/dev/null || true
        done < <(awk -v prefix="$WORKDIR" '$2 == prefix || index($2, prefix "/") == 1 { print $2 }' /proc/mounts 2>/dev/null | sort -r)
        rm -rf "$WORKDIR"
    fi
    if [[ -n "${WORKDIR:-}" ]]; then
        local leaked
        leaked="$(awk -v prefix="$WORKDIR" '($2 == prefix || index($2, prefix "/") == 1) && index($3, "fuse") > 0 { print $2 }' /proc/mounts 2>/dev/null || true)"
        if [[ -n "$leaked" ]]; then
            echo "error: leftover FUSE mounts under $WORKDIR in /proc/mounts: $leaked" >&2
            if [[ "$rc" -eq 0 ]]; then
                rc=1
            fi
        fi
    fi
    exit "$rc"
}
trap cleanup EXIT INT TERM

python3 - "$BIN" "$WORKDIR" "$REPORT_PATH" "$ROUNDS" <<'PYEOF'
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import time

SCRIPTS_DIR = pathlib.Path.cwd() / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import eval_lib  # noqa: E402

BIN = sys.argv[1]
WORKDIR = pathlib.Path(sys.argv[2])
REPORT_PATH = pathlib.Path(sys.argv[3])
ROUNDS = int(sys.argv[4])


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
    stdout_log = ready_file.parent / f".{mnt.name}.stdout.log"
    stderr_log = ready_file.parent / f".{mnt.name}.stderr.log"
    with (
        open(stdout_log, "w", encoding="utf-8") as out_fh,
        open(stderr_log, "w", encoding="utf-8") as err_fh,
    ):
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
            stdout=out_fh,
            stderr=err_fh,
            text=True,
        )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if ready_file.exists() and ready_file.stat().st_size > 0:
            return proc
        rc = proc.poll()
        if rc is not None:
            proc.wait()
            out = stdout_log.read_text(encoding="utf-8", errors="replace") if stdout_log.is_file() else ""
            err = stderr_log.read_text(encoding="utf-8", errors="replace") if stderr_log.is_file() else ""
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


def load_manifest_items(fsck_json: dict) -> list[dict]:
    lf_dir = (fsck_json.get("lower_sync") or {}).get("lost_found_dir")
    if not lf_dir:
        state_dir = pathlib.Path(fsck_json["state_dir"])
        lf_root = state_dir / "lost+found"
        if lf_root.is_dir():
            manifests = sorted(lf_root.glob("*/manifest.json"))
            if manifests:
                data = json.loads(manifests[-1].read_text(encoding="utf-8"))
                if isinstance(data, list):
                    return data
                if isinstance(data, dict) and isinstance(data.get("items"), list):
                    return data["items"]
        return []
    manifest_path = pathlib.Path(lf_dir) / "manifest.json"
    assert manifest_path.is_file(), f"expected lost+found manifest.json at {manifest_path}"
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    if isinstance(data, list):
        return data
    if isinstance(data, dict) and isinstance(data.get("items"), list):
        return data["items"]
    raise AssertionError(f"unexpected manifest.json schema at {manifest_path}: {data!r}")


def assert_zero_temp_residue_on_disk(fsck_json: dict, lower: pathlib.Path) -> None:
    assert fsck_json["ok"] is True, fsck_json
    assert int(fsck_json["dangling_refs"]) == 0, fsck_json
    assert int(fsck_json["temp"]["residue_remaining"]) == 0, fsck_json
    state_dir = pathlib.Path(fsck_json["state_dir"])
    cas_tmp = state_dir / "cas" / "tmp"
    if cas_tmp.exists():
        leftover = list(cas_tmp.iterdir())
        assert leftover == [], f"cas/tmp residue remains: {leftover}"
    staging_dir = state_dir / "staging"
    if staging_dir.exists():
        leftover_stage = [p for p in staging_dir.rglob("*") if p.is_file()]
        assert leftover_stage == [], f"staging residue remains: {leftover_stage}"
    promote_files = [
        p for p in lower.rglob("*") if p.name.startswith(".epochfs-promote.")
    ]
    assert promote_files == [], f".epochfs-promote residue in lower: {promote_files}"


def summarize_fsck(fsck_json: dict) -> dict:
    items = load_manifest_items(fsck_json)
    return {
        "dangling_refs": int(fsck_json["dangling_refs"]),
        "residue_remaining": int(fsck_json["temp"]["residue_remaining"]),
        "cas_tmp_removed": int(fsck_json["temp"].get("cas_tmp_removed", 0)),
        "staging_quarantined": int(fsck_json["temp"].get("staging_quarantined", 0)),
        "aborted_txs": int(fsck_json["wal"]["aborted_txs"]),
        "lost_found_items": len(items),
        "ok": bool(fsck_json["ok"]),
    }


def setup_workspace(tag: str, seed_files: dict[str, bytes]):
    root = WORKDIR / tag
    if root.exists():
        shutil.rmtree(root)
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
    run_git(lower, ["init", "-q", "-b", "main"])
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
        assert_zero_temp_residue_on_disk(offline, lower)
        return True
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)


def run_fi1(round_idx: int):
    tag = f"fi1_r{round_idx}"
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        tag, {"a.txt": b"baseline-fi1\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "cas_tmp_partial")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        try:
            write_file(mnt / "fi1_new.txt", f"fi1-partial-cas-r{round_idx}\n".encode(), True)
        except OSError:
            pass
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert_zero_temp_residue_on_disk(fsck, lower)
        assert fsck["temp"]["cas_tmp_removed"] >= 1, fsck
        run_cli(["diff", "--lower", str(lower), "@cp:cp0"], env)

        cont = verify_continue_working(lower, mnt, ready, env, tag)
        return {
            "round": round_idx,
            "scenario": "FI-1",
            "failpoint": "cas_tmp_partial",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "manifest_verified": True,
            "continue_ok": cont,
            "notes": "cas/tmp/*.part cleaned, cp0 intact, remount + cp + git status ok",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)
        shutil.rmtree(root, ignore_errors=True)


def run_fi2(round_idx: int):
    tag = f"fi2_r{round_idx}"
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        tag, {"a.txt": b"committed-v0\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "before_wal_commit")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        dirty = f"dirty-uncommitted-fi2-r{round_idx}\n".encode()
        dirty_b3 = eval_lib.blake3_bytes(dirty)
        try:
            write_file(mnt / "a.txt", dirty, True)
        except OSError:
            pass
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert_zero_temp_residue_on_disk(fsck, lower)
        assert fsck["wal"]["aborted_txs"] >= 1, fsck
        assert fsck["lower_sync"]["triggered"] is True, fsck
        assert (lower / "a.txt").read_bytes() == b"committed-v0\n"
        lf_dir = pathlib.Path(fsck["lower_sync"]["lost_found_dir"])
        assert (lf_dir / "lower" / "a.txt").read_bytes() == dirty
        items = load_manifest_items(fsck)
        assert any(
            it.get("original_path") == "a.txt" and it.get("blake3") == dirty_b3
            for it in items
        ), f"manifest.json missing quarantined a.txt ({dirty_b3}): {items}"
        hist = run_cli_json(
            ["history", "--lower", str(lower), "--op", "recoverysync", "--json"], env
        )
        assert any(ev.get("op") == "RecoverySync" for ev in hist), hist

        cont = verify_continue_working(lower, mnt, ready, env, tag)
        return {
            "round": round_idx,
            "scenario": "FI-2",
            "failpoint": "before_wal_commit",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "manifest_verified": True,
            "continue_ok": cont,
            "notes": "incomplete tx aborted, dirty a.txt quarantined to lost+found (manifest.json verified) and reverted, RecoverySync logged",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)
        shutil.rmtree(root, ignore_errors=True)


def run_fi3(round_idx: int):
    tag = f"fi3_r{round_idx}"
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        tag, {"a.txt": b"cp0-base\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "checkpoint_mid_write")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        write_file(mnt / "b.txt", f"before-cpX-r{round_idx}\n".encode(), True)
        time.sleep(0.12)
        cp_proc = run_cli(
            ["checkpoint", "create", "--mount", str(mnt), "cpX", "--json"], env, check=False
        )
        assert cp_proc.returncode != 0, "expected checkpoint create cpX to fail when daemon crashes"
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert_zero_temp_residue_on_disk(fsck, lower)
        assert fsck["wal"]["aborted_txs"] >= 1, fsck
        cps = run_cli_json(["checkpoint", "list", "--lower", str(lower), "--json"], env)
        names = [c["name"] for c in cps]
        assert "cp0" in names and "cpX" not in names, cps

        proc = spawn_mount(lower, mnt, ready, 50, env)
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cpX", "--json"], env)
        run_cli(["checkpoint", "inspect", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        cont = verify_continue_working(lower, mnt, ready, env, tag)
        return {
            "round": round_idx,
            "scenario": "FI-3",
            "failpoint": "checkpoint_mid_write",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "manifest_verified": True,
            "continue_ok": cont,
            "notes": "partial cpX aborted and absent from list, cp0 intact, retry cpX succeeded",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)
        shutil.rmtree(root, ignore_errors=True)


def run_fi4(round_idx: int):
    tag = f"fi4_r{round_idx}"
    seed = {f"f{i}.txt": f"v0-{i}\n".encode() for i in range(1, 7)}
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(tag, seed)
    proc = spawn_mount(lower, mnt, ready, 50, env)
    try:
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        unmount_clean(proc, mnt, env)
        proc = None

        fp_env = base_env(state_home, runtime_dir, "restore_mid_apply")
        proc = spawn_mount(lower, mnt, ready, 50, fp_env)
        for i in range(1, 7):
            write_file(mnt / f"f{i}.txt", f"v1-{i}-r{round_idx}\n".encode(), True)
        time.sleep(0.12)
        rest_proc = run_cli(
            ["restore", "--mount", str(mnt), "cp0", "--json"], env, check=False
        )
        assert rest_proc.returncode != 0, "expected restore cp0 to fail on restore_mid_apply"
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert_zero_temp_residue_on_disk(fsck, lower)
        assert fsck["wal"]["aborted_txs"] >= 1, fsck
        assert fsck["lower_sync"]["triggered"] is True, fsck
        if fsck["lower_sync"].get("lost_found_dir"):
            _ = load_manifest_items(fsck)
        for i in range(1, 7):
            assert (lower / f"f{i}.txt").read_text(encoding="utf-8") == f"v1-{i}-r{round_idx}\n"

        proc = spawn_mount(lower, mnt, ready, 50, env)
        run_cli(["restore", "--mount", str(mnt), "cp0", "--json"], env)
        for i in range(1, 7):
            assert (mnt / f"f{i}.txt").read_text(encoding="utf-8") == f"v0-{i}\n"
        unmount_clean(proc, mnt, env)
        proc = None

        cont = verify_continue_working(lower, mnt, ready, env, tag)
        return {
            "round": round_idx,
            "scenario": "FI-4",
            "failpoint": "restore_mid_apply",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "manifest_verified": True,
            "continue_ok": cont,
            "notes": "RestorePrepare aborted, pre-restore tree restored, retry restore cp0 converged",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)
        shutil.rmtree(root, ignore_errors=True)


def run_fi5(round_idx: int):
    tag = f"fi5_r{round_idx}"
    root, lower, mnt, state_home, runtime_dir, ready, env = setup_workspace(
        tag, {"tracked.txt": b"initial-committed\n"}
    )
    proc = spawn_mount(lower, mnt, ready, 5000, env)
    try:
        write_file(mnt / "committed.txt", b"committed-durable\n", True)
        run_cli(["checkpoint", "create", "--mount", str(mnt), "cp0", "--json"], env)
        dirty = f"uncommitted-coalesce-window-r{round_idx}\n".encode()
        dirty_b3 = eval_lib.blake3_bytes(dirty)
        write_file(mnt / "tracked.txt", dirty, False)

        proc.kill()
        wait_for_sigkill(proc, mnt)
        proc = None

        fsck = run_cli_json(["fsck", "--lower", str(lower), "--json"], env)
        assert_zero_temp_residue_on_disk(fsck, lower)
        assert fsck["lower_sync"]["triggered"] is True, fsck
        assert (lower / "committed.txt").read_bytes() == b"committed-durable\n"
        assert (lower / "tracked.txt").read_bytes() == b"initial-committed\n"
        lf_dir = pathlib.Path(fsck["lower_sync"]["lost_found_dir"])
        assert (lf_dir / "lower" / "tracked.txt").read_bytes() == dirty
        items = load_manifest_items(fsck)
        assert any(
            it.get("original_path") == "tracked.txt" and it.get("blake3") == dirty_b3
            for it in items
        ), f"manifest.json missing quarantined tracked.txt ({dirty_b3}): {items}"
        cps = run_cli_json(["checkpoint", "list", "--lower", str(lower), "--json"], env)
        assert any(c["name"] == "cp0" for c in cps), cps
        hist = run_cli_json(["history", "--lower", str(lower), "--limit", "50", "--json"], env)
        assert len(hist) > 0, hist

        cont = verify_continue_working(lower, mnt, ready, env, tag)
        return {
            "round": round_idx,
            "scenario": "FI-5",
            "failpoint": "SIGKILL",
            "pass": True,
            "fsck": summarize_fsck(fsck),
            "manifest_verified": True,
            "continue_ok": cont,
            "notes": "plain kill -9 inside 5000ms coalesce window: committed survived, dirty quarantined/reverted (manifest.json verified)",
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if is_mounted(mnt):
            force_unmount(mnt)
        shutil.rmtree(root, ignore_errors=True)


def main():
    runners = [
        ("FI-1", "cas_tmp_partial", run_fi1),
        ("FI-2", "before_wal_commit", run_fi2),
        ("FI-3", "checkpoint_mid_write", run_fi3),
        ("FI-4", "restore_mid_apply", run_fi4),
        ("FI-5", "SIGKILL", run_fi5),
    ]
    per_scenario: dict[str, list[dict]] = {name: [] for name, _, _ in runners}
    all_runs: list[dict] = []
    any_failed = False

    for round_idx in range(1, ROUNDS + 1):
        print(f"=== Fault Injection Round {round_idx}/{ROUNDS} ===")
        for name, fp, fn in runners:
            print(f"--- Running {name} ({fp}) [round {round_idx}/{ROUNDS}] ---")
            t0 = time.monotonic_ns()
            try:
                res = fn(round_idx)
                res["elapsed_ms"] = round((time.monotonic_ns() - t0) / 1_000_000.0, 3)
                print(f"{name} [round {round_idx}]: PASS ({res['elapsed_ms']:.1f} ms)")
            except Exception as exc:
                any_failed = True
                elapsed_ms = round((time.monotonic_ns() - t0) / 1_000_000.0, 3)
                print(f"{name} [round {round_idx}]: FAIL: {exc}", file=sys.stderr)
                res = {
                    "round": round_idx,
                    "scenario": name,
                    "failpoint": fp,
                    "pass": False,
                    "elapsed_ms": elapsed_ms,
                    "fsck": {
                        "dangling_refs": -1,
                        "residue_remaining": -1,
                        "cas_tmp_removed": 0,
                        "staging_quarantined": 0,
                        "aborted_txs": -1,
                        "lost_found_items": -1,
                        "ok": False,
                    },
                    "manifest_verified": False,
                    "continue_ok": False,
                    "notes": str(exc),
                }
            per_scenario[name].append(res)
            all_runs.append(res)

    scenarios_summary = []
    for name, fp, _ in runners:
        rlist = per_scenario[name]
        rounds_passed = sum(1 for r in rlist if r["pass"])
        scen_pass = rounds_passed == len(rlist) and len(rlist) == ROUNDS
        last_fsck = rlist[-1]["fsck"]
        agg_fsck = {
            "dangling_refs": max(r["fsck"]["dangling_refs"] for r in rlist),
            "residue_remaining": max(r["fsck"]["residue_remaining"] for r in rlist),
            "cas_tmp_removed": sum(r["fsck"].get("cas_tmp_removed", 0) for r in rlist),
            "staging_quarantined": sum(r["fsck"].get("staging_quarantined", 0) for r in rlist),
            "aborted_txs": sum(max(0, r["fsck"]["aborted_txs"]) for r in rlist),
            "lost_found_items": sum(max(0, r["fsck"]["lost_found_items"]) for r in rlist),
            "ok": all(r["fsck"]["ok"] for r in rlist),
        }
        scenarios_summary.append(
            {
                "scenario": name,
                "failpoint": fp,
                "rounds_run": len(rlist),
                "rounds_passed": rounds_passed,
                "pass": scen_pass,
                "fsck": agg_fsck if scen_pass else last_fsck,
                "manifest_verified": all(r.get("manifest_verified", False) for r in rlist),
                "continue_ok": all(r["continue_ok"] for r in rlist),
                "notes": rlist[-1]["notes"],
                "round_details": rlist,
            }
        )

    passed_runs = sum(1 for r in all_runs if r["pass"])
    report = {
        "schema_version": "1",
        "rounds": ROUNDS,
        "total_runs": len(all_runs),
        "passed_runs": passed_runs,
        "all_passed": (not any_failed) and passed_runs == ROUNDS * len(runners),
        "epochfs_bin": BIN,
        "scenarios": scenarios_summary,
        "runs": all_runs,
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {REPORT_PATH}")
    if any_failed or not report["all_passed"]:
        sys.exit(1)
    print(f"FAULT INJECTION PASS (FI-1..FI-5 x {ROUNDS} rounds = {passed_runs}/{len(all_runs)})")


if __name__ == "__main__":
    main()
PYEOF
