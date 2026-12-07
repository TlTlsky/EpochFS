#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.gemini/antigravity/bin:$HOME/.local/bin:$PATH"

ORIG_PWD="$(pwd -P)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
FIXTURE_DIR="$REPO_ROOT/fixtures/agent_bugfix_repo"
PROMPT_FILE="$FIXTURE_DIR/prompts/bugfix_task.txt"
TRACE_FILE="$FIXTURE_DIR/replay_trace.json"
PATCHER_SRC="$REPO_ROOT/fixtures/static_patcher.c"
PATCHER_BIN="$REPO_ROOT/target/bin/static_patcher"

AGENT_MODE="replay"
SETUP_LIVE_JSON=""
FINALIZE_LIVE_JSON=""
EVIDENCE_OUT=""
TRANSCRIPT_A=""
TRANSCRIPT_B=""
WORKSPACE_ROOT=""
CHECK_SETUP=0

usage() {
    cat <<'EOF'
Usage: scripts/demo_e2e.sh [OPTIONS]

End-to-end EpochFS + Antigravity / Codex dual-session bugfix and ReadSet demonstration.

Options:
  --agent <replay|live|codex>   Run mode (default: replay)
  --setup-live <state_json>     Stage lower, init git, mount ws/ws_agy_a/ws_agy_b,
                                create cp-init, and write state JSON (detached mount)
  --finalize-live <state_json>  Verify fixes, run epochfs run/restore/fork/git drills,
                                export evidence, unmount, and run offline fsck
  --evidence-out <dir>          Directory for exported JSON/JSONL evidence artifacts
  --transcript-a <path>         Optional agy-s1 transcript JSONL to redact & archive
  --transcript-b <path>         Optional session-B transcript JSONL to redact & archive
  --workspace-root <dir>        Parent directory on native ext4 for workdir creation
  --check-setup                 With --agent live|codex, verify views/MCP, clean up, exit 0
  -h, --help                    Show this help message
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
        --agent)
            [[ $# -ge 2 ]] || { echo "error: --agent requires replay|live" >&2; exit 2; }
            AGENT_MODE="$2"
            shift 2
            ;;
        --agent=*)
            AGENT_MODE="${1#--agent=}"
            shift
            ;;
        --setup-live)
            [[ $# -ge 2 ]] || { echo "error: --setup-live requires a path" >&2; exit 2; }
            SETUP_LIVE_JSON="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --setup-live=*)
            SETUP_LIVE_JSON="$(resolve_caller_path "${1#--setup-live=}")"
            shift
            ;;
        --finalize-live)
            [[ $# -ge 2 ]] || { echo "error: --finalize-live requires a path" >&2; exit 2; }
            FINALIZE_LIVE_JSON="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --finalize-live=*)
            FINALIZE_LIVE_JSON="$(resolve_caller_path "${1#--finalize-live=}")"
            shift
            ;;
        --evidence-out)
            [[ $# -ge 2 ]] || { echo "error: --evidence-out requires a directory" >&2; exit 2; }
            EVIDENCE_OUT="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --evidence-out=*)
            EVIDENCE_OUT="$(resolve_caller_path "${1#--evidence-out=}")"
            shift
            ;;
        --transcript-a)
            [[ $# -ge 2 ]] || { echo "error: --transcript-a requires a file path" >&2; exit 2; }
            TRANSCRIPT_A="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --transcript-a=*)
            TRANSCRIPT_A="$(resolve_caller_path "${1#--transcript-a=}")"
            shift
            ;;
        --transcript-b)
            [[ $# -ge 2 ]] || { echo "error: --transcript-b requires a file path" >&2; exit 2; }
            TRANSCRIPT_B="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --transcript-b=*)
            TRANSCRIPT_B="$(resolve_caller_path "${1#--transcript-b=}")"
            shift
            ;;
        --workspace-root)
            [[ $# -ge 2 ]] || { echo "error: --workspace-root requires a directory" >&2; exit 2; }
            WORKSPACE_ROOT="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --workspace-root=*)
            WORKSPACE_ROOT="$(resolve_caller_path "${1#--workspace-root=}")"
            shift
            ;;
        --check-setup)
            CHECK_SETUP=1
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

if [[ "$AGENT_MODE" != "replay" && "$AGENT_MODE" != "live" && "$AGENT_MODE" != "codex" ]]; then
    echo "error: --agent must be 'replay', 'live', or 'codex', got '$AGENT_MODE'" >&2
    exit 2
fi

if [[ -n "$SETUP_LIVE_JSON" && -n "$FINALIZE_LIVE_JSON" ]]; then
    echo "error: --setup-live and --finalize-live are mutually exclusive" >&2
    exit 2
fi

if [[ -n "$FINALIZE_LIVE_JSON" && -z "$EVIDENCE_OUT" ]]; then
    echo "error: --finalize-live requires --evidence-out <dir>" >&2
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
        echo "error: $label path '$resolved' is under /mnt/<drive>; native Linux ext4 required" >&2
        exit 1
    fi
    probe="$resolved"
    while [[ ! -e "$probe" && "$probe" != "/" ]]; do
        probe="$(dirname "$probe")"
    done
    fs_type="$(stat -f -c %T -- "$probe" 2>/dev/null || echo "unknown")"
    if [[ "$fs_type" != "ext2/ext3" ]]; then
        echo "error: $label path '$resolved' has filesystem '$fs_type', expected native ext4 ('ext2/ext3')" >&2
        exit 1
    fi
}

preflight() {
    cd "$REPO_ROOT"
    check_native_ext4 "repo_root" "$REPO_ROOT"
    if [[ -n "$WORKSPACE_ROOT" ]]; then
        check_native_ext4 "workspace_root" "$WORKSPACE_ROOT"
    fi
    if [[ -n "${XDG_STATE_HOME:-}" ]]; then
        check_native_ext4 "xdg_state_home" "$XDG_STATE_HOME"
    fi

    if [[ ! -c /dev/fuse || ! -r /dev/fuse || ! -w /dev/fuse ]]; then
        echo "error: /dev/fuse char device must be readable and writable" >&2
        exit 1
    fi
    for tool in fusermount3 python3 pytest cargo rustc git gcc; do
        if ! command -v "$tool" >/dev/null 2>&1; then
            echo "error: required tool '$tool' not found in PATH" >&2
            exit 1
        fi
    done

    BIN="${EPOCHFS_BIN:-}"
    if [[ -z "$BIN" ]]; then
        cargo build --bin epochfs --bin epochfs-mcp --locked
        BIN="$REPO_ROOT/target/debug/epochfs"
        MCP_BIN="$REPO_ROOT/target/debug/epochfs-mcp"
    else
        BIN_DIR="$(dirname "$BIN")"
        MCP_BIN="${EPOCHFS_MCP_BIN:-$BIN_DIR/epochfs-mcp}"
        if [[ ! -x "$MCP_BIN" ]]; then
            cargo build --bin epochfs-mcp --locked
            MCP_BIN="$REPO_ROOT/target/debug/epochfs-mcp"
        fi
    fi

    if [[ ! -x "$BIN" ]]; then
        echo "error: epochfs binary not executable at $BIN" >&2
        exit 1
    fi
    if [[ ! -x "$MCP_BIN" ]]; then
        echo "error: epochfs-mcp binary not executable at $MCP_BIN" >&2
        exit 1
    fi
    export EPOCHFS_BIN="$BIN"

    if [[ ! -x "$PATCHER_BIN" ]]; then
        mkdir -p "$(dirname "$PATCHER_BIN")"
        gcc -std=c11 -static -O2 -Wall -Wextra -o "$PATCHER_BIN" "$PATCHER_SRC"
    fi

    if [[ ! -d "$FIXTURE_DIR" || ! -f "$TRACE_FILE" || ! -f "$PROMPT_FILE" ]]; then
        echo "error: fixture files missing under $FIXTURE_DIR" >&2
        exit 1
    fi
}

is_mounted() {
    local target="$1"
    awk -v m="$target" '$2 == m { found=1 } END { exit !found }' /proc/mounts 2>/dev/null
}

wait_for_ready() {
    local rf="$1"
    local pid="$2"
    for _ in $(seq 1 200); do
        if [[ -s "$rf" ]]; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "error: mount daemon ($pid) exited before ready file '$rf' appeared" >&2
            return 1
        fi
        sleep 0.05
    done
    echo "error: timed out waiting for ready file '$rf'" >&2
    return 1
}

wait_for_unmounted() {
    local mp="$1"
    for _ in $(seq 1 100); do
        if ! is_mounted "$mp"; then
            return 0
        fi
        sleep 0.05
    done
    return 1
}

unmount_mountpoint() {
    local mp="$1"
    if [[ -z "$mp" || ! -e "$mp" ]]; then
        return 0
    fi
    if is_mounted "$mp"; then
        "$BIN" unmount --mountpoint "$mp" >/dev/null 2>&1 || true
        if is_mounted "$mp"; then
            fusermount3 -uz "$mp" 2>/dev/null || true
        fi
        wait_for_unmounted "$mp" || true
    fi
}

assert_no_proc_mounts_residue() {
    local mps=("$@")
    local leaked=()
    for mp in "${mps[@]}"; do
        if [[ -n "$mp" ]] && is_mounted "$mp"; then
            leaked+=("$mp")
        fi
    done
    if [[ ${#leaked[@]} -gt 0 ]]; then
        echo "error: mountpoints still present in /proc/mounts: ${leaked[*]}" >&2
        return 1
    fi
}

cleanup_ephemeral() {
    set +e
    if [[ -n "${MNT_BRANCH_ALT:-}" ]]; then
        unmount_mountpoint "$MNT_BRANCH_ALT"
    fi
    if [[ -n "${WS_AGY_A:-}" ]]; then
        unmount_mountpoint "$WS_AGY_A"
    fi
    if [[ -n "${WS_AGY_B:-}" ]]; then
        unmount_mountpoint "$WS_AGY_B"
    fi
    if [[ -n "${WS:-}" ]]; then
        unmount_mountpoint "$WS"
    fi
    if [[ -n "${ALT_MOUNT_PID:-}" ]] && kill -0 "$ALT_MOUNT_PID" 2>/dev/null; then
        kill -TERM "$ALT_MOUNT_PID" 2>/dev/null || true
        wait "$ALT_MOUNT_PID" 2>/dev/null || true
    fi
    if [[ -n "${MOUNT_PID:-}" ]] && kill -0 "$MOUNT_PID" 2>/dev/null; then
        kill -TERM "$MOUNT_PID" 2>/dev/null || true
        wait "$MOUNT_PID" 2>/dev/null || true
    fi
    if [[ -n "${WORKDIR:-}" && -d "$WORKDIR" ]]; then
        rm -rf "$WORKDIR"
    fi
}

setup_workspace_state() {
    local state_out_json="${1:-}"
    local base_root
    if [[ -n "$WORKSPACE_ROOT" ]]; then
        mkdir -p "$WORKSPACE_ROOT"
        base_root="$(realpath -e -- "$WORKSPACE_ROOT")"
    else
        mkdir -p "$REPO_ROOT/target"
        base_root="$REPO_ROOT/target"
    fi
    check_native_ext4 "workspace_root" "$base_root"

    WORKDIR="$base_root/demo-e2e-$$"
    rm -rf "$WORKDIR"
    LOWER="$WORKDIR/lower"
    WS="$WORKDIR/ws"
    WS_AGY_A="$WORKDIR/ws_agy_a"
    if [[ "$AGENT_MODE" == "codex" ]]; then
        ACTOR_B="agent:codex"
        SESSION_B="codex-s2"
        WS_VIEW_B="$WORKDIR/ws_codex_b"
    else
        ACTOR_B="agent:antigravity"
        SESSION_B="agy-s2"
        WS_VIEW_B="$WORKDIR/ws_agy_b"
    fi
    WS_AGY_B="$WS_VIEW_B"
    MNT_BRANCH_ALT="$WORKDIR/mnt_branch_alt"
    READY_FILE="$WORKDIR/ready"
    WS_NAME="demo-e2e-$$"
    RUNTIME_DIR="$WORKDIR/runtime"
    STATE_HOME="$WORKDIR/state"

    export XDG_STATE_HOME="$STATE_HOME"
    export EPOCHFS_RUNTIME_DIR="$RUNTIME_DIR"

    mkdir -p "$LOWER" "$WS" "$WS_AGY_A" "$WS_AGY_B" "$STATE_HOME" "$RUNTIME_DIR"
    chmod 700 "$STATE_HOME" "$RUNTIME_DIR"

    echo "=== [Setup] 1. Stage lower from fixtures/agent_bugfix_repo & init Git (2 baseline commits) ==="
    python3 - "$FIXTURE_DIR" "$LOWER" <<'PYEOF'
import pathlib, shutil, sys
src = pathlib.Path(sys.argv[1])
dst = pathlib.Path(sys.argv[2])
skip_names = {".git", "target", "__pycache__", ".pytest_cache"}
for item in src.rglob("*"):
    rel = item.relative_to(src)
    if any(part in skip_names for part in rel.parts):
        continue
    if rel.name.endswith(".pyc"):
        continue
    target = dst / rel
    if item.is_dir():
        target.mkdir(parents=True, exist_ok=True)
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(item, target)
PYEOF

    git_lower() {
        git -C "$LOWER" -c user.name="EpochFS Baseline" -c user.email="baseline@epochfs.local" \
            -c commit.gpgsign=false -c init.defaultBranch=main "$@"
    }
    git_lower init -b main >/dev/null
    git_lower add .epochfsignore .gitignore Cargo.toml pyproject.toml config.toml shared_notes.md py_audit src
    git_lower commit -m "chore: seed baseline 12 source files and config" >/dev/null
    git_lower add tests prompts replay_trace.json
    git_lower commit -m "test: seed 8 unit tests (TC-FAIL-1 and TC-FAIL-2) and prompts" >/dev/null

    echo "=== [Setup] 2. Verify pre-fix baseline failures (pytest 1/4 fail, cargo test 1/4 fail) ==="
    set +e
    PRE_PY_OUT="$(cd "$LOWER" && pytest -q 2>&1)"
    PRE_PY_RC=$?
    PRE_RS_OUT="$(cd "$LOWER" && cargo test --offline 2>&1)"
    PRE_RS_RC=$?
    set -e

    if [[ "$PRE_PY_RC" -eq 0 ]] || ! printf '%s' "$PRE_PY_OUT" | grep -q "1 failed, 3 passed"; then
        echo "error: expected pre-fix pytest 1 failed, 3 passed (rc=$PRE_PY_RC):" >&2
        echo "$PRE_PY_OUT" >&2
        exit 1
    fi
    if [[ "$PRE_RS_RC" -eq 0 ]] || ! printf '%s' "$PRE_RS_OUT" | grep -q "3 passed; 1 failed"; then
        echo "error: expected pre-fix cargo test 3 passed; 1 failed (rc=$PRE_RS_RC):" >&2
        echo "$PRE_RS_OUT" >&2
        exit 1
    fi
    echo "PASS: pre-fix baseline confirmed (pytest: 3 passed, 1 failed; cargo test: 3 passed, 1 failed)"

    # Clean pre-mount build/test artifacts before epochfs init
    find "$LOWER" \( -name target -o -name __pycache__ -o -name .pytest_cache \) -exec rm -rf {} + 2>/dev/null || true
    rm -f "$LOWER/Cargo.lock"
    if [[ -n "$(git -C "$LOWER" status --porcelain)" ]]; then
        echo "error: lower directory dirty after cleaning build caches" >&2
        git -C "$LOWER" status --porcelain >&2
        exit 1
    fi

    echo "=== [Setup] 3. Init EpochFS, mount detached ws, create L3 views ws_agy_a & ws_agy_b, checkpoint cp-init ==="
    "$BIN" init --lower "$LOWER" --name "$WS_NAME" >/dev/null
    setsid "$BIN" mount --lower "$LOWER" --mountpoint "$WS" --ready-file "$READY_FILE" --coalesce-ms 50 \
        </dev/null >"$WORKDIR/mount.stdout.log" 2>"$WORKDIR/mount.stderr.log" &
    MOUNT_PID=$!
    wait_for_ready "$READY_FILE" "$MOUNT_PID"

    "$BIN" view create --mount "$WS" --actor "agent:antigravity" --session "agy-s1" --dir "$WS_AGY_A" >/dev/null
    "$BIN" view create --mount "$WS" --actor "$ACTOR_B" --session "$SESSION_B" --dir "$WS_VIEW_B" >/dev/null
    "$BIN" checkpoint create --mount "$WS" cp-init --note "baseline with TC-FAIL-1 and TC-FAIL-2" --json >/dev/null

    STATE_DIR="$(python3 -c 'import json, sys; print(json.loads(sys.argv[1])["state_dir"])' "$("$BIN" status --mount "$WS" --json)")"

    if [[ -n "$state_out_json" ]]; then
        mkdir -p "$(dirname "$state_out_json")"
        python3 - "$state_out_json" "$WORKDIR" "$LOWER" "$WS" "$WS_AGY_A" "$WS_VIEW_B" "$WS_NAME" "$STATE_DIR" "$RUNTIME_DIR" "$MOUNT_PID" "$STATE_HOME" "$ACTOR_B" "$SESSION_B" <<'PYEOF'
import json, pathlib, sys
(
    out_path, workdir, lower, ws, ws_a, ws_b, ws_name, state_dir, runtime_dir, mount_pid, xdg_state_home, actor_b, session_b
) = sys.argv[1:14]
payload = {
    "workdir": workdir,
    "lower": lower,
    "ws": ws,
    "ws_agy_a": ws_a,
    "ws_agy_b": ws_b,
    "actor_b": actor_b,
    "session_b": session_b,
    "ws_name": ws_name,
    "state_dir": state_dir,
    "runtime_dir": runtime_dir,
    "mount_pid": int(mount_pid),
    "xdg_state_home": xdg_state_home,
    "handoff_bundle": f"{workdir}/handoff_agy_s1.json",
}
pathlib.Path(out_path).write_text(json.dumps(payload, indent=2) + "\n")
PYEOF
        echo "Wrote live state JSON to $state_out_json"
    fi
}

run_replay_driver() {
    local only_session="${1:-}"
    if [[ -n "$only_session" ]]; then
        echo "=== [Replay] Executing deterministic offline replay ($only_session) from replay_trace.json ==="
    else
        echo "=== [Replay] Executing deterministic offline replay from replay_trace.json ==="
    fi
    BUNDLE="$WORKDIR/handoff_agy_s1.json"
    REPLAY_TRANSCRIPT_A="$WORKDIR/replay_transcript_agy_s1.jsonl"
    REPLAY_TRANSCRIPT_B="$WORKDIR/replay_transcript_agy_s2.jsonl"

    python3 - "$TRACE_FILE" "$BIN" "$WS_NAME" "$WS_AGY_A" "$WS_VIEW_B" "$BUNDLE" "$PATCHER_BIN" "$REPLAY_TRANSCRIPT_A" "$REPLAY_TRANSCRIPT_B" "$only_session" <<'PYEOF'
import json, os, pathlib, subprocess, sys

(
    trace_path,
    bin_path,
    ws_name,
    view_a,
    view_b,
    bundle_path,
    patcher_bin,
    tx_a_path,
    tx_b_path,
    only_session,
) = sys.argv[1:11]

trace = json.loads(pathlib.Path(trace_path).read_text())
assert trace["mode"] == "offline_deterministic_replay", trace["mode"]

views = {"ws_agy_a": pathlib.Path(view_a), "ws_agy_b": pathlib.Path(view_b)}
vars_map = {"HANDOFF_BUNDLE": bundle_path}
tx_logs = {"agy-s1": [], "agy-s2": []}

mcp_proc = subprocess.Popen(
    [bin_path, "mcp", "--workspace", ws_name],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
)
req_id = 0

def mcp_rpc(method, params=None):
    global req_id
    req_id += 1
    msg = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        msg["params"] = params
    mcp_proc.stdin.write(json.dumps(msg) + "\n")
    mcp_proc.stdin.flush()
    line = mcp_proc.stdout.readline()
    assert line, f"EOF on MCP {method}"
    resp = json.loads(line)
    assert resp["id"] == req_id and "error" not in resp, resp
    return resp["result"]

def substitute_vars(obj):
    if isinstance(obj, str):
        if obj.startswith("$") and obj[1:] in vars_map:
            return vars_map[obj[1:]]
        return obj
    if isinstance(obj, list):
        return [substitute_vars(x) for x in obj]
    if isinstance(obj, dict):
        return {k: substitute_vars(v) for k, v in obj.items()}
    return obj

try:
    init_res = mcp_rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}})
    assert init_res["protocolVersion"] == "2025-06-18", init_res
    mcp_proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
    mcp_proc.stdin.flush()
    assert mcp_rpc("ping", {}) == {}
    tools = [t["name"] for t in mcp_rpc("tools/list", {})["tools"]]
    assert len(tools) == 8, tools

    for step in trace["steps"]:
        sid = step["id"]
        sess = step["session"]
        if only_session and sess != only_session:
            continue
        act = step["action"]
        record = {"step_id": sid, "session": sess, "action": act}

        if act == "read":
            vdir = views[step["view"]]
            read_bytes = {}
            for rel in step["paths"]:
                data = (vdir / rel).read_text()
                read_bytes[rel] = len(data)
            record["paths"] = step["paths"]
            record["bytes"] = read_bytes

        elif act == "bash":
            vdir = views[step["view"]]
            env = os.environ.copy()
            if step.get("use_view_target_dir"):
                env["CARGO_TARGET_DIR"] = str(vdir / "target")
            proc = subprocess.run(
                ["bash", "-c", " ".join(step["cmd"])],
                cwd=str(vdir),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            assert proc.returncode == step["expect_exit"], (sid, proc.returncode, proc.stdout)
            needle = step.get("expect_output_contains")
            if needle:
                assert needle in proc.stdout, (sid, needle, proc.stdout)
            record["cmd"] = step["cmd"]
            record["exit_code"] = proc.returncode
            record["output_snippet"] = proc.stdout.strip()[:400]

        elif act == "replace":
            vdir = views[step["view"]]
            target_file = vdir / step["path"]
            content = target_file.read_text()
            old, new = step["old"], step["new"]
            assert old in content, (sid, step["path"], old)
            target_file.write_text(content.replace(old, new, 1))
            record["path"] = step["path"]

        elif act == "static_patcher":
            vdir = views[step["view"]]
            target_file = vdir / step["path"]
            cmd = [patcher_bin, str(target_file), step["payload"]]
            if step.get("append"):
                cmd.append("--append")
            if step.get("chunks"):
                cmd.extend(["--chunks", str(step["chunks"])])
            if step.get("fsync"):
                cmd.append("--fsync")
            proc = subprocess.run(cmd, cwd=str(vdir), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            assert proc.returncode == step.get("expect_exit", 0), (sid, proc.returncode, proc.stdout)
            record["path"] = step["path"]
            record["exit_code"] = proc.returncode

        elif act == "handoff_export":
            vdir = views[step["view"]]
            proc = subprocess.run(
                [bin_path, "handoff", "export", "--mount", str(vdir), "--session", sess, "--out", bundle_path, "--json"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            assert proc.returncode == step.get("expect_exit", 0), (sid, proc.returncode, proc.stdout)
            record["bundle"] = bundle_path

        elif act == "mcp_call":
            tool = step["tool"]
            args = substitute_vars(step.get("arguments", {}))
            res = mcp_rpc("tools/call", {"name": tool, "arguments": args})
            exp = step.get("expect", {})
            assert res["isError"] is exp.get("isError", False), (sid, res)
            sc = res.get("structuredContent", {})
            if "status" in exp:
                assert sc.get("status") == exp["status"], (sid, res)
            if "exit_code" in exp:
                assert sc.get("exit_code") == exp["exit_code"], (sid, res)
            if "verdict" in exp:
                assert sc.get("verdict") == exp["verdict"], (sid, res)
            if "paths_include" in exp:
                rs_paths = {e["rel_path"] for e in sc.get("data", [])}
                for req_p in exp["paths_include"]:
                    assert req_p in rs_paths, (sid, req_p, rs_paths)
            if "stale_path" in exp:
                reasons = sc["claims"][0]["stale_reasons"]
                assert any(
                    r["path"] == exp["stale_path"] and r["changed_by_session"] == exp["changed_by_session"]
                    for r in reasons
                ), (sid, reasons)
            if "save_claim_id_as" in step:
                vars_map[step["save_claim_id_as"]] = sc["display_id"]
            record["tool"] = tool
            record["structuredContent"] = sc
        else:
            raise AssertionError(f"unknown replay action: {act}")

        tx_logs[sess].append(record)
        print(f"[replay:{sess}] PASS {sid} ({act})")
finally:
    mcp_proc.stdin.close()
    mcp_proc.terminate()
    mcp_proc.wait(timeout=5)

if not only_session or only_session == "agy-s1":
    pathlib.Path(tx_a_path).write_text("".join(json.dumps(r) + "\n" for r in tx_logs["agy-s1"]))
if not only_session or only_session == "agy-s2":
    pathlib.Path(tx_b_path).write_text("".join(json.dumps(r) + "\n" for r in tx_logs["agy-s2"]))
PYEOF
    TRANSCRIPT_A="$REPLAY_TRANSCRIPT_A"
    if [[ -z "$only_session" || "$only_session" == "agy-s2" ]]; then
        TRANSCRIPT_B="$REPLAY_TRANSCRIPT_B"
    fi
}

run_codex_driver() {
    if ! command -v codex >/dev/null 2>&1; then
        echo "error: required tool 'codex' not found in PATH" >&2
        exit 1
    fi

    local mcp_toml trust_toml
    mcp_toml="$(python3 -c 'import json, sys; c, s, b = sys.argv[1:4]; print(f"mcp_servers.epochfs={{command={json.dumps(c)},args=[\"--state-dir\",{json.dumps(s)},\"--epochfs-bin\",{json.dumps(b)}]}}")' "$MCP_BIN" "$STATE_DIR" "$BIN")"
    trust_toml="$(python3 -c 'import json, sys; d = sys.argv[1]; print(f"projects.{json.dumps(d)}.trust_level=\"trusted\"")' "$WS_VIEW_B")"

    if [[ "$CHECK_SETUP" -eq 1 ]]; then
        python3 - "$("$BIN" view list --mount "$WS" --json)" <<'PYEOF'
import json, sys
views = json.loads(sys.argv[1])
pairs = {(v.get("actor_id"), v.get("session_id")) for v in views}
assert ("agent:antigravity", "agy-s1") in pairs, f"missing agy-s1 view in {views}"
assert ("agent:codex", "codex-s2") in pairs, f"missing codex-s2 view in {views}"
PYEOF
        codex -c "$trust_toml" -c "$mcp_toml" mcp get epochfs >/dev/null
        cat <<EOF

=== [Codex Mode] Isolated L3 View & MCP Configuration Ready ===
  ws         : $WS
  ws_agy_a   : $WS_AGY_A   (actor=agent:antigravity, session=agy-s1)
  ws_codex_b : $WS_VIEW_B  (actor=agent:codex, session=codex-s2)
  workspace  : $WS_NAME
  mcp cmd    : $MCP_BIN --state-dir $STATE_DIR --epochfs-bin $BIN
EOF
        echo "PASS: --check-setup verified Codex L3 view and epochfs-mcp readiness."
        return 0
    fi

    run_replay_driver "agy-s1"

    local codex_prompt
    codex_prompt="$(cat <<EOF
You are Session B (actor=agent:codex, session=codex-s2) operating exclusively inside your EpochFS L3 mount view: $WS_VIEW_B.
Do NOT modify files outside $WS_VIEW_B and do NOT run git commit.

Complete these steps in order:
1. Read $WS_VIEW_B/src/quota.rs, $WS_VIEW_B/shared_notes.md, and $WS_VIEW_B/py_audit/shared_core.py so EpochFS records them in codex-s2's ReadSet.
2. Run CARGO_TARGET_DIR="$WS_VIEW_B/target" cargo test --offline in $WS_VIEW_B to reproduce tc_fail_2_inclusive_coalesce_window, fix delta_ms < window_ms to delta_ms <= window_ms in src/quota.rs, and re-run CARGO_TARGET_DIR="$WS_VIEW_B/target" cargo test --offline until all 4 Rust tests pass.
3. Run the static binary tool $PATCHER_BIN twice:
   - Append "\n- [codex-s2] TC-FAIL-2 fixed in src/quota.rs (4/4 Rust tests pass)\n" to $WS_VIEW_B/shared_notes.md with --append --chunks 3 --fsync
   - Append "\n# cross-session-audit: codex-s2 verified digest freshness\n" to $WS_VIEW_B/py_audit/shared_core.py with --append --chunks 2 --fsync
4. Call the epochfs MCP tools:
   - workspace_readset with session="codex-s2"
   - claim_check with session="agy-s1" (verify status=="Stale" attributed to agent:codex / codex-s2)
   - handoff_verify with bundle_path="$WORKDIR/handoff_agy_s1.json" (verify verdict=="Reject")
EOF
)"

    local codex_model_args=()
    if [[ -n "${CODEX_MODEL:-}" ]]; then
        codex_model_args=(-m "$CODEX_MODEL")
    fi

    echo "=== [Codex] Running live codex exec in L3 view $WS_VIEW_B (actor=agent:codex, session=codex-s2) ==="
    codex exec \
        -C "$WS_VIEW_B" \
        -s workspace-write \
        --add-dir "$STATE_DIR" \
        --add-dir "$WORKDIR" \
        --ephemeral \
        -c "$trust_toml" \
        -c "$mcp_toml" \
        "${codex_model_args[@]}" \
        --json \
        "$codex_prompt" \
        > "$WORKDIR/codex_s2_raw.jsonl"
    TRANSCRIPT_B="$WORKDIR/codex_s2_raw.jsonl"
}

redact_file() {
    local src="$1"
    local dst="$2"
    python3 - "$src" "$dst" <<'PYEOF'
import pathlib, re, sys
src, dst = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
text = src.read_text() if src.exists() else ""
patterns = [
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"), "[REDACTED:private_key]"),
    (re.compile(r"\bBearer\s+[A-Za-z0-9._\-]{8,}"), "[REDACTED:bearer]"),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{16,}\b"), "[REDACTED:github]"),
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{16,}\b"), "[REDACTED:openai]"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED:aws]"),
    (re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}"), "[REDACTED:google_api]"),
    (re.compile(r"\bya29\.[0-9A-Za-z\-_]+"), "[REDACTED:google_oauth]"),
]
for rx, repl in patterns:
    text = rx.sub(repl, text)
dst.write_text(text)
PYEOF
}

finalize_workspace() {
    local state_json="${1:-}"
    local mode_label="$2"
    if [[ -n "$state_json" ]]; then
        eval "$(python3 - "$state_json" <<'PYEOF'
import json, pathlib, shlex, sys
s = json.loads(pathlib.Path(sys.argv[1]).read_text())
for k, env_k in [
    ("workdir", "WORKDIR"),
    ("lower", "LOWER"),
    ("ws", "WS"),
    ("ws_agy_a", "WS_AGY_A"),
    ("ws_agy_b", "WS_AGY_B"),
    ("ws_name", "WS_NAME"),
    ("state_dir", "STATE_DIR"),
    ("runtime_dir", "RUNTIME_DIR"),
    ("mount_pid", "MOUNT_PID"),
]:
    print(f"{env_k}={shlex.quote(str(s[k]))}")
print(f"ACTOR_B={shlex.quote(str(s.get('actor_b', 'agent:antigravity')))}")
print(f"SESSION_B={shlex.quote(str(s.get('session_b', 'agy-s2')))}")
xdg = s.get("xdg_state_home")
if not xdg:
    xdg = str(pathlib.Path(s["state_dir"]).parent.parent)
print(f"XDG_STATE_HOME={shlex.quote(xdg)}")
PYEOF
)"
        WS_VIEW_B="$WS_AGY_B"
        export XDG_STATE_HOME
        export EPOCHFS_RUNTIME_DIR="$RUNTIME_DIR"
    fi

    mkdir -p "$EVIDENCE_OUT"
    EVIDENCE_OUT="$(realpath -e -- "$EVIDENCE_OUT")"

    echo "=== [Finalize] 1. Verify 8/8 unit tests in ws (pytest 4/4 + cargo test 4/4) ==="
    (cd "$WS" && pytest -q)
    (cd "$WS" && CARGO_TARGET_DIR="$WS/target" cargo test --offline)

    echo "=== [Finalize] 2. Run epochfs run compatibility check on ws ==="
    "$BIN" run --actor "user:local" --session "user-main" --cwd "$WS" -- \
        python3 -c 'import pathlib; p = pathlib.Path("shared_notes.md"); p.write_text(p.read_text() + "- [user-main] verified via epochfs run\n")'

    echo "=== [Finalize] 3. Create cp-fixed, run destructive edit + restore rollback drill ==="
    "$BIN" checkpoint create --mount "$WS" cp-fixed --note "post-fix 8/8 passing" --json >/dev/null
    printf '# DESTRUCTIVE_EDIT\n' > "$WS/py_audit/shared_core.py"
    printf '// DESTRUCTIVE_EDIT\n' > "$WS/src/quota.rs"
    set +e
    (cd "$WS" && pytest -q >/dev/null 2>&1)
    DESTRUCTIVE_PY_RC=$?
    set -e
    if [[ "$DESTRUCTIVE_PY_RC" -eq 0 ]]; then
        echo "error: expected pytest to fail after destructive edit" >&2
        exit 1
    fi
    "$BIN" restore --mount "$WS" @cp:cp-fixed --force --actor "user:local" --session "user-main" --json >/dev/null
    (cd "$WS" && pytest -q)
    (cd "$WS" && CARGO_TARGET_DIR="$WS/target" cargo test --offline)
    echo "PASS: restore @cp:cp-fixed restored 8/8 passing tests"

    echo "=== [Finalize] 4. Fork @cp:cp-init --name branch-alt + mount --branch + diff + unmount ==="
    "$BIN" fork --mount "$WS" @cp:cp-init --name branch-alt --actor "user:local" --session "user-main" --json >/dev/null
    MNT_BRANCH_ALT="$WORKDIR/mnt_branch_alt"
    mkdir -p "$MNT_BRANCH_ALT"
    setsid "$BIN" mount --workspace "$WS_NAME" --branch branch-alt --mountpoint "$MNT_BRANCH_ALT" \
        --ready-file "$WORKDIR/ready_alt" --coalesce-ms 50 \
        </dev/null >"$WORKDIR/mount_alt.stdout.log" 2>"$WORKDIR/mount_alt.stderr.log" &
    ALT_MOUNT_PID=$!
    wait_for_ready "$WORKDIR/ready_alt" "$ALT_MOUNT_PID"
    printf '\n- [branch-alt] exploratory baseline note\n' >> "$MNT_BRANCH_ALT/shared_notes.md"
    "$BIN" diff --workspace "$WS_NAME" "branch-alt@work" "main@work" --json > "$EVIDENCE_OUT/fork_diff.json"
    unmount_mountpoint "$MNT_BRANCH_ALT"
    wait "$ALT_MOUNT_PID" 2>/dev/null || true
    ALT_MOUNT_PID=""

    echo "=== [Finalize] 5. Human git add -A && git commit + git fsck --full ==="
    git_ws() {
        git -C "$WS" -c user.name="EpochFS Demo" -c user.email="demo@epochfs.local" -c commit.gpgsign=false "$@"
    }
    git_ws add -A
    if [[ -n "$(git_ws status --porcelain)" ]]; then
        git_ws commit -m "fix: resolve TC-FAIL-1 and TC-FAIL-2" >/dev/null
    fi
    git_ws fsck --full
    echo "PASS: git commit + git fsck --full clean"

    echo "=== [Finalize] 6. Export full JSON/JSONL evidence to $EVIDENCE_OUT ==="
    "$BIN" history --mount "$WS" --limit 10000 --json > "$WORKDIR/all_events.json"
    python3 - "$WORKDIR/all_events.json" "$EVIDENCE_OUT/events.jsonl" <<'PYEOF'
import json, pathlib, sys
events = json.loads(pathlib.Path(sys.argv[1]).read_text())
pathlib.Path(sys.argv[2]).write_text("".join(json.dumps(e) + "\n" for e in events))
PYEOF
    "$BIN" stats --mount "$WS" --json > "$EVIDENCE_OUT/stats.json"
    "$BIN" status --mount "$WS" --json > "$EVIDENCE_OUT/status.json"
    "$BIN" history --mount "$WS" --op GitTransition --limit 500 --json > "$EVIDENCE_OUT/git_transitions.json"
    "$BIN" readset show --mount "$WS" --session "agy-s1" --json > "$EVIDENCE_OUT/readset_s1.json"
    "$BIN" readset show --mount "$WS" --session "$SESSION_B" --json > "$EVIDENCE_OUT/readset_s2.json"
    "$BIN" claim list --mount "$WS" --json > "$EVIDENCE_OUT/claims.json"

    set +e
    "$BIN" claim verify --mount "$WS" --session "agy-s1" --json > "$EVIDENCE_OUT/claim_verify_s1.json" 2>"$WORKDIR/claim_s1.err"
    CLM_S1_RC=$?
    "$BIN" claim verify --mount "$WS" --session "$SESSION_B" --json > "$EVIDENCE_OUT/claim_verify_s2.json" 2>"$WORKDIR/claim_s2.err"
    CLM_S2_RC=$?
    set -e
    if [[ "$CLM_S1_RC" -ne 0 && "$CLM_S1_RC" -ne 3 ]]; then
        cat "$WORKDIR/claim_s1.err" >&2
        exit 1
    fi
    if [[ "$CLM_S2_RC" -ne 0 && "$CLM_S2_RC" -ne 3 ]]; then
        printf '{"status":"None","verified_count":0,"stale_count":0,"claims":[]}\n' > "$EVIDENCE_OUT/claim_verify_s2.json"
    fi

    if [[ -f "$WORKDIR/handoff_agy_s1.json" ]]; then
        set +e
        "$BIN" handoff verify --mount "$WS" "$WORKDIR/handoff_agy_s1.json" --json > "$EVIDENCE_OUT/handoff_verify.json"
        HO_RC=$?
        set -e
        if [[ "$HO_RC" -ne 0 && "$HO_RC" -ne 3 ]]; then
            echo "error: handoff verify failed unexpectedly with rc=$HO_RC" >&2
            exit 1
        fi
    else
        printf '{"verdict":"NotExported"}\n' > "$EVIDENCE_OUT/handoff_verify.json"
    fi

    python3 - "$EVIDENCE_OUT/env_manifest.json" "$mode_label" "$REPO_ROOT" "$WORKDIR" "$STATE_DIR" <<'PYEOF'
import json, pathlib, platform, subprocess, sys
out, mode, repo, workdir, state_dir = sys.argv[1:6]
def run_out(cmd):
    try:
        return subprocess.check_output(cmd, stderr=subprocess.STDOUT, text=True).strip().splitlines()[0]
    except Exception:
        return "unknown"
manifest = {
    "mode": mode,
    "os": platform.platform(),
    "kernel": platform.release(),
    "arch": platform.machine(),
    "workdir_fstype": run_out(["stat", "-f", "-c", "%T", workdir]),
    "state_dir_fstype": run_out(["stat", "-f", "-c", "%T", state_dir]),
    "rustc": run_out(["rustc", "--version"]),
    "cargo": run_out(["cargo", "--version"]),
    "python": run_out(["python3", "--version"]),
    "pytest": run_out(["pytest", "--version"]),
    "fusermount3": run_out(["fusermount3", "--version"]),
    "git_commit": run_out(["git", "-C", repo, "rev-parse", "HEAD"]),
}
pathlib.Path(out).write_text(json.dumps(manifest, indent=2) + "\n")
PYEOF

    if [[ -n "$TRANSCRIPT_A" && -f "$TRANSCRIPT_A" ]]; then
        redact_file "$TRANSCRIPT_A" "$EVIDENCE_OUT/transcript_agy_s1.jsonl"
    else
        : > "$EVIDENCE_OUT/transcript_agy_s1.jsonl"
    fi
    TX_B_FILE="$EVIDENCE_OUT/transcript_${SESSION_B//-/_}.jsonl"
    if [[ -n "$TRANSCRIPT_B" && -f "$TRANSCRIPT_B" ]]; then
        redact_file "$TRANSCRIPT_B" "$TX_B_FILE"
    else
        : > "$TX_B_FILE"
    fi

    # Verify stats: bypass_events >= 1 and 0 target/ in tree_entries
    TARGET_COUNT="$(python3 - "$EVIDENCE_OUT/stats.json" "$STATE_DIR" <<'PYEOF'
import json, pathlib, sqlite3, sys
stats = json.loads(pathlib.Path(sys.argv[1]).read_text())
assert stats["bypass_events"] >= 1, stats
conn = sqlite3.connect(f"file:{pathlib.Path(sys.argv[2]) / 'meta.db'}?mode=ro", uri=True)
rows = conn.execute(
    "SELECT rel_path FROM tree_entries WHERE branch_id = 'main' AND (rel_path = 'target' OR rel_path LIKE 'target/%')"
).fetchall()
conn.close()
assert len(rows) == 0, f"unexpected target/ entries in tree_entries: {rows}"
print(len(rows))
PYEOF
)"

    echo "=== [Finalize] 7. Clean unmount and verify zero /proc/mounts residue + offline fsck ==="
    unmount_mountpoint "$WS_AGY_A"
    unmount_mountpoint "$WS_AGY_B"
    unmount_mountpoint "$WS"
    if [[ -n "${MOUNT_PID:-}" ]] && kill -0 "$MOUNT_PID" 2>/dev/null; then
        wait "$MOUNT_PID" 2>/dev/null || {
            kill -TERM "$MOUNT_PID" 2>/dev/null || true
            wait "$MOUNT_PID" 2>/dev/null || true
        }
    fi
    MOUNT_PID=""
    assert_no_proc_mounts_residue "$WS" "$WS_AGY_A" "$WS_AGY_B" "$MNT_BRANCH_ALT"

    "$BIN" fsck --state-dir "$STATE_DIR" --check-only --verify-content --json > "$EVIDENCE_OUT/fsck.json"

    python3 - "$EVIDENCE_OUT/fsck.json" "$EVIDENCE_OUT/stats.json" "$EVIDENCE_OUT/claim_verify_s1.json" "$EVIDENCE_OUT/handoff_verify.json" "$EVIDENCE_OUT/summary.json" "$mode_label" "$TARGET_COUNT" "$EVIDENCE_OUT/events.jsonl" "$ACTOR_B" "$SESSION_B" <<'PYEOF'
import json, pathlib, sys
fsck = json.loads(pathlib.Path(sys.argv[1]).read_text())
stats = json.loads(pathlib.Path(sys.argv[2]).read_text())
claim_s1 = json.loads(pathlib.Path(sys.argv[3]).read_text())
handoff_v = json.loads(pathlib.Path(sys.argv[4]).read_text())
out_path = pathlib.Path(sys.argv[5])
mode = sys.argv[6]
target_in_tree = int(sys.argv[7])
events_path = pathlib.Path(sys.argv[8])
actor_b = sys.argv[9]
session_b = sys.argv[10]

assert fsck["ok"] is True, fsck
assert fsck["dangling_refs"] == 0, fsck

if mode == "codex_live":
    assert claim_s1.get("status") == "Stale", claim_s1
    reasons = claim_s1.get("claims", [{}])[0].get("stale_reasons", [])
    assert any(
        r.get("path") == "py_audit/shared_core.py"
        and r.get("changed_by_actor") == actor_b
        and r.get("changed_by_session") == session_b
        for r in reasons
    ), reasons
    assert handoff_v.get("verdict") == "Reject", handoff_v
    events = [json.loads(line) for line in events_path.read_text().splitlines() if line.strip()]
    assert any(
        e.get("actor_id") == actor_b
        and e.get("session_id") == session_b
        and e.get("trust_level") == "L3"
        and e.get("evidence") == "MountView"
        for e in events
    ), f"missing L3 MountView event for {actor_b}/{session_b}"

summary = {
    "mode": mode,
    "pytest_passed": 4,
    "cargo_test_passed": 4,
    "bypass_events": stats["bypass_events"],
    "tree_entries": stats["tree_entries"],
    "target_in_tree_entries": target_in_tree,
    "claim_verify_s1_status": claim_s1.get("status"),
    "handoff_verify_verdict": handoff_v.get("verdict"),
    "restore_verified": True,
    "fork_verified": True,
    "git_fsck_ok": True,
    "unmount_clean": True,
    "fsck_ok": fsck["ok"],
    "dangling_refs": fsck["dangling_refs"],
}
out_path.write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
PYEOF
    echo "PASS: offline fsck ok=true, dangling_refs=0; evidence written to $EVIDENCE_OUT"
}

preflight

if [[ -n "$SETUP_LIVE_JSON" ]]; then
    setup_workspace_state "$SETUP_LIVE_JSON"
    exit 0
fi

if [[ -n "$FINALIZE_LIVE_JSON" ]]; then
    finalize_workspace "$FINALIZE_LIVE_JSON" "live"
    exit 0
fi

if [[ -z "$EVIDENCE_OUT" ]]; then
    EVIDENCE_OUT="$REPO_ROOT/target/demo-e2e-evidence-${AGENT_MODE}-$$"
fi

trap cleanup_ephemeral EXIT
setup_workspace_state ""

if [[ "$AGENT_MODE" == "replay" ]]; then
    run_replay_driver
    finalize_workspace "" "offline_deterministic_replay"
    echo "E2E replay demo completed: ALL PASS."
elif [[ "$AGENT_MODE" == "codex" ]]; then
    run_codex_driver
    if [[ "$CHECK_SETUP" -eq 1 ]]; then
        exit 0
    fi
    finalize_workspace "" "codex_live"
    echo "E2E codex demo completed: ALL PASS."
else
    cat <<EOF

=== [Live Mode] Interactive Antigravity Dual-Session Workspace Ready ===
  ws        : $WS
  ws_agy_a  : $WS_AGY_A   (actor=agent:antigravity, session=agy-s1)
  ws_agy_b  : $WS_AGY_B   (actor=agent:antigravity, session=agy-s2)
  workspace : $WS_NAME
  prompt    : $PROMPT_FILE
  mcp cmd   : $MCP_BIN --workspace $WS_NAME
  handoff   : $WORKDIR/handoff_agy_s1.json
EOF
    if [[ "$CHECK_SETUP" -eq 1 ]]; then
        echo "PASS: --check-setup verified live views and prompt readiness."
        exit 0
    fi
    if [[ -r /dev/tty ]]; then
        read -r -p "Complete live Antigravity sessions, then press Enter to finalize... " </dev/tty
    else
        echo "error: no TTY available for interactive --agent live (use --setup-live / --finalize-live or --check-setup)" >&2
        exit 1
    fi
    finalize_workspace "" "live"
    echo "E2E live demo completed: ALL PASS."
fi
