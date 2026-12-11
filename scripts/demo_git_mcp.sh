#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT"

BIN="${EPOCHFS_BIN:-}"
if [[ -z "$BIN" ]]; then
    cargo build --bin epochfs --locked
    BIN="$REPO_ROOT/target/debug/epochfs"
fi

if [[ ! -x "$BIN" ]]; then
    echo "error: epochfs binary not executable at $BIN" >&2
    exit 1
fi

if [[ ! -r /dev/fuse || ! -w /dev/fuse ]] || ! command -v fusermount3 >/dev/null 2>&1; then
    echo "error: /dev/fuse or fusermount3 unavailable for real-FUSE Git/MCP demo" >&2
    exit 1
fi

WORKDIR="$REPO_ROOT/target/demo-git-mcp-$$"
LOWER="$WORKDIR/lower"
MNT="$WORKDIR/mnt"
VIEW_A="$WORKDIR/view_agy_s1"
VIEW_B="$WORKDIR/view_agy_s2"
BUNDLE="$WORKDIR/handoff_agy_s1.json"
READY_FILE="$WORKDIR/ready"

export XDG_STATE_HOME="$WORKDIR/state"
export EPOCHFS_RUNTIME_DIR="$WORKDIR/runtime"

MOUNT_PID=""

is_mounted() {
    local target="$1"
    awk -v m="$target" '$2 == m { found=1 } END { exit !found }' /proc/mounts 2>/dev/null
}

wait_for_ready() {
    local rf="$1"
    local pid="$2"
    for _ in $(seq 1 100); do
        if [[ -s "$rf" ]]; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "error: mount daemon ($pid) exited before ready file appeared" >&2
            return 1
        fi
        sleep 0.05
    done
    echo "error: timed out waiting for ready file $rf" >&2
    return 1
}

unmount_all() {
    set +e
    for mp in "$VIEW_A" "$VIEW_B"; do
        if [[ -e "$mp" ]] && is_mounted "$mp"; then
            fusermount3 -uz "$mp" 2>/dev/null || true
        fi
    done
    if [[ -e "$MNT" ]] && is_mounted "$MNT"; then
        "$BIN" unmount --mountpoint "$MNT" >/dev/null 2>&1 || true
        if is_mounted "$MNT"; then
            fusermount3 -uz "$MNT" 2>/dev/null || true
        fi
    fi
    if [[ -n "$MOUNT_PID" ]]; then
        if kill -0 "$MOUNT_PID" 2>/dev/null; then
            wait "$MOUNT_PID" 2>/dev/null || {
                kill -TERM "$MOUNT_PID" 2>/dev/null || true
                wait "$MOUNT_PID" 2>/dev/null || true
            }
        fi
        MOUNT_PID=""
    fi
}

cleanup() {
    unmount_all
    rm -rf "$WORKDIR"
}
trap cleanup EXIT

mkdir -p "$LOWER" "$MNT" "$XDG_STATE_HOME" "$EPOCHFS_RUNTIME_DIR"

echo "=== 1. Initialize & mount EpochFS main workspace + isolated views ==="
WS_NAME="demo-git-mcp"
"$BIN" init --lower "$LOWER" --name "$WS_NAME"
"$BIN" mount --lower "$LOWER" --mountpoint "$MNT" --ready-file "$READY_FILE" --coalesce-ms 50 &
MOUNT_PID=$!
wait_for_ready "$READY_FILE" "$MOUNT_PID"

"$BIN" view create --mount "$MNT" --actor "agent:antigravity" --session "agy-s1" --dir "$VIEW_A"
"$BIN" view create --mount "$MNT" --actor "agent:antigravity" --session "agy-s2" --dir "$VIEW_B"

STATE_DIR="$(python3 -c 'import json, sys; print(json.loads(sys.argv[1])["state_dir"])' "$("$BIN" status --mount "$MNT" --json)")"

echo "=== 2. Git 4-op workflow inside real FUSE mount ==="
git_cmd() {
    git -C "$MNT" -c user.name="EpochFS Demo" -c user.email="demo@epochfs.local" \
        -c commit.gpgsign=false -c init.defaultBranch=main "$@"
}

git_cmd init -b main
mkdir -p "$MNT/src"
printf 'pub fn val() -> i32 { 1 }\n' > "$MNT/src/lib.rs"
git_cmd add src/lib.rs
git_cmd commit -m "c1"

git_cmd switch -c feat
printf 'pub fn feat() -> i32 { 42 }\n' > "$MNT/src/feat.rs"
git_cmd add src/feat.rs
git_cmd commit -m "f1"

git_cmd switch main
printf 'pub fn val() -> i32 { 2 }\n' > "$MNT/src/lib.rs"
git_cmd add src/lib.rs
git_cmd commit -m "c2"

git_cmd switch feat
git_cmd rebase main

git_cmd switch main
git_cmd reset --hard HEAD~1

git -C "$MNT" fsck --full
git -C "$LOWER" fsck --full

GIT_TRANSITIONS="$("$BIN" history --mount "$MNT" --op GitTransition --limit 50 --json)"
python3 - "$GIT_TRANSITIONS" <<'PYEOF'
import json, sys
events = json.loads(sys.argv[1])
reasons = [e["meta"]["audit_reason"] for e in events if e.get("meta", {}).get("audit_reason")]
assert sum(1 for r in reasons if r.startswith("git_op=Commit;")) == 3, reasons
assert sum(1 for r in reasons if r.startswith("git_op=Switch;")) == 4, reasons
assert sum(1 for r in reasons if r.startswith("git_op=Rebase;")) == 1, reasons
assert sum(1 for r in reasons if r.startswith("git_op=Reset;")) == 1, reasons
print("PASS: Git 4-op workflow + GitTransition history + git fsck --full clean")
PYEOF

echo "=== 3. Security: .env bypass, claim redaction, status --security, restore preserves .env & .git ==="
"$BIN" checkpoint create --mount "$MNT" cp-base --note "baseline before .env" --json
ENV_SECRET="sk-proj-demosecretkey1234567890"
printf 'OPENAI_API_KEY=%s\n' "$ENV_SECRET" > "$MNT/.env"
cat "$VIEW_A/src/lib.rs" >/dev/null

GHP_SECRET="ghp_1234567890abcdefghij1234567890"
CLAIM_JSON="$("$BIN" claim add --mount "$MNT" --session "agy-s1" --actor "agent:antigravity" \
    --kind Summary --summary "reviewed with token $GHP_SECRET" --paths src/lib.rs --json)"
SEC_STATUS="$("$BIN" status --mount "$MNT" --security --json)"
BYPASS_JSON="$("$BIN" history --mount "$MNT" --op BypassWrite --limit 20 --json)"

python3 - "$CLAIM_JSON" "$SEC_STATUS" "$BYPASS_JSON" "$STATE_DIR" "$ENV_SECRET" "$GHP_SECRET" <<'PYEOF'
import json, pathlib, sys
claim = json.loads(sys.argv[1])
sec = json.loads(sys.argv[2])
bypass = json.loads(sys.argv[3])
state_dir = pathlib.Path(sys.argv[4])
env_secret = sys.argv[5].encode()
ghp_secret = sys.argv[6].encode()

assert claim["summary"] == "reviewed with token [REDACTED:github]", claim
assert sec["state_dir"]["mode"] == "0700" and sec["state_dir"]["mode_ok"] is True, sec
assert sec["meta_db_mode_ok"] is True, sec
assert any(e["rel_path"] == ".env" and e["meta"]["audit_reason"] == "bypass:secret:.env" for e in bypass), bypass

for p in state_dir.rglob("*"):
    if p.is_file():
        data = p.read_bytes()
        assert env_secret not in data, f"env secret leaked in {p}"
        assert ghp_secret not in data, f"github secret leaked in {p}"
print("PASS: Sensitive .env bypassed, GitHub token redacted, status --security OK")
PYEOF

HEAD_BEFORE="$(git -C "$MNT" rev-parse HEAD)"
printf 'pub fn val() -> i32 { 99 }\n' > "$MNT/src/lib.rs"
"$BIN" restore --mount "$MNT" @cp:cp-base --force --json >/dev/null
[[ "$(git -C "$MNT" rev-parse HEAD)" == "$HEAD_BEFORE" ]]
grep -q "$ENV_SECRET" "$MNT/.env"
echo "PASS: restore @cp:cp-base preserved .git HEAD and .env"

echo "=== 4. MCP stdio server: handshake, 14 tools, live claim invalidation ==="
"$BIN" handoff export --mount "$MNT" --session "agy-s1" --out "$BUNDLE" --json >/dev/null
python3 - "$BIN" "$WS_NAME" "$VIEW_B/src/lib.rs" "$BUNDLE" <<'PYEOF'
import json, pathlib, subprocess, sys

bin_path, ws_name, view_b_lib, bundle_path = sys.argv[1:5]
proc = subprocess.Popen(
    [bin_path, "mcp", "--workspace", ws_name],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
)
req_id = 0
def rpc(method, params=None):
    global req_id
    req_id += 1
    msg = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        msg["params"] = params
    proc.stdin.write(json.dumps(msg) + "\n")
    proc.stdin.flush()
    line = proc.stdout.readline()
    assert line, f"EOF on {method}"
    resp = json.loads(line)
    assert resp["id"] == req_id and "error" not in resp, resp
    return resp["result"]

try:
    init = rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}})
    assert init["protocolVersion"] == "2025-06-18", init
    proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
    proc.stdin.flush()
    assert rpc("ping", {}) == {}

    tools = [t["name"] for t in rpc("tools/list", {})["tools"]]
    assert len(tools) == 14, tools

    st = rpc("tools/call", {"name": "workspace_status", "arguments": {}})
    assert not st["isError"] and st["structuredContent"]["ws_id"] == ws_name, st

    cp = rpc("tools/call", {"name": "workspace_checkpoint", "arguments": {"name": "cp-mcp", "note": "mcp demo"}})
    assert not cp["isError"], cp

    rs = rpc("tools/call", {"name": "workspace_readset", "arguments": {"session": "agy-s1"}})
    assert not rs["isError"] and any(e["rel_path"] == "src/lib.rs" for e in rs["structuredContent"]["data"]), rs

    reg = rpc("tools/call", {
        "name": "claim_register",
        "arguments": {"session": "agy-s1", "kind": "TestResult", "summary": "mcp verified", "paths": ["src/lib.rs"]},
    })
    assert not reg["isError"] and reg["structuredContent"]["status"] == "Fresh", reg
    clm_id = reg["structuredContent"]["display_id"]

    hv = rpc("tools/call", {"name": "handoff_verify", "arguments": {"bundle_path": bundle_path}})
    assert not hv["isError"] and hv["structuredContent"]["verdict"] == "Accept", hv

    # Mutate file via agy-s2 -> claim_check must return Stale with isError: false
    pathlib.Path(view_b_lib).write_text("pub fn val() -> i32 { 777 }\n")
    hist = rpc("tools/call", {"name": "workspace_history", "arguments": {"limit": 5}})
    assert not hist["isError"], hist

    diff = rpc("tools/call", {"name": "workspace_diff", "arguments": {"from": "@cp:cp-mcp", "to": "@work", "path": "src/lib.rs"}})
    assert not diff["isError"], diff

    chk = rpc("tools/call", {"name": "claim_check", "arguments": {"claim_id": clm_id, "session": "agy-s1"}})
    assert chk["isError"] is False, chk
    assert chk["structuredContent"]["status"] == "Stale", chk
    assert chk["structuredContent"]["exit_code"] == 3, chk
finally:
    proc.stdin.close()
    proc.terminate()
    proc.wait(timeout=5)
print("PASS: epochfs mcp stdio server (14 tools listed + core tool calls & live Stale check)")
PYEOF

echo "=== 5. Purge tracked secret + GC + offline fsck ==="
LEAK_TOKEN="CUSTOM_DAY9_DEMO_PURGE_SECRET_987654"
printf 'pub const LEAK: &str = "%s";\n' "$LEAK_TOKEN" > "$MNT/src/leak.rs"
"$BIN" checkpoint create --mount "$MNT" cp-leak --json >/dev/null
rm -f "$MNT/src/leak.rs"
"$BIN" history --mount "$MNT" --limit 5 --json >/dev/null

unmount_all

PURGE_OUT="$("$BIN" purge --state-dir "$STATE_DIR" --path "src/leak.rs" --json)"
GC_DRY="$("$BIN" gc --state-dir "$STATE_DIR" --dry-run --grace-secs 0 --keep-events 1 --json)"
GC_REAL="$("$BIN" gc --state-dir "$STATE_DIR" --grace-secs 0 --keep-events 1 --json)"
FSCK_OUT="$("$BIN" fsck --state-dir "$STATE_DIR" --check-only --verify-content --json)"

python3 - "$PURGE_OUT" "$GC_DRY" "$GC_REAL" "$FSCK_OUT" "$STATE_DIR" "$LOWER" "$LEAK_TOKEN" <<'PYEOF'
import json, pathlib, sys
purge_rep = json.loads(sys.argv[1])
gc_dry = json.loads(sys.argv[2])
gc_real = json.loads(sys.argv[3])
fsck = json.loads(sys.argv[4])
state_dir = pathlib.Path(sys.argv[5])
lower_dir = pathlib.Path(sys.argv[6])
needle = sys.argv[7].encode()

assert purge_rep["dry_run"] is False and len(purge_rep["purged_objects"]) >= 1, purge_rep
assert gc_dry["dry_run"] is True and gc_real["dry_run"] is False, (gc_dry, gc_real)
assert fsck["ok"] is True and fsck["dangling_refs"] == 0, fsck

for root in (state_dir, lower_dir):
    for p in root.rglob("*"):
        if p.is_file():
            assert needle not in p.read_bytes(), f"purged secret found in {p}"
print("PASS: purge physically erased secret, gc + fsck --json clean (dangling_refs == 0)")
PYEOF

echo "Git & MCP demo completed: ALL PASS."
