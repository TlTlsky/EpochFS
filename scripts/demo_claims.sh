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
    echo "error: /dev/fuse or fusermount3 unavailable for real-FUSE ReadSet/Claim demo" >&2
    exit 1
fi

WORKDIR="$REPO_ROOT/target/demo-claims-$$"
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

cleanup() {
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
            kill -TERM "$MOUNT_PID" 2>/dev/null || true
        fi
        wait "$MOUNT_PID" 2>/dev/null || true
    fi
    rm -rf "$WORKDIR"
}
trap cleanup EXIT

mkdir -p "$LOWER" "$MNT" "$XDG_STATE_HOME" "$EPOCHFS_RUNTIME_DIR"

echo "=== 1. Initialize & mount EpochFS main workspace ==="
"$BIN" init --lower "$LOWER" --name "demo-claims"
"$BIN" mount --lower "$LOWER" --mountpoint "$MNT" --ready-file "$READY_FILE" --coalesce-ms 200 &
MOUNT_PID=$!
wait_for_ready "$READY_FILE" "$MOUNT_PID"

echo "=== 2. Create per-session isolated FUSE views (agy-s1, agy-s2) ==="
"$BIN" view create --mount "$MNT" --actor "agent:antigravity" --session "agy-s1" --dir "$VIEW_A"
"$BIN" view create --mount "$MNT" --actor "agent:antigravity" --session "agy-s2" --dir "$VIEW_B"

echo "=== 3. Seed src/lib.rs and src/util.rs via main mount ==="
mkdir -p "$MNT/src"
printf 'pub fn add(a: i32, b: i32) -> i32 {\n    a + b\n}\n' > "$MNT/src/lib.rs"
printf 'pub fn double(x: i32) -> i32 {\n    x * 2\n}\n' > "$MNT/src/util.rs"
"$BIN" checkpoint create --mount "$MNT" cp0 --json

echo "=== 4. Agent A (agy-s1) reads src/lib.rs & src/util.rs and registers TestResult claim ==="
cat "$VIEW_A/src/lib.rs" >/dev/null
cat "$VIEW_A/src/util.rs" >/dev/null
"$BIN" readset show --mount "$MNT" --session "agy-s1" --json
"$BIN" claim add --mount "$MNT" --session "agy-s1" --actor "agent:antigravity" \
    --kind TestResult --summary "all unit tests pass" --json

echo "=== 5. Export handoff bundle & verify initial Accept ==="
"$BIN" handoff export --mount "$MNT" --session "agy-s1" --out "$BUNDLE" --json
"$BIN" handoff verify --mount "$MNT" "$BUNDLE" --json

echo "=== 6. Agent B (agy-s2) appends 1 byte to src/lib.rs (no sleep before verify) ==="
printf '\n' >> "$VIEW_B/src/lib.rs"

echo "=== 7. Verify agy-s1 claim (expect exit 3, Stale, culprit agy-s2) ==="
set +e
CLAIM_VERIFY_OUT=$("$BIN" claim verify --mount "$MNT" --session "agy-s1" --json)
CLAIM_VERIFY_RC=$?
set -e
echo "$CLAIM_VERIFY_OUT"
echo "claim verify exit code: $CLAIM_VERIFY_RC"
if [[ "$CLAIM_VERIFY_RC" -ne 3 ]]; then
    echo "error: expected claim verify exit code 3 (Stale), got $CLAIM_VERIFY_RC" >&2
    exit 1
fi

echo "=== 8. Verify handoff bundle (expect exit 3, Reject, naming src/lib.rs & agy-s2) ==="
set +e
HANDOFF_VERIFY_OUT=$("$BIN" handoff verify --mount "$MNT" "$BUNDLE" --json)
HANDOFF_VERIFY_RC=$?
set -e
echo "$HANDOFF_VERIFY_OUT"
echo "handoff verify exit code: $HANDOFF_VERIFY_RC"
if [[ "$HANDOFF_VERIFY_RC" -ne 3 ]]; then
    echo "error: expected handoff verify exit code 3 (Reject), got $HANDOFF_VERIFY_RC" >&2
    exit 1
fi

python3 - "$CLAIM_VERIFY_OUT" "$HANDOFF_VERIFY_OUT" <<'PYEOF'
import json
import sys

claim_v = json.loads(sys.argv[1])
handoff_v = json.loads(sys.argv[2])

assert claim_v["status"] == "Stale", claim_v
reasons = claim_v["claims"][0]["stale_reasons"]
assert any(r["path"] == "src/lib.rs" and r["changed_by_session"] == "agy-s2" for r in reasons), claim_v
assert not any(r["path"] == "src/util.rs" for r in reasons), claim_v

assert handoff_v["verdict"] == "Reject", handoff_v
raw_handoff = json.dumps(handoff_v)
assert "src/lib.rs" in raw_handoff and "agy-s2" in raw_handoff, handoff_v
print("Claims & handoff demo assertions PASSED (Stale claim + Reject handoff attributed to agy-s2).")
PYEOF
