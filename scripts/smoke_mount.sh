#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT"

cargo build --workspace --locked
BIN="$REPO_ROOT/target/debug/epochfs"

WORKDIR="$REPO_ROOT/target/smoke-$$"
LOWER="$WORKDIR/lower"
MNT="$WORKDIR/mnt"
READY_FILE="$WORKDIR/ready"
export XDG_STATE_HOME="$WORKDIR/state"

MOUNT_PID=""

is_mounted() {
    local target="$1"
    awk -v m="$target" '$2 == m { found=1 } END { exit !found }' /proc/mounts
}

wait_for_ready() {
    local rf="$1"
    local pid="$2"
    for _ in $(seq 1 100); do
        if [[ -s "$rf" ]]; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "error: mount process $pid exited before ready file appeared" >&2
            return 1
        fi
        sleep 0.05
    done
    echo "error: timed out waiting for ready file $rf" >&2
    return 1
}

cleanup() {
    set +e
    if [[ -n "$MOUNT_PID" ]] && kill -0 "$MOUNT_PID" 2>/dev/null; then
        kill -TERM "$MOUNT_PID" 2>/dev/null || true
    fi
    if [[ -e "$MNT" ]] && is_mounted "$MNT"; then
        fusermount3 -uz "$MNT" 2>/dev/null || true
    fi
    if [[ -n "$MOUNT_PID" ]]; then
        wait "$MOUNT_PID" 2>/dev/null || true
    fi
    rm -rf "$WORKDIR"
}
trap cleanup EXIT

mkdir -p "$LOWER/sub" "$MNT" "$XDG_STATE_HOME"
printf "hello epochfs\n" > "$LOWER/hello.txt"
printf "sub a\n" > "$LOWER/sub/a.txt"

echo "=== 1. epochfs init ==="
"$BIN" init --lower "$LOWER"

echo "=== 2. epochfs mount (round 1: external unmount) ==="
"$BIN" mount --lower "$LOWER" --mountpoint "$MNT" --ready-file "$READY_FILE" &
MOUNT_PID=$!
wait_for_ready "$READY_FILE" "$MOUNT_PID"

ls -la "$MNT"
[[ "$(cat "$MNT/hello.txt")" == "hello epochfs" ]]
echo hi > "$MNT/new.txt"
echo more >> "$MNT/new.txt"
mkdir "$MNT/d"
mv "$MNT/new.txt" "$MNT/d/"
rm "$MNT/sub/a.txt"
rmdir "$MNT/sub"

[[ ! -e "$LOWER/sub" ]]
[[ "$(cat "$LOWER/d/new.txt")" == $'hi\nmore' ]]

echo "=== 3. git smoke inside mount ==="
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" init -q
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" -c user.name=smoke -c user.email=smoke@local add -A
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" -c user.name=smoke -c user.email=smoke@local commit -qm smoke
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" fsck --full --strict

echo "=== 4. epochfs status --json ==="
STATUS_JSON="$("$BIN" status --lower "$LOWER" --json)"
printf "%s\n" "$STATUS_JSON"
python3 - "$STATUS_JSON" "$MNT" <<'PYEOF'
import json, sys
data = json.loads(sys.argv[1])
mnt = sys.argv[2]
assert mnt in data["mounts"], f"mount {mnt} missing from {data['mounts']}"
assert data["schema_version"] == "1"
PYEOF

echo "=== 5. epochfs unmount ==="
"$BIN" unmount --mountpoint "$MNT"
wait "$MOUNT_PID"
MOUNT_PID=""
if is_mounted "$MNT"; then
    echo "error: $MNT still present in /proc/mounts after unmount" >&2
    exit 1
fi

echo "=== 6. epochfs mount (round 2: SIGTERM clean exit) ==="
rm -f "$READY_FILE"
"$BIN" mount --lower "$LOWER" --mountpoint "$MNT" --ready-file "$READY_FILE" &
MOUNT_PID=$!
wait_for_ready "$READY_FILE" "$MOUNT_PID"

kill -TERM "$MOUNT_PID"
wait "$MOUNT_PID"
MOUNT_PID=""
if is_mounted "$MNT"; then
    echo "error: $MNT still present in /proc/mounts after SIGTERM" >&2
    exit 1
fi

echo "SMOKE PASS"
