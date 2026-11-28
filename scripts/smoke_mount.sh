#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT"

cargo build --workspace --locked
mkdir -p "$REPO_ROOT/target/bin"
gcc -std=c11 -static -O2 -Wall -Wextra -o "$REPO_ROOT/target/bin/static_patcher" "$REPO_ROOT/fixtures/static_patcher.c"

BIN="$REPO_ROOT/target/debug/epochfs"
PATCHER="$REPO_ROOT/target/bin/static_patcher"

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
    if [[ -e "$WORKDIR/mnt2" ]] && is_mounted "$WORKDIR/mnt2"; then
        fusermount3 -uz "$WORKDIR/mnt2" 2>/dev/null || true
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

echo "=== 2. epochfs mount (round 1: external unmount + write interception) ==="
"$BIN" mount --lower "$LOWER" --mountpoint "$MNT" --ready-file "$READY_FILE" --coalesce-ms 150 &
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

echo "=== 2b. live static_patcher + target/ bypass + live history/stats ==="
"$PATCHER" "$MNT/patched.txt" "smoke-static-payload" --chunks 4 --fsync
[[ "$(cat "$MNT/patched.txt")" == "smoke-static-payload" ]]
mkdir -p "$MNT/target/debug"
printf "obj" > "$MNT/target/debug/a.o"
sleep 0.25

echo "--- live epochfs history ---"
"$BIN" history --lower "$LOWER" --limit 20
HISTORY_JSON="$("$BIN" history --lower "$LOWER" --path patched.txt --json)"
STATS_JSON="$("$BIN" stats --lower "$LOWER" --json)"
printf "%s\n" "$STATS_JSON"

python3 - "$HISTORY_JSON" "$STATS_JSON" <<'PYEOF'
import json, sys
events = json.loads(sys.argv[1])
assert len(events) >= 1, f"expected patched.txt event, got {events}"
ev = events[0]
assert ev["tool"]["tool_name"] == "static_patcher", ev
assert ev["meta"]["coalesced_count"] == 4, ev

stats = json.loads(sys.argv[2])
assert stats["branch_id"] == "main", stats
assert stats["total_events"] >= 1, stats
assert stats["write_events"] >= 1, stats
assert stats["raw_write_ops"] >= 4, stats
assert stats["bypass_events"] >= 1, stats
assert "**/target/**" in stats["bypass_rules"], stats
PYEOF

echo "=== 3. git smoke inside mount ==="
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" init -q
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" -c user.name=smoke -c user.email=smoke@local add d/new.txt patched.txt hello.txt
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" -c user.name=smoke -c user.email=smoke@local commit -qm smoke
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$MNT" fsck --full --strict

echo "=== 4. epochfs status --json (locked=true) & second mount refusal ==="
STATUS_JSON="$("$BIN" status --lower "$LOWER" --json)"
printf "%s\n" "$STATUS_JSON"
python3 - "$STATUS_JSON" "$MNT" <<'PYEOF'
import json, sys
data = json.loads(sys.argv[1])
mnt = sys.argv[2]
assert mnt in data["mounts"], f"mount {mnt} missing from {data['mounts']}"
assert data["schema_version"] == "1"
assert data["locked"] is True, f"expected locked=True while mounted, got {data['locked']}"
assert data["unmaterialized_txs"] == 0, f"unexpected unmaterialized_txs: {data['unmaterialized_txs']}"
assert data["tail"] == "clean", f"unexpected tail: {data['tail']}"
PYEOF

MNT2="$WORKDIR/mnt2"
mkdir -p "$MNT2"
set +e
timeout 5 "$BIN" mount --lower "$LOWER" --mountpoint "$MNT2" >"$WORKDIR/second_mount.out" 2>&1
SECOND_RC=$?
set -e
if [[ "$SECOND_RC" -eq 0 ]]; then
    echo "error: second mount unexpectedly succeeded" >&2
    exit 1
fi
if is_mounted "$MNT2"; then
    echo "error: second mount left $MNT2 mounted" >&2
    exit 1
fi
echo "second mount refused (exit=$SECOND_RC): $(cat "$WORKDIR/second_mount.out")"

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

echo "=== 7. --name discovery & state-dir placement guard ==="
NAMED_LOWER="$WORKDIR/named_lower"
mkdir -p "$NAMED_LOWER"
"$BIN" init --lower "$NAMED_LOWER" --name smoke-named-ws
NAMED_JSON="$("$BIN" status --lower "$NAMED_LOWER" --json)"
python3 - "$NAMED_JSON" <<'PYEOF'
import json, sys
data = json.loads(sys.argv[1])
assert data["ws_id"] == "smoke-named-ws", data
assert data["locked"] is False, data
PYEOF

if "$BIN" init --lower "$LOWER" --state-dir "$LOWER/.bad_state" >"$WORKDIR/bad_init.out" 2>&1; then
    echo "error: init --state-dir inside lower unexpectedly succeeded" >&2
    exit 1
fi

echo "SMOKE PASS"
