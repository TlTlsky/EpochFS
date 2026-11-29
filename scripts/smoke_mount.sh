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
WS_AGY_A="$WORKDIR/ws_agy_a"
WS_AGY_B="$WORKDIR/ws_agy_b"
READY_FILE="$WORKDIR/ready"
export XDG_STATE_HOME="$WORKDIR/state"
export EPOCHFS_RUNTIME_DIR="$WORKDIR/state/epochfs/runtime"

MOUNT_PID=""
BUSY_HOLDER_PID=""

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
    if [[ -n "$BUSY_HOLDER_PID" ]] && kill -0 "$BUSY_HOLDER_PID" 2>/dev/null; then
        kill -KILL "$BUSY_HOLDER_PID" 2>/dev/null || true
        wait "$BUSY_HOLDER_PID" 2>/dev/null || true
    fi
    if [[ -n "$MOUNT_PID" ]] && kill -0 "$MOUNT_PID" 2>/dev/null; then
        kill -TERM "$MOUNT_PID" 2>/dev/null || true
    fi
    for mp in "$WS_AGY_A" "$WS_AGY_B" "$MNT" "$WORKDIR/mnt2" "$WORKDIR/custom_view_a" "$WORKDIR/custom_mnt"; do
        if [[ -e "$mp" ]] && is_mounted "$mp"; then
            fusermount3 -uz "$mp" 2>/dev/null || true
        fi
    done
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
WS_ID="$(python3 - "$STATUS_JSON" "$MNT" <<'PYEOF'
import json, sys
data = json.loads(sys.argv[1])
mnt = sys.argv[2]
assert mnt in data["mounts"], f"mount {mnt} missing from {data['mounts']}"
assert data["schema_version"] == "1"
assert data["locked"] is True, f"expected locked=True while mounted, got {data['locked']}"
assert data["unmaterialized_txs"] == 0, f"unexpected unmaterialized_txs: {data['unmaterialized_txs']}"
assert data["tail"] == "clean", f"unexpected tail: {data['tail']}"
assert len(data["views"]) == 1, data["views"]
assert data["attribution_boundary"]["isolated_views_count"] == 0, data["attribution_boundary"]
print(data["ws_id"])
PYEOF
)"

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

echo "=== 4b. Day 4 multi-view L3 isolation & epochfs run attribution ==="
"$BIN" view create --workspace "$WS_ID" --actor agent:antigravity --session agy-s1 --dir "$WS_AGY_A" --json
"$BIN" view create --lower "$LOWER" --actor agent:antigravity --session agy-s2 --dir "$WS_AGY_B" --json
is_mounted "$WS_AGY_A"
is_mounted "$WS_AGY_B"

# Same single python3 process (identical PID) modifies both isolated session views!
SHARED_PY_PID="$(python3 - "$WS_AGY_A/multi_a.txt" "$WS_AGY_B/multi_b.txt" <<'PYEOF'
import os, sys
for target, content in ((sys.argv[1], "payload-from-s1\n"), (sys.argv[2], "payload-from-s2\n")):
    with open(target, "w", encoding="utf-8") as fh:
        fh.write(content)
        fh.flush()
        os.fsync(fh.fileno())
print(os.getpid())
PYEOF
)"
[[ "$(cat "$MNT/multi_a.txt")" == "payload-from-s1" ]]
[[ "$(cat "$MNT/multi_b.txt")" == "payload-from-s2" ]]

SYSTEMD_USER_OK=0
if systemctl --user show-environment >/dev/null 2>&1 && systemd-run --version >/dev/null 2>&1; then
    SYSTEMD_USER_OK=1
fi

"$BIN" run --actor agent:codex --session smoke-cg -- \
    "$PATCHER" "$MNT/cg_patched.txt" "cg-payload" --chunks 2 --fsync
[[ "$(cat "$MNT/cg_patched.txt")" == "cg-payload" ]]

"$BIN" run --no-cgroup --actor agent:claude --session smoke-sub -- \
    python3 -c 'import os, sys; fh = open(sys.argv[1], "w"); fh.write("sub-payload\n"); fh.flush(); os.fsync(fh.fileno()); fh.close()' "$MNT/sub_patched.txt"
[[ "$(cat "$MNT/sub_patched.txt")" == "sub-payload" ]]

set +e
"$BIN" run --no-cgroup --actor agent:claude --session smoke-exit -- \
    python3 -c 'import sys; sys.exit(42)'
RUN_EXIT_RC=$?
set -e
if [[ "$RUN_EXIT_RC" -ne 42 ]]; then
    echo "error: expected epochfs run exit code 42, got $RUN_EXIT_RC" >&2
    exit 1
fi

VIEWS_JSON="$("$BIN" view list --workspace "$WS_ID" --json)"
STATUS_MV_JSON="$("$BIN" status --mount "$MNT" --json)"
HISTORY_MNT_JSON="$("$BIN" history --mount "$MNT" --limit 50 --json)"
HISTORY_MNT_TEXT="$("$BIN" history --mount "$MNT" --limit 50)"
printf "%s\n" "$HISTORY_MNT_TEXT"

python3 - "$VIEWS_JSON" "$STATUS_MV_JSON" "$HISTORY_MNT_JSON" "$HISTORY_MNT_TEXT" "$SHARED_PY_PID" "$SYSTEMD_USER_OK" "$WS_AGY_A" "$WS_AGY_B" <<'PYEOF'
import json, os, sys

views = json.loads(sys.argv[1])
status = json.loads(sys.argv[2])
events = json.loads(sys.argv[3])
hist_text = sys.argv[4]
shared_pid = int(sys.argv[5])
systemd_ok = int(sys.argv[6]) == 1
ws_a = os.path.realpath(sys.argv[7])
ws_b = os.path.realpath(sys.argv[8])

assert len(views) == 3, f"expected 3 views (primary + 2 isolated), got {views}"
by_session = {v["session_id"]: v for v in views}
assert by_session["agy-s1"]["actor_id"] == "agent:antigravity", by_session
assert by_session["agy-s1"]["trust_level"] == "L3", by_session
assert by_session["agy-s1"]["mountpoint"] == ws_a, by_session
assert by_session["agy-s2"]["actor_id"] == "agent:antigravity", by_session
assert by_session["agy-s2"]["trust_level"] == "L3", by_session
assert by_session["agy-s2"]["mountpoint"] == ws_b, by_session

assert len(status["views"]) == 3, status["views"]
boundary = status["attribution_boundary"]
assert boundary["isolated_views_count"] == 2, boundary
assert "language_server" in boundary["shared_mount_pid_note"], boundary
assert "agent:antigravity" in boundary["shared_mount_pid_note"], boundary

def latest_for(rel_path):
    matches = [e for e in events if e["rel_path"] == rel_path]
    assert matches, f"missing event for {rel_path} in {events}"
    return max(matches, key=lambda e: e["seq"])

ev_a = latest_for("multi_a.txt")
ev_b = latest_for("multi_b.txt")
assert ev_a["tool"]["pid"] == shared_pid, (ev_a, shared_pid)
assert ev_b["tool"]["pid"] == shared_pid, (ev_b, shared_pid)
assert ev_a["tool"]["pid"] == ev_b["tool"]["pid"], (ev_a, ev_b)
assert ev_a["actor_id"] == "agent:antigravity" and ev_a["session_id"] == "agy-s1", ev_a
assert ev_b["actor_id"] == "agent:antigravity" and ev_b["session_id"] == "agy-s2", ev_b
assert ev_a["trust_level"] == "L3" and ev_a["evidence"] == "MountView", ev_a
assert ev_b["trust_level"] == "L3" and ev_b["evidence"] == "MountView", ev_b

ev_cg = latest_for("cg_patched.txt")
assert ev_cg["actor_id"] == "agent:codex" and ev_cg["session_id"] == "smoke-cg", ev_cg
assert ev_cg["tool"]["tool_name"] == "static_patcher", ev_cg
if systemd_ok:
    assert ev_cg["trust_level"] == "L3" and ev_cg["evidence"] == "CgroupScope", ev_cg
    assert "trust=L3(CgroupScope)" in hist_text, hist_text
else:
    assert ev_cg["trust_level"] == "L2" and ev_cg["evidence"] == "ProcLineage", ev_cg

ev_sub = latest_for("sub_patched.txt")
assert ev_sub["actor_id"] == "agent:claude" and ev_sub["session_id"] == "smoke-sub", ev_sub
assert ev_sub["trust_level"] == "L2" and ev_sub["evidence"] == "ProcLineage", ev_sub

assert "trust=L3(MountView)" in hist_text, hist_text
assert "trust=L2(ProcLineage)" in hist_text, hist_text
PYEOF

# Hold an open file handle inside ws_agy_a: `epochfs view remove` must immediately return a
# non-zero busy error without blocking `epochfs view list`, then succeed once closed!
HOLDER_READY="$WORKDIR/holder_ready"
rm -f "$HOLDER_READY"
python3 - "$WS_AGY_A/multi_a.txt" "$HOLDER_READY" <<'PYEOF' &
import pathlib, signal, sys, time
stop = False
def on_term(_sig, _frame):
    global stop
    stop = True
signal.signal(signal.SIGTERM, on_term)
fh = open(sys.argv[1], "rb")
pathlib.Path(sys.argv[2]).write_text("ready\n", encoding="utf-8")
while not stop:
    time.sleep(0.02)
fh.close()
PYEOF
BUSY_HOLDER_PID=$!
for _ in $(seq 1 100); do
    if [[ -s "$HOLDER_READY" ]]; then
        break
    fi
    sleep 0.02
done
if [[ ! -s "$HOLDER_READY" ]]; then
    echo "error: timed out waiting for open-handle holder on $WS_AGY_A" >&2
    exit 1
fi

set +e
timeout 5 "$BIN" view remove --workspace "$WS_ID" --dir "$WS_AGY_A" --json >"$WORKDIR/busy_remove.out" 2>&1
BUSY_REMOVE_RC=$?
set -e
if [[ "$BUSY_REMOVE_RC" -eq 0 || "$BUSY_REMOVE_RC" -eq 124 ]]; then
    echo "error: expected immediate non-zero busy error from view remove, got exit=$BUSY_REMOVE_RC: $(cat "$WORKDIR/busy_remove.out")" >&2
    exit 1
fi
echo "busy view remove rejected immediately (exit=$BUSY_REMOVE_RC): $(cat "$WORKDIR/busy_remove.out")"
is_mounted "$WS_AGY_A"

BUSY_VIEWS_JSON="$(timeout 5 "$BIN" view list --workspace "$WS_ID" --json)"
python3 - "$BUSY_VIEWS_JSON" "$WS_AGY_A" <<'PYEOF'
import json, os, sys
views = json.loads(sys.argv[1])
ws_a = os.path.realpath(sys.argv[2])
assert len(views) == 3, f"expected all 3 views still active while busy, got {views}"
assert any(v["mountpoint"] == ws_a and v["session_id"] == "agy-s1" for v in views), views
PYEOF

kill -TERM "$BUSY_HOLDER_PID"
wait "$BUSY_HOLDER_PID"
BUSY_HOLDER_PID=""

# Remove ws_agy_a explicitly (using client-relative --dir); leave ws_agy_b active to verify cascade unmount when primary unmounts!
(cd "$WORKDIR" && "$BIN" view remove --workspace "$WS_ID" --dir "./ws_agy_a" --json)
if is_mounted "$WS_AGY_A"; then
    echo "error: $WS_AGY_A still mounted after epochfs view remove" >&2
    exit 1
fi
is_mounted "$WS_AGY_B"

echo "=== 5. epochfs unmount (auto-cascades ws_agy_b) ==="
"$BIN" unmount --mountpoint "$MNT"
wait "$MOUNT_PID"
MOUNT_PID=""
if is_mounted "$MNT"; then
    echo "error: $MNT still present in /proc/mounts after unmount" >&2
    exit 1
fi
if is_mounted "$WS_AGY_B"; then
    echo "error: secondary view $WS_AGY_B still present in /proc/mounts after primary unmount" >&2
    exit 1
fi

echo "=== 6. epochfs mount (round 2: primary --actor/--session L3 + SIGTERM clean exit) ==="
rm -f "$READY_FILE"
"$BIN" mount --lower "$LOWER" --mountpoint "$MNT" --ready-file "$READY_FILE" \
    --actor agent:antigravity --session primary-s0 &
MOUNT_PID=$!
wait_for_ready "$READY_FILE" "$MOUNT_PID"

python3 - "$MNT/primary_iso.txt" <<'PYEOF'
import os, sys
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    fh.write("primary-isolated\n")
    fh.flush()
    os.fsync(fh.fileno())
PYEOF

PRIMARY_ISO_STATUS="$("$BIN" status --mount "$MNT" --json)"
PRIMARY_ISO_HIST="$("$BIN" history --mount "$MNT" --path primary_iso.txt --json)"
python3 - "$PRIMARY_ISO_STATUS" "$PRIMARY_ISO_HIST" <<'PYEOF'
import json, sys
st = json.loads(sys.argv[1])
evs = json.loads(sys.argv[2])
assert st["attribution_boundary"]["isolated_views_count"] == 1, st["attribution_boundary"]
assert st["views"][0]["is_primary"] is True, st["views"]
assert st["views"][0]["trust_level"] == "L3", st["views"]
assert len(evs) >= 1, evs
ev = evs[0]
assert ev["actor_id"] == "agent:antigravity" and ev["session_id"] == "primary-s0", ev
assert ev["trust_level"] == "L3" and ev["evidence"] == "MountView", ev
PYEOF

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
NAMED_JSON="$("$BIN" status --workspace smoke-named-ws --json)"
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

echo "=== 8. §5.10.2 external --state-dir reverse lookup (--lower / --workspace alias / --mount) ==="
CUSTOM_LOWER="$WORKDIR/custom_lower"
CUSTOM_STATE="$WORKDIR/custom_demo"
CUSTOM_MNT="$WORKDIR/custom_mnt"
CUSTOM_VIEW_A="$WORKDIR/custom_view_a"
CUSTOM_READY="$WORKDIR/custom_ready"
mkdir -p "$CUSTOM_LOWER" "$CUSTOM_MNT"
printf "demo seed\n" > "$CUSTOM_LOWER/seed.txt"

"$BIN" init --lower "$CUSTOM_LOWER" --state-dir "$CUSTOM_STATE"
"$BIN" mount --lower "$CUSTOM_LOWER" --mountpoint "$CUSTOM_MNT" --ready-file "$CUSTOM_READY" --coalesce-ms 100 &
MOUNT_PID=$!
wait_for_ready "$CUSTOM_READY" "$MOUNT_PID"

"$BIN" view create --workspace custom_demo --actor agent:antigravity --session custom-s1 --dir "$CUSTOM_VIEW_A" --json
is_mounted "$CUSTOM_VIEW_A"

python3 - "$CUSTOM_VIEW_A/from_view.txt" <<'PYEOF'
import os, sys
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    fh.write("hello-from-custom-demo\n")
    fh.flush()
    os.fsync(fh.fileno())
PYEOF
[[ "$(cat "$CUSTOM_MNT/from_view.txt")" == "hello-from-custom-demo" ]]

CUSTOM_STATUS_JSON="$("$BIN" status --mount "$CUSTOM_MNT" --json)"
CUSTOM_HIST_JSON="$("$BIN" history --mount "$CUSTOM_MNT" --path from_view.txt --json)"
python3 - "$CUSTOM_STATUS_JSON" "$CUSTOM_HIST_JSON" "$CUSTOM_STATE" "$CUSTOM_MNT" "$CUSTOM_VIEW_A" <<'PYEOF'
import json, os, sys
st = json.loads(sys.argv[1])
evs = json.loads(sys.argv[2])
exp_state = os.path.realpath(sys.argv[3])
exp_mnt = os.path.realpath(sys.argv[4])
exp_view = os.path.realpath(sys.argv[5])

assert os.path.realpath(st["state_dir"]) == exp_state, (st["state_dir"], exp_state)
assert st["locked"] is True, st
assert exp_mnt in st["mounts"] and exp_view in st["mounts"], st["mounts"]
assert st["attribution_boundary"]["isolated_views_count"] == 1, st["attribution_boundary"]
assert len(evs) >= 1, evs
ev = evs[0]
assert ev["actor_id"] == "agent:antigravity" and ev["session_id"] == "custom-s1", ev
assert ev["trust_level"] == "L3" and ev["evidence"] == "MountView", ev
PYEOF

"$BIN" unmount --mountpoint "$CUSTOM_MNT"
wait "$MOUNT_PID"
MOUNT_PID=""
if is_mounted "$CUSTOM_MNT" || is_mounted "$CUSTOM_VIEW_A"; then
    echo "error: custom_demo mounts still present after unmount" >&2
    exit 1
fi

if grep -Fq "$WORKDIR" /proc/mounts; then
    echo "error: leftover mount under $WORKDIR in /proc/mounts" >&2
    exit 1
fi

echo "SMOKE PASS"
