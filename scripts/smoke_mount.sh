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
BRANCH_A_PID=""
BRANCH_B_PID=""
BUSY_HOLDER_PID=""
DAY5_FD_HOLDER_PID=""
DAY5_MNT="$WORKDIR/day5_mnt"
DAY5_MNT_A="$WORKDIR/day5_mnt_a"
DAY5_MNT_B="$WORKDIR/day5_mnt_b"
DAY6_MNT="$WORKDIR/day6_mnt"
DAY6_VIEW_A="$WORKDIR/day6_view_a"
DAY6_VIEW_B="$WORKDIR/day6_view_b"
DAY6_MNT_REJECT="$WORKDIR/day6_mnt_reject"
DAY6_REJECT_VIEW_A="$WORKDIR/day6_reject_view_a"
DAY6_REJECT_VIEW_B="$WORKDIR/day6_reject_view_b"
DAY6_BRANCH_A_MNT="$WORKDIR/day6_branch_a"
DAY6_BRANCH_B_MNT="$WORKDIR/day6_branch_b"
DAY6_REJECT_PID=""
DAY7_MNT="$WORKDIR/day7_mnt"
DAY7_PID=""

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
    for holder_pid in "$BUSY_HOLDER_PID" "$DAY5_FD_HOLDER_PID"; do
        if [[ -n "$holder_pid" ]] && kill -0 "$holder_pid" 2>/dev/null; then
            kill -KILL "$holder_pid" 2>/dev/null || true
            wait "$holder_pid" 2>/dev/null || true
        fi
    done
    for mpid in "$BRANCH_A_PID" "$BRANCH_B_PID" "$DAY6_REJECT_PID" "$DAY7_PID" "$MOUNT_PID"; do
        if [[ -n "$mpid" ]] && kill -0 "$mpid" 2>/dev/null; then
            kill -TERM "$mpid" 2>/dev/null || true
        fi
    done
    for mp in \
        "$WS_AGY_A" \
        "$WS_AGY_B" \
        "$MNT" \
        "$WORKDIR/mnt2" \
        "$WORKDIR/custom_view_a" \
        "$WORKDIR/custom_mnt" \
        "$DAY5_MNT_A" \
        "$DAY5_MNT_B" \
        "$DAY5_MNT" \
        "$DAY6_VIEW_A" \
        "$DAY6_VIEW_B" \
        "$DAY6_BRANCH_A_MNT" \
        "$DAY6_BRANCH_B_MNT" \
        "$DAY6_MNT" \
        "$DAY6_REJECT_VIEW_A" \
        "$DAY6_REJECT_VIEW_B" \
        "$DAY6_MNT_REJECT" \
        "$DAY7_MNT"; do
        if [[ -e "$mp" ]] && is_mounted "$mp"; then
            fusermount3 -uz "$mp" 2>/dev/null || true
        fi
    done
    for mpid in "$BRANCH_A_PID" "$BRANCH_B_PID" "$DAY6_REJECT_PID" "$DAY7_PID" "$MOUNT_PID"; do
        if [[ -n "$mpid" ]]; then
            wait "$mpid" 2>/dev/null || true
        fi
    done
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

echo "=== 9. Day 5 checkpoint, diff, restore/rollback, and multi-branch fork E2E ==="
DAY5_LOWER="$WORKDIR/day5_lower"
DAY5_READY="$WORKDIR/day5_ready"
DAY5_READY_A="$WORKDIR/day5_ready_a"
DAY5_READY_B="$WORKDIR/day5_ready_b"
mkdir -p "$DAY5_LOWER/target/debug" "$DAY5_MNT" "$DAY5_MNT_A" "$DAY5_MNT_B"

printf "baseline line 1\nbaseline line 2\n" > "$DAY5_LOWER/tracked.txt"
printf "delete me\n" > "$DAY5_LOWER/to_delete.txt"
ln -s "tracked.txt" "$DAY5_LOWER/sym.lnk"
printf "initial-bypass" > "$DAY5_LOWER/target/debug/artifact.o"

GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$DAY5_LOWER" init -q
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$DAY5_LOWER" -c user.name=smoke -c user.email=smoke@local add tracked.txt to_delete.txt sym.lnk
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$DAY5_LOWER" -c user.name=smoke -c user.email=smoke@local commit -qm baseline

"$BIN" init --lower "$DAY5_LOWER" --name day5-smoke
"$BIN" mount --lower "$DAY5_LOWER" --mountpoint "$DAY5_MNT" --ready-file "$DAY5_READY" --coalesce-ms 100 &
MOUNT_PID=$!
wait_for_ready "$DAY5_READY" "$MOUNT_PID"

# 9.1 Create checkpoint and verify list & inspect
CP_CREATE_JSON="$("$BIN" checkpoint create --mount "$DAY5_MNT" cp-init --note "baseline" --json)"
CP_LIST_JSON="$("$BIN" checkpoint list --mount "$DAY5_MNT" --json)"
CP_INSPECT_JSON="$("$BIN" checkpoint inspect --mount "$DAY5_MNT" cp-init --json)"
python3 - "$CP_CREATE_JSON" "$CP_LIST_JSON" "$CP_INSPECT_JSON" <<'PYEOF'
import json, sys
created = json.loads(sys.argv[1])
listed = json.loads(sys.argv[2])
inspected = json.loads(sys.argv[3])
assert created["name"] == "cp-init", created
assert created["branch_id"] == "main", created
assert created["note"] == "baseline", created
assert created["in_flight_handles"] == [], created
assert any(c["name"] == "cp-init" and c["note"] == "baseline" for c in listed), listed
assert inspected == created, (inspected, created)
PYEOF

# 9.2 Modify tracked files, delete, add, replace symlink, touch .git and target/
printf "modified line 1\nbaseline line 2\nadded line 3\n" > "$DAY5_MNT/tracked.txt"
rm "$DAY5_MNT/to_delete.txt"
printf "brand new\n" > "$DAY5_MNT/added.txt"
rm "$DAY5_MNT/sym.lnk"
ln -s "added.txt" "$DAY5_MNT/sym.lnk"
printf "modified-bypass" > "$DAY5_MNT/target/debug/artifact.o"
printf "extra-bypass" > "$DAY5_MNT/target/debug/extra.o"

GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$DAY5_MNT" -c user.name=smoke -c user.email=smoke@local add tracked.txt added.txt
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$DAY5_MNT" -c user.name=smoke -c user.email=smoke@local commit -qm second-commit

DIFF_TEXT="$("$BIN" diff --mount "$DAY5_MNT" @cp:cp-init)"
DIFF_JSON="$("$BIN" diff --mount "$DAY5_MNT" @cp:cp-init --json)"
printf "%s\n" "$DIFF_TEXT"
python3 - "$DIFF_TEXT" "$DIFF_JSON" <<'PYEOF'
import json, sys
diff_text = sys.argv[1]
diff_json = json.loads(sys.argv[2])
assert "diff --git a/tracked.txt b/tracked.txt" in diff_text, diff_text
assert "-baseline line 1" in diff_text and "+modified line 1" in diff_text, diff_text
assert "diff --git a/to_delete.txt b/to_delete.txt" in diff_text, diff_text
assert "diff --git a/added.txt b/added.txt" in diff_text, diff_text
assert "+symlink -> added.txt" in diff_text, diff_text
assert diff_json["summary"]["files_added"] >= 1, diff_json
assert diff_json["summary"]["files_deleted"] >= 1, diff_json
assert diff_json["summary"]["files_modified"] >= 2, diff_json
PYEOF

# 9.3 Open writable FD inside MNT -> restore without --force refuses with zero changes -> close -> restore
DAY5_FD_READY="$WORKDIR/day5_fd_ready"
rm -f "$DAY5_FD_READY"
python3 - "$DAY5_MNT/tracked.txt" "$DAY5_FD_READY" <<'PYEOF' &
import pathlib, signal, sys, time
stop = False
def on_term(_sig, _frame):
    global stop
    stop = True
signal.signal(signal.SIGTERM, on_term)
fh = open(sys.argv[1], "r+b")
fh.seek(0)
fh.write(b"dirty-in-flight\n")
fh.flush()
pathlib.Path(sys.argv[2]).write_text("ready\n", encoding="utf-8")
while not stop:
    time.sleep(0.02)
fh.close()
PYEOF
DAY5_FD_HOLDER_PID=$!
for _ in $(seq 1 100); do
    if [[ -s "$DAY5_FD_READY" ]]; then
        break
    fi
    sleep 0.02
done
if [[ ! -s "$DAY5_FD_READY" ]]; then
    echo "error: timed out waiting for day5 writable FD holder" >&2
    exit 1
fi

set +e
"$BIN" restore --mount "$DAY5_MNT" cp-init >"$WORKDIR/day5_restore_busy.out" 2>&1
RESTORE_BUSY_RC=$?
set -e
if [[ "$RESTORE_BUSY_RC" -eq 0 ]]; then
    echo "error: restore without --force unexpectedly succeeded while writable FD open" >&2
    exit 1
fi
echo "restore safely refused while open writable FD held (exit=$RESTORE_BUSY_RC): $(cat "$WORKDIR/day5_restore_busy.out")"
[[ -e "$DAY5_MNT/added.txt" ]]
[[ ! -e "$DAY5_MNT/to_delete.txt" ]]
[[ "$(readlink "$DAY5_MNT/sym.lnk")" == "added.txt" ]]

kill -TERM "$DAY5_FD_HOLDER_PID"
wait "$DAY5_FD_HOLDER_PID"
DAY5_FD_HOLDER_PID=""

# Capture pre-restore seq after flushing the closed writable FD's writes.
PRE_RESTORE_HIST="$("$BIN" history --mount "$DAY5_MNT" --limit 5 --json)"
PRE_RESTORE_SEQ="$(python3 - "$PRE_RESTORE_HIST" <<'PYEOF'
import json, sys
events = json.loads(sys.argv[1])
assert events, "expected pre-restore events"
print(max(e["seq"] for e in events))
PYEOF
)"
PRE_RESTORE_TRACKED="$(cat "$DAY5_MNT/tracked.txt")"

RESTORE_OUTPUT="$("$BIN" restore --mount "$DAY5_MNT" cp-init)"
printf "%s\n" "$RESTORE_OUTPUT"

[[ "$(cat "$DAY5_MNT/tracked.txt")" == $'baseline line 1\nbaseline line 2' ]]
[[ "$(cat "$DAY5_MNT/to_delete.txt")" == "delete me" ]]
[[ ! -e "$DAY5_MNT/added.txt" ]]
[[ "$(readlink "$DAY5_MNT/sym.lnk")" == "tracked.txt" ]]
[[ "$(cat "$DAY5_MNT/target/debug/artifact.o")" == "modified-bypass" ]]
[[ "$(cat "$DAY5_MNT/target/debug/extra.o")" == "extra-bypass" ]]
GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git -C "$DAY5_MNT" fsck --full --strict
[[ "$(GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 git -C "$DAY5_MNT" rev-list --count HEAD)" == "2" ]]

RESTORE_HIST_JSON="$("$BIN" history --mount "$DAY5_MNT" --op Restore --json)"
python3 - "$RESTORE_HIST_JSON" <<'PYEOF'
import json, sys
events = json.loads(sys.argv[1])
assert len(events) == 1, events
ev = events[0]
assert ev["op"] == "Restore", ev
assert ev["actor_id"] == "system:epochfs", ev
PYEOF
EMPTY_DIFF="$("$BIN" diff --mount "$DAY5_MNT" @cp:cp-init)"
[[ -z "$EMPTY_DIFF" ]]

# 9.4 Undo a restore via @seq:<pre_restore_seq> and rollback back to cp-init
"$BIN" restore --mount "$DAY5_MNT" "@seq:$PRE_RESTORE_SEQ" --json
[[ "$(cat "$DAY5_MNT/tracked.txt")" == "$PRE_RESTORE_TRACKED" ]]
[[ "$(cat "$DAY5_MNT/added.txt")" == "brand new" ]]
[[ ! -e "$DAY5_MNT/to_delete.txt" ]]
[[ "$(readlink "$DAY5_MNT/sym.lnk")" == "added.txt" ]]

"$BIN" rollback --mount "$DAY5_MNT" cp-init --json
[[ "$(cat "$DAY5_MNT/tracked.txt")" == $'baseline line 1\nbaseline line 2' ]]
[[ "$(cat "$DAY5_MNT/to_delete.txt")" == "delete me" ]]
[[ ! -e "$DAY5_MNT/added.txt" ]]
[[ "$(readlink "$DAY5_MNT/sym.lnk")" == "tracked.txt" ]]

# 9.5 Fork branch-a and branch-b and mount simultaneously alongside main
"$BIN" fork --mount "$DAY5_MNT" cp-init --name branch-a --json
"$BIN" fork --mount "$DAY5_MNT" cp-init --name branch-b --json

"$BIN" mount --workspace day5-smoke --branch branch-a --mountpoint "$DAY5_MNT_A" --ready-file "$DAY5_READY_A" --coalesce-ms 100 &
BRANCH_A_PID=$!
wait_for_ready "$DAY5_READY_A" "$BRANCH_A_PID"

"$BIN" mount --workspace day5-smoke --branch branch-b --mountpoint "$DAY5_MNT_B" --ready-file "$DAY5_READY_B" --coalesce-ms 100 &
BRANCH_B_PID=$!
wait_for_ready "$DAY5_READY_B" "$BRANCH_B_PID"

printf "from-main\n" > "$DAY5_MNT/divergent.txt"
printf "from-branch-a\n" > "$DAY5_MNT_A/divergent.txt"
printf "from-branch-b\n" > "$DAY5_MNT_B/divergent.txt"

[[ "$(cat "$DAY5_MNT/divergent.txt")" == "from-main" ]]
[[ "$(cat "$DAY5_MNT_A/divergent.txt")" == "from-branch-a" ]]
[[ "$(cat "$DAY5_MNT_B/divergent.txt")" == "from-branch-b" ]]

BRANCH_DIFF="$("$BIN" diff --workspace day5-smoke branch-a@head branch-b@head)"
printf "%s\n" "$BRANCH_DIFF"
BRANCHES_JSON="$("$BIN" branches --workspace day5-smoke --json)"
BRANCH_A_HIST="$("$BIN" history --mount "$DAY5_MNT_A" --path divergent.txt --json)"
python3 - "$BRANCH_DIFF" "$BRANCHES_JSON" "$BRANCH_A_HIST" <<'PYEOF'
import json, sys
diff_text = sys.argv[1]
branches = json.loads(sys.argv[2])
hist_a = json.loads(sys.argv[3])
assert "-from-branch-a" in diff_text and "+from-branch-b" in diff_text, diff_text
by_id = {b["branch_id"]: b for b in branches}
assert {"main", "branch-a", "branch-b"}.issubset(by_id.keys()), branches
assert by_id["branch-a"]["parent_branch"] == "main", by_id["branch-a"]
assert by_id["branch-b"]["parent_branch"] == "main", by_id["branch-b"]
assert len(hist_a) >= 1 and hist_a[0]["branch_id"] == "branch-a", hist_a
PYEOF

# Verify forked control sockets are NOT exposed inside forked workspace roots,
# and verify live restore/rollback on mounted branch-a preserves daemon reachability.
[[ ! -e "$DAY5_MNT_A/daemon.sock" ]]
[[ ! -e "$DAY5_MNT_B/daemon.sock" ]]

"$BIN" checkpoint create --mount "$DAY5_MNT_A" cp-branch-a --note "on branch-a" --json
printf "from-branch-a-v2\n" > "$DAY5_MNT_A/divergent.txt"
[[ "$(cat "$DAY5_MNT_A/divergent.txt")" == "from-branch-a-v2" ]]

"$BIN" restore --mount "$DAY5_MNT_A" cp-branch-a --json
[[ "$(cat "$DAY5_MNT_A/divergent.txt")" == "from-branch-a" ]]
[[ "$(cat "$DAY5_MNT_B/divergent.txt")" == "from-branch-b" ]]
[[ "$(cat "$DAY5_MNT/divergent.txt")" == "from-main" ]]

"$BIN" rollback --mount "$DAY5_MNT_A" cp-init --json
[[ ! -e "$DAY5_MNT_A/divergent.txt" ]]
[[ ! -e "$DAY5_MNT_A/daemon.sock" ]]

BRANCH_A_CPS="$("$BIN" checkpoint list --mount "$DAY5_MNT_A" --json)"
BRANCH_A_STATUS="$("$BIN" status --mount "$DAY5_MNT_A" --json)"
python3 - "$BRANCH_A_CPS" "$BRANCH_A_STATUS" "$DAY5_MNT_A" <<'PYEOF'
import json, os, sys
cps = json.loads(sys.argv[1])
st = json.loads(sys.argv[2])
mnt_a = os.path.realpath(sys.argv[3])
assert any(c["name"] == "cp-branch-a" and c["branch_id"] == "branch-a" for c in cps), cps
assert st["locked"] is True, st
assert mnt_a in st["mounts"], st["mounts"]
PYEOF

"$BIN" unmount --mountpoint "$DAY5_MNT_A"
wait "$BRANCH_A_PID"
BRANCH_A_PID=""

"$BIN" unmount --mountpoint "$DAY5_MNT_B"
wait "$BRANCH_B_PID"
BRANCH_B_PID=""

"$BIN" unmount --mountpoint "$DAY5_MNT"
wait "$MOUNT_PID"
MOUNT_PID=""

for mp in "$DAY5_MNT" "$DAY5_MNT_A" "$DAY5_MNT_B"; do
    if is_mounted "$mp"; then
        echo "error: $mp still present in /proc/mounts after unmount" >&2
        exit 1
    fi
done

echo "=== 10. Day 6 concurrency & conflicts CLI smoke ==="
DAY6_LOWER="$WORKDIR/day6_lower"
DAY6_READY="$WORKDIR/day6_ready"
DAY6_READY_A="$WORKDIR/day6_ready_a"
DAY6_READY_B="$WORKDIR/day6_ready_b"
DAY6_READY_REJECT="$WORKDIR/day6_ready_reject"
mkdir -p \
    "$DAY6_LOWER" \
    "$DAY6_MNT" \
    "$DAY6_VIEW_A" \
    "$DAY6_VIEW_B" \
    "$DAY6_MNT_REJECT" \
    "$DAY6_REJECT_VIEW_A" \
    "$DAY6_REJECT_VIEW_B" \
    "$DAY6_BRANCH_A_MNT" \
    "$DAY6_BRANCH_B_MNT"

printf "base-v0\n" > "$DAY6_LOWER/shared.txt"
printf "doc-v1\n" > "$DAY6_LOWER/doc.txt"
printf "initial\n" > "$DAY6_LOWER/old_name.txt"

"$BIN" init --lower "$DAY6_LOWER" --name day6-smoke
"$BIN" mount --lower "$DAY6_LOWER" --mountpoint "$DAY6_MNT" --ready-file "$DAY6_READY" \
    --coalesce-ms 80 --conflict-mode sidecar &
MOUNT_PID=$!
wait_for_ready "$DAY6_READY" "$MOUNT_PID"

"$BIN" view create --workspace day6-smoke --actor agent:antigravity --session agy-s1 --dir "$DAY6_VIEW_A" --json
"$BIN" view create --workspace day6-smoke --actor agent:antigravity --session agy-s2 --dir "$DAY6_VIEW_B" --json

# 10.1 Write-write conflict in Sidecar mode + conflicts list/inspect/resolve
python3 - "$DAY6_VIEW_A/shared.txt" "$DAY6_VIEW_B/shared.txt" <<'PYEOF'
import os, sys

p1, p2 = sys.argv[1], sys.argv[2]
fd1 = os.open(p1, os.O_RDWR)
fd2 = os.open(p2, os.O_RDWR)

os.ftruncate(fd1, 0)
os.write(fd1, b"prev-v1\n")
os.fsync(fd1)
os.close(fd1)

os.ftruncate(fd2, 0)
os.write(fd2, b"curr-v2\n")
os.fsync(fd2)
os.close(fd2)
PYEOF

[[ "$(cat "$DAY6_MNT/shared.txt")" == "curr-v2" ]]

CONFLICTS_OPEN_JSON="$("$BIN" conflicts list --mount "$DAY6_MNT" --json)"
printf "%s\n" "$CONFLICTS_OPEN_JSON"
read -r CONFLICT_ID CONFLICT_SEQ SIDECAR_REL < <(python3 - "$CONFLICTS_OPEN_JSON" "$DAY6_MNT" <<'PYEOF'
import json, os, sys
conflicts = json.loads(sys.argv[1])
mnt = sys.argv[2]
assert len(conflicts) == 1, f"expected 1 open conflict, got {conflicts}"
c = conflicts[0]
assert c["status"] == "Open", c
assert c["rel_path"] == "shared.txt", c
assert c["prev_session"] == "agy-s1", c
assert c["curr_session"] == "agy-s2", c
assert c["base_hash"] and c["prev_hash"] and c["curr_hash"], c
sc = c["sidecar_path"]
assert sc and ".epochfs-conflict.agy-s1." in sc, c
with open(os.path.join(mnt, sc), "r", encoding="utf-8") as fh:
    assert fh.read() == "prev-v1\n"
print(c["conflict_id"], c["event_seq"], sc)
PYEOF
)

"$BIN" conflicts list --mount "$DAY6_MNT"
"$BIN" conflicts inspect --mount "$DAY6_MNT" "@seq:$CONFLICT_SEQ"
CONFLICT_INSPECT_JSON="$("$BIN" conflicts inspect --mount "$DAY6_MNT" "$CONFLICT_ID" --json)"
SHARED_HIST_TEXT="$("$BIN" history --mount "$DAY6_MNT" --path shared.txt)"
printf "%s\n" "$SHARED_HIST_TEXT"
python3 - "$CONFLICT_INSPECT_JSON" "$SHARED_HIST_TEXT" "$CONFLICT_ID" <<'PYEOF'
import json, sys
inspected = json.loads(sys.argv[1])
hist_text = sys.argv[2]
cid = sys.argv[3]
assert inspected["conflict_id"] == cid, inspected
assert "CONFLICT(base=" in hist_text, hist_text
PYEOF

RESOLVE_JSON="$("$BIN" conflicts resolve --mount "$DAY6_MNT" "$CONFLICT_ID" --keep prev --json)"
printf "%s\n" "$RESOLVE_JSON"
[[ "$(cat "$DAY6_MNT/shared.txt")" == "prev-v1" ]]
[[ ! -e "$DAY6_MNT/$SIDECAR_REL" ]]

CONFLICTS_AFTER_OPEN="$("$BIN" conflicts list --mount "$DAY6_MNT" --status open --json)"
CONFLICTS_AFTER_RESOLVED="$("$BIN" conflicts list --mount "$DAY6_MNT" --status resolved --json)"
RESOLVE_HIST_JSON="$("$BIN" history --mount "$DAY6_MNT" --op Restore --json)"
python3 - "$RESOLVE_JSON" "$CONFLICTS_AFTER_OPEN" "$CONFLICTS_AFTER_RESOLVED" "$RESOLVE_HIST_JSON" "$CONFLICT_ID" "$SIDECAR_REL" <<'PYEOF'
import json, sys
rep = json.loads(sys.argv[1])
after_open = json.loads(sys.argv[2])
after_res = json.loads(sys.argv[3])
restore_evs = json.loads(sys.argv[4])
cid = sys.argv[5]
sc = sys.argv[6]

assert rep["conflict_id"] == cid, rep
assert rep["strategy"] == "Prev", rep
assert rep["removed_sidecar"] == sc, rep
assert after_open == [], after_open
assert len(after_res) == 1, after_res
assert after_res[0]["status"] == "Resolved", after_res[0]
assert after_res[0]["resolved_strategy"] == "Prev", after_res[0]
assert after_res[0]["resolved_seq"] == rep["audit_seq"], after_res[0]
assert any(
    ev["seq"] == rep["audit_seq"]
    and ev["op"] == "Restore"
    and (ev.get("meta", {}).get("conflict_resolution") or {}).get("conflict_id") == cid
    for ev in restore_evs
), restore_evs
PYEOF

# 10.2 OrphanedWriteAfterUnlink, ReincarnatedAfterUnlink, and rename InodeMovedTo
python3 - "$DAY6_VIEW_A" "$DAY6_VIEW_B" "$DAY6_MNT" <<'PYEOF'
import os, sys, time

va, vb, mnt = sys.argv[1], sys.argv[2], sys.argv[3]

# Open writable FD -> unlink from other view -> write -> close -> stays deleted
fd_doc = os.open(os.path.join(va, "doc.txt"), os.O_RDWR)
os.unlink(os.path.join(vb, "doc.txt"))
os.ftruncate(fd_doc, 0)
os.write(fd_doc, b"orphan-write\n")
os.close(fd_doc)
time.sleep(0.15)
assert not os.path.exists(os.path.join(mnt, "doc.txt")), "unlinked file must stay deleted"

# Recreate with O_CREAT -> ReincarnatedAfterUnlink
fd_new = os.open(os.path.join(vb, "doc.txt"), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
os.write(fd_new, b"reincarnated\n")
os.fsync(fd_new)
os.close(fd_new)

# Open writable FD -> rename from other view -> write -> seals to new path
fd_mv = os.open(os.path.join(va, "old_name.txt"), os.O_RDWR)
os.rename(os.path.join(vb, "old_name.txt"), os.path.join(vb, "new_name.txt"))
os.ftruncate(fd_mv, 0)
os.write(fd_mv, b"moved-write\n")
os.fsync(fd_mv)
os.close(fd_mv)
PYEOF

[[ "$(cat "$DAY6_MNT/doc.txt")" == "reincarnated" ]]
[[ ! -e "$DAY6_MNT/old_name.txt" ]]
[[ "$(cat "$DAY6_MNT/new_name.txt")" == "moved-write" ]]

DOC_HIST_JSON="$("$BIN" history --mount "$DAY6_MNT" --path doc.txt --json)"
DOC_HIST_TEXT="$("$BIN" history --mount "$DAY6_MNT" --path doc.txt)"
MOVED_HIST_JSON="$("$BIN" history --mount "$DAY6_MNT" --path new_name.txt --op Write --json)"
printf "%s\n" "$DOC_HIST_TEXT"
python3 - "$DOC_HIST_JSON" "$DOC_HIST_TEXT" "$MOVED_HIST_JSON" <<'PYEOF'
import json, sys
doc_evs = json.loads(sys.argv[1])
doc_text = sys.argv[2]
moved_evs = json.loads(sys.argv[3])

assert any(
    e["op"] == "Write"
    and not e["after_state"]["exists"]
    and (e.get("meta", {}).get("concurrency") or {}).get("orphaned_write_after_unlink") is True
    for e in doc_evs
), doc_evs
assert "orphan:" in doc_text, doc_text
assert any(
    e["op"] == "Create"
    and (e.get("meta", {}).get("concurrency") or {}).get("reincarnated_after_unlink") is True
    for e in doc_evs
), doc_evs
assert any(
    (e.get("meta", {}).get("concurrency") or {}).get("moved_from_path") == "old_name.txt"
    and (e.get("meta", {}).get("concurrency") or {}).get("moved_to_path") == "new_name.txt"
    for e in moved_evs
), moved_evs
PYEOF

# 10.3 Parallel fork + concurrent writes across mounted branches
"$BIN" checkpoint create --mount "$DAY6_MNT" cp-day6 --note "day6 baseline" --json
"$BIN" fork --mount "$DAY6_MNT" cp-day6 --name day6-branch-a --json
"$BIN" fork --mount "$DAY6_MNT" cp-day6 --name day6-branch-b --json

"$BIN" mount --workspace day6-smoke --branch day6-branch-a --mountpoint "$DAY6_BRANCH_A_MNT" \
    --ready-file "$DAY6_READY_A" --coalesce-ms 80 &
BRANCH_A_PID=$!
wait_for_ready "$DAY6_READY_A" "$BRANCH_A_PID"

"$BIN" mount --workspace day6-smoke --branch day6-branch-b --mountpoint "$DAY6_BRANCH_B_MNT" \
    --ready-file "$DAY6_READY_B" --coalesce-ms 80 &
BRANCH_B_PID=$!
wait_for_ready "$DAY6_READY_B" "$BRANCH_B_PID"

python3 - "$DAY6_MNT" "$DAY6_BRANCH_A_MNT" "$DAY6_BRANCH_B_MNT" <<'PYEOF'
import concurrent.futures, os, sys

mounts = {
    "main": sys.argv[1],
    "branch-a": sys.argv[2],
    "branch-b": sys.argv[3],
}

def worker(name, root):
    for i in range(10):
        p = os.path.join(root, f"parallel_{i}.txt")
        with open(p, "w", encoding="utf-8") as fh:
            fh.write(f"{name}-{i}\n")
            fh.flush()
            os.fsync(fh.fileno())

with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
    futs = [pool.submit(worker, name, root) for name, root in mounts.items()]
    for f in futs:
        f.result()
PYEOF

[[ "$(cat "$DAY6_MNT/parallel_7.txt")" == "main-7" ]]
[[ "$(cat "$DAY6_BRANCH_A_MNT/parallel_7.txt")" == "branch-a-7" ]]
[[ "$(cat "$DAY6_BRANCH_B_MNT/parallel_7.txt")" == "branch-b-7" ]]

DAY6_BRANCH_DIFF="$("$BIN" diff --workspace day6-smoke day6-branch-a@head day6-branch-b@head)"
python3 - "$DAY6_BRANCH_DIFF" <<'PYEOF'
import sys
diff_text = sys.argv[1]
assert "-branch-a-0" in diff_text and "+branch-b-0" in diff_text, diff_text
assert "-branch-a-9" in diff_text and "+branch-b-9" in diff_text, diff_text
PYEOF

"$BIN" unmount --mountpoint "$DAY6_BRANCH_A_MNT"
wait "$BRANCH_A_PID"
BRANCH_A_PID=""

"$BIN" unmount --mountpoint "$DAY6_BRANCH_B_MNT"
wait "$BRANCH_B_PID"
BRANCH_B_PID=""

"$BIN" unmount --mountpoint "$DAY6_MNT"
wait "$MOUNT_PID"
MOUNT_PID=""

# 10.4 --conflict-mode reject returns EAGAIN when second writer tries to overwrite
"$BIN" mount --workspace day6-smoke --mountpoint "$DAY6_MNT_REJECT" \
    --ready-file "$DAY6_READY_REJECT" --coalesce-ms 80 --conflict-mode reject &
DAY6_REJECT_PID=$!
wait_for_ready "$DAY6_READY_REJECT" "$DAY6_REJECT_PID"

"$BIN" view create --workspace day6-smoke --actor agent:antigravity --session agy-s1 \
    --dir "$DAY6_REJECT_VIEW_A" --json
"$BIN" view create --workspace day6-smoke --actor agent:antigravity --session agy-s2 \
    --dir "$DAY6_REJECT_VIEW_B" --json

python3 - "$DAY6_REJECT_VIEW_A/reject_target.txt" "$DAY6_REJECT_VIEW_B/reject_target.txt" <<'PYEOF'
import errno, os, sys

p1, p2 = sys.argv[1], sys.argv[2]
fd_seed = os.open(p1, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
os.write(fd_seed, b"reject-base\n")
os.fsync(fd_seed)
os.close(fd_seed)

fd1 = os.open(p1, os.O_RDWR)
fd2 = os.open(p2, os.O_RDWR)
try:
    os.ftruncate(fd1, 0)
    os.write(fd1, b"winner-v1\n")
    os.fsync(fd1)
finally:
    os.close(fd1)

rejected_eagain = False
try:
    os.ftruncate(fd2, 0)
    os.write(fd2, b"loser-v2\n")
    try:
        os.fsync(fd2)
    except OSError as err:
        assert err.errno == errno.EAGAIN, f"expected EAGAIN on fsync, got {err}"
        rejected_eagain = True
finally:
    try:
        os.close(fd2)
    except OSError as err:
        assert err.errno == errno.EAGAIN, f"expected EAGAIN on close, got {err}"
        rejected_eagain = True

assert rejected_eagain, "expected EAGAIN in --conflict-mode reject"
PYEOF

[[ "$(cat "$DAY6_MNT_REJECT/reject_target.txt")" == "winner-v1" ]]
if compgen -G "$DAY6_MNT_REJECT/reject_target.txt.epochfs-conflict.*" >/dev/null; then
    echo "error: unexpected conflict sidecar created in --conflict-mode reject" >&2
    exit 1
fi

"$BIN" unmount --mountpoint "$DAY6_MNT_REJECT"
wait "$DAY6_REJECT_PID"
DAY6_REJECT_PID=""

for mp in \
    "$DAY6_MNT" \
    "$DAY6_VIEW_A" \
    "$DAY6_VIEW_B" \
    "$DAY6_BRANCH_A_MNT" \
    "$DAY6_BRANCH_B_MNT" \
    "$DAY6_MNT_REJECT" \
    "$DAY6_REJECT_VIEW_A" \
    "$DAY6_REJECT_VIEW_B"; do
    if is_mounted "$mp"; then
        echo "error: $mp still present in /proc/mounts after unmount" >&2
        exit 1
    fi
done

if grep -Fq "$WORKDIR" /proc/mounts; then
    echo "error: leftover mount under $WORKDIR in /proc/mounts" >&2
    exit 1
fi

echo "=== 11. Day 7 fsck & FI-2 before_wal_commit recovery smoke ==="
DAY7_LOWER="$WORKDIR/day7_lower"
DAY7_READY="$WORKDIR/day7_ready"
mkdir -p "$DAY7_LOWER" "$DAY7_MNT"
printf "day7-committed-v0\n" > "$DAY7_LOWER/a.txt"
"$BIN" init --lower "$DAY7_LOWER" --name day7-smoke

"$BIN" mount --lower "$DAY7_LOWER" --mountpoint "$DAY7_MNT" --ready-file "$DAY7_READY" --coalesce-ms 50 &
DAY7_PID=$!
wait_for_ready "$DAY7_READY" "$DAY7_PID"

"$BIN" checkpoint create --mount "$DAY7_MNT" cp0 --json
DAY7_ONLINE_FSCK="$("$BIN" fsck --mount "$DAY7_MNT" --json)"
python3 - "$DAY7_ONLINE_FSCK" <<'PYEOF'
import json, sys
rep = json.loads(sys.argv[1])
assert rep["ok"] is True, rep
assert rep["mode"] == "online_verify", rep
assert rep["dangling_refs"] == 0, rep
PYEOF

"$BIN" unmount --mountpoint "$DAY7_MNT"
wait "$DAY7_PID"
DAY7_PID=""

rm -f "$DAY7_READY"
EPOCHFS_FAILPOINT=before_wal_commit \
    "$BIN" mount --lower "$DAY7_LOWER" --mountpoint "$DAY7_MNT" --ready-file "$DAY7_READY" --coalesce-ms 50 &
DAY7_PID=$!
wait_for_ready "$DAY7_READY" "$DAY7_PID"

python3 - "$DAY7_MNT/a.txt" <<'PYEOF'
import os, sys
try:
    fd = os.open(sys.argv[1], os.O_WRONLY | os.O_TRUNC)
    try:
        os.write(fd, b"day7-dirty-uncommitted\n")
        os.fsync(fd)
    finally:
        os.close(fd)
except OSError:
    pass
PYEOF

set +e
wait "$DAY7_PID"
DAY7_CRASH_RC=$?
set -e
DAY7_PID=""
if [[ "$DAY7_CRASH_RC" -eq 0 ]]; then
    echo "error: expected daemon crash on EPOCHFS_FAILPOINT=before_wal_commit" >&2
    exit 1
fi
fusermount3 -uz "$DAY7_MNT" 2>/dev/null || true

DAY7_REPAIR_FSCK="$("$BIN" fsck --lower "$DAY7_LOWER" --json)"
DAY7_RECOVERYSYNC_HIST="$("$BIN" history --lower "$DAY7_LOWER" --op recoverysync --json)"
python3 - "$DAY7_REPAIR_FSCK" "$DAY7_RECOVERYSYNC_HIST" "$DAY7_LOWER/a.txt" <<'PYEOF'
import json, pathlib, sys
rep = json.loads(sys.argv[1])
hist = json.loads(sys.argv[2])
lower_a = pathlib.Path(sys.argv[3]).read_text(encoding="utf-8")
assert rep["ok"] is True, rep
assert rep["dangling_refs"] == 0, rep
assert rep["wal"]["aborted_txs"] >= 1, rep
assert rep["lower_sync"]["triggered"] is True, rep
assert lower_a == "day7-committed-v0\n", repr(lower_a)
lf_dir = pathlib.Path(rep["lower_sync"]["lost_found_dir"])
assert (lf_dir / "lower" / "a.txt").read_bytes() == b"day7-dirty-uncommitted\n"
assert any(ev["op"] == "RecoverySync" for ev in hist), hist
PYEOF

if grep -Fq "$WORKDIR" /proc/mounts; then
    echo "error: leftover mount under $WORKDIR in /proc/mounts" >&2
    exit 1
fi

echo "SMOKE PASS"
