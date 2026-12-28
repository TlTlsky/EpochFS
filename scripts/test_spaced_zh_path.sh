#!/usr/bin/env bash
# Real, unprivileged Linux smoke test exercising spaced + Chinese paths and WHL-02 standard fixtures.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
fixtures="$repo/fixtures/course_design_samples"
target_dir="${CARGO_TARGET_DIR:-$repo/target}"
if [[ -n "${EPOCHFS_BIN:-}" ]]; then
    bin="$EPOCHFS_BIN"
    if [[ ! -x "$bin" ]]; then
        echo "EPOCHFS_BIN 不可执行: $bin" >&2
        exit 1
    fi
else
    release_bin="$target_dir/release/epochfs"
    debug_bin="$target_dir/debug/epochfs"
    if [[ -x "$debug_bin" && -x "$release_bin" ]]; then
        if [[ "$debug_bin" -nt "$release_bin" ]]; then
            bin="$debug_bin"
        else
            bin="$release_bin"
        fi
    elif [[ -x "$release_bin" ]]; then
        bin="$release_bin"
    elif [[ -x "$debug_bin" ]]; then
        bin="$debug_bin"
    else
        (cd "$repo" && cargo build --locked -p epochfs-cli)
        bin="$debug_bin"
    fi
fi
for tool in cc rustc fusermount3 mountpoint python3 cmp; do
    command -v "$tool" >/dev/null || { echo "缺少 $tool" >&2; exit 1; }
done
base="${EPOCHFS_TEST_ROOT:-$HOME/.cache/epochfs-eval}"
mkdir -p "$base"
base="$(realpath -e -- "$base")"
root="$(mktemp -d "$base/EpochFS 课设 试装.XXXXXXXX")"
lower="$root/底层 源码"
baseline_out="$root/基线 产物"
mnt="$root/主挂载 入口"
view="$root/会话 乙"
state="$root/状态 目录/深层 中文 路径/超过九十六字节的控制套接字回归/本地 存储"
export XDG_STATE_HOME="$root/用户 状态" EPOCHFS_RUNTIME_DIR="$root/运行 环境"
pid=""
ui_pid=""
cleanup() {
    local rc=$?
    trap - EXIT
    set +e
    if [[ -n "$ui_pid" ]]; then
        kill -TERM "$ui_pid" 2>/dev/null
        wait "$ui_pid" 2>/dev/null
    fi
    for mp in "$view" "$mnt"; do
        if mountpoint -q -- "$mp"; then fusermount3 -uz "$mp"; fi
    done
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
    fi
    if ((rc != 0)) || mountpoint -q -- "$mnt" || mountpoint -q -- "$view"; then
        echo "试装失败，保留目录 $root" >&2
        [[ -f "$root/mount.log" ]] && cat "$root/mount.log" >&2
        [[ -f "$root/ui.log" ]] && cat "$root/ui.log" >&2
        exit 1
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT
mkdir -p "$lower" "$baseline_out" "$mnt" "$state"
cp -- "$fixtures/limit.conf" "$lower/limit.conf"
cp -- "$fixtures/sample_program.c" "$lower/例子 C.c"
cp -- "$fixtures/sample_program.rs" "$lower/例子 Rust.rs"
printf 'initial\n' > "$lower/保存 探针.txt"

compile_and_run() {
    local src="$1" out_dir="$2"
    cc -std=c11 -O2 -Wall -Wextra -frandom-seed=epochfs_tc_cd_1 "$src/例子 C.c" -o "$out_dir/C 程序"
    rustc --edition 2021 -O --crate-name sample_program "$src/例子 Rust.rs" -o "$out_dir/Rust 程序"
    "$out_dir/C 程序" --mode inplace --output "$src/保存 探针.txt" > "$out_dir/c_inplace.out"
    "$out_dir/Rust 程序" --mode atomic --output "$src/保存 探针.txt" > "$out_dir/rs_atomic.out"
}

compile_and_run "$lower" "$baseline_out"
printf 'initial\n' > "$lower/保存 探针.txt"

"$bin" --lang zh init --name spaced-zh --lower "$lower" --state-dir "$state"
"$bin" --lang zh mount --lower "$lower" --state-dir "$state" --mountpoint "$mnt" \
    --attr-ttl-ms 1000 --coalesce-ms 0 --ready-file "$root/准备 就绪" >"$root/mount.log" 2>&1 &
pid=$!
for ((i=0; i<300; ++i)); do
    [[ -s "$root/准备 就绪" ]] && break
    kill -0 "$pid"
    sleep 0.05
done
[[ -S "$state/daemon.sock" && -s "$root/准备 就绪" ]]
"$bin" --lang zh view create --mount "$mnt" --actor agent:beta --session sess-beta --dir "$view"
"$bin" --lang zh status --mount "$view"

compile_and_run "$view" "$view"
cmp -s -- "$baseline_out/C 程序" "$view/C 程序"
cmp -s -- "$baseline_out/c_inplace.out" "$view/c_inplace.out"
cmp -s -- "$baseline_out/rs_atomic.out" "$view/rs_atomic.out"

python3 - "$repo" "$state/daemon.sock" "$mnt" "$view" <<'PY'
import json, os, sys
from pathlib import Path

repo = Path(sys.argv[1])
sys.path.insert(0, str(repo / "scripts"))
import eval_lib

sock, a, b = map(Path, sys.argv[2:])
size = len(os.fsencode(sock))
if size <= 96:
    raise SystemExit(f"socket path too short: {size}")
for p in (a, b):
    if not eval_lib.is_mounted(p):
        raise SystemExit(f"missing active epochfs mountpoint in mountinfo: {p}")

manifest = json.loads((repo / "fixtures/course_design_samples/expected_manifest.json").read_text(encoding="utf-8"))
v100 = manifest["limit_conf_variants"]["100"]["content"].encode("utf-8")
v150 = manifest["limit_conf_variants"]["150"]["content"].encode("utf-8")
v200 = manifest["limit_conf_variants"]["200"]["content"].encode("utf-8")

x, y = a / "limit.conf", b / "limit.conf"
def check(expected):
    if x.stat().st_size != len(expected) or x.read_bytes() != expected:
        raise SystemExit("stale cross-view configuration")

check(v100)
y.write_bytes(v150)
check(v150)
tmp = b / "临时 保存"
tmp.write_bytes(v200)
tmp.replace(y)
check(v200)
print(f"套接字 {size} 字节，跨视图原地保存与原子替换均通过")
PY

history_json="$("$bin" history --mount "$mnt" --json)"
python3 - "$history_json" <<'PY'
import json, sys
ops = {row["op"] for row in json.loads(sys.argv[1])}
for required in ("Write", "Create", "Rename"):
    if required not in ops:
        raise SystemExit(f"history missing expected op {required!r}: {ops}")
PY

ui_port="$(python3 -c '
import socket
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
')"
"$bin" ui --state-dir "$state" --host 127.0.0.1 --port "$ui_port" >"$root/ui.log" 2>&1 &
ui_pid=$!
python3 - "$ui_pid" "$ui_port" <<'PY'
import json
import os
import sys
import time
import urllib.error
import urllib.request

ui_pid = int(sys.argv[1])
port = int(sys.argv[2])
base_url = f"http://127.0.0.1:{port}"
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

html = None
last_err = None
for _ in range(200):
    try:
        os.kill(ui_pid, 0)
    except OSError as exc:
        raise SystemExit(f"epochfs ui exited prematurely (pid={ui_pid}): {exc}")
    try:
        with opener.open(f"{base_url}/", timeout=2.0) as resp:
            if resp.status == 200:
                html = resp.read().decode("utf-8", errors="strict")
                break
    except (urllib.error.URLError, OSError) as exc:
        last_err = exc
        time.sleep(0.05)

if html is None:
    raise SystemExit(f"timed out waiting for epochfs ui on {base_url}/: {last_err}")
if ("EpochFS 中文工作台" not in html) and ("EpochFS 中文图形工作台" not in html):
    raise SystemExit("epochfs ui index page missing expected Chinese workbench title")

with opener.open(f"{base_url}/api/overview", timeout=5.0) as resp:
    if resp.status != 200:
        raise SystemExit(f"unexpected /api/overview status: {resp.status}")
    overview = json.loads(resp.read().decode("utf-8"))
if overview.get("daemon_online") is not True:
    raise SystemExit(f"expected daemon_online == True over long UTF-8 daemon.sock, got: {overview!r}")
print(f"中文工作台在线探活通过 (http://127.0.0.1:{port}, daemon_online=True)")
PY
kill -TERM "$ui_pid" 2>/dev/null || true
wait "$ui_pid" 2>/dev/null || true
ui_pid=""

"$bin" --lang zh view remove --mount "$mnt" --dir "$view"
"$bin" --lang zh unmount --mountpoint "$mnt"
wait "$pid"
pid=""
[[ ! -e "$state/daemon.sock" && ! -e "$root/准备 就绪" ]]
! mountpoint -q -- "$mnt" || exit 1
! mountpoint -q -- "$view" || exit 1
[[ -s "$lower/保存 探针.txt" && -s "$lower/limit.conf" ]]
echo "中文长路径试装通过，C 和 Rust 产物及双保存历史事件核验一致，挂载与控制套接字均已清理。"
