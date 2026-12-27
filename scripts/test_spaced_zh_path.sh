#!/usr/bin/env bash
# Real, unprivileged Linux smoke test. All state is private to this invocation.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
bin="${EPOCHFS_BIN:-$repo/target/release/epochfs}"
if [[ ! -x "$bin" && -z "${EPOCHFS_BIN:-}" ]]; then
    bin="$repo/target/debug/epochfs"
    if [[ ! -x "$bin" ]]; then
        (cd "$repo" && cargo build --locked -p epochfs-cli)
        bin="${CARGO_TARGET_DIR:-$repo/target}/debug/epochfs"
    fi
fi
for tool in cc rustc fusermount3 mountpoint python3; do
    command -v "$tool" >/dev/null || { echo "缺少 $tool" >&2; exit 1; }
done
base="${EPOCHFS_TEST_ROOT:-$HOME/.cache/epochfs-eval}"
mkdir -p "$base"
root="$(mktemp -d "$base/EpochFS 课设 试装.XXXXXXXX")"
lower="$root/底层 源码"
mnt="$root/主挂载 入口"
view="$root/会话 乙"
state="$root/状态 目录/深层 中文 路径/超过九十六字节的控制套接字回归/本地 存储"
export XDG_STATE_HOME="$root/用户 状态" EPOCHFS_RUNTIME_DIR="$root/运行 环境"
pid=""
cleanup() {
    local rc=$?
    trap - EXIT
    set +e
    for mp in "$view" "$mnt"; do
        if mountpoint -q -- "$mp"; then fusermount3 -uz "$mp"; fi
    done
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
    fi
    if ((rc != 0)) || mountpoint -q -- "$mnt" || mountpoint -q -- "$view"; then
        echo "试装失败，保留目录 $root" >&2
        cat "$root/mount.log" >&2
        exit 1
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT
mkdir -p "$lower" "$mnt" "$state"
printf '100\n' > "$lower/limit.conf"
printf '%s\n' '#include <stdio.h>' 'int main(void) { puts("验证通过"); }' > "$lower/例子 C.c"
printf '%s\n' 'fn main() { println!("验证通过"); }' > "$lower/例子 Rust.rs"
compile() {
    local src="$1" prog actual
    cc "$src/例子 C.c" -o "$src/C 程序"
    rustc --crate-name example "$src/例子 Rust.rs" -o "$src/Rust 程序"
    for prog in "C 程序" "Rust 程序"; do
        actual="$("$src/$prog")"
        [[ "$actual" == "验证通过" ]] || { echo "$prog 输出不一致" >&2; return 1; }
    done
}
compile "$lower"
rm -- "$lower/C 程序" "$lower/Rust 程序"
"$bin" --lang zh init --name spaced-zh --lower "$lower" --state-dir "$state"
"$bin" --lang zh mount --lower "$lower" --state-dir "$state" --mountpoint "$mnt" \
    --attr-ttl-ms 1000 --ready-file "$root/准备 就绪" >"$root/mount.log" 2>&1 &
pid=$!
for ((i=0; i<300; ++i)); do
    [[ -s "$root/准备 就绪" ]] && break
    kill -0 "$pid"
    sleep 0.05
done
[[ -S "$state/daemon.sock" && -s "$root/准备 就绪" ]]
"$bin" --lang zh view create --mount "$mnt" --actor agent:beta --session sess-beta --dir "$view"
"$bin" --lang zh status --mount "$view"
python3 - "$state/daemon.sock" "$mnt" "$view" <<'PY'
import os, sys
from pathlib import Path
sock, a, b = map(Path, sys.argv[1:])
size = len(os.fsencode(sock))
if size <= 96:
    raise SystemExit("socket path too short")
fields = {line.split()[4] for line in Path("/proc/self/mountinfo").read_text().splitlines()}
for p in (a, b):
    if str(p).replace(" ", r"\040") not in fields:
        raise SystemExit(f"missing escaped mountpoint: {p}")
x, y = a / "limit.conf", b / "limit.conf"
def check(expected):
    if x.stat().st_size != len(expected) or x.read_bytes() != expected:
        raise SystemExit("stale configuration")
check(b"100\n")
y.write_bytes(b"20000\n")
check(b"20000\n")
tmp = b / "临时 保存"
tmp.write_bytes(b"7\n")
tmp.replace(y)
check(b"7\n")
print(f"套接字 {size} 字节，原地保存和原子替换均通过")
PY
compile "$view"
"$bin" --lang zh view remove --mount "$mnt" --dir "$view"
"$bin" --lang zh unmount --mountpoint "$mnt"
wait "$pid"
pid=""
[[ ! -e "$state/daemon.sock" && ! -e "$root/准备 就绪" ]]
! mountpoint -q -- "$mnt" || exit 1
! mountpoint -q -- "$view" || exit 1
echo "中文长路径试装通过，C 和 Rust 输出一致，挂载与控制套接字均已清理。"
