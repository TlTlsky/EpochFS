#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
RUNNER="$REPO_ROOT/scripts/win_runner.sh"
TARGET="x86_64-pc-windows-gnu"
EVAL_DIR="$REPO_ROOT/eval/raw_results/day11_windows"

usage() {
    cat <<'EOF'
Usage: build_win.sh [--check] [--test] [--demo] [--help]

User-level Windows cross-build, WSL2 NTFS test runner, and demo harness:
  --check   Verify rustup/zig/cargo-zigbuild setup and cross-compile epochfs-core + epochfs-win
  --test    Run epochfs-win Windows tests on real NTFS via scripts/win_runner.sh
  --demo    Run epochfs-win.exe selftest & demo on NTFS temp dir and save evidence to eval/raw_results/day11_windows/
  --help    Show this help message
EOF
}

DO_CHECK=0
DO_TEST=0
DO_DEMO=0

if [[ $# -eq 0 ]]; then
    usage >&2
    exit 2
fi

while [[ $# -gt 0 ]]; do
    case "$1" in
        --check)
            DO_CHECK=1
            shift
            ;;
        --test)
            DO_TEST=1
            shift
            ;;
        --demo)
            DO_DEMO=1
            shift
            ;;
        --help|-h)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

ensure_path() {
    export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
}

resolve_win_temp_wsl() {
    local raw_win_temp
    raw_win_temp="$(cmd.exe /c "echo %TEMP%" < /dev/null 2>/dev/null | tr -d '\r' | tail -n 1 || true)"
    if [[ -n "$raw_win_temp" && "$raw_win_temp" != "%TEMP%" ]]; then
        local converted
        converted="$(wslpath -u "$raw_win_temp" 2>/dev/null || true)"
        if [[ -n "$converted" && -d "$converted" ]]; then
            printf '%s\n' "$converted"
            return 0
        fi
    fi
    echo "build_win.sh: cannot locate Windows %TEMP% directory via cmd.exe and wslpath" >&2
    return 1
}

DEMO_TMP_WSL=""

cleanup_win_temp() {
    if [[ -n "$DEMO_TMP_WSL" && -e "$DEMO_TMP_WSL" ]]; then
        rm -rf "$DEMO_TMP_WSL" || true
        DEMO_TMP_WSL=""
    fi
    local win_temp_wsl
    win_temp_wsl="$(resolve_win_temp_wsl 2>/dev/null || true)"
    if [[ -n "$win_temp_wsl" && -d "$win_temp_wsl/epochfs-win" ]]; then
        rmdir "$win_temp_wsl/epochfs-win" 2>/dev/null || true
    fi
}
trap cleanup_win_temp EXIT

verify_toolchain() {
    ensure_path
    for tool in rustup cargo zig cargo-zigbuild cmd.exe wslpath python3; do
        if ! command -v "$tool" >/dev/null 2>&1; then
            echo "build_win.sh: missing required tool: $tool" >&2
            exit 1
        fi
    done
    if ! rustup target list --installed | grep -qx "$TARGET"; then
        echo "build_win.sh: rustup target '$TARGET' is not installed" >&2
        exit 1
    fi
    if [[ ! -x "$RUNNER" ]]; then
        chmod +x "$RUNNER"
    fi
}

run_check() {
    verify_toolchain
    echo "[check] rustc=$(rustc --version)"
    echo "[check] zig=$(zig version)"
    echo "[check] cargo-zigbuild=$(cargo-zigbuild --version)"
    echo "[check] cross-compiling epochfs-core + epochfs-win for $TARGET"
    (
        cd "$REPO_ROOT"
        cargo zigbuild -p epochfs-core -p epochfs-win --target "$TARGET" --locked
    )
}

run_tests() {
    verify_toolchain
    mkdir -p "$EVAL_DIR"
    local out_txt="$EVAL_DIR/windows_test_output.txt"
    echo "[test] running epochfs-win Windows tests via $RUNNER"
    (
        cd "$REPO_ROOT"
        export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUNNER="$RUNNER"
        cargo-zigbuild test -p epochfs-win --target "$TARGET" --locked -- --test-threads=1 2>&1 | tee "$out_txt"
    )
    cleanup_win_temp
}

run_demo() {
    verify_toolchain
    mkdir -p "$EVAL_DIR"

    echo "[demo] building epochfs-win.exe for $TARGET"
    (
        cd "$REPO_ROOT"
        cargo zigbuild -p epochfs-win --bin epochfs-win --target "$TARGET" --locked
    )

    local exe_path="$REPO_ROOT/target/$TARGET/debug/epochfs-win.exe"
    if [[ ! -f "$exe_path" ]]; then
        echo "build_win.sh: expected binary not found at $exe_path" >&2
        exit 1
    fi

    local win_temp_wsl
    win_temp_wsl="$(resolve_win_temp_wsl)"
    local base_tmp="$win_temp_wsl/epochfs-win"
    mkdir -p "$base_tmp"
    local demo_tmp_wsl
    demo_tmp_wsl="$(mktemp -d -p "$base_tmp" "demo-XXXXXX")"
    DEMO_TMP_WSL="$demo_tmp_wsl"

    cleanup_demo_tmp() {
        rm -rf "$demo_tmp_wsl" || true
        DEMO_TMP_WSL=""
        rmdir "$base_tmp" 2>/dev/null || true
    }

    local demo_root_wsl="$demo_tmp_wsl/ws"
    local demo_out_wsl="$demo_tmp_wsl/demo.json"
    local demo_root_win
    local demo_out_win
    demo_root_win="$(wslpath -w "$demo_root_wsl")"
    demo_out_win="$(wslpath -w "$demo_out_wsl")"

    echo "[demo] running selftest --json"
    "$RUNNER" "$exe_path" selftest --json > "$demo_tmp_wsl/selftest.json"

    echo "[demo] running demo on NTFS root=$demo_root_win"
    "$RUNNER" "$exe_path" demo --root "$demo_root_win" --out "$demo_out_win"

    cp -f "$demo_out_wsl" "$EVAL_DIR/demo.json"

    python3 - "$EVAL_DIR/demo.json" "$demo_tmp_wsl/selftest.json" <<'PY'
import json, sys
demo_path, selftest_path = sys.argv[1], sys.argv[2]
with open(demo_path, "r", encoding="utf-8") as f:
    demo = json.load(f)
with open(selftest_path, "r", encoding="utf-8") as f:
    selftest = json.load(f)
assert demo.get("ok") is True, f"demo ok!=true: {demo}"
assert selftest.get("ok") is True, f"selftest ok!=true: {selftest}"
assert demo["job_attribution"].get("caller_pid_injected") is True, f"missing caller_pid_injected: {demo['job_attribution']}"
assert demo["job_attribution"].get("io_dispatch_mode") == "in_process_dispatcher_with_live_job_pid", f"unexpected io_dispatch_mode: {demo['job_attribution']}"
print(f"[demo] verified ok=true, history_events={len(demo.get('history', []))}, job_tool={demo['job_attribution']['tool']}")
PY

    local win_ver
    win_ver="$(cmd.exe /c "ver" < /dev/null 2>/dev/null | python3 -c 'import sys; raw = sys.stdin.buffer.read(); text = raw.decode("gbk", "replace"); lines = [l.strip() for l in text.splitlines() if l.strip()]; print(lines[0] if lines else "unknown")' || echo "unknown")"
    local exe_sha
    exe_sha="$(sha256sum "$exe_path" | awk '{print $1}')"
    local git_commit
    git_commit="$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo "unknown")"

    python3 - "$EVAL_DIR/env_manifest.json" \
        "$win_ver" "$(uname -srmo)" "$(rustc --version)" "$(zig version)" \
        "$(cargo-zigbuild --version)" "$TARGET" "$git_commit" "$exe_sha" \
        "$EVAL_DIR/demo.json" "$REPO_ROOT" <<'PY'
import json, subprocess, sys
out_path, win_ver, wsl_kernel, rustc_ver, zig_ver, zigbuild_ver, target, git_commit, exe_sha, demo_path, repo_root = sys.argv[1:12]
with open(demo_path, "r", encoding="utf-8") as f:
    demo = json.load(f)

excl_prefix = "eval/raw_results/day11_windows"
proc = subprocess.run(
    ["git", "-C", repo_root, "status", "--porcelain=v1", "-z", "-uall"],
    capture_output=True,
)
if proc.returncode != 0:
    git_dirty = True
else:
    tokens = proc.stdout.decode("utf-8", "surrogateescape").split("\0")
    git_dirty = False
    idx = 0
    while idx < len(tokens):
        entry = tokens[idx]
        idx += 1
        if not entry:
            continue
        status_xy = entry[:2]
        rel_path = entry[3:]
        paths_to_check = [rel_path]
        if "R" in status_xy or "C" in status_xy:
            if idx < len(tokens) and tokens[idx]:
                paths_to_check.append(tokens[idx])
            idx += 1
        for p in paths_to_check:
            if p != excl_prefix and not p.startswith(excl_prefix + "/"):
                git_dirty = True
                break
        if git_dirty:
            break

manifest = {
    "windows_ver": win_ver,
    "wsl_kernel": wsl_kernel,
    "rustc_version": rustc_ver,
    "zig_version": zig_ver,
    "cargo_zigbuild_version": zigbuild_ver,
    "target": target,
    "git_commit": git_commit,
    "git_dirty": git_dirty,
    "epochfs_win_exe_sha256": exe_sha,
    "winfsp_installed": demo.get("winfsp_installed", False),
    "winfsp_mount_verified": False,
    "in_process_dispatcher_verified": bool(demo.get("ok")),
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(manifest, f, indent=2)
    f.write("\n")
PY

    if [[ "$DO_TEST" -eq 0 ]]; then
        run_tests
    fi

    cleanup_demo_tmp
}

if [[ "$DO_CHECK" -eq 1 ]]; then
    run_check
fi
if [[ "$DO_TEST" -eq 1 ]]; then
    run_tests
fi
if [[ "$DO_DEMO" -eq 1 ]]; then
    run_demo
fi
