#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.gemini/antigravity/bin:$HOME/.local/bin:$PATH"

ORIG_PWD="$(pwd -P)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"

MODE=""
QUICK_SET=0
FULL_SET=0
OUTPUT_DIR="$REPO_ROOT/eval/raw_results/day12_test_all"

usage() {
    cat <<'EOF'
Usage: scripts/test_all.sh [--quick | --full] [--output-dir <dir>] [--help]

Unified EpochFS verification & regression suite (§6 / §7 / §9):
  Stage 1: Full workspace Rust tests (`cargo test --workspace --locked`)
           + Python stdlib unit tests (`python3 -m unittest discover -s scripts/tests -v`)
  Stage 2: E1.1 POSIX semantics, static binary, shell subprocess chain,
           toolchain (`cargo`/`pytest`), Git coexistence & rescue, and boundary probes
           -> <output-dir>/compat_report.json, <output-dir>/git_coexist.log
  Stage 3: E5.1 5-scenario concurrency matrix (1 round in --quick, 3 rounds in --full)
           -> <output-dir>/concurrency_trace.json
  Stage 4: E5.2 FI-1..FI-5 failpoint & SIGKILL crash recovery (1 round in --quick, 3 rounds in --full)
           -> <output-dir>/fault_injection_report.json

Options:
  --quick              Run 1 repetition per concurrency / fault-injection scenario (default)
  --full               Run 3 repetitions (>= 3) per concurrency / fault-injection scenario
  --output-dir <dir>   Output directory for the 4 verification artifacts
                       (default: eval/raw_results/day12_test_all)
  -h, --help           Show this help message and exit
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
        --quick)
            QUICK_SET=1
            shift
            ;;
        --full)
            FULL_SET=1
            shift
            ;;
        --output-dir)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --output-dir requires a non-empty directory path" >&2
                usage >&2
                exit 2
            fi
            OUTPUT_DIR="$(resolve_caller_path "$2")"
            shift 2
            ;;
        --output-dir=*)
            VAL="${1#--output-dir=}"
            if [[ -z "$VAL" ]]; then
                echo "error: --output-dir requires a non-empty directory path" >&2
                usage >&2
                exit 2
            fi
            OUTPUT_DIR="$(resolve_caller_path "$VAL")"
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

if [[ "$QUICK_SET" -eq 1 && "$FULL_SET" -eq 1 ]]; then
    echo "error: --quick and --full are mutually exclusive" >&2
    usage >&2
    exit 2
fi

if [[ "$FULL_SET" -eq 1 ]]; then
    MODE="full"
    ROUNDS=3
else
    MODE="quick"
    ROUNDS=1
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
        echo "error: $label path '$resolved' resides under Windows /mnt drive; native Linux ext4 required" >&2
        exit 1
    fi
    probe="$resolved"
    while [[ ! -e "$probe" && "$probe" != "/" ]]; do
        probe="$(dirname "$probe")"
    done
    fs_type="$(stat -f -c %T -- "$probe" 2>/dev/null || echo "unknown")"
    if [[ "$resolved" == /mnt/* && ( "$fs_type" == "9p" || "$fs_type" == "v9fs" || "$fs_type" == "drvfs" ) ]]; then
        echo "error: $label path '$resolved' is on forbidden filesystem '$fs_type'; native Linux ext4 required" >&2
        exit 1
    fi
    if [[ "$fs_type" != "ext2/ext3" && "$fs_type" != "ext4" ]]; then
        echo "error: $label path '$resolved' has filesystem '$fs_type', expected native Linux ext4 ('ext2/ext3')" >&2
        exit 1
    fi
}

check_output_fs() {
    local label="$1"
    local raw_path="$2"
    local resolved probe fs_type
    if [[ -e "$raw_path" ]]; then
        resolved="$(realpath -e -- "$raw_path")"
    else
        resolved="$(realpath -m -- "$raw_path")"
    fi
    if [[ "$resolved" =~ ^/mnt/[a-zA-Z](/|$) || "$resolved" == /mnt/* ]]; then
        echo "error: $label path '$resolved' resides under /mnt; native Linux ext4 or tmpfs required" >&2
        exit 1
    fi
    probe="$resolved"
    while [[ ! -e "$probe" && "$probe" != "/" ]]; do
        probe="$(dirname "$probe")"
    done
    fs_type="$(stat -f -c %T -- "$probe" 2>/dev/null || echo "unknown")"
    if [[ "$fs_type" == "9p" || "$fs_type" == "v9fs" || "$fs_type" == "drvfs" ]]; then
        echo "error: $label path '$resolved' is on forbidden filesystem '$fs_type'; native Linux ext4 or tmpfs required" >&2
        exit 1
    fi
    if [[ "$fs_type" != "ext2/ext3" && "$fs_type" != "ext4" && "$fs_type" != "tmpfs" ]]; then
        echo "error: $label path '$resolved' has filesystem '$fs_type', expected native Linux ext4 ('ext2/ext3') or 'tmpfs'" >&2
        exit 1
    fi
}

WORKDIR="$HOME/.cache/epochfs-eval/test_all_$$"

# Preflight native ext4 checks BEFORE creating directories or running builds
check_native_ext4 "repo_root" "$REPO_ROOT"
check_native_ext4 "home" "$HOME"
check_native_ext4 "workdir" "$WORKDIR"
check_output_fs "output_dir" "$OUTPUT_DIR"

if [[ ! -c /dev/fuse || ! -r /dev/fuse || ! -w /dev/fuse ]]; then
    echo "error: /dev/fuse character device must be readable and writable" >&2
    exit 1
fi
for tool in fusermount3 cargo rustc gcc git python3; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "error: required tool '$tool' not found in PATH" >&2
        exit 1
    fi
done

mkdir -p "$WORKDIR" "$OUTPUT_DIR"
WORKDIR="$(realpath -e -- "$WORKDIR")"
OUTPUT_DIR="$(realpath -e -- "$OUTPUT_DIR")"

CLEANED_UP=0
cleanup() {
    local rc=$?
    if [[ "$CLEANED_UP" -eq 1 ]]; then
        return "$rc"
    fi
    CLEANED_UP=1
    set +e

    # Terminate any background jobs spawned directly by this shell
    local bg_pids
    bg_pids="$(jobs -pr 2>/dev/null || true)"
    if [[ -n "$bg_pids" ]]; then
        for pid in $bg_pids; do
            kill -TERM "$pid" 2>/dev/null || true
        done
        sleep 0.1
        for pid in $bg_pids; do
            kill -KILL "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        done
    fi

    # Lazy-unmount any residual mounts under $WORKDIR (deepest paths first)
    if [[ -n "${WORKDIR:-}" && -d "$WORKDIR" ]]; then
        while IFS= read -r mp; do
            [[ -n "$mp" ]] && fusermount3 -uz "$mp" 2>/dev/null || true
        done < <(awk -v prefix="$WORKDIR" '$2 == prefix || index($2, prefix "/") == 1 { print $2 }' /proc/mounts 2>/dev/null | sort -r)
        rm -rf "$WORKDIR"
    fi

    # Verify zero residual FUSE mounts remain in /proc/mounts for this run
    if [[ -n "${WORKDIR:-}" ]]; then
        local leaked
        leaked="$(awk -v prefix="$WORKDIR" '($2 == prefix || index($2, prefix "/") == 1) && index($3, "fuse") > 0 { print $2 }' /proc/mounts 2>/dev/null || true)"
        if [[ -n "$leaked" ]]; then
            echo "error: leaked FUSE mounts remain in /proc/mounts under $WORKDIR:" >&2
            echo "$leaked" >&2
            if [[ "$rc" -eq 0 ]]; then
                rc=1
            fi
        fi
    fi

    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup EXIT

cd "$REPO_ROOT"

echo "======================================================================"
echo "EpochFS Unified Regression Suite (mode=$MODE, rounds=$ROUNDS)"
echo "  repo_root  : $REPO_ROOT"
echo "  workdir    : $WORKDIR"
echo "  output_dir : $OUTPUT_DIR"
echo "======================================================================"

echo "=== [Build] Building release binaries & static_patcher ==="
cargo build --release --locked -p epochfs-cli -p epochfs-mcp
mkdir -p "$REPO_ROOT/target/bin"
gcc -std=c11 -static -O2 -Wall -Wextra -o "$REPO_ROOT/target/bin/static_patcher" "$REPO_ROOT/fixtures/static_patcher.c"

EPOCHFS_BIN="$REPO_ROOT/target/release/epochfs"
MCP_BIN="$REPO_ROOT/target/release/epochfs-mcp"
PATCHER_BIN="$REPO_ROOT/target/bin/static_patcher"

for exe in "$EPOCHFS_BIN" "$MCP_BIN" "$PATCHER_BIN"; do
    if [[ ! -x "$exe" ]]; then
        echo "error: expected executable binary missing at $exe" >&2
        exit 1
    fi
done

echo "=== [Stage 1/4] Workspace Rust Tests & Python Unit Tests ==="
CARGO_TEST_LOG="$WORKDIR/cargo_test.log"
PY_TEST_LOG="$WORKDIR/py_unittest.log"
STAGE1_JSON="$WORKDIR/stage1_summary.json"

T_S1_START="$(python3 -c 'import time; print(time.monotonic_ns())')"
cargo test --workspace --locked 2>&1 | tee "$CARGO_TEST_LOG"
python3 -m unittest discover -s scripts/tests -v 2>&1 | tee "$PY_TEST_LOG"
T_S1_END="$(python3 -c 'import time; print(time.monotonic_ns())')"

python3 - "$CARGO_TEST_LOG" "$PY_TEST_LOG" "$STAGE1_JSON" "$T_S1_START" "$T_S1_END" <<'PYEOF'
import json
import pathlib
import re
import sys

cargo_log = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
py_log = pathlib.Path(sys.argv[2]).read_text(encoding="utf-8", errors="replace")
out_json = pathlib.Path(sys.argv[3])
elapsed_ms = round((int(sys.argv[5]) - int(sys.argv[4])) / 1_000_000.0, 3)

rust_binaries = len(re.findall(r"^\s*Running\s+(?:unittests\s+|tests/)", cargo_log, flags=re.MULTILINE))
rust_suites = 0
rust_passed = 0
rust_failed = 0
rust_ignored = 0

for m in re.finditer(
    r"test result:\s+(\w+)\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored;",
    cargo_log,
):
    status, p, f, ig = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
    rust_suites += 1
    rust_passed += p
    rust_failed += f
    rust_ignored += ig
    assert status == "ok", f"Rust test suite status not ok: {m.group(0)}"

assert rust_failed == 0, f"expected 0 Rust test failures, got {rust_failed}"
assert rust_ignored == 0, f"expected 0 ignored Rust tests, got {rust_ignored}"
assert rust_passed >= 332, f"expected >= 332 Rust tests passing, got {rust_passed}"

m_py = re.search(r"^Ran\s+(\d+)\s+tests\s+in\s+([0-9.]+)s", py_log, flags=re.MULTILINE)
assert m_py is not None, f"could not parse unittest count from:\n{py_log}"
py_ran = int(m_py.group(1))
py_ok = bool(re.search(r"^OK(?:\s*\(.*\))?\s*$", py_log, flags=re.MULTILINE))
m_skip = re.search(r"skipped=(\d+)", py_log)
py_skipped = int(m_skip.group(1)) if m_skip else 0
py_failed = 0 if py_ok else 1

assert py_ok and py_failed == 0 and py_skipped == 0 and py_ran >= 25, (
    f"Python unittest check failed: ran={py_ran}, ok={py_ok}, skipped={py_skipped}"
)

summary = {
    "pass": True,
    "elapsed_ms": elapsed_ms,
    "rust": {
        "test_binaries": rust_binaries,
        "test_result_blocks": rust_suites,
        "passed": rust_passed,
        "failed": rust_failed,
        "ignored": rust_ignored,
    },
    "python_unittest": {
        "total": py_ran,
        "passed": py_ran - py_failed - py_skipped,
        "failed": py_failed,
        "skipped": py_skipped,
    },
}
out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
print(
    f"Stage 1 verified: Rust binaries={rust_binaries}, passed={rust_passed}, "
    f"failed={rust_failed}, ignored={rust_ignored}; Python passed={py_ran}"
)
PYEOF

echo "=== [Stage 2/4] E1.1 Compatibility & Git Coexistence Suite ==="
python3 "$REPO_ROOT/scripts/e1_e5_runner.py" e1 \
    --mode "$MODE" \
    --workdir "$WORKDIR/e1" \
    --output-dir "$OUTPUT_DIR" \
    --bin "$EPOCHFS_BIN" \
    --patcher "$PATCHER_BIN" \
    --stage1-json "$STAGE1_JSON"

echo "=== [Stage 3/4] E5.1 Five-Scenario Concurrency Matrix (rounds=$ROUNDS) ==="
python3 "$REPO_ROOT/scripts/e1_e5_runner.py" e5 \
    --mode "$MODE" \
    --rounds "$ROUNDS" \
    --workdir "$WORKDIR/e5" \
    --output-dir "$OUTPUT_DIR" \
    --bin "$EPOCHFS_BIN"

echo "=== [Stage 4/4] E5.2 Fault Injection & SIGKILL Recovery (rounds=$ROUNDS) ==="
EPOCHFS_BIN="$EPOCHFS_BIN" bash "$REPO_ROOT/scripts/fault_injection.sh" \
    --rounds "$ROUNDS" \
    --workdir "$WORKDIR/fi" \
    --output "$OUTPUT_DIR/fault_injection_report.json"

echo "=== [Verify] Validating 4 output artifacts under $OUTPUT_DIR ==="
python3 - "$OUTPUT_DIR" "$ROUNDS" <<'PYEOF'
import json
import pathlib
import sys

out_dir = pathlib.Path(sys.argv[1])
expected_rounds = int(sys.argv[2])
max_bytes = 20 * 1024 * 1024  # 20 MiB

required = [
    "compat_report.json",
    "git_coexist.log",
    "concurrency_trace.json",
    "fault_injection_report.json",
]

for name in required:
    p = out_dir / name
    assert p.is_file(), f"missing required artifact: {p}"
    sz = p.stat().st_size
    assert 0 < sz < max_bytes, f"artifact {p} invalid size {sz} bytes (must be >0 and <20MB)"

compat = json.loads((out_dir / "compat_report.json").read_text(encoding="utf-8"))
assert compat["all_passed"] is True, compat
assert isinstance(compat.get("provenance"), dict) and compat["provenance"].get("git_commit"), compat
for k in (
    "posix_semantics",
    "static_binary",
    "shell_subprocess_chain",
    "toolchain_integration",
    "git_coexistence",
    "boundary_probes",
):
    assert compat["e1_1_compatibility_suites"][k]["pass"] is True, (k, compat)
assert len(compat.get("boundary_disclosures", [])) >= 4, compat

git_log = (out_dir / "git_coexist.log").read_text(encoding="utf-8")
first_line = git_log.splitlines()[0] if git_log.splitlines() else ""
assert first_line.startswith("# provenance: "), f"git_coexist.log missing provenance header: {first_line}"
log_prov = json.loads(first_line[len("# provenance: ") :])
assert log_prov.get("git_commit") and isinstance(log_prov.get("git_dirty"), bool), log_prov
assert "fsck --full --strict" in git_log and "exit_code=0" in git_log, "git_coexist.log incomplete"

conc = json.loads((out_dir / "concurrency_trace.json").read_text(encoding="utf-8"))
assert conc["all_passed"] is True and conc["rounds"] == expected_rounds, conc
assert isinstance(conc.get("provenance"), dict) and conc["provenance"].get("git_commit"), conc
assert len(conc["round_traces"]) == expected_rounds, conc

fi = json.loads((out_dir / "fault_injection_report.json").read_text(encoding="utf-8"))
assert fi["all_passed"] is True and fi["rounds"] == expected_rounds, fi
assert isinstance(fi.get("provenance"), dict) and fi["provenance"].get("git_commit"), fi
assert len(fi["scenarios"]) == 5, fi
for s in fi["scenarios"]:
    assert s["pass"] is True and s["rounds_passed"] == expected_rounds, s
    assert s["manifest_status"] in {"verified", "not_applicable"}, s
    assert s["fsck"]["ok"] is True, s
    assert s["fsck"]["dangling_refs"] == 0, s
    assert s["fsck"]["residue_remaining"] == 0, s

print(
    "ALL 4 ARTIFACTS VERIFIED: "
    + ", ".join(f"{n} ({(out_dir / n).stat().st_size} B)" for n in required)
)
PYEOF

echo "======================================================================"
echo "ALL PASS: EpochFS test_all.sh ($MODE) completed cleanly."
echo "======================================================================"
