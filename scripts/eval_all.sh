#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

RUN_ID=""
QUICK=0
INCLUDE_PASSTHROUGH=1

usage() {
    cat <<'EOF'
Usage: scripts/eval_all.sh [--run-id <id>] [--quick] [--no-passthrough] [--help]

Run the full EpochFS Day 11 evaluation pipeline:
  1. cargo build --release --locked -p epochfs-cli -p epochfs-mcp
  2. scripts/bench_attribution.py  (E2 Ground Truth attribution & ReadSet probes)
  3. scripts/bench_perf_storage.py (E3 three-way perf w/ --include-passthrough & E4 storage)
  4. scripts/bench_scaling.py      (E6 scaling across files/views/history)
  5. scripts/calc_stats.py         (E2/E3/E4/E6 statistics -> summary.{json,md})

Options:
  --run-id <id>     Run identifier under eval/raw_results/<id>/ and eval/reports/<id>/
                    (defaults to smoke_<utc_ts> when --quick is set, else eval_<utc_ts>).
  --quick           Pass --quick to all benchmark scripts for fast smoke verification.
  --no-passthrough  Omit --include-passthrough when invoking bench_perf_storage.py.
  --help, -h        Show this help message and exit.
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --run-id)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --run-id requires a non-empty value" >&2
                exit 2
            fi
            RUN_ID="$2"
            shift 2
            ;;
        --quick)
            QUICK=1
            shift
            ;;
        --no-passthrough)
            INCLUDE_PASSTHROUGH=0
            shift
            ;;
        --help|-h)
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

if [[ -z "$RUN_ID" ]]; then
    TS="$(date -u +%Y%m%dT%H%M%SZ)"
    if [[ "$QUICK" -eq 1 ]]; then
        RUN_ID="smoke_${TS}"
    else
        RUN_ID="eval_${TS}"
    fi
fi

SCRATCH_BASE="${HOME}/.cache/epochfs-eval/${RUN_ID}"

cleanup() {
    local rc=$?
    set +e
    if [[ -d "$SCRATCH_BASE" ]]; then
        while IFS= read -r mp; do
            [[ -n "$mp" ]] || continue
            fusermount3 -uz "$mp" 2>/dev/null || true
        done < <(awk -v base="$SCRATCH_BASE" '$2 == base || index($2, base "/") == 1 {print $2}' /proc/mounts 2>/dev/null | sort -r)
    fi
    local leaked
    leaked="$(awk -v base="$SCRATCH_BASE" '($2 == base || index($2, base "/") == 1) && index($3, "fuse") > 0 {print}' /proc/mounts 2>/dev/null || true)"
    if [[ -n "$leaked" ]]; then
        echo "ERROR: leftover FUSE mounts detected in /proc/mounts:" >&2
        echo "$leaked" >&2
        if [[ "$rc" -eq 0 ]]; then
            rc=1
        fi
    fi
    exit "$rc"
}
trap cleanup EXIT INT TERM

# Environment & quiet-machine checks
FS_TYPE="$(stat -f -c %T "$HOME")"
if [[ "$FS_TYPE" != "ext2/ext3" && "$FS_TYPE" != "ext4" ]]; then
    echo "error: \$HOME ($HOME) filesystem is '$FS_TYPE', expected native ext4 ('ext2/ext3')" >&2
    exit 1
fi

LOAD_1M="$(awk '{print $1}' /proc/loadavg 2>/dev/null || echo "0")"
echo "[eval_all] run_id=${RUN_ID} quick=${QUICK} host_load_1m=${LOAD_1M}"
echo "[eval_all] NOTE: Run on an otherwise quiet machine for reliable E3/E6 timings."
echo "[eval_all] NOTE: No sudo available; Linux page cache is not dropped between iterations."

QUICK_ARGS=()
if [[ "$QUICK" -eq 1 ]]; then
    QUICK_ARGS+=(--quick)
fi

echo "[eval_all] Step 1/5: Building release binaries..."
cargo build --release --locked -p epochfs-cli -p epochfs-mcp

echo "[eval_all] Step 2/5: Running E2 attribution benchmark..."
python3 scripts/bench_attribution.py --run-id "$RUN_ID" "${QUICK_ARGS[@]}"

echo "[eval_all] Step 3/5: Running E3/E4 performance & storage benchmark..."
PERF_ARGS=()
if [[ "$INCLUDE_PASSTHROUGH" -eq 1 ]]; then
    PERF_ARGS+=(--include-passthrough)
fi
python3 scripts/bench_perf_storage.py --run-id "$RUN_ID" "${PERF_ARGS[@]}" "${QUICK_ARGS[@]}"

echo "[eval_all] Step 4/5: Running E6 scaling benchmark..."
python3 scripts/bench_scaling.py --run-id "$RUN_ID" "${QUICK_ARGS[@]}"

echo "[eval_all] Step 5/5: Computing statistics & rendering reports..."
python3 scripts/calc_stats.py --input "eval/raw_results/${RUN_ID}" --output "eval/reports/${RUN_ID}"

echo "[eval_all] Completed run_id=${RUN_ID}"
echo "[eval_all] Raw results: eval/raw_results/${RUN_ID}/"
echo "[eval_all] Report:      eval/reports/${RUN_ID}/summary.md"
