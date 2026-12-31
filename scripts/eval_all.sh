#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
# A relative EPOCHFS_BIN names a file in the caller's directory, not in the repository.
if [[ -n "${EPOCHFS_BIN:-}" && "$EPOCHFS_BIN" != /* ]]; then
    EPOCHFS_BIN="$PWD/$EPOCHFS_BIN"
fi
if [[ -n "${EPOCHFS_MCP_BIN:-}" && "$EPOCHFS_MCP_BIN" != /* ]]; then
    EPOCHFS_MCP_BIN="$PWD/$EPOCHFS_MCP_BIN"
fi
cd "$REPO_ROOT"
source "$SCRIPT_DIR/mount_paths.sh"

RUN_ID=""
QUICK=0
INCLUDE_PASSTHROUGH=1
ONLY=""

usage() {
    cat <<'EOF'
Usage: scripts/eval_all.sh [--run-id <id>] [--quick] [--no-passthrough] [--only <stages>] [--help]

Run the full EpochFS evaluation pipeline:
  1. cargo build --release --locked -p epochfs-cli -p epochfs-mcp
  2. scripts/bench_attribution.py        (E2 Ground Truth attribution & ReadSet probes)
  3. scripts/bench_perf_storage.py       (E3 three-way perf w/ --include-passthrough & E4 storage)
  4. scripts/bench_scaling.py            (E6 scaling across files/views/history)
  5. scripts/bench_metadata_cache.py     (Linux FUSE --attr-ttl-ms 0 vs 1000 metadata cache)
  6. scripts/bench_shadow_git_inotify.py (Linux Shadow Git + inotify async baseline vs EpochFS)
  7. scripts/calc_stats.py               (Unified statistics -> summary.{json,md})

Options:
  --run-id <id>     Run identifier under eval/raw_results/<id>/ and eval/reports/<id>/
                    (defaults to smoke_<utc_ts> when --quick is set, else eval_<utc_ts>).
  --quick           Pass --quick to all benchmark scripts for fast smoke verification.
  --no-passthrough  Omit --include-passthrough when invoking bench_perf_storage.py.
  --only <stages>   Comma-separated subset of stages to run:
                    build,e2,e3,e6,metadata_cache,shadow_git,stats
  --help, -h        Show this help message and exit.

Environment:
  EPOCHFS_BIN       Benchmark this epochfs executable in every stage. It must already
                    exist; the default build is then skipped unless '--only build' asks
                    for it. Defaults to target/release/epochfs, built on demand.
  EPOCHFS_MCP_BIN   Optional companion. Otherwise fingerprint a sibling epochfs-mcp
                    when available. A CLI-only build is sufficient for these stages.
EOF
}

normalize_stage() {
    case "$1" in
        build) echo "build" ;;
        e2|attribution) echo "e2" ;;
        e3|e4|e3_e4|perf|storage) echo "e3" ;;
        e6|scaling) echo "e6" ;;
        metadata_cache|metadata|attr_ttl) echo "metadata_cache" ;;
        shadow_git|shadow|inotify|shadow_inotify) echo "shadow_git" ;;
        stats|report) echo "stats" ;;
        *) return 1 ;;
    esac
}

declare -A SELECTED_STAGES=()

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
        --only)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "error: --only requires a non-empty comma-separated stage list" >&2
                exit 2
            fi
            ONLY="$2"
            shift 2
            ;;
        --only=*)
            ONLY="${1#--only=}"
            if [[ -z "$ONLY" ]]; then
                echo "error: --only requires a non-empty comma-separated stage list" >&2
                exit 2
            fi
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

if [[ -n "$ONLY" ]]; then
    if [[ "$ONLY" == ,* || "$ONLY" == *, || "$ONLY" == *,,* ]]; then
        echo "error: empty stage in --only '$ONLY'" >&2
        exit 2
    fi
    IFS=',' read -r -a raw_stages <<< "$ONLY"
    for raw_stage in "${raw_stages[@]}"; do
        trimmed="${raw_stage//[[:space:]]/}"
        if [[ -z "$trimmed" ]]; then
            echo "error: empty stage in --only '$ONLY'" >&2
            exit 2
        fi
        if ! norm="$(normalize_stage "$trimmed")"; then
            echo "error: unknown stage '$trimmed' in --only (expected build,e2,e3,e6,metadata_cache,shadow_git,stats)" >&2
            exit 2
        fi
        SELECTED_STAGES["$norm"]=1
    done
fi

stage_enabled() {
    local stage="$1"
    if [[ -z "$ONLY" ]]; then
        return 0
    fi
    [[ -n "${SELECTED_STAGES[$stage]:-}" ]]
}

if [[ -z "$RUN_ID" ]]; then
    TS="$(date -u +%Y%m%dT%H%M%SZ)"
    if [[ "$QUICK" -eq 1 ]]; then
        RUN_ID="smoke_${TS}"
    else
        RUN_ID="eval_${TS}"
    fi
fi

# Validate before registering any trap. Never let a run ID select a parent,
# another directory via a symlink, or an already-mounted workspace.
if [[ "$RUN_ID" == "." || "$RUN_ID" == ".." || "$RUN_ID" == -* ||
      "$RUN_ID" == */* || "$RUN_ID" == *\\* || "$RUN_ID" == *[[:cntrl:]]* ]]; then
    echo "error: --run-id must be a single directory name" >&2
    exit 2
fi
RUN_ROOT="$HOME/.cache/epochfs-eval"
mkdir -p "$RUN_ROOT" "$REPO_ROOT/eval/raw_results" "$REPO_ROOT/eval/reports"
RUN_ROOT="$(realpath -e -- "$RUN_ROOT")"
for base in "$RUN_ROOT" "$(realpath -e -- "$REPO_ROOT/eval/raw_results")" "$(realpath -e -- "$REPO_ROOT/eval/reports")"; do
    candidate="$base/$RUN_ID"
    if [[ -L "$candidate" || "$(realpath -m -- "$candidate")" != "$candidate" ]]; then
        echo "error: unsafe or symlinked run directory: $candidate" >&2
        exit 2
    fi
done
SCRATCH_BASE="$RUN_ROOT/$RUN_ID"
existing="$(epochfs_mounts_under "$SCRATCH_BASE")"
if [[ -n "$existing" ]]; then
    echo "error: active mounts already exist under $SCRATCH_BASE" >&2
    exit 1
fi

cleanup() {
    local rc=$?
    if ! epochfs_cleanup_mounts "$SCRATCH_BASE"; then
        echo "error: could not confirm unmounts under $SCRATCH_BASE" >&2
        if [[ "$rc" == 0 ]]; then rc=1; fi
    fi
    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup EXIT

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

RUN_DIR="eval/raw_results/${RUN_ID}"
REPORT_DIR="eval/reports/${RUN_ID}"
DEFAULT_BIN="$REPO_ROOT/target/release/epochfs"
EPOCHFS_BIN="${EPOCHFS_BIN:-$DEFAULT_BIN}"
CUSTOM_BIN=0
if [[ "$(realpath -m -- "$EPOCHFS_BIN")" != "$(realpath -m -- "$DEFAULT_BIN")" ]]; then
    CUSTOM_BIN=1
fi
HOST_OS="$(uname -s 2>/dev/null || echo unknown)"

NEEDS_BIN=0
if stage_enabled e2 || stage_enabled e3 || stage_enabled e6 || stage_enabled metadata_cache || stage_enabled shadow_git; then
    NEEDS_BIN=1
fi

if [[ "$NEEDS_BIN" -eq 1 && "$CUSTOM_BIN" -eq 1 && ! ( -f "$EPOCHFS_BIN" && -x "$EPOCHFS_BIN" ) ]]; then
    # Building would only produce the default binary, never the requested one.
    echo "error: EPOCHFS_BIN is not an executable file: $EPOCHFS_BIN" >&2
    exit 1
fi
mkdir -p "$SCRATCH_BASE" "$RUN_DIR"

BUILD=0
if stage_enabled build && [[ "$CUSTOM_BIN" -eq 0 || -n "$ONLY" ]]; then
    BUILD=1
elif [[ "$NEEDS_BIN" -eq 1 && ! -x "$EPOCHFS_BIN" ]]; then
    BUILD=1
fi
if [[ "$BUILD" -eq 1 ]]; then
    echo "[eval_all] Step 1/7: Building release binaries..."
    cargo build --release --locked -p epochfs-cli -p epochfs-mcp
else
    echo "[eval_all] Step 1/7: Skipping cargo build (binary=${EPOCHFS_BIN})."
fi

# Resolve the binary once. Every stage gets this path (eval_lib reads EPOCHFS_BIN), and
# its digest is recorded per stage so calc_stats can detect a run that mixed programs.
if [[ "$NEEDS_BIN" -eq 1 ]]; then
    EPOCHFS_BIN="$(realpath -e -- "$EPOCHFS_BIN")"
    export EPOCHFS_BIN
    MCP_SHA=""
    sibling="$(dirname -- "$EPOCHFS_BIN")/epochfs-mcp"
    if [[ -z "${EPOCHFS_MCP_BIN:-}" && -e "$sibling" ]]; then
        EPOCHFS_MCP_BIN="$sibling"
    fi
    if [[ -n "${EPOCHFS_MCP_BIN:-}" ]]; then
        if [[ ! ( -f "$EPOCHFS_MCP_BIN" && -x "$EPOCHFS_MCP_BIN" ) ]]; then
            echo "error: EPOCHFS_MCP_BIN is not an executable file: $EPOCHFS_MCP_BIN" >&2
            exit 1
        fi
        EPOCHFS_MCP_BIN="$(realpath -e -- "$EPOCHFS_MCP_BIN")"
        export EPOCHFS_MCP_BIN
        MCP_SHA="$(sha256sum < "$EPOCHFS_MCP_BIN" | cut -d' ' -f1)"
    fi
    BIN_SHA="$(sha256sum < "$EPOCHFS_BIN" | cut -d' ' -f1)"
    echo "[eval_all] Benchmarking ${EPOCHFS_BIN} (sha256=${BIN_SHA})"
fi

run_stage() {
    local stage="$1"
    shift
    "$@"
    if [[ "$(sha256sum < "$EPOCHFS_BIN" | cut -d' ' -f1)" != "$BIN_SHA" ]]; then
        echo "error: $EPOCHFS_BIN changed during the run (stage $stage)" >&2
        exit 1
    fi
    if [[ -n "$MCP_SHA" && "$(sha256sum < "$EPOCHFS_MCP_BIN" | cut -d' ' -f1)" != "$MCP_SHA" ]]; then
        echo "error: $EPOCHFS_MCP_BIN changed during the run (stage $stage)" >&2
        exit 1
    fi
    # E3/E4 archives the previous samples and ledger at startup. Only append
    # the new record after the stage has finished and its binaries still match.
    PYTHONPATH="$SCRIPT_DIR" python3 -c \
        'import sys, eval_lib; eval_lib.record_stage_binary(*sys.argv[1:])' \
        "$RUN_DIR" "$stage" "$EPOCHFS_BIN" "$BIN_SHA" "${EPOCHFS_MCP_BIN:-}" "$MCP_SHA"
}

if stage_enabled e2; then
    echo "[eval_all] Step 2/7: Running E2 attribution benchmark..."
    run_stage e2 python3 scripts/bench_attribution.py --run-id "$RUN_ID" --epochfs-bin "$EPOCHFS_BIN" "${QUICK_ARGS[@]}"
fi

if stage_enabled e3; then
    echo "[eval_all] Step 3/7: Running E3/E4 performance & storage benchmark..."
    PERF_ARGS=()
    if [[ "$INCLUDE_PASSTHROUGH" -eq 1 ]]; then
        PERF_ARGS+=(--include-passthrough)
    fi
    run_stage e3 python3 scripts/bench_perf_storage.py --run-id "$RUN_ID" --bin "$EPOCHFS_BIN" "${PERF_ARGS[@]}" "${QUICK_ARGS[@]}"
fi

if stage_enabled e6; then
    echo "[eval_all] Step 4/7: Running E6 scaling benchmark..."
    run_stage e6 python3 scripts/bench_scaling.py --run-id "$RUN_ID" --bin "$EPOCHFS_BIN" "${QUICK_ARGS[@]}"
fi

if stage_enabled metadata_cache; then
    if [[ "$HOST_OS" == "Linux" ]]; then
        echo "[eval_all] Step 5/7: Running FUSE metadata attribute cache benchmark (--attr-ttl-ms 0 vs 1000)..."
        run_stage metadata_cache python3 scripts/bench_metadata_cache.py \
            --bin "$EPOCHFS_BIN" \
            --scratch "$SCRATCH_BASE" \
            --out "${RUN_DIR}/metadata_cache.json" \
            "${QUICK_ARGS[@]}"
    else
        echo "[eval_all] Step 5/7: Skipping Linux-only metadata_cache benchmark on ${HOST_OS}."
    fi
fi

if stage_enabled shadow_git; then
    if [[ "$HOST_OS" == "Linux" ]]; then
        echo "[eval_all] Step 6/7: Running Shadow Git + inotify async baseline benchmark..."
        rm -rf -- "${RUN_DIR}/shadow_git"
        mkdir -p "${RUN_DIR}/shadow_git"
        SHADOW_ARGS=()
        if [[ "$QUICK" -eq 1 ]]; then
            SHADOW_ARGS+=(--quick)
        else
            SHADOW_ARGS+=(--runs 5)
        fi
        run_stage shadow_git python3 scripts/bench_shadow_git_inotify.py \
            "${SHADOW_ARGS[@]}" \
            --bin "$EPOCHFS_BIN" \
            --scratch "$SCRATCH_BASE" \
            --out "${RUN_DIR}/shadow_git"
    else
        echo "[eval_all] Step 6/7: Skipping Linux-only shadow_git_inotify benchmark on ${HOST_OS}."
    fi
fi

if stage_enabled stats; then
    echo "[eval_all] Step 7/7: Computing statistics & rendering reports..."
    python3 scripts/calc_stats.py --input "${RUN_DIR}" --output "${REPORT_DIR}"
fi

echo "[eval_all] Completed run_id=${RUN_ID}"
echo "[eval_all] Raw results: ${RUN_DIR}/"
echo "[eval_all] Report:      ${REPORT_DIR}/summary.md"
