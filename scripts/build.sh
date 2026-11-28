#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"

CHECK_ONLY=0
BUILD_MODE="release"
MANIFEST_PATH="${REPO_ROOT}/target/env_manifest.json"
MANIFEST_EXPLICIT=0
DEFAULT_STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/epochfs"
EXTRA_PATHS=()

usage() {
    cat <<'EOF'
Usage: scripts/build.sh [OPTIONS]

Environment preflight checks and workspace build for EpochFS.

Options:
  --check-only        Run preflight checks only (skip cargo build)
  --debug             Build debug profile instead of release
  --release           Build release profile (default)
  --path <dir>        Extra directory to validate for native ext4 (repeatable)
  --manifest <file>   Output JSON manifest path (default: target/env_manifest.json)
  -h, --help          Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --check-only)
            CHECK_ONLY=1
            shift
            ;;
        --debug)
            BUILD_MODE="debug"
            shift
            ;;
        --release)
            BUILD_MODE="release"
            shift
            ;;
        --path)
            if [[ $# -lt 2 ]]; then
                echo "error: --path requires a directory argument" >&2
                exit 2
            fi
            EXTRA_PATHS+=("$2")
            shift 2
            ;;
        --path=*)
            EXTRA_PATHS+=("${1#--path=}")
            shift
            ;;
        --manifest)
            if [[ $# -lt 2 ]]; then
                echo "error: --manifest requires a file path argument" >&2
                exit 2
            fi
            MANIFEST_PATH="$2"
            MANIFEST_EXPLICIT=1
            shift 2
            ;;
        --manifest=*)
            MANIFEST_PATH="${1#--manifest=}"
            MANIFEST_EXPLICIT=1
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

PASS_COUNT=0
WARN_COUNT=0
FAIL_COUNT=0
INFO_COUNT=0

# Structured records for JSON emission (tab-separated: status, name, detected, detail)
CHECK_RECORDS=()
PATH_RECORDS=()

record_check() {
    local status="$1"
    local name="$2"
    local detected="$3"
    local detail="$4"

    # Sanitize tabs/newlines so TSV serialization stays unambiguous
    detected="${detected//$'\t'/ }"
    detected="${detected//$'\n'/ }"
    detail="${detail//$'\t'/ }"
    detail="${detail//$'\n'/ }"

    case "$status" in
        PASS) PASS_COUNT=$((PASS_COUNT + 1)) ;;
        WARN) WARN_COUNT=$((WARN_COUNT + 1)) ;;
        FAIL) FAIL_COUNT=$((FAIL_COUNT + 1)) ;;
        INFO) INFO_COUNT=$((INFO_COUNT + 1)) ;;
    esac

    CHECK_RECORDS+=("${status}"$'\t'"${name}"$'\t'"${detected}"$'\t'"${detail}")
    printf "%-6s | %-28s | %-34s | %s\n" "[$status]" "$name" "$detected" "$detail"
}

ver_ge() {
    local have="$1"
    local need="$2"
    local h_maj h_min n_maj n_min
    IFS='.' read -r h_maj h_min _ <<< "$have"
    IFS='.' read -r n_maj n_min _ <<< "$need"
    h_maj="${h_maj//[^0-9]/}"
    h_min="${h_min//[^0-9]/}"
    n_maj="${n_maj//[^0-9]/}"
    n_min="${n_min//[^0-9]/}"
    h_maj="${h_maj:-0}"
    h_min="${h_min:-0}"
    n_maj="${n_maj:-0}"
    n_min="${n_min:-0}"
    if (( h_maj > n_maj )); then
        return 0
    elif (( h_maj == n_maj && h_min >= n_min )); then
        return 0
    fi
    return 1
}

resolve_path_and_fstype() {
    local input_path="$1"
    local resolved probe fs_type
    if [[ -e "$input_path" ]]; then
        resolved="$(realpath -e -- "$input_path")"
    else
        resolved="$(realpath -m -- "$input_path")"
    fi

    probe="$resolved"
    while [[ ! -e "$probe" && "$probe" != "/" ]]; do
        probe="$(dirname "$probe")"
    done
    fs_type="$(stat -f -c %T -- "$probe" 2>/dev/null || echo "unknown")"
    printf "%s\t%s" "$resolved" "$fs_type"
}

check_ext4_path() {
    local label="$1"
    local raw_path="$2"
    local resolved fs_type status detail

    IFS=$'\t' read -r resolved fs_type <<< "$(resolve_path_and_fstype "$raw_path")"

    if [[ "$resolved" =~ ^/mnt/[a-zA-Z](/|$) ]]; then
        status="FAIL"
        detail="REJECTED: path under /mnt/<letter>/ (fs=${fs_type}); must use WSL2 native ext4"
    elif [[ "$fs_type" == "9p" || "$fs_type" == "v9fs" || "$fs_type" == "drvfs" ]]; then
        status="FAIL"
        detail="REJECTED: unsupported cross-VM fs '${fs_type}'; must use WSL2 native ext4"
    elif [[ "$fs_type" != "ext2/ext3" ]]; then
        status="FAIL"
        detail="REJECTED: fs type '${fs_type}' != 'ext2/ext3' (ext4)"
    else
        status="PASS"
        detail="native ext4 (${resolved})"
    fi

    PATH_RECORDS+=("${raw_path}"$'\t'"${resolved}"$'\t'"${fs_type}"$'\t'"${status}"$'\t'"${detail}")
    record_check "$status" "$label" "fs=${fs_type} (${resolved})" "$detail"
    [[ "$status" == "PASS" ]]
}

printf "%-6s | %-28s | %-34s | %s\n" "STATUS" "CHECK" "DETECTED" "DETAILS"
printf -- "-------+------------------------------+------------------------------------+----------------------------------------\n"

# 1. Linux x86_64
OS_NAME="$(uname -s)"
ARCH_NAME="$(uname -m)"
if [[ "$OS_NAME" == "Linux" && "$ARCH_NAME" == "x86_64" ]]; then
    record_check "PASS" "os_arch" "${OS_NAME} ${ARCH_NAME}" "supported host platform"
else
    record_check "FAIL" "os_arch" "${OS_NAME} ${ARCH_NAME}" "requires Linux x86_64"
fi

# 2. WSL2 detection (INFO)
KERNEL_REL="$(uname -r)"
WSL2_DETECTED="false"
if [[ -r /proc/version ]] && grep -qiE 'microsoft|wsl' /proc/version; then
    WSL2_DETECTED="true"
fi
record_check "INFO" "wsl2_detection" "wsl2=${WSL2_DETECTED}" "kernel=${KERNEL_REL}"

# 3. Path checks (repo root, state dir, and repeatable --path)
check_ext4_path "path:repo_root" "$REPO_ROOT" || true

STATE_DIR_PATH_OK=0
if check_ext4_path "path:state_dir" "$DEFAULT_STATE_DIR"; then
    STATE_DIR_PATH_OK=1
fi

extra_idx=0
for ep in "${EXTRA_PATHS[@]}"; do
    extra_idx=$((extra_idx + 1))
    check_ext4_path "path:extra_${extra_idx}" "$ep" || true
done

# 4. State dir creatable with mode 0700 (read-only in --check-only)
if [[ -L "$DEFAULT_STATE_DIR" ]]; then
    record_check "FAIL" "state_dir_0700" "symlink" "symlinked state dir is not allowed: $DEFAULT_STATE_DIR"
elif [[ "$STATE_DIR_PATH_OK" -eq 1 ]]; then
    if [[ "$CHECK_ONLY" -eq 1 ]]; then
        if [[ -d "$DEFAULT_STATE_DIR" ]]; then
            state_mode="$(stat -c %a "$DEFAULT_STATE_DIR" 2>/dev/null || echo "unknown")"
            if [[ "$state_mode" == "700" && -w "$DEFAULT_STATE_DIR" ]]; then
                record_check "PASS" "state_dir_0700" "mode=${state_mode}" "$DEFAULT_STATE_DIR"
            elif [[ "$state_mode" != "700" ]]; then
                record_check "WARN" "state_dir_0700" "mode=${state_mode}" "will be set to 0700 by build mode"
            else
                record_check "FAIL" "state_dir_0700" "mode=${state_mode}" "not writable: $DEFAULT_STATE_DIR"
            fi
        elif [[ -e "$DEFAULT_STATE_DIR" ]]; then
            record_check "FAIL" "state_dir_0700" "not_a_directory" "$DEFAULT_STATE_DIR exists and is not a directory"
        else
            resolved_state="$(realpath -m -- "$DEFAULT_STATE_DIR")"
            ancestor="$resolved_state"
            while [[ ! -e "$ancestor" && "$ancestor" != "/" ]]; do
                ancestor="$(dirname "$ancestor")"
            done
            ancestor_fs="$(stat -f -c %T -- "$ancestor" 2>/dev/null || echo "unknown")"
            if [[ -d "$ancestor" && -w "$ancestor" && "$ancestor_fs" == "ext2/ext3" ]]; then
                record_check "PASS" "state_dir_0700" "absent (ancestor=${ancestor})" "creatable; not created in --check-only"
            else
                record_check "FAIL" "state_dir_0700" "uncreatable (ancestor=${ancestor})" "nearest existing ancestor must be a writable directory on ext4"
            fi
        fi
    else
        state_parent="$(dirname "$DEFAULT_STATE_DIR")"
        if mkdir -p "$state_parent" && { [[ -d "$DEFAULT_STATE_DIR" ]] || mkdir -m 700 "$DEFAULT_STATE_DIR"; } && chmod 700 "$DEFAULT_STATE_DIR"; then
            state_mode="$(stat -c %a "$DEFAULT_STATE_DIR" 2>/dev/null || echo "unknown")"
            if [[ "$state_mode" == "700" && -w "$DEFAULT_STATE_DIR" ]]; then
                record_check "PASS" "state_dir_0700" "mode=${state_mode}" "$DEFAULT_STATE_DIR"
            else
                record_check "FAIL" "state_dir_0700" "mode=${state_mode}" "expected mode 700 and writable: $DEFAULT_STATE_DIR"
            fi
        else
            record_check "FAIL" "state_dir_0700" "create_failed" "cannot create $DEFAULT_STATE_DIR with mode 0700"
        fi
    fi
else
    record_check "FAIL" "state_dir_0700" "skipped" "state_dir failed native ext4 path check"
fi

# 5. /dev/fuse char device readable+writable
if [[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]]; then
    fuse_dev_info="$(ls -l /dev/fuse | awk '{print $1, $3 ":" $4}')"
    record_check "PASS" "dev_fuse" "$fuse_dev_info" "/dev/fuse char device rw by user"
else
    record_check "FAIL" "dev_fuse" "unavailable_or_no_rw" "/dev/fuse must exist as char device with user rw"
fi

# 6. fusermount3 present + version
FUSERMOUNT3_VER="missing"
if command -v fusermount3 >/dev/null 2>&1; then
    FUSERMOUNT3_VER="$(fusermount3 --version 2>&1 | head -n1 || echo "unknown")"
    record_check "PASS" "fusermount3" "$FUSERMOUNT3_VER" "$(command -v fusermount3)"
else
    record_check "FAIL" "fusermount3" "missing" "fusermount3 not found in PATH"
fi

# 7. cargo & rustc present and rustc >= 1.85 (edition 2024)
RUSTC_VER="missing"
CARGO_VER="missing"
if command -v rustc >/dev/null 2>&1 && command -v cargo >/dev/null 2>&1; then
    RUSTC_VER="$(rustc --version 2>&1 | head -n1)"
    CARGO_VER="$(cargo --version 2>&1 | head -n1)"
    rustc_num="$(printf "%s" "$RUSTC_VER" | awk '{print $2}')"
    if ver_ge "$rustc_num" "1.85"; then
        record_check "PASS" "rust_toolchain" "${RUSTC_VER}" "${CARGO_VER} (>= 1.85)"
    else
        record_check "FAIL" "rust_toolchain" "${RUSTC_VER}" "rustc >= 1.85 required for edition 2024"
    fi
else
    record_check "FAIL" "rust_toolchain" "cargo/rustc missing" "install Rust >= 1.85 in \$HOME/.cargo/bin"
fi

# 8. cc / gcc present (needed by rusqlite bundled)
CC_VER="missing"
if command -v cc >/dev/null 2>&1; then
    CC_VER="$(cc --version 2>&1 | head -n1)"
    record_check "PASS" "cc_compiler" "$CC_VER" "needed by rusqlite bundled ($(command -v cc))"
elif command -v gcc >/dev/null 2>&1; then
    CC_VER="$(gcc --version 2>&1 | head -n1)"
    record_check "PASS" "cc_compiler" "$CC_VER" "needed by rusqlite bundled ($(command -v gcc))"
else
    record_check "FAIL" "cc_compiler" "missing" "cc/gcc required to build rusqlite bundled SQLite"
fi

# 9. git >= 2.30
GIT_VER="missing"
if command -v git >/dev/null 2>&1; then
    GIT_VER="$(git --version 2>&1 | head -n1)"
    git_num="$(printf "%s" "$GIT_VER" | awk '{print $3}')"
    if ver_ge "$git_num" "2.30"; then
        record_check "PASS" "git" "$GIT_VER" "git >= 2.30 satisfied"
    else
        record_check "FAIL" "git" "$GIT_VER" "git >= 2.30 required"
    fi
else
    record_check "FAIL" "git" "missing" "git >= 2.30 required"
fi

# 10. python3 >= 3.10
PYTHON3_VER="missing"
PYTHON3_BIN=""
if command -v python3 >/dev/null 2>&1; then
    PYTHON3_BIN="$(command -v python3)"
    PYTHON3_VER="$(python3 --version 2>&1 | head -n1)"
    py_num="$(printf "%s" "$PYTHON3_VER" | awk '{print $2}')"
    if ver_ge "$py_num" "3.10"; then
        record_check "PASS" "python3" "$PYTHON3_VER" "$PYTHON3_BIN (>= 3.10)"
    else
        record_check "FAIL" "python3" "$PYTHON3_VER" "python3 >= 3.10 required"
    fi
else
    record_check "FAIL" "python3" "missing" "python3 >= 3.10 required"
fi

# 11. pytest present (WARN only, check ~/.local/bin too)
PYTEST_VER="missing"
PYTEST_BIN=""
if command -v pytest >/dev/null 2>&1; then
    PYTEST_BIN="$(command -v pytest)"
elif [[ -x "$HOME/.local/bin/pytest" ]]; then
    PYTEST_BIN="$HOME/.local/bin/pytest"
fi
if [[ -n "$PYTEST_BIN" ]]; then
    PYTEST_VER="$("$PYTEST_BIN" --version 2>&1 | head -n1 || echo "unknown")"
    record_check "PASS" "pytest" "$PYTEST_VER" "$PYTEST_BIN"
else
    record_check "WARN" "pytest" "missing" "optional: used by Python eval tests (checked PATH and ~/.local/bin)"
fi

# 12. systemd-run --user usable (WARN only — optional L3 cgroup path)
SYSTEMD_USER_USABLE="false"
if command -v systemd-run >/dev/null 2>&1 && systemd-run --user --scope true >/dev/null 2>&1; then
    SYSTEMD_USER_USABLE="true"
    record_check "PASS" "systemd_user" "usable" "optional L3 cgroup v2 scope path available"
else
    record_check "WARN" "systemd_user" "unavailable" "optional L3 cgroup path unavailable; falls back to view/subreaper"
fi

# 13. kernel.yama.ptrace_scope (INFO)
YAMA_SCOPE="unavailable"
if [[ -r /proc/sys/kernel/yama/ptrace_scope ]]; then
    YAMA_SCOPE="$(cat /proc/sys/kernel/yama/ptrace_scope 2>/dev/null || echo "unavailable")"
elif command -v sysctl >/dev/null 2>&1; then
    YAMA_SCOPE="$(sysctl -n kernel.yama.ptrace_scope 2>/dev/null || echo "unavailable")"
fi
record_check "INFO" "yama_ptrace_scope" "ptrace_scope=${YAMA_SCOPE}" "kernel.yama.ptrace_scope"

# 14. pkg-config / libfuse3-dev (INFO)
PKG_CONFIG_VER="absent"
LIBFUSE3_DEV_VER="absent"
if command -v pkg-config >/dev/null 2>&1; then
    PKG_CONFIG_VER="$(pkg-config --version 2>&1 | head -n1 || echo "present")"
    if pkg-config --exists fuse3 2>/dev/null; then
        LIBFUSE3_DEV_VER="$(pkg-config --modversion fuse3 2>&1 | head -n1 || echo "present")"
        record_check "INFO" "pkg_config_libfuse3" "fuse3=${LIBFUSE3_DEV_VER}" "not required (fuser default-features=false)"
    else
        record_check "INFO" "pkg_config_libfuse3" "pkg-config=${PKG_CONFIG_VER}, libfuse3-dev=absent" "not required (fuser default-features=false)"
    fi
else
    record_check "INFO" "pkg_config_libfuse3" "pkg-config=absent, libfuse3-dev=absent" "not required (fuser default-features=false)"
fi

printf -- "-------+------------------------------+------------------------------------+----------------------------------------\n"
printf "Summary: PASS=%d WARN=%d FAIL=%d INFO=%d\n" "$PASS_COUNT" "$WARN_COUNT" "$FAIL_COUNT" "$INFO_COUNT"

# Emit JSON manifest via python3 stdlib if available (in --check-only, only when --manifest was explicitly passed)
if [[ "$CHECK_ONLY" -eq 1 && "$MANIFEST_EXPLICIT" -eq 0 ]]; then
    echo "manifest not written (--check-only; pass --manifest to write)"
elif [[ -n "$PYTHON3_BIN" ]]; then
    mkdir -p "$(dirname "$MANIFEST_PATH")"
    CHECKS_TSV="$(printf "%s\n" "${CHECK_RECORDS[@]}")"
    PATHS_TSV="$(printf "%s\n" "${PATH_RECORDS[@]}")"
    export MANIFEST_PATH REPO_ROOT DEFAULT_STATE_DIR CHECK_ONLY BUILD_MODE
    export OS_NAME ARCH_NAME KERNEL_REL WSL2_DETECTED
    export PASS_COUNT WARN_COUNT FAIL_COUNT INFO_COUNT
    export RUSTC_VER CARGO_VER FUSERMOUNT3_VER CC_VER GIT_VER PYTHON3_VER PYTEST_VER
    export SYSTEMD_USER_USABLE YAMA_SCOPE PKG_CONFIG_VER LIBFUSE3_DEV_VER
    export CHECKS_TSV PATHS_TSV
    "$PYTHON3_BIN" - <<'PYEOF'
import datetime
import json
import os

def parse_tsv(raw, keys):
    items = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        while len(parts) < len(keys):
            parts.append("")
        items.append(dict(zip(keys, parts[:len(keys)])))
    return items

fail_count = int(os.environ["FAIL_COUNT"])
manifest = {
    "schema_version": 1,
    "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "repo_root": os.environ["REPO_ROOT"],
    "state_dir": os.environ["DEFAULT_STATE_DIR"],
    "mode": "check-only" if os.environ["CHECK_ONLY"] == "1" else os.environ["BUILD_MODE"],
    "overall_status": "FAIL" if fail_count > 0 else "PASS",
    "counts": {
        "pass": int(os.environ["PASS_COUNT"]),
        "warn": int(os.environ["WARN_COUNT"]),
        "fail": fail_count,
        "info": int(os.environ["INFO_COUNT"]),
    },
    "host": {
        "os": os.environ["OS_NAME"],
        "arch": os.environ["ARCH_NAME"],
        "kernel_release": os.environ["KERNEL_REL"],
        "wsl2": os.environ["WSL2_DETECTED"] == "true",
    },
    "versions": {
        "rustc": os.environ["RUSTC_VER"],
        "cargo": os.environ["CARGO_VER"],
        "fusermount3": os.environ["FUSERMOUNT3_VER"],
        "cc": os.environ["CC_VER"],
        "git": os.environ["GIT_VER"],
        "python3": os.environ["PYTHON3_VER"],
        "pytest": os.environ["PYTEST_VER"],
        "systemd_user_usable": os.environ["SYSTEMD_USER_USABLE"] == "true",
        "kernel_yama_ptrace_scope": os.environ["YAMA_SCOPE"],
        "pkg_config": os.environ["PKG_CONFIG_VER"],
        "libfuse3_dev": os.environ["LIBFUSE3_DEV_VER"],
    },
    "paths": parse_tsv(os.environ.get("PATHS_TSV", ""), ["input", "realpath", "fs_type", "status", "detail"]),
    "checks": parse_tsv(os.environ.get("CHECKS_TSV", ""), ["status", "name", "detected", "detail"]),
}

out_path = os.environ["MANIFEST_PATH"]
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(manifest, f, indent=2, ensure_ascii=False)
    f.write("\n")
PYEOF
    echo "Wrote env manifest: $MANIFEST_PATH"
fi

if [[ "$FAIL_COUNT" -gt 0 ]]; then
    echo "Preflight failed ($FAIL_COUNT FAIL check(s)). Aborting." >&2
    exit 1
fi

if [[ "$CHECK_ONLY" -eq 1 ]]; then
    exit 0
fi

cd "$REPO_ROOT"
if [[ "$BUILD_MODE" == "debug" ]]; then
    echo "Running: cargo build --workspace --locked"
    cargo build --workspace --locked
else
    echo "Running: cargo build --workspace --release --locked"
    cargo build --workspace --release --locked
fi

mkdir -p "$REPO_ROOT/target/bin"
echo "Running: gcc -std=c11 -static -O2 -Wall -Wextra -o target/bin/static_patcher fixtures/static_patcher.c"
gcc -std=c11 -static -O2 -Wall -Wextra -o "$REPO_ROOT/target/bin/static_patcher" "$REPO_ROOT/fixtures/static_patcher.c"
