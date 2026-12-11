#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: win_runner.sh [--help] <windows-exe-path> [args...]

Copies a Windows .exe into the Windows NTFS %TEMP%\epochfs-win\ directory,
executes it via WSL2 Windows interop, and removes temporary files on exit.
EOF
}

if [[ $# -eq 0 ]]; then
    usage >&2
    exit 2
fi

case "$1" in
    --help|-h)
        usage
        exit 0
        ;;
esac

EXE_SRC="$1"
shift

if [[ ! -f "$EXE_SRC" ]]; then
    echo "win_runner.sh: executable not found: $EXE_SRC" >&2
    exit 1
fi

resolve_win_temp_wsl() {
    if command -v cmd.exe >/dev/null 2>&1 && command -v wslpath >/dev/null 2>&1; then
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
    fi
    local fallback="/mnt/c/Users/sky wu/AppData/Local/Temp"
    if [[ -d "$fallback" ]]; then
        printf '%s\n' "$fallback"
        return 0
    fi
    echo "win_runner.sh: cannot locate Windows %TEMP% directory" >&2
    return 1
}

WIN_TEMP_WSL="$(resolve_win_temp_wsl)"
BASE_DIR="$WIN_TEMP_WSL/epochfs-win"
mkdir -p "$BASE_DIR"
RUN_DIR="$(mktemp -d -p "$BASE_DIR" "run-XXXXXX")"

cleanup() {
    rm -rf "$RUN_DIR"
}
trap cleanup EXIT

EXE_NAME="$(basename "$EXE_SRC")"
DST_EXE="$RUN_DIR/$EXE_NAME"
cp -f "$EXE_SRC" "$DST_EXE"
chmod +x "$DST_EXE"

WIN_EXE="$(wslpath -w "$DST_EXE")"
if [[ -z "$WIN_EXE" ]]; then
    echo "win_runner.sh: wslpath -w failed for $DST_EXE" >&2
    exit 1
fi

# Execute from NTFS RUN_DIR with stdin detached (< /dev/null) to avoid UNC cwd warnings
# and WSL2 PTY stdin stalls.
(cd "$RUN_DIR" && "$DST_EXE" "$@" < /dev/null)
