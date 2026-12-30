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
    if [[ -n "${EPOCHFS_WIN_TEMP:-}" && -d "${EPOCHFS_WIN_TEMP}" ]]; then
        printf '%s\n' "${EPOCHFS_WIN_TEMP}"
        return 0
    fi
    if command -v cmd.exe >/dev/null 2>&1 && command -v wslpath >/dev/null 2>&1; then
        local raw_win_temp
        for expr in "%TEMP%" "%LOCALAPPDATA%\\Temp"; do
            raw_win_temp="$(cmd.exe /c "echo $expr" < /dev/null 2>/dev/null | tr -d '\r' | tail -n 1 || true)"
            if [[ -n "$raw_win_temp" && "$raw_win_temp" != "$expr" ]]; then
                local converted
                converted="$(wslpath -u "$raw_win_temp" 2>/dev/null || true)"
                if [[ -n "$converted" && -d "$converted" ]]; then
                    printf '%s\n' "$converted"
                    return 0
                fi
            fi
        done
    fi
    # Dynamic fallback: check matching WSL username under /mnt/c/Users or a unique user profile Temp dir.
    if [[ -n "${USER:-}" && -d "/mnt/c/Users/$USER/AppData/Local/Temp" ]]; then
        printf '%s\n' "/mnt/c/Users/$USER/AppData/Local/Temp"
        return 0
    fi
    local candidates=()
    local d
    for d in /mnt/c/Users/*/AppData/Local/Temp; do
        if [[ -d "$d" && -w "$d" ]]; then
            local profile
            profile="$(basename "$(dirname "$(dirname "$(dirname "$d")")")")"
            case "$profile" in
                Public|Default|"Default User"|"All Users") continue ;;
            esac
            candidates+=("$d")
        fi
    done
    if [[ ${#candidates[@]} -eq 1 ]]; then
        printf '%s\n' "${candidates[0]}"
        return 0
    fi
    echo "win_runner.sh: cannot locate Windows %TEMP% directory (ensure WSL2 cmd.exe/wslpath interop works or set EPOCHFS_WIN_TEMP)" >&2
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

# Stage sibling workspace .exe binaries (e.g. epochfs.exe, epochfs-mcp.exe) when running
# integration tests so Windows child processes execute from real NTFS rather than Linux paths.
TARGET_BIN_DIR="$(cd "$(dirname "$EXE_SRC")" && pwd)"
for _ in 1 2 3 4 5; do
    if [[ -f "$TARGET_BIN_DIR/epochfs.exe" || -f "$TARGET_BIN_DIR/epochfs-mcp.exe" ]]; then
        break
    fi
    PARENT_DIR="$(dirname "$TARGET_BIN_DIR")"
    [[ "$PARENT_DIR" == "$TARGET_BIN_DIR" ]] && break
    TARGET_BIN_DIR="$PARENT_DIR"
done
if [[ -f "$TARGET_BIN_DIR/epochfs.exe" && "$EXE_NAME" != "epochfs.exe" ]]; then
    cp -f "$TARGET_BIN_DIR/epochfs.exe" "$RUN_DIR/epochfs.exe"
    chmod +x "$RUN_DIR/epochfs.exe"
    export EPOCHFS_BIN_OVERRIDE="$(wslpath -w "$RUN_DIR/epochfs.exe")"
    export WSLENV="${WSLENV:+${WSLENV}:}EPOCHFS_BIN_OVERRIDE"
fi
if [[ -f "$TARGET_BIN_DIR/epochfs-mcp.exe" && "$EXE_NAME" != "epochfs-mcp.exe" ]]; then
    cp -f "$TARGET_BIN_DIR/epochfs-mcp.exe" "$RUN_DIR/epochfs-mcp.exe"
    chmod +x "$RUN_DIR/epochfs-mcp.exe"
    export EPOCHFS_MCP_BIN_OVERRIDE="$(wslpath -w "$RUN_DIR/epochfs-mcp.exe")"
    export WSLENV="${WSLENV:+${WSLENV}:}EPOCHFS_MCP_BIN_OVERRIDE"
fi

# Execute from NTFS RUN_DIR with stdin detached (< /dev/null) to avoid UNC cwd warnings
# and WSL2 PTY stdin stalls.
(cd "$RUN_DIR" && "$DST_EXE" "$@" < /dev/null)
