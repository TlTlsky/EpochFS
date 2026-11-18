#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(git -C "$SCRIPT_DIR/../.." rev-parse --show-toplevel)"
GUARD_SCRIPT="$REPO_ROOT/.github/scripts/ci_guard.py"

if [[ ! -f "$GUARD_SCRIPT" ]]; then
  echo "ERROR: Missing governance guard script at $GUARD_SCRIPT" >&2
  exit 1
fi

chmod +x "$GUARD_SCRIPT"

GIT_HOOKS_DIR="$(git -C "$REPO_ROOT" rev-parse --git-path hooks)"
if [[ "$GIT_HOOKS_DIR" != /* ]]; then
  GIT_HOOKS_DIR="$REPO_ROOT/$GIT_HOOKS_DIR"
fi

mkdir -p "$GIT_HOOKS_DIR"
HOOK_FILE="$GIT_HOOKS_DIR/pre-push"

cat > "$HOOK_FILE" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(git rev-parse --show-toplevel)"
exec python3 "$REPO_ROOT/.github/scripts/ci_guard.py" --mode pre-push
EOF

chmod +x "$HOOK_FILE"
echo "Installed pre-push governance hook at: $HOOK_FILE"
