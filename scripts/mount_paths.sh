# Sourced by Linux smoke/evaluation scripts. Only operate on canonical, private
# scratch paths. Reject foreign mounts instead of detaching them or traversing them.
epochfs_mounts_under() {
    python3 - "$SCRIPT_DIR" "$1" <<'PY_MOUNTS'
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from eval_lib import _mount_path

root = Path(sys.argv[2])
if not root.is_absolute() or root == Path("/") or root.resolve() != root:
    raise ValueError(f"unsafe scratch path: {root}")
mounts = []
with open("/proc/self/mountinfo", encoding="utf-8") as stream:
    for line in stream:
        left, right = line.split(" - ", 1)
        path = Path(_mount_path(left.split()[4]))
        if not path.is_relative_to(root):
            continue
        kind, source, *_ = right.split()
        if (path == root or "\n" in str(path) or kind != "fuse.epochfs"
                or not source.startswith("epochfs:")):
            raise ValueError(f"unexpected mount under scratch path: {path}")
        mounts.append(path)
for path in sorted(mounts, key=lambda p: len(p.parts), reverse=True):
    print(path)
PY_MOUNTS
}

epochfs_cleanup_mounts() {
    local root="$1" mounts mp failed=0
    mounts="$(epochfs_mounts_under "$root")" || return 1
    while IFS= read -r mp; do
        [[ -n "$mp" ]] || continue
        fusermount3 -uz "$mp" || failed=1
    done <<< "$mounts"
    mounts="$(epochfs_mounts_under "$root")" || return 1
    [[ "$failed" == 0 && -z "$mounts" ]]
}
