"""Shared evaluation library for EpochFS benchmarks.

Shared Data Contract
--------------------
- Run dir: `eval/raw_results/<run_id>/`. All three benches write into the same
  run_id. Smoke runs use run_id `smoke_*`; add `eval/raw_results/smoke_*/` and
  `eval/reports/smoke_*/` to `.gitignore` (evlib owns `.gitignore`). Scratch
  workspaces and mounts go under `$HOME/.cache/epochfs-eval/<run_id>/` (ext4).
  Never use `/mnt/c` for Linux benches.
- `perf_raw.csv`:
  `run_id,experiment,workload,config,iteration,warmup,metric,value,unit,notes`.
  `config` in `VALID_PERF_CONFIGS`. `warmup` in `{0,1}`; warmup rows are kept but excluded
  from stats.
- `storage_metrics.csv`:
  `run_id,workload,config,iteration,metric,value,unit`. Metrics:
  `seed_logical_bytes`, `cas_after_init_bytes`, `write_naive_bytes` (also retained
  as `v_naive_bytes`), `v_cas_apparent_bytes`, `v_cas_disk_bytes`,
  `v_wal_sqlite_bytes`, `v_head_bytes`, `raw_write_syscalls`,
  `recorded_version_events`, `cas_before_gc_bytes`, `cas_after_gc_bytes`.
  Iteration 0 is warmup. Derived values (`dedup_saving_total_pct`,
  `dedup_saving_delta_pct`, `dedup_saving_pct`, `dedup_factor`, `coalescing_ratio`,
  `storage_amp`, `gc_reclaim_pct`) may also be written, but `calc_stats`
  recomputes them.
- `scaling_raw.csv`:
  `run_id,dimension,tier,iteration,metric,value,unit`.
  `dimension` in `{files, views, history}`.
- `attribution_gt.jsonl`:
  `{run, op_id, scenario, view, expected_actor, expected_session,
  expected_tool, op_type, rel_path, pre_blake3, post_blake3, issue_ts_ns}`.
  `scenario` in `{isolated_views, shared_mount_boundary}`.
  `op_type` in `{create, write, delete, rename, read}`.
- `attribution_pred.jsonl`:
  `{run, source, event_seq, actor, session, tool, trust_level, op_type,
  rel_path, pre_blake3, post_blake3, ts}`. `source` in `{history, readset}`.
  These are normalized from the CLI `--json` output by the bench script.
  **Matching (G<->E) is done in `calc_stats`**, by path + op class + pre/post
  BLAKE3 + order-preserving time order.
- `readset_probes.jsonl`:
  `{run, probe_id, group(control|experiment), claim_id, files, mutated_path,
  status_before, status_after, expected_after, stale_paths_reported}`.
- `env_manifest.json`:
  OS, kernel, fs type of every workspace dir (must be `ext2/ext3`; abort if
  `9p`/`v9fs`/`drvfs`), CPU, RAM, `rustc`, `fusermount3` version, git commit,
  CLI and optional MCP binary paths and SHA256 digests by stage.
- `stage_binaries.jsonl`:
  `{stage, path, sha256}` plus optional `epochfs_mcp_bin` and `epochfs_mcp_sha256`.
- `bench_params.json`:
  N, seed, coalesce_ms, bypass rules, workload parameters.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

# ---------------------------------------------------------------------------
# Canonical paths & schema constants
# ---------------------------------------------------------------------------

REPO_ROOT: Path = Path(__file__).resolve().parent.parent
EVAL_RAW_ROOT: Path = REPO_ROOT / "eval" / "raw_results"
EVAL_REPORT_ROOT: Path = REPO_ROOT / "eval" / "reports"
CACHE_EVAL_ROOT: Path = Path.home() / ".cache" / "epochfs-eval"

PERF_RAW_COLUMNS: tuple[str, ...] = (
    "run_id",
    "experiment",
    "workload",
    "config",
    "iteration",
    "warmup",
    "metric",
    "value",
    "unit",
    "notes",
)

STORAGE_METRICS_COLUMNS: tuple[str, ...] = (
    "run_id",
    "workload",
    "config",
    "iteration",
    "metric",
    "value",
    "unit",
)

SCALING_RAW_COLUMNS: tuple[str, ...] = (
    "run_id",
    "dimension",
    "tier",
    "iteration",
    "metric",
    "value",
    "unit",
)

VALID_PERF_CONFIGS: frozenset[str] = frozenset(
    {"Baseline-0", "Control-Passthrough", "EpochFS-Default", "EpochFS-NoBypass",
     "EpochFS-Coalesce-0", "EpochFS-Coalesce-200", "SQLite-4KiB-OFF", "SQLite-4KiB-FULL"}
)
VALID_SCALING_DIMENSIONS: frozenset[str] = frozenset({"files", "views", "history"})
VALID_SCENARIOS: frozenset[str] = frozenset({"isolated_views", "shared_mount_boundary"})
VALID_OP_TYPES: frozenset[str] = frozenset({"create", "write", "delete", "rename", "read"})

_FORBIDDEN_FS_TYPES: frozenset[str] = frozenset({"9p", "v9fs", "drvfs"})
_ALLOWED_EXT4_STAT_TYPES: frozenset[str] = frozenset({"ext2/ext3", "ext4"})


# ---------------------------------------------------------------------------
# Run & scratch directory layout
# ---------------------------------------------------------------------------


@contextmanager
def isolated_epochfs_env() -> Iterator[None]:
    """Share a private registry and runtime across one benchmark and its subprocesses.

    Enter before starting worker threads and exit after all mounts have closed.
    Only these two process-wide environment variables are changed.
    """
    def terminate(signum: int, _frame: Any) -> None:
        # Translate the default SIGTERM action so context managers can reap children.
        raise SystemExit(128 + signum)

    handle_term = (threading.current_thread() is threading.main_thread()
                   and signal.getsignal(signal.SIGTERM) == signal.SIG_DFL)
    CACHE_EVAL_ROOT.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="session-", dir=CACHE_EVAL_ROOT) as temp:
        paths = {"XDG_STATE_HOME": Path(temp) / "state", "EPOCHFS_RUNTIME_DIR": Path(temp) / "run"}
        previous = {key: os.environ.get(key) for key in paths}
        try:
            if handle_term:
                signal.signal(signal.SIGTERM, terminate)
            for key, path in paths.items():
                path.mkdir(mode=0o700)
                os.environ[key] = str(path)
            yield
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
            if handle_term:
                signal.signal(signal.SIGTERM, signal.SIG_DFL)


def ensure_run_dir(run_id: str) -> Path:
    """Create and return `eval/raw_results/<run_id>/`."""
    if not run_id or "/" in run_id or "\\" in run_id or run_id in {".", ".."}:
        raise ValueError(f"invalid run_id: {run_id!r}")
    run_dir = EVAL_RAW_ROOT / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    # Refuse a damaged run before archiving or replacing any samples.
    read_env_manifest(run_dir / "env_manifest.json")
    return run_dir


def ensure_report_dir(run_id: str) -> Path:
    """Create and return `eval/reports/<run_id>/`."""
    if not run_id or "/" in run_id or "\\" in run_id or run_id in {".", ".."}:
        raise ValueError(f"invalid run_id: {run_id!r}")
    report_dir = EVAL_REPORT_ROOT / run_id
    report_dir.mkdir(parents=True, exist_ok=True)
    return report_dir


def get_fs_type(path: Path) -> str:
    """Return `stat -f -c %T` filesystem type for `path` (or nearest existing parent)."""
    probe = Path(path).expanduser()
    while not probe.exists():
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    proc = subprocess.run(
        ["stat", "-f", "-c", "%T", str(probe)],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def check_ext4(path: Path) -> str:
    """Verify `path` resides on WSL2/Linux ext4 (`stat -f -c %T` == `ext2/ext3`).

    Aborts with RuntimeError on `9p`/`v9fs`/`drvfs` or any non-ext4 filesystem.
    """
    resolved = Path(path).expanduser().resolve()
    resolved_str = str(resolved)
    if re.match(r"^/mnt/[a-zA-Z](/|$)", resolved_str) or resolved_str.startswith("/mnt/"):
        fs_type = get_fs_type(resolved)
        if (
            re.match(r"^/mnt/[a-zA-Z](/|$)", resolved_str)
            or fs_type in _FORBIDDEN_FS_TYPES
            or fs_type not in _ALLOWED_EXT4_STAT_TYPES
        ):
            raise RuntimeError(
                f"Path {resolved} is on disallowed filesystem {fs_type!r}; "
                "must be native Linux ext4 (never /mnt/c)."
            )
    fs_type = get_fs_type(resolved)
    if fs_type in _FORBIDDEN_FS_TYPES:
        raise RuntimeError(
            f"Path {resolved} is on forbidden filesystem {fs_type!r}; "
            "must be on native Linux ext4 (`ext2/ext3`)."
        )
    if fs_type not in _ALLOWED_EXT4_STAT_TYPES:
        raise RuntimeError(
            f"Path {resolved} has filesystem type {fs_type!r}, expected 'ext2/ext3' (ext4)."
        )
    return fs_type


def ensure_scratch_dir(run_id: str, subdir: str | None = None) -> Path:
    """Create `$HOME/.cache/epochfs-eval/<run_id>/[subdir]` and verify ext4."""
    base = CACHE_EVAL_ROOT / run_id
    target = base / subdir if subdir else base
    target.mkdir(parents=True, exist_ok=True)
    check_ext4(target)
    return target


def workspace_layout(run_id: str, name: str = "ws") -> dict[str, Path]:
    """Create standard EpochFS workspace dirs under `$HOME/.cache/epochfs-eval/<run_id>/<name>/`."""
    root = ensure_scratch_dir(run_id, name)
    layout = {
        "root": root,
        "lower": root / "lower",
        "state_dir": root / "state",
        "mount": root / "mnt",
        "views_dir": root / "views",
        "ready_file": root / "mount.ready",
    }
    for key in ("lower", "state_dir", "mount", "views_dir"):
        layout[key].mkdir(parents=True, exist_ok=True)
        check_ext4(layout[key])
    return layout


# ---------------------------------------------------------------------------
# Release binary locator / builder & CLI execution
# ---------------------------------------------------------------------------


def _cargo_build_release() -> None:
    subprocess.run(
        [
            "cargo",
            "build",
            "--release",
            "--locked",
            "-p",
            "epochfs-cli",
            "-p",
            "epochfs-mcp",
        ],
        cwd=str(REPO_ROOT),
        check=True,
    )


def _validate_executable(path: Path, label: str) -> Path:
    path = path.expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"{label} is not a file: {path}")
    if not os.access(path, os.X_OK):
        raise PermissionError(f"{label} is not executable: {path}")
    return path


def resolve_epochfs_bin(
    explicit_bin: Path | str | None = None, build_if_missing: bool = True,
) -> Path:
    """Select the requested CLI without requiring an MCP server for CLI-only stages."""
    if explicit_bin is not None:
        return _validate_executable(Path(explicit_bin), "--epochfs-bin")
    override = os.environ.get("EPOCHFS_BIN")
    if override:
        if not override.strip():
            raise ValueError("EPOCHFS_BIN is whitespace")
        return _validate_executable(Path(override), "EPOCHFS_BIN")
    default = REPO_ROOT / "target" / "release" / "epochfs"
    if build_if_missing and not default.is_file():
        _cargo_build_release()
    return _validate_executable(default, "epochfs")


def _companion_mcp(cli: Path) -> Path | None:
    override = os.environ.get("EPOCHFS_MCP_BIN")
    if override:
        return _validate_executable(Path(override), "EPOCHFS_MCP_BIN")
    sibling = cli.with_name("epochfs-mcp")
    return _validate_executable(sibling, "epochfs-mcp") if sibling.exists() else None


def find_release_binaries(build_if_missing: bool = True) -> tuple[Path, Path]:
    """Resolve a CLI/MCP pair. Never build a replacement for an override."""
    if (build_if_missing and not os.environ.get("EPOCHFS_BIN")
            and not os.environ.get("EPOCHFS_MCP_BIN")
            and not (REPO_ROOT / "target/release/epochfs-mcp").is_file()):
        _cargo_build_release()
    cli = resolve_epochfs_bin(build_if_missing=build_if_missing)
    mcp = _companion_mcp(cli)
    if mcp is None:
        raise FileNotFoundError(f"no epochfs-mcp next to {cli}")
    return cli, mcp


def get_epochfs_bin(build_if_missing: bool = True) -> Path:
    return resolve_epochfs_bin(build_if_missing=build_if_missing)


def get_mcp_bin(build_if_missing: bool = True) -> Path:
    return find_release_binaries(build_if_missing=build_if_missing)[1]


def run_cli(
    args: Sequence[str],
    bin_path: Path | None = None,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    check: bool = True,
    parse_json: bool = False,
    timeout_s: float | None = 60.0,
) -> Any:
    """Run an `epochfs` CLI command and optionally parse stdout JSON."""
    exe = Path(bin_path) if bin_path is not None else get_epochfs_bin()
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        [str(exe), *args],
        cwd=str(cwd) if cwd is not None else None,
        env=merged_env,
        capture_output=True,
        text=True,
        timeout=timeout_s,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"epochfs {' '.join(args)} failed (rc={proc.returncode}):\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    if parse_json:
        return json.loads(proc.stdout)
    return proc


# ---------------------------------------------------------------------------
# Environment manifest & benchmark params
# ---------------------------------------------------------------------------


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _cmd_stdout(cmd: Sequence[str], cwd: Path | None = None) -> str:
    try:
        proc = subprocess.run(
            list(cmd),
            cwd=str(cwd) if cwd is not None else None,
            capture_output=True,
            text=True,
            timeout=5.0,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
        return f"error(rc={proc.returncode}): {proc.stderr.strip()}"
    except Exception as exc:  # pragma: no cover - defensive
        return f"unavailable: {exc}"


def _read_os_release() -> str:
    os_release = Path("/etc/os-release")
    if not os_release.is_file():
        return platform.platform()
    fields: dict[str, str] = {}
    for line in os_release.read_text(encoding="utf-8", errors="replace").splitlines():
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            fields[k.strip()] = v.strip().strip('"')
    return fields.get("PRETTY_NAME") or platform.platform()


def _read_cpu_info() -> dict[str, Any]:
    model = platform.processor() or "unknown"
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        for line in cpuinfo.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith("model name"):
                _, val = line.split(":", 1)
                model = val.strip()
                break
    return {
        "model": model,
        "logical_cores": os.cpu_count() or 0,
        "arch": platform.machine(),
    }


def _read_mem_total_bytes() -> int:
    meminfo = Path("/proc/meminfo")
    if not meminfo.is_file():
        return 0
    for line in meminfo.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith("MemTotal:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return int(parts[1]) * 1024
    return 0


def collect_git_dirty_status(
    repo_root: Path | None = None,
    run_dir: Path | None = None,
) -> tuple[bool, list[str], str | None]:
    """Inspect working-tree & index dirtiness via `git status --porcelain=v1 -z -uall`.

    When `run_dir` resolves strictly inside `repo_root`, entries under `run_dir`
    (`rel == rel_run_dir` or `rel.startswith(rel_run_dir + "/")`) are excluded so
    in-progress raw outputs for the current run do not self-pollute `git_dirty`.
    All other modified, staged, renamed/copied, or untracked files remain reported.
    If `git status` fails or times out, returns `(True, [], <error reason>)`.
    """
    effective_repo = Path(repo_root if repo_root is not None else REPO_ROOT).expanduser().resolve()

    rel_run_dir: str | None = None
    if run_dir is not None:
        run_resolved = Path(run_dir).expanduser().resolve()
        try:
            rel_path = run_resolved.relative_to(effective_repo)
            rel_posix = rel_path.as_posix()
            if rel_posix and rel_posix != ".":
                rel_run_dir = rel_posix.rstrip("/")
        except ValueError:
            rel_run_dir = None

    try:
        proc = subprocess.run(
            ["git", "status", "--porcelain=v1", "-z", "-uall"],
            cwd=str(effective_repo),
            capture_output=True,
            timeout=10.0,
        )
    except Exception as exc:
        return True, [], f"unavailable: {exc}"

    if proc.returncode != 0:
        stderr_msg = proc.stderr.decode("utf-8", errors="replace").strip()
        return True, [], f"error(rc={proc.returncode}): {stderr_msg}"

    raw = proc.stdout.decode("utf-8", errors="replace")
    tokens = raw.split("\x00")
    candidate_paths: list[str] = []
    idx = 0
    total = len(tokens)
    while idx < total:
        entry = tokens[idx]
        idx += 1
        if not entry:
            continue
        if len(entry) < 4 or entry[2] != " ":
            candidate_paths.append(entry)
            continue
        xy = entry[:2]
        path1 = entry[3:]
        candidate_paths.append(path1)
        if ("R" in xy or "C" in xy) and idx < total:
            path2 = tokens[idx]
            idx += 1
            if path2:
                candidate_paths.append(path2)

    dirty_set: set[str] = set()
    for rel in candidate_paths:
        rel_clean = rel.rstrip("/")
        if rel_run_dir is not None and (
            rel_clean == rel_run_dir or rel_clean.startswith(rel_run_dir + "/")
        ):
            continue
        dirty_set.add(rel)

    sorted_dirty = sorted(dirty_set)
    return bool(sorted_dirty), sorted_dirty, None


def binary_fingerprints(cli: Path | None) -> dict[str, str]:
    """Fingerprint the selected pair without borrowing an unrelated default MCP."""
    mcp = _companion_mcp(cli) if cli else None
    return {
        "epochfs_bin": str(cli) if cli else "",
        "epochfs_sha256": _sha256_file(cli) if cli else "",
        "epochfs_mcp_bin": str(mcp) if mcp else "",
        "epochfs_mcp_sha256": _sha256_file(mcp) if mcp else "",
    }


def verify_env_manifest_binary_consistency(
    manifest: dict[str, Any],
) -> tuple[bool, str | None]:
    """Compare all known fingerprints, including legacy and CLI-only records."""
    snapshots = manifest.get("stage_snapshots") or []
    for name, key in (("epochfs", "epochfs_sha256"), ("epochfs-mcp", "epochfs_mcp_sha256")):
        grouped: dict[str, list[str]] = {}
        for idx, snap in enumerate([manifest, *snapshots]):
            label = snap.get("stage") or (f"snapshot#{idx}" if idx else "manifest")
            digest = snap.get(key)
            if digest:
                grouped.setdefault(digest, []).append(label)
        if len(grouped) > 1:
            detail = ", ".join(f"{sha[:12]} ({', '.join(labels)})" for sha, labels in grouped.items())
            return False, f"cross-stage {name} binary SHA256 mismatch: {detail}"
    return True, None


def collect_env_manifest(
    workspace_dirs: Sequence[Path] | None = None,
    bin_path: Path | None = None,
    run_dir: Path | None = None,
    repo_root: Path | None = None,
    *,
    include_epochfs: bool = True,
) -> dict[str, Any]:
    """Collect hardware, OS, filesystem, toolchain, and binary fingerprint metadata."""
    effective_repo = Path(repo_root) if repo_root is not None else REPO_ROOT
    epochfs_bin = None
    if include_epochfs:
        epochfs_bin = Path(bin_path).resolve() if bin_path is not None else get_epochfs_bin()

    dirs_to_check: list[Path] = [effective_repo, CACHE_EVAL_ROOT]
    CACHE_EVAL_ROOT.mkdir(parents=True, exist_ok=True)
    if workspace_dirs:
        dirs_to_check.extend(Path(d) for d in workspace_dirs)

    fs_types: dict[str, str] = {}
    for d in dirs_to_check:
        resolved = str(Path(d).expanduser().resolve())
        fs_types[resolved] = check_ext4(Path(d))

    git_dirty, git_dirty_paths, git_status_error = collect_git_dirty_status(
        repo_root=effective_repo,
        run_dir=run_dir,
    )

    manifest: dict[str, Any] = {
        "collected_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "os": _read_os_release(),
        "kernel": platform.release(),
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "cpu": _read_cpu_info(),
        "ram_total_bytes": _read_mem_total_bytes(),
        "fs_types": fs_types,
        "rustc_version": _cmd_stdout(["rustc", "--version"]),
        "cargo_version": _cmd_stdout(["cargo", "--version"]),
        "fusermount3_version": _cmd_stdout(["fusermount3", "--version"]),
        "git_commit": _cmd_stdout(["git", "rev-parse", "HEAD"], cwd=effective_repo),
        "git_branch": _cmd_stdout(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=effective_repo),
        "git_dirty": git_dirty,
        "git_dirty_paths": git_dirty_paths,
        **binary_fingerprints(epochfs_bin),
        "blake3_backend": blake3_backend(),
        "limits_disclosed": [
            "No sudo available; Linux kernel page cache is not dropped between iterations."
        ],
    }
    if git_status_error is not None:
        manifest["git_status_error"] = git_status_error
    return manifest


def read_env_manifest(path: Path) -> dict[str, Any] | None:
    """Never treat a damaged prior run as a fresh run."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid {path}: {exc}") from exc
    if not isinstance(data, dict) or not data:
        raise ValueError(f"Invalid {path}: expected a non-empty manifest object")
    stages = data.get("stage_snapshots", [])
    if not isinstance(stages, list) or not all(isinstance(s, dict) and s for s in stages):
        raise ValueError(f"Invalid {path}: expected a list of stage snapshots")
    for record in (data, *stages):
        for key in ("stage", "epochfs_sha256", "epochfs_mcp_sha256"):
            if record.get(key) is not None and not isinstance(record[key], str):
                raise ValueError(f"Invalid {path}: expected a string for {key}")
    if stages:
        for key in ("epochfs_sha256", "epochfs_mcp_sha256"):
            if data.get(key) and stages[-1].get(key) and stages[-1][key] != data[key]:
                raise ValueError(f"Invalid {path}: conflicting {key} for last stage")
    return data


def write_json_atomic(path: Path, data: dict[str, Any], *, sort_keys: bool = False) -> None:
    """Publish a complete JSON document or leave the previous one intact."""
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
        tmp = Path(scratch) / path.name
        tmp.write_text(json.dumps(data, indent=2, sort_keys=sort_keys) + "\n", encoding="utf-8")
        tmp.replace(path)


def write_env_manifest(
    run_dir: Path,
    workspace_dirs: Sequence[Path] | None = None,
    bin_path: Path | None = None,
    repo_root: Path | None = None,
    *,
    include_epochfs: bool = True,
    stage: str | None = None,
    output_dir: Path | None = None,
) -> Path:
    """Merge the run's manifest, optionally staging the result before publication."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    out_path = run_dir / "env_manifest.json"

    existing = read_env_manifest(out_path)

    manifest = collect_env_manifest(
        workspace_dirs=workspace_dirs,
        bin_path=bin_path,
        run_dir=run_dir,
        repo_root=repo_root,
        include_epochfs=include_epochfs,
    )

    ws_dirs_resolved = [
        str(Path(d).expanduser().resolve()) for d in (workspace_dirs or ())
    ]
    current_snapshot: dict[str, Any] = {
        "collected_at_utc": manifest["collected_at_utc"],
        "git_commit": manifest["git_commit"],
        "git_dirty": manifest["git_dirty"],
        "git_dirty_paths": manifest["git_dirty_paths"],
        "epochfs_bin": manifest["epochfs_bin"],
        "epochfs_sha256": manifest["epochfs_sha256"],
        "epochfs_mcp_bin": manifest["epochfs_mcp_bin"],
        "epochfs_mcp_sha256": manifest["epochfs_mcp_sha256"],
        "stage": stage,
        "workspace_dirs": ws_dirs_resolved,
    }

    if existing is not None:
        prior_fs_types = existing.get("fs_types")
        if isinstance(prior_fs_types, dict):
            manifest["fs_types"] = {**prior_fs_types, **manifest["fs_types"]}

        prior_snaps = existing.get("stage_snapshots")
        if isinstance(prior_snaps, list) and prior_snaps:
            # The top level describes the last stage. Older snapshots may omit
            # its CLI or MCP digest or contain an empty placeholder.
            last = prior_snaps[-1]
            for key in ("epochfs_sha256", "epochfs_mcp_sha256"):
                digest = existing.get(key)
                if digest:
                    last[key] = digest
            # A named stage replaces its own outputs on rerun. Unnamed legacy
            # snapshots cannot safely be attributed to any particular stage.
            snapshots = [s for s in prior_snaps if not stage or s.get("stage") != stage]
            snapshots.append(current_snapshot)
        else:
            legacy_snap: dict[str, Any] = {
                "collected_at_utc": existing.get("collected_at_utc", ""),
                "git_commit": existing.get("git_commit", ""),
                "git_dirty": existing.get("git_dirty", False),
                "git_dirty_paths": existing.get("git_dirty_paths", []),
                "epochfs_sha256": existing.get("epochfs_sha256", ""),
                "epochfs_mcp_sha256": existing.get("epochfs_mcp_sha256", ""),
                "workspace_dirs": sorted((prior_fs_types or {}).keys())
                if isinstance(prior_fs_types, dict)
                else [],
            }
            snapshots = [legacy_snap, current_snapshot]
    else:
        snapshots = [current_snapshot]

    commits = {str(s.get("git_commit", "")) for s in snapshots}
    manifest["stage_snapshots"] = snapshots
    binaries_match, _ = verify_env_manifest_binary_consistency(manifest)
    manifest["provenance_consistent"] = len(commits) <= 1 and binaries_match

    if output_dir is not None:
        out_path = output_dir / out_path.name
    write_json_atomic(out_path, manifest, sort_keys=True)
    return out_path


def prepare_sample_stage(
    run_dir: Path,
    params: dict[str, Any],
    *,
    stage: str,
    samples: Sequence[Path],
    scratch_root: Path,
    bin_path: Path,
) -> None:
    """Validate an append-based stage before retiring its previous samples."""
    with tempfile.TemporaryDirectory(dir=run_dir) as temp:
        pending = Path(temp)
        # Collect against the real run directory so Git excludes all its outputs.
        write_env_manifest(run_dir, workspace_dirs=[scratch_root], bin_path=bin_path,
                           stage=stage, output_dir=pending)
        old_params = run_dir / "bench_params.json"
        if old_params.is_file():
            if not isinstance(json.loads(old_params.read_text(encoding="utf-8")), dict):
                raise ValueError(f"Invalid {old_params}: expected a parameter object")
            shutil.copyfile(old_params, pending / old_params.name)
        write_bench_params(pending, params, merge=True)

        previous = [sample for sample in samples if sample.is_file()]
        if previous:
            ledger = run_dir / "stage_binaries.jsonl"
            records = read_jsonl(ledger)
            # The shell runner records the new binary after success. Standalone
            # runs use the new manifest and must not inherit the old stage hash.
            kept = [r for r in records if not isinstance(r, dict) or r.get("stage") != stage]
            if kept != records:
                write_jsonl(pending / ledger.name, kept)

            # Finish the entire backup before removing even the first original.
            backup = pending / "backup"
            backup.mkdir()
            for path in (*previous, run_dir / "env_manifest.json", old_params, ledger):
                if path.is_file():
                    shutil.copyfile(path, backup / path.name)
            archive = run_dir / f"previous-{stage}-{pending.name}"
            backup.rename(archive)
            print(f"Archived earlier {stage.upper()} samples in {archive}", file=sys.stderr)
            for sample in previous:
                sample.unlink()
        for metadata in sorted(pending.iterdir()):
            metadata.replace(run_dir / metadata.name)


def record_stage_binary(
    run_dir: str | Path, stage: str, path: str, sha256: str, mcp_path: str = "", mcp_sha: str = "",
) -> None:
    """Preserve the legacy ledger format when the stage has no MCP companion."""
    row = {"stage": stage, "path": path, "sha256": sha256}
    if mcp_sha:
        row.update(epochfs_mcp_bin=mcp_path, epochfs_mcp_sha256=mcp_sha)
    append_jsonl(Path(run_dir) / "stage_binaries.jsonl", row)


def write_bench_params(
    run_dir: Path,
    params: dict[str, Any],
    merge: bool = True,
) -> Path:
    """Write or merge benchmark parameters into `<run_dir>/bench_params.json`."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    out_path = run_dir / "bench_params.json"
    merged: dict[str, Any] = {}
    if merge and out_path.is_file():
        try:
            loaded = json.loads(out_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                merged.update(loaded)
        except json.JSONDecodeError:
            pass
    for k, v in params.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = {**merged[k], **v}
        else:
            merged[k] = v
    out_path.write_text(
        json.dumps(merged, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return out_path


# ---------------------------------------------------------------------------
# Mount / View / Unmount lifecycle helpers
# ---------------------------------------------------------------------------


def _mount_path(value: str) -> str:
    """Decode the kernel's octal path escapes once, preserving literal backslashes."""
    return re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), value)


def is_mounted(mountpoint: Path) -> bool:
    """Return True if `mountpoint` is currently an active entry in `/proc/self/mountinfo`."""
    target = os.path.realpath(mountpoint)
    with open("/proc/self/mountinfo", "r", encoding="utf-8") as fh:
        for line in fh:
            parts = line.split()
            if len(parts) >= 5 and _mount_path(parts[4]) == target:
                return True
    return False


def list_active_fuse_mounts(prefix: Path | None = None) -> list[str]:
    """Return active FUSE mountpoint paths from `/proc/mounts`, optionally under `prefix`."""
    prefix_real = os.path.realpath(prefix) if prefix is not None else None
    found: list[str] = []
    with open("/proc/mounts", "r", encoding="utf-8") as fh:
        for line in fh:
            parts = line.split()
            if len(parts) < 3:
                continue
            mp = _mount_path(parts[1])
            fstype = parts[2]
            if "fuse" not in fstype:
                continue
            if prefix_real is not None:
                mp_real = os.path.realpath(mp)
                if mp_real != prefix_real and not mp_real.startswith(prefix_real + "/"):
                    continue
            found.append(mp)
    return found


def wait_for_unmounted(mountpoint: Path, timeout_s: float = 5.0) -> bool:
    """Poll until `mountpoint` disappears from `/proc/self/mountinfo`."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not is_mounted(mountpoint):
            return True
        time.sleep(0.02)
    return not is_mounted(mountpoint)


def force_unmount(mountpoint: Path, timeout_s: float = 5.0) -> None:
    """Force lazy unmount via `fusermount3 -uz` and verify unmount completed."""
    mp = Path(mountpoint)
    subprocess.run(
        ["fusermount3", "-uz", str(mp)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if not wait_for_unmounted(mp, timeout_s=timeout_s):
        raise RuntimeError(f"mountpoint {mp} still mounted after fusermount3 -uz")


def assert_no_stale_mounts(paths: Path | Sequence[Path]) -> None:
    """Raise RuntimeError if any given path or prefix still has an active FUSE mount."""
    seq = [paths] if isinstance(paths, (str, Path)) else list(paths)
    leaked: list[str] = []
    for p in seq:
        path_obj = Path(p)
        if is_mounted(path_obj):
            leaked.append(str(path_obj))
        leaked.extend(list_active_fuse_mounts(prefix=path_obj))
    if leaked:
        unique = sorted(set(leaked))
        raise RuntimeError(f"stale FUSE mounts remain in /proc/mounts: {unique}")


def unmount_clean(
    mountpoint: Path,
    proc: subprocess.Popen[str] | None = None,
    bin_path: Path | None = None,
    env: dict[str, str] | None = None,
    timeout_s: float = 10.0,
) -> None:
    """Gracefully unmount via `epochfs unmount`, falling back to `fusermount3 -uz`."""
    mp = Path(mountpoint)
    exe = Path(bin_path) if bin_path is not None else get_epochfs_bin(build_if_missing=False)
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)

    try:
        if is_mounted(mp):
            subprocess.run(
                [str(exe), "unmount", "--mountpoint", str(mp)],
                env=merged_env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout_s,
            )
    finally:
        if is_mounted(mp):
            force_unmount(mp, timeout_s=5.0)

    if proc is not None:
        if proc.poll() is None:
            try:
                proc.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


class MountHandle:
    """Managed EpochFS FUSE mount daemon and attached isolated secondary views."""

    def __init__(
        self,
        mountpoint: Path,
        proc: subprocess.Popen[Any],
        ready_file: Path,
        bin_path: Path,
        env: dict[str, str],
        lower: Path | None = None,
        state_dir: Path | None = None,
        stdout_log: Path | None = None,
        stderr_log: Path | None = None,
    ) -> None:
        self.mountpoint = Path(mountpoint)
        self.proc = proc
        self.ready_file = Path(ready_file)
        self.bin_path = Path(bin_path)
        self.env = env
        self.lower = Path(lower) if lower is not None else None
        self.state_dir = Path(state_dir) if state_dir is not None else None
        self.stdout_log = Path(stdout_log) if stdout_log is not None else None
        self.stderr_log = Path(stderr_log) if stderr_log is not None else None
        self.views: list[Path] = []
        self._closed = False

    @property
    def pid(self) -> int:
        return self.proc.pid

    def add_view(
        self,
        actor: str,
        session: str,
        view_dir: Path,
        view_id: str | None = None,
        branch: str | None = None,
    ) -> Path:
        """Create an isolated L3 per-session mount view attached to this daemon."""
        vp = Path(view_dir)
        vp.mkdir(parents=True, exist_ok=True)
        check_ext4(vp)
        args = [
            "view",
            "create",
            "--mount",
            str(self.mountpoint),
            "--actor",
            actor,
            "--session",
            session,
            "--dir",
            str(vp),
        ]
        if view_id is not None:
            args.extend(["--view-id", view_id])
        if branch is not None:
            args.extend(["--branch", branch])
        run_cli(args, bin_path=self.bin_path, env=self.env, check=True)
        if vp not in self.views:
            self.views.append(vp)
        return vp

    def remove_view(self, view_dir: Path) -> None:
        """Remove a previously attached secondary mount view with `fusermount3 -uz` fallback."""
        vp = Path(view_dir)
        try:
            if is_mounted(vp):
                run_cli(
                    ["view", "remove", "--mount", str(self.mountpoint), "--dir", str(vp)],
                    bin_path=self.bin_path,
                    env=self.env,
                    check=False,
                )
        finally:
            if is_mounted(vp):
                force_unmount(vp)
            if vp in self.views:
                self.views.remove(vp)

    def read_memory(self) -> dict[str, int]:
        """Return `VmHWM`/`VmRSS` memory metrics for the mount daemon process."""
        return read_proc_memory(self.proc.pid)

    def close(self) -> None:
        """Unmount all attached views and the primary mountpoint cleanly."""
        if self._closed:
            return
        self._closed = True
        errors: list[str] = []
        for vp in reversed(list(self.views)):
            try:
                self.remove_view(vp)
            except Exception as exc:  # pragma: no cover - defensive
                errors.append(f"view {vp}: {exc}")
        try:
            unmount_clean(
                self.mountpoint,
                proc=self.proc,
                bin_path=self.bin_path,
                env=self.env,
            )
        except Exception as exc:  # pragma: no cover - defensive
            errors.append(f"mount {self.mountpoint}: {exc}")
        finally:
            if is_mounted(self.mountpoint):
                try:
                    force_unmount(self.mountpoint)
                except Exception as exc:  # pragma: no cover - defensive
                    errors.append(f"force_unmount {self.mountpoint}: {exc}")
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait()
        if errors:
            raise RuntimeError("; ".join(errors))

    def __enter__(self) -> MountHandle:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def init_workspace(
    lower: Path,
    *,
    state_dir: Path | None = None,
    name: str | None = None,
    bin_path: Path | None = None,
    env: dict[str, str] | None = None,
) -> None:
    """Initialize an EpochFS workspace via `epochfs init`."""
    lower = Path(lower)
    lower.mkdir(parents=True, exist_ok=True)
    check_ext4(lower)
    args = ["init", "--lower", str(lower)]
    if state_dir is not None:
        state_dir = Path(state_dir)
        state_dir.mkdir(parents=True, exist_ok=True)
        check_ext4(state_dir)
        args.extend(["--state-dir", str(state_dir)])
    if name is not None:
        args.extend(["--name", name])
    run_cli(args, bin_path=bin_path, env=env, check=True)


def spawn_mount(
    mountpoint: Path,
    *,
    lower: Path | None = None,
    workspace: str | None = None,
    state_dir: Path | None = None,
    ready_file: Path | None = None,
    coalesce_ms: int = 200,
    branch: str = "main",
    actor: str | None = None,
    session: str | None = None,
    conflict_mode: str = "sidecar",
    no_bypass: bool = False,
    passthrough: bool = False,
    auto_init: bool = True,
    extra_args: Sequence[str] = (),
    env: dict[str, str] | None = None,
    bin_path: Path | None = None,
    timeout_s: float = 15.0,
) -> MountHandle:
    """Spawn `epochfs mount`, poll `--ready-file`, and return a `MountHandle`."""
    if lower is None and workspace is None:
        raise ValueError("either lower or workspace must be specified")
    mp = Path(mountpoint)
    mp.mkdir(parents=True, exist_ok=True)
    check_ext4(mp)
    if is_mounted(mp):
        force_unmount(mp)

    if lower is not None:
        lower = Path(lower)
        lower.mkdir(parents=True, exist_ok=True)
        check_ext4(lower)

    rf = Path(ready_file) if ready_file is not None else mp.parent / f".{mp.name}.ready"
    rf.parent.mkdir(parents=True, exist_ok=True)
    if rf.exists():
        rf.unlink()

    exe = Path(bin_path) if bin_path is not None else get_epochfs_bin()
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)

    if (
        auto_init
        and not passthrough
        and lower is not None
        and state_dir is not None
        and not (Path(state_dir) / "workspace.json").exists()
    ):
        init_workspace(lower, state_dir=Path(state_dir), bin_path=exe, env=merged_env)

    cmd: list[str] = [str(exe), "mount", "--mountpoint", str(mp), "--ready-file", str(rf)]
    if lower is not None:
        cmd.extend(["--lower", str(lower)])
    if workspace is not None:
        cmd.extend(["--workspace", workspace])
    if state_dir is not None:
        state_dir = Path(state_dir)
        state_dir.mkdir(parents=True, exist_ok=True)
        check_ext4(state_dir)
        cmd.extend(["--state-dir", str(state_dir)])
    cmd.extend(["--coalesce-ms", str(coalesce_ms), "--branch", branch, "--conflict-mode", conflict_mode])
    if actor is not None:
        cmd.extend(["--actor", actor])
    if session is not None:
        cmd.extend(["--session", session])
    if no_bypass:
        cmd.append("--no-bypass")
    if passthrough:
        cmd.append("--passthrough")
    if extra_args:
        cmd.extend(extra_args)

    stdout_log = rf.parent / f".{mp.name}.stdout.log"
    stderr_log = rf.parent / f".{mp.name}.stderr.log"
    proc = None
    try:
        with (
            open(stdout_log, "w", encoding="utf-8") as out_fh,
            open(stderr_log, "w", encoding="utf-8") as err_fh,
        ):
            proc = subprocess.Popen(
                cmd,
                env=merged_env,
                stdout=out_fh,
                stderr=err_fh,
                text=True,
            )
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if rf.exists() and rf.stat().st_size > 0 and is_mounted(mp):
                return MountHandle(
                    mountpoint=mp,
                    proc=proc,
                    ready_file=rf,
                    bin_path=exe,
                    env=merged_env,
                    lower=lower,
                    state_dir=state_dir,
                    stdout_log=stdout_log,
                    stderr_log=stderr_log,
                )
            rc = proc.poll()
            if rc is not None:
                proc.wait()
                out = (
                    stdout_log.read_text(encoding="utf-8", errors="replace")
                    if stdout_log.is_file()
                    else ""
                )
                err = (
                    stderr_log.read_text(encoding="utf-8", errors="replace")
                    if stderr_log.is_file()
                    else ""
                )
                raise RuntimeError(
                    f"epochfs mount exited early (rc={rc}):\nstdout:\n{out}\nstderr:\n{err}"
                )
            time.sleep(0.02)
        raise TimeoutError(f"timed out waiting for ready file {rf} and mount {mp}")
    except BaseException:
        # Interrupts during startup arrive before a MountHandle owns this process.
        if proc is None:
            raise
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        if is_mounted(mp):
            try:
                force_unmount(mp)
            except Exception:
                pass
        raise


@contextmanager
def epochfs_mount(mountpoint: Path, **kwargs: Any) -> Iterator[MountHandle]:
    """Context manager around `spawn_mount` guaranteeing cleanup in `finally`."""
    handle = spawn_mount(mountpoint, **kwargs)
    try:
        yield handle
    finally:
        handle.close()


@contextmanager
def epochfs_view(
    handle: MountHandle,
    actor: str,
    session: str,
    view_dir: Path,
    view_id: str | None = None,
    branch: str | None = None,
) -> Iterator[Path]:
    """Context manager creating an isolated L3 view and removing it on exit."""
    vp = handle.add_view(
        actor=actor,
        session=session,
        view_dir=view_dir,
        view_id=view_id,
        branch=branch,
    )
    try:
        yield vp
    finally:
        handle.remove_view(vp)


# ---------------------------------------------------------------------------
# High-resolution timers
# ---------------------------------------------------------------------------


def now_ns() -> int:
    """Monotonic timestamp in nanoseconds."""
    return time.monotonic_ns()


def wall_ns() -> int:
    """Wall-clock Unix epoch timestamp in nanoseconds."""
    return time.time_ns()


class Timer:
    """High-resolution monotonic context-manager timer."""

    def __init__(self) -> None:
        self.start_ns: int = 0
        self.end_ns: int = 0

    def __enter__(self) -> Timer:
        self.start_ns = time.monotonic_ns()
        self.end_ns = 0
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.end_ns = time.monotonic_ns()

    @property
    def elapsed_ns(self) -> int:
        end = self.end_ns if self.end_ns else time.monotonic_ns()
        return max(0, end - self.start_ns)

    @property
    def elapsed_ms(self) -> float:
        return self.elapsed_ns / 1_000_000.0

    @property
    def elapsed_s(self) -> float:
        return self.elapsed_ns / 1_000_000_000.0


def measure_ms(fn: Any, *args: Any, **kwargs: Any) -> tuple[float, Any]:
    """Execute `fn(*args, **kwargs)` and return `(elapsed_ms, result)`."""
    with Timer() as t:
        res = fn(*args, **kwargs)
    return t.elapsed_ms, res


# ---------------------------------------------------------------------------
# BLAKE3 helper (b3sum if installed, else pure Python 3.10 stdlib BLAKE3)
# ---------------------------------------------------------------------------

_B3_OUT_LEN = 32
_B3_KEY_LEN = 32
_B3_BLOCK_LEN = 64
_B3_CHUNK_LEN = 1024

_B3_CHUNK_START = 1 << 0
_B3_CHUNK_END = 1 << 1
_B3_PARENT = 1 << 2
_B3_ROOT = 1 << 3

_B3_IV = (
    0x6A09E667,
    0xBB67AE85,
    0x3C6EF372,
    0xA54FF53A,
    0x510E527F,
    0x9B05688C,
    0x1F83D9AB,
    0x5BE0CD19,
)

_B3_MSG_PERMUTATION = (2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8)
_U32 = 0xFFFFFFFF


def _rotr32(x: int, n: int) -> int:
    return ((x >> n) | (x << (32 - n))) & _U32


def _b3_g(state: list[int], a: int, b: int, c: int, d: int, mx: int, my: int) -> None:
    sa = (state[a] + state[b] + mx) & _U32
    sd = _rotr32(state[d] ^ sa, 16)
    sc = (state[c] + sd) & _U32
    sb = _rotr32(state[b] ^ sc, 12)
    sa = (sa + sb + my) & _U32
    sd = _rotr32(sd ^ sa, 8)
    sc = (sc + sd) & _U32
    sb = _rotr32(sb ^ sc, 7)
    state[a], state[b], state[c], state[d] = sa, sb, sc, sd


def _b3_compress(
    chaining_value: Sequence[int],
    block_words: Sequence[int],
    counter: int,
    block_len: int,
    flags: int,
) -> list[int]:
    state = [
        chaining_value[0],
        chaining_value[1],
        chaining_value[2],
        chaining_value[3],
        chaining_value[4],
        chaining_value[5],
        chaining_value[6],
        chaining_value[7],
        _B3_IV[0],
        _B3_IV[1],
        _B3_IV[2],
        _B3_IV[3],
        counter & _U32,
        (counter >> 32) & _U32,
        block_len,
        flags,
    ]
    m = list(block_words)
    for round_idx in range(7):
        _b3_g(state, 0, 4, 8, 12, m[0], m[1])
        _b3_g(state, 1, 5, 9, 13, m[2], m[3])
        _b3_g(state, 2, 6, 10, 14, m[4], m[5])
        _b3_g(state, 3, 7, 11, 15, m[6], m[7])
        _b3_g(state, 0, 5, 10, 15, m[8], m[9])
        _b3_g(state, 1, 6, 11, 12, m[10], m[11])
        _b3_g(state, 2, 7, 8, 13, m[12], m[13])
        _b3_g(state, 3, 4, 9, 14, m[14], m[15])
        if round_idx < 6:
            m = [m[i] for i in _B3_MSG_PERMUTATION]
    for i in range(8):
        state[i] ^= state[i + 8]
        state[i + 8] ^= chaining_value[i]
    return state


def _words_from_le_bytes(buf: bytes) -> list[int]:
    if len(buf) < _B3_BLOCK_LEN:
        buf = buf + b"\x00" * (_B3_BLOCK_LEN - len(buf))
    return list(struct.unpack("<16I", buf[:_B3_BLOCK_LEN]))


class _B3Output:
    __slots__ = ("input_cv", "block_words", "counter", "block_len", "flags")

    def __init__(
        self,
        input_cv: list[int],
        block_words: list[int],
        counter: int,
        block_len: int,
        flags: int,
    ) -> None:
        self.input_cv = input_cv
        self.block_words = block_words
        self.counter = counter
        self.block_len = block_len
        self.flags = flags

    def chaining_value(self) -> list[int]:
        return _b3_compress(
            self.input_cv,
            self.block_words,
            self.counter,
            self.block_len,
            self.flags,
        )[:8]

    def root_bytes(self, out_len: int = _B3_OUT_LEN) -> bytes:
        out = bytearray()
        counter = 0
        while len(out) < out_len:
            words = _b3_compress(
                self.input_cv,
                self.block_words,
                counter,
                self.block_len,
                self.flags | _B3_ROOT,
            )
            for w in words:
                out.extend(struct.pack("<I", w))
            counter += 1
        return bytes(out[:out_len])


class _B3ChunkState:
    __slots__ = (
        "chaining_value",
        "chunk_counter",
        "block",
        "blocks_compressed",
        "flags",
    )

    def __init__(self, key_words: list[int], chunk_counter: int, flags: int) -> None:
        self.chaining_value = list(key_words)
        self.chunk_counter = chunk_counter
        self.block = bytearray()
        self.blocks_compressed = 0
        self.flags = flags

    def len(self) -> int:
        return _B3_BLOCK_LEN * self.blocks_compressed + len(self.block)

    def start_flag(self) -> int:
        return _B3_CHUNK_START if self.blocks_compressed == 0 else 0

    def update(self, data: bytes) -> None:
        view = memoryview(data)
        pos = 0
        while pos < len(view):
            if len(self.block) == _B3_BLOCK_LEN:
                words = _words_from_le_bytes(bytes(self.block))
                self.chaining_value = _b3_compress(
                    self.chaining_value,
                    words,
                    self.chunk_counter,
                    _B3_BLOCK_LEN,
                    self.flags | self.start_flag(),
                )[:8]
                self.blocks_compressed += 1
                self.block.clear()
            take = min(_B3_BLOCK_LEN - len(self.block), len(view) - pos)
            self.block.extend(view[pos : pos + take])
            pos += take

    def output(self) -> _B3Output:
        words = _words_from_le_bytes(bytes(self.block))
        return _B3Output(
            list(self.chaining_value),
            words,
            self.chunk_counter,
            len(self.block),
            self.flags | self.start_flag() | _B3_CHUNK_END,
        )


def _b3_parent_output(
    left_cv: list[int],
    right_cv: list[int],
    key_words: list[int],
    flags: int,
) -> _B3Output:
    return _B3Output(
        list(key_words),
        left_cv + right_cv,
        0,
        _B3_BLOCK_LEN,
        _B3_PARENT | flags,
    )


class _PurePythonBlake3:
    """Streaming pure-Python stdlib BLAKE3 hasher (256-bit default output)."""

    def __init__(self) -> None:
        self._key_words = list(_B3_IV)
        self._flags = 0
        self._chunk = _B3ChunkState(self._key_words, 0, self._flags)
        self._cv_stack: list[list[int]] = []

    def _add_chunk_cv(self, new_cv: list[int], total_chunks: int) -> None:
        while (total_chunks & 1) == 0:
            left_cv = self._cv_stack.pop()
            new_cv = _b3_parent_output(
                left_cv, new_cv, self._key_words, self._flags
            ).chaining_value()
            total_chunks >>= 1
        self._cv_stack.append(new_cv)

    def update(self, data: bytes) -> None:
        view = memoryview(data)
        pos = 0
        while pos < len(view):
            if self._chunk.len() == _B3_CHUNK_LEN:
                chunk_cv = self._chunk.output().chaining_value()
                total_chunks = self._chunk.chunk_counter + 1
                self._add_chunk_cv(chunk_cv, total_chunks)
                self._chunk = _B3ChunkState(self._key_words, total_chunks, self._flags)
            take = min(_B3_CHUNK_LEN - self._chunk.len(), len(view) - pos)
            self._chunk.update(bytes(view[pos : pos + take]))
            pos += take

    def hexdigest(self) -> str:
        output = self._chunk.output()
        for left_cv in reversed(self._cv_stack):
            output = _b3_parent_output(
                left_cv, output.chaining_value(), self._key_words, self._flags
            )
        return output.root_bytes(_B3_OUT_LEN).hex()


_B3SUM_PATH: str | None = shutil.which("b3sum")


def blake3_backend() -> str:
    """Return the active BLAKE3 backend name (`b3sum` or `python-stdlib-blake3`)."""
    return "b3sum" if _B3SUM_PATH else "python-stdlib-blake3"


def blake3_bytes(data: bytes) -> str:
    """Compute lowercase 64-char hex BLAKE3 digest of `data`."""
    if _B3SUM_PATH:
        proc = subprocess.run(
            [_B3SUM_PATH, "--no-names", "-"],
            input=data,
            capture_output=True,
            check=True,
        )
        return proc.stdout.decode("ascii").strip()
    h = _PurePythonBlake3()
    h.update(data)
    return h.hexdigest()


def blake3_file(path: Path) -> str:
    """Compute lowercase 64-char hex BLAKE3 digest of file at `path`."""
    p = Path(path)
    if _B3SUM_PATH:
        proc = subprocess.run(
            [_B3SUM_PATH, "--no-names", str(p)],
            capture_output=True,
            text=True,
            check=True,
        )
        return proc.stdout.strip()
    h = _PurePythonBlake3()
    with open(p, "rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# CSV / JSONL / JSON helpers
# ---------------------------------------------------------------------------


def append_csv_row(
    path: Path, fieldnames: Sequence[str], row: dict[str, Any]
) -> None:
    """Append one row to CSV `path`, writing the header if new/empty."""
    append_csv_rows(path, fieldnames, [row])


def append_csv_rows(
    path: Path, fieldnames: Sequence[str], rows: Iterable[dict[str, Any]]
) -> None:
    """Append rows to CSV `path`, writing the header if new/empty."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    write_header = not p.exists() or p.stat().st_size == 0
    with open(p, "a", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(fieldnames), extrasaction="ignore")
        if write_header:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def write_csv(
    path: Path, fieldnames: Sequence[str], rows: Iterable[dict[str, Any]]
) -> None:
    """Overwrite CSV `path` with header and `rows`."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(fieldnames), extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def append_jsonl(path: Path, record: dict[str, Any]) -> None:
    """Append one JSON object line to `path`."""
    append_jsonl_many(path, [record])


def append_jsonl_many(path: Path, records: Iterable[dict[str, Any]]) -> None:
    """Append JSON object lines to `path`."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, sort_keys=True) + "\n")


def write_jsonl(path: Path, records: Iterable[dict[str, Any]]) -> None:
    """Overwrite JSONL `path` with `records`."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, sort_keys=True) + "\n")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read non-empty JSON lines from `path`."""
    p = Path(path)
    if not p.is_file():
        return []
    items: list[dict[str, Any]] = []
    with open(p, "r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if s:
                items.append(json.loads(s))
    return items


# ---------------------------------------------------------------------------
# Process memory & directory size helpers
# ---------------------------------------------------------------------------


def read_proc_memory(pid: int) -> dict[str, int]:
    """Read `VmHWM`, `VmRSS`, and `VmSize` from `/proc/<pid>/status` (KiB & bytes)."""
    status_path = Path(f"/proc/{pid}/status")
    result = {
        "vm_hwm_kb": 0,
        "vm_rss_kb": 0,
        "vm_size_kb": 0,
        "vm_hwm_bytes": 0,
        "vm_rss_bytes": 0,
        "vm_size_bytes": 0,
    }
    if not status_path.is_file():
        return result
    key_map = {
        "VmHWM:": "vm_hwm",
        "VmRSS:": "vm_rss",
        "VmSize:": "vm_size",
    }
    for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0] in key_map and parts[1].isdigit():
            kb = int(parts[1])
            stem = key_map[parts[0]]
            result[f"{stem}_kb"] = kb
            result[f"{stem}_bytes"] = kb * 1024
    return result


def dir_size_bytes(path: Path) -> tuple[int, int]:
    """Return `(apparent_bytes, disk_bytes)` for `path` using `du` (0, 0 if missing)."""
    p = Path(path)
    if not p.exists():
        return (0, 0)
    apparent_proc = subprocess.run(
        ["du", "-sb", str(p)], capture_output=True, text=True, check=True
    )
    disk_proc = subprocess.run(
        ["du", "-s", "--block-size=1", str(p)],
        capture_output=True,
        text=True,
        check=True,
    )
    apparent = int(apparent_proc.stdout.split()[0])
    disk = int(disk_proc.stdout.split()[0])
    return (apparent, disk)
