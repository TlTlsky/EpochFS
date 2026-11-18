#!/usr/bin/env python3
"""EpochFS deterministic governance, linear-history, documentation, and Cargo CI guard."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any


BUILT_IN_TEST_PATHS = [
    "Cargo.toml",
    "Cargo.lock",
    "AGENTS.md",
    "README.md",
    "crates/epoch-core/Cargo.toml",
    "crates/epoch-fuse/Cargo.toml",
    "crates/epoch-cli/Cargo.toml",
    "crates/epoch-ebpf/Cargo.toml",
    "crates/epoch-core/src/lib.rs",
    "crates/epoch-core/src/schema.sql",
    "crates/epoch-core/src/types.rs",
    "crates/epoch-core/src/traits.rs",
    "crates/epoch-core/src/cas.rs",
    "crates/epoch-core/src/wal_store.rs",
    "crates/epoch-core/src/epoch_dag.rs",
    "crates/epoch-core/src/concurrency.rs",
    "crates/epoch-core/src/recovery.rs",
    "crates/epoch-core/src/restore_fork.rs",
    "crates/epoch-core/src/fault_point.rs",
    "crates/epoch-core/src/readset.rs",
    "crates/epoch-core/src/knowledge.rs",
    "crates/epoch-core/src/security_filter.rs",
    "crates/epoch-fuse/src/lib.rs",
    "crates/epoch-ebpf/src/lib.rs",
    "crates/epoch-cli/src/main.rs",
    "crates/epoch-cli/src/cli_args.rs",
    "crates/epoch-cli/src/cmd_mount.rs",
    "crates/epoch-cli/src/cmd_checkpoint.rs",
    "crates/epoch-cli/src/cmd_restore.rs",
    "crates/epoch-cli/src/cmd_fork.rs",
    "crates/epoch-cli/src/cmd_gc.rs",
    "crates/epoch-cli/src/cmd_run.rs",
    "crates/epoch-cli/src/cmd_history.rs",
    "crates/epoch-cli/src/cmd_diff.rs",
    "crates/epoch-cli/src/cmd_audit.rs",
    "crates/epoch-cli/src/cmd_knowledge.rs",
    "fixtures/handover_trace_v1.jsonl",
    ".github/zone_ownership.json",
    ".github/workflows/ci.yml",
    ".github/scripts/ci_guard.py",
    "docs/00_PROPOSAL_MASTER.md",
    "docs/01_VFS_AND_ATTRIBUTION.md",
    "docs/02_STORAGE_VERSIONING_CONCURRENCY.md",
    "docs/03_READSET_KNOWLEDGE_SECURITY.md",
    "docs/04_BENCHMARK_AND_DELIVERY_PLAN.md",
    "docs/05_TEAM_AND_GITHUB_WORKFLOW.md",
    "docs/notes_a/dev_log.md",
    "docs/notes_b/dev_log.md",
    "scripts/run_benchmarks.sh",
    "benches/workload.rs",
    "viewer/index.html",
    "unclassified/scratch.txt",
]

SUPPORTED_MERMAID_HEADERS = (
    "flowchart TD",
    "flowchart LR",
    "flowchart TB",
    "flowchart RL",
    "flowchart BT",
    "graph TD",
    "graph LR",
    "graph TB",
    "graph RL",
    "graph BT",
    "sequenceDiagram",
    "stateDiagram-v2",
    "stateDiagram",
    "classDiagram",
    "erDiagram",
    "xychart-beta",
)

FORBIDDEN_PLACEHOLDER_PATTERNS = (
    re.compile(r"\b(?:TODO|TBD|FIXME)\b"),
    re.compile(r"\[待补充\]"),
)

HTML_TAG_PATTERN = re.compile(
    r"</?(?:br|b|i|u|s|p|div|span|code|pre|font|strong|em|sub|sup|a|hr|img|table|tr|td|th|ul|ol|li|small|big|center)\b[^>\n]*>",
    re.IGNORECASE,
)

NODE_SHAPE_DELIMS = (
    ("([", "])"),
    ("((", "))"),
    ("[[", "]]"),
    ("{{", "}}"),
    ("[/", "/]"),
    ("[\\", "\\]"),
    ("[", "]"),
    ("(", ")"),
    ("{", "}"),
)

SPECIAL_LABEL_CHARS = set("()/:[]")


class GuardFailure(Exception):
    """Typed failure carrying deterministic exit code."""

    def __init__(self, message: str, exit_code: int = 1) -> None:
        super().__init__(message)
        self.message = message
        self.exit_code = exit_code


@dataclass(frozen=True)
class ZoneConfig:
    owners_a: frozenset[str]
    owners_b: frozenset[str]
    contract_patterns: tuple[tuple[str, re.Pattern[str]], ...]
    zone_a_patterns: tuple[tuple[str, re.Pattern[str]], ...]
    zone_b_patterns: tuple[tuple[str, re.Pattern[str]], ...]


@dataclass(frozen=True)
class FileChange:
    status: str
    paths: tuple[str, ...]
    is_rename_or_copy: bool


def normalize_rel_path(raw: str) -> str:
    path = raw.replace("\\", "/").strip()
    while path.startswith("./"):
        path = path[2:]
    return path


def _compile_segment(seg: str) -> str:
    out: list[str] = []
    for ch in seg:
        if ch == "*":
            out.append("[^/]*")
        elif ch == "?":
            out.append("[^/]")
        else:
            out.append(re.escape(ch))
    return "".join(out)


def compile_glob(pattern: str) -> re.Pattern[str]:
    norm = normalize_rel_path(pattern)
    if not norm:
        raise GuardFailure(f"CONFIG_ERROR: empty path pattern in zone_ownership.json")
    segs = norm.split("/")
    if segs == ["**"]:
        return re.compile(r"^.+$")
    regex_parts: list[str] = ["^"]
    idx = 0
    while idx < len(segs):
        seg = segs[idx]
        if seg == "**":
            if idx == 0:
                regex_parts.append("(?:.+/)?")
            elif idx == len(segs) - 1:
                regex_parts.append("/.+")
            else:
                regex_parts.append("/(?:.+/)?")
        else:
            if idx > 0 and segs[idx - 1] != "**":
                regex_parts.append("/")
            regex_parts.append(_compile_segment(seg))
        idx += 1
    regex_parts.append("$")
    return re.compile("".join(regex_parts))


def synthesize_probe_paths(patterns: list[str]) -> list[str]:
    probes: list[str] = []
    for pat in patterns:
        norm = normalize_rel_path(pat)
        segs = norm.split("/")
        concrete_one: list[str] = []
        concrete_two: list[str] = []
        for seg in segs:
            if seg == "**":
                concrete_one.append("sample.rs")
                concrete_two.extend(["nested", "sample.rs"])
            else:
                concrete_one.append(seg.replace("*", "sample").replace("?", "x"))
                concrete_two.append(seg.replace("*", "sample").replace("?", "x"))
        probes.append("/".join(concrete_one))
        probes.append("/".join(concrete_two))
    return probes


def run_git(repo_root: Path, args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["git", "-C", str(repo_root), *args],
        text=True,
        capture_output=True,
    )
    if check and proc.returncode != 0:
        raise GuardFailure(
            f"GIT_COMMAND_ERROR: git {' '.join(args)} failed ({proc.returncode}): {proc.stderr.strip()}",
            exit_code=1,
        )
    return proc


def detect_repo_root() -> Path:
    proc = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        text=True,
        capture_output=True,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        return Path(proc.stdout.strip()).resolve()
    return Path.cwd().resolve()


def resolve_config_path(repo_root: Path, explicit: str | None) -> Path:
    if explicit:
        p = Path(explicit)
        return p if p.is_absolute() else (Path.cwd() / p).resolve()
    repo_cfg = repo_root / ".github" / "zone_ownership.json"
    if repo_cfg.is_file():
        return repo_cfg
    script_cfg = Path(__file__).resolve().parent.parent / "zone_ownership.json"
    return script_cfg


def load_zone_config(config_path: Path) -> tuple[ZoneConfig, list[str]]:
    if not config_path.is_file():
        raise GuardFailure(f"CONFIG_ERROR: zone ownership config not found at {config_path}", exit_code=1)
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise GuardFailure(f"CONFIG_ERROR: failed to parse {config_path}: {exc}", exit_code=1) from exc

    if not isinstance(raw, dict):
        raise GuardFailure("CONFIG_ERROR: root JSON value must be an object", exit_code=1)

    for key in ("owners", "contract_zone", "zone_a", "zone_b"):
        if key not in raw:
            raise GuardFailure(f"CONFIG_ERROR: missing required key '{key}'", exit_code=1)

    owners = raw["owners"]
    if not isinstance(owners, dict):
        raise GuardFailure("CONFIG_ERROR: 'owners' must be an object", exit_code=1)

    parsed_owners: dict[str, frozenset[str]] = {}
    for zkey in ("zone_a", "zone_b"):
        val = owners.get(zkey)
        if not isinstance(val, list) or not val or not all(isinstance(x, str) and x.strip() for x in val):
            raise GuardFailure(f"CONFIG_ERROR: owners.{zkey} must be a non-empty list of strings", exit_code=1)
        parsed_owners[zkey] = frozenset(x.strip().lower() for x in val)

    compiled: dict[str, tuple[tuple[str, re.Pattern[str]], ...]] = {}
    all_raw_patterns: list[str] = []
    for zkey in ("contract_zone", "zone_a", "zone_b"):
        items = raw[zkey]
        if not isinstance(items, list) or not items or not all(isinstance(x, str) and x.strip() for x in items):
            raise GuardFailure(f"CONFIG_ERROR: '{zkey}' must be a non-empty list of path patterns", exit_code=1)
        compiled[zkey] = tuple((p, compile_glob(p)) for p in items)
        if zkey in ("zone_a", "zone_b"):
            all_raw_patterns.extend(items)

    cfg = ZoneConfig(
        owners_a=parsed_owners["zone_a"],
        owners_b=parsed_owners["zone_b"],
        contract_patterns=compiled["contract_zone"],
        zone_a_patterns=compiled["zone_a"],
        zone_b_patterns=compiled["zone_b"],
    )
    return cfg, synthesize_probe_paths(all_raw_patterns)


def matches_any(path: str, patterns: tuple[tuple[str, re.Pattern[str]], ...]) -> str | None:
    for raw_pat, regex in patterns:
        if regex.match(path):
            return raw_pat
    return None


def classify_path(path: str, cfg: ZoneConfig) -> str:
    norm = normalize_rel_path(path)
    if matches_any(norm, cfg.contract_patterns) is not None:
        return "contract_zone"
    hit_a = matches_any(norm, cfg.zone_a_patterns)
    hit_b = matches_any(norm, cfg.zone_b_patterns)
    if hit_a is not None and hit_b is not None:
        raise GuardFailure(
            f"CONFIG_OVERLAP_ERROR: path '{norm}' matches both zone_a ('{hit_a}') and zone_b ('{hit_b}')",
            exit_code=1,
        )
    if hit_a is not None:
        return "zone_a"
    if hit_b is not None:
        return "zone_b"
    return "unclassified"


def run_check_config(repo_root: Path, cfg: ZoneConfig, probe_paths: list[str]) -> None:
    tracked: list[str] = []
    ls_proc = run_git(repo_root, ["ls-files"], check=False)
    if ls_proc.returncode == 0:
        tracked = [line for line in ls_proc.stdout.splitlines() if line.strip()]

    candidates = list(dict.fromkeys([*BUILT_IN_TEST_PATHS, *probe_paths, *tracked]))
    for rel_path in candidates:
        classify_path(rel_path, cfg)

    print(
        f"[config] OK: validated zone_ownership.json ({len(candidates)} paths checked, "
        "0 zone_a/zone_b overlaps, priority contract_zone > zone_a/zone_b > unclassified)."
    )


def resolve_actor(repo_root: Path, explicit_actor: str | None) -> str | None:
    if explicit_actor and explicit_actor.strip():
        return explicit_actor.strip()
    env_actor = os.environ.get("EPOCH_DEV_ACTOR", "").strip()
    if env_actor:
        return env_actor
    gh_actor = os.environ.get("GITHUB_ACTOR", "").strip()
    if gh_actor:
        return gh_actor
    git_user = run_git(repo_root, ["config", "user.name"], check=False)
    if git_user.returncode == 0 and git_user.stdout.strip():
        return git_user.stdout.strip()
    return None


def actor_zone(actor: str | None, cfg: ZoneConfig) -> str | None:
    if not actor:
        return None
    low = actor.lower()
    in_a = low in cfg.owners_a
    in_b = low in cfg.owners_b
    if in_a and in_b:
        raise GuardFailure(f"CONFIG_ERROR: actor '{actor}' appears in both zone_a and zone_b owners", exit_code=1)
    if in_a:
        return "zone_a"
    if in_b:
        return "zone_b"
    return None


def is_zero_oid(oid: str) -> bool:
    return bool(oid) and set(oid) == {"0"}


def check_fast_forward_and_linear(
    repo_root: Path,
    before_oid: str,
    after_oid: str,
    *,
    error_prefix: str,
) -> list[str]:
    if not is_zero_oid(before_oid):
        ff_proc = run_git(repo_root, ["merge-base", "--is-ancestor", before_oid, after_oid], check=False)
        if ff_proc.returncode != 0:
            raise GuardFailure(
                f"{error_prefix}: non-fast-forward update on refs/heads/main ({before_oid[:12]} -> {after_oid[:12]})",
                exit_code=1,
            )
        rev_range = f"{before_oid}..{after_oid}"
    else:
        rev_range = after_oid

    merges_proc = run_git(repo_root, ["rev-list", "--min-parents=2", rev_range])
    merges = [line.strip() for line in merges_proc.stdout.splitlines() if line.strip()]
    if merges:
        raise GuardFailure(
            f"{error_prefix}: merge commit(s) forbidden by linear-history policy on main: {', '.join(m[:12] for m in merges)}",
            exit_code=1,
        )

    commits_proc = run_git(repo_root, ["rev-list", "--reverse", rev_range])
    return [line.strip() for line in commits_proc.stdout.splitlines() if line.strip()]


def extract_commit_changes(repo_root: Path, sha: str) -> list[FileChange]:
    proc = subprocess.run(
        [
            "git",
            "-C",
            str(repo_root),
            "diff-tree",
            "--root",
            "--no-commit-id",
            "--name-status",
            "-r",
            "-M",
            "-z",
            sha,
        ],
        capture_output=True,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise GuardFailure(f"GIT_COMMAND_ERROR: diff-tree failed for {sha}: {err}", exit_code=1)

    raw_bytes = proc.stdout
    if not raw_bytes:
        return []

    tokens = [t.decode("utf-8", errors="surrogateescape") for t in raw_bytes.split(b"\x00")]
    if tokens and tokens[-1] == "":
        tokens.pop()

    changes: list[FileChange] = []
    idx = 0
    while idx < len(tokens):
        status = tokens[idx]
        idx += 1
        if status.startswith(("R", "C")):
            if idx + 1 >= len(tokens):
                raise GuardFailure(f"GIT_PARSE_ERROR: truncated rename/copy record in {sha}", exit_code=1)
            old_path = normalize_rel_path(tokens[idx])
            new_path = normalize_rel_path(tokens[idx + 1])
            idx += 2
            changes.append(FileChange(status=status, paths=(old_path, new_path), is_rename_or_copy=True))
        else:
            if idx >= len(tokens):
                raise GuardFailure(f"GIT_PARSE_ERROR: truncated status record '{status}' in {sha}", exit_code=1)
            path = normalize_rel_path(tokens[idx])
            idx += 1
            changes.append(FileChange(status=status, paths=(path,), is_rename_or_copy=False))
    return changes


def evaluate_commit_ownership(
    repo_root: Path,
    sha: str,
    cfg: ZoneConfig,
    owned_zone: str | None,
) -> tuple[bool, list[str]]:
    """Return (is_strictly_self_exclusive, violation_reasons)."""
    changes = extract_commit_changes(repo_root, sha)
    reasons: list[str] = []
    touched_zones: set[str] = set()

    for ch in changes:
        zones_for_change: list[str] = []
        for p in ch.paths:
            z = classify_path(p, cfg)
            zones_for_change.append(z)
            touched_zones.add(z)
            if z == "contract_zone":
                reasons.append(f"{sha[:12]}: touches contract_zone path '{p}'")
            elif z == "unclassified":
                reasons.append(f"{sha[:12]}: touches unclassified path '{p}'")
            elif owned_zone is None:
                reasons.append(f"{sha[:12]}: unknown actor cannot direct-push '{p}' ({z})")
            elif z != owned_zone:
                reasons.append(f"{sha[:12]}: actor owns {owned_zone} but touched {z} path '{p}'")

        if ch.is_rename_or_copy and len(ch.paths) == 2 and zones_for_change[0] != zones_for_change[1]:
            reasons.append(
                f"{sha[:12]}: cross-zone {ch.status} '{ch.paths[0]}' ({zones_for_change[0]}) -> "
                f"'{ch.paths[1]}' ({zones_for_change[1]})"
            )

    if "zone_a" in touched_zones and "zone_b" in touched_zones:
        reasons.append(f"{sha[:12]}: mixes zone_a and zone_b paths in the same commit")

    if owned_zone is None:
        reasons.append(f"{sha[:12]}: unknown pusher identity")

    is_self_exclusive = len(reasons) == 0 and (not touched_zones or touched_zones == {owned_zone})
    return is_self_exclusive, reasons


def run_pre_push(repo_root: Path, cfg: ZoneConfig, explicit_actor: str | None) -> None:
    lines = [line.strip() for line in sys.stdin.read().splitlines() if line.strip()]
    if not lines:
        print("[pre-push] No refs on stdin; nothing to check.")
        return

    actor = resolve_actor(repo_root, explicit_actor)
    owned_zone = actor_zone(actor, cfg)

    checked_main = False
    for line in lines:
        parts = line.split()
        if len(parts) != 4:
            raise GuardFailure(f"PRE_PUSH_PROTOCOL_ERROR: expected 4 fields, got '{line}'", exit_code=1)
        _local_ref, local_oid, remote_ref, remote_oid = parts

        if remote_ref != "refs/heads/main":
            print(f"[pre-push] Allowing non-main target ref: {remote_ref}")
            continue

        checked_main = True
        if is_zero_oid(local_oid):
            raise GuardFailure("PRE_PUSH_VIOLATION: deleting refs/heads/main is forbidden.", exit_code=1)

        if not actor or owned_zone is None:
            raise GuardFailure(
                f"PRE_PUSH_VIOLATION: unknown actor '{actor or '<unset>'}' is not authorized to direct-push to main. "
                "Configure git user.name / EPOCH_DEV_ACTOR or push a feature/contract branch PR.",
                exit_code=1,
            )

        commits = check_fast_forward_and_linear(
            repo_root,
            remote_oid,
            local_oid,
            error_prefix="LINEAR_HISTORY_VIOLATION",
        )

        push_zones: set[str] = set()
        for sha in commits:
            is_self_ok, reasons = evaluate_commit_ownership(repo_root, sha, cfg, owned_zone)
            for ch in extract_commit_changes(repo_root, sha):
                for p in ch.paths:
                    push_zones.add(classify_path(p, cfg))
            if not is_self_ok:
                detail = "; ".join(dict.fromkeys(reasons))
                raise GuardFailure(
                    f"PRE_PUSH_VIOLATION: direct push to main blocked ({detail}). "
                    "Push to a short-lived branch (e.g. contract/* or feat/*) and open a PR for peer Squash Merge.",
                    exit_code=1,
                )

        if "zone_a" in push_zones and "zone_b" in push_zones:
            raise GuardFailure(
                "PRE_PUSH_VIOLATION: push mixes zone_a and zone_b across commits. Use a PR instead.",
                exit_code=1,
            )

        print(
            f"[pre-push] OK: {len(commits)} linear commit(s) by '{actor}' ({owned_zone}) "
            "approved for direct push to refs/heads/main."
        )

    if not checked_main:
        print("[pre-push] OK: no refs/heads/main updates in push.")


def run_pr_mode(repo_root: Path, cfg: ZoneConfig, probe_paths: list[str]) -> None:
    run_check_config(repo_root, cfg, probe_paths)

    base_ref = os.environ.get("GITHUB_BASE_REF", "").strip()
    changed_paths: list[str] = []
    if base_ref:
        verify = run_git(repo_root, ["rev-parse", "--verify", f"origin/{base_ref}"], check=False)
        if verify.returncode == 0:
            diff_proc = run_git(repo_root, ["diff", "--name-only", f"origin/{base_ref}...HEAD"], check=False)
            if diff_proc.returncode == 0:
                changed_paths = [normalize_rel_path(x) for x in diff_proc.stdout.splitlines() if x.strip()]
    if not changed_paths:
        show_proc = run_git(repo_root, ["diff-tree", "--root", "--no-commit-id", "--name-only", "-r", "HEAD"], check=False)
        if show_proc.returncode == 0:
            changed_paths = [normalize_rel_path(x) for x in show_proc.stdout.splitlines() if x.strip()]

    summary: dict[str, int] = {"contract_zone": 0, "zone_a": 0, "zone_b": 0, "unclassified": 0}
    for p in changed_paths:
        summary[classify_path(p, cfg)] += 1

    print(
        "[pr] Zone summary: "
        f"contract_zone={summary['contract_zone']}, zone_a={summary['zone_a']}, "
        f"zone_b={summary['zone_b']}, unclassified={summary['unclassified']}"
    )
    if summary["contract_zone"] > 0 or summary["unclassified"] > 0 or (summary["zone_a"] > 0 and summary["zone_b"] > 0):
        print(
            "[pr] NOTICE: PR touches contract_zone, unclassified, or cross-zone files. "
            "Peer review approval from the other team member on the latest commit is required before Squash Merge."
        )


def github_api_get_json(url: str) -> Any:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "EpochFS-CI-Guard",
    }
    token = os.environ.get("GITHUB_TOKEN", "").strip() or os.environ.get("GH_TOKEN", "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            if resp.status < 200 or resp.status >= 300:
                raise GuardFailure(
                    f"VERIFICATION_API_ERROR: GitHub API returned HTTP {resp.status} for {url}",
                    exit_code=2,
                )
            body = resp.read().decode("utf-8")
            return json.loads(body)
    except urllib.error.HTTPError as exc:
        raise GuardFailure(
            f"VERIFICATION_API_ERROR: HTTP {exc.code} calling {url}: {exc.reason}",
            exit_code=2,
        ) from exc
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        raise GuardFailure(
            f"VERIFICATION_API_ERROR: failed querying {url}: {exc}",
            exit_code=2,
        ) from exc


def fetch_associated_prs(
    sha: str,
    repo: str | None,
    associated_prs_json: Path | None,
) -> list[dict[str, Any]]:
    if associated_prs_json is not None:
        if not associated_prs_json.is_file():
            raise GuardFailure(
                f"VERIFICATION_API_ERROR: mock PR JSON file not found: {associated_prs_json}",
                exit_code=2,
            )
        try:
            payload = json.loads(associated_prs_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise GuardFailure(
                f"VERIFICATION_API_ERROR: invalid JSON in {associated_prs_json}: {exc}",
                exit_code=2,
            ) from exc

        if not isinstance(payload, dict):
            raise GuardFailure("VERIFICATION_API_ERROR: associated-prs-json must be a JSON object", exit_code=2)
        if "error" in payload and payload["error"]:
            raise GuardFailure(f"VERIFICATION_API_ERROR: {payload['error']}", exit_code=2)

        prs = payload.get(sha, [])
        if not isinstance(prs, list):
            raise GuardFailure(f"VERIFICATION_API_ERROR: expected PR list for commit {sha}", exit_code=2)
        return [p for p in prs if isinstance(p, dict)]

    if not repo:
        raise GuardFailure(
            "VERIFICATION_API_ERROR: --repo (or GITHUB_REPOSITORY) is required for live GitHub API PR verification",
            exit_code=2,
        )
    url = f"https://api.github.com/repos/{repo}/commits/{sha}/pulls"
    data = github_api_get_json(url)
    if not isinstance(data, list):
        raise GuardFailure(f"VERIFICATION_API_ERROR: unexpected GitHub API response type for {sha}", exit_code=2)
    return [p for p in data if isinstance(p, dict)]


def verify_peer_approval(
    pr: dict[str, Any],
    repo: str | None,
    actor: str | None,
    offline_mode: bool,
) -> bool:
    author = ""
    user_obj = pr.get("user")
    if isinstance(user_obj, dict):
        author = str(user_obj.get("login") or "").strip().lower()
    if not author and actor:
        author = actor.strip().lower()

    if "approved_by" in pr:
        approvers = pr.get("approved_by")
        if not isinstance(approvers, list):
            return False
        return any(
            isinstance(a, str) and a.strip() and a.strip().lower() != author
            for a in approvers
        )

    if offline_mode:
        return False

    pr_num = pr.get("number")
    if not repo or pr_num is None:
        raise GuardFailure(
            "VERIFICATION_API_ERROR: cannot verify peer approval without repo and PR number",
            exit_code=2,
        )
    reviews = github_api_get_json(f"https://api.github.com/repos/{repo}/pulls/{pr_num}/reviews")
    if not isinstance(reviews, list):
        raise GuardFailure("VERIFICATION_API_ERROR: unexpected reviews response format", exit_code=2)

    latest_state_by_user: dict[str, str] = {}
    for rev in reviews:
        if not isinstance(rev, dict):
            continue
        r_user = (rev.get("user") or {}).get("login")
        state = rev.get("state")
        if isinstance(r_user, str) and r_user.strip() and isinstance(state, str):
            u_low = r_user.strip().lower()
            if u_low != author and state.upper() in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED"):
                latest_state_by_user[u_low] = state.upper()
    return any(st == "APPROVED" for st in latest_state_by_user.values())


def run_main_push(
    repo_root: Path,
    cfg: ZoneConfig,
    before_oid: str | None,
    after_oid: str | None,
    explicit_actor: str | None,
    repo: str | None,
    associated_prs_json: Path | None,
    require_peer_approval: bool,
) -> None:
    if not before_oid or not after_oid:
        raise GuardFailure("POLICY_VIOLATION: --mode main-push requires --before and --after", exit_code=1)

    if is_zero_oid(after_oid):
        raise GuardFailure("POLICY_VIOLATION: deleting refs/heads/main is forbidden", exit_code=1)

    if before_oid == after_oid:
        print("[main-push] No new commits (before == after); OK.")
        return

    commits = check_fast_forward_and_linear(
        repo_root,
        before_oid,
        after_oid,
        error_prefix="POLICY_VIOLATION",
    )

    actor = resolve_actor(repo_root, explicit_actor)
    owned_zone = actor_zone(actor, cfg)
    effective_repo = (repo or os.environ.get("GITHUB_REPOSITORY", "")).strip() or None

    for sha in commits:
        is_self_ok, reasons = evaluate_commit_ownership(repo_root, sha, cfg, owned_zone)
        if is_self_ok:
            print(f"[main-push] {sha[:12]}: self-exclusive {owned_zone} change by '{actor}'; OK.")
            continue

        prs = fetch_associated_prs(sha, effective_repo, associated_prs_json)
        valid_pr: dict[str, Any] | None = None
        for pr in prs:
            merged_at = pr.get("merged_at")
            base_ref = (pr.get("base") or {}).get("ref") if isinstance(pr.get("base"), dict) else None
            merge_sha = pr.get("merge_commit_sha")
            if merged_at is not None and base_ref == "main" and merge_sha == sha:
                if require_peer_approval:
                    if not verify_peer_approval(
                        pr,
                        effective_repo,
                        actor,
                        offline_mode=associated_prs_json is not None,
                    ):
                        continue
                valid_pr = pr
                break

        if valid_pr is None:
            detail = "; ".join(dict.fromkeys(reasons))
            raise GuardFailure(
                f"POLICY_VIOLATION: commit {sha} requires a merged PR targeting main with merge_commit_sha=={sha}"
                f"{' and peer approval' if require_peer_approval else ''} ({detail}).",
                exit_code=1,
            )

        pr_number = valid_pr.get("number", "?")
        print(f"[main-push] {sha[:12]}: verified via merged PR #{pr_number} -> main; OK.")

    print(f"[main-push] OK: all {len(commits)} linear commit(s) passed main governance patrol.")


def _validate_mermaid_flowchart_line(line: str, filepath: str, line_no: int, errors: list[str]) -> None:
    stripped = line.strip()
    if not stripped or stripped.startswith("%%"):
        return
    if re.match(r"^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|end)\b", stripped):
        return

    if stripped.startswith("subgraph "):
        rest = stripped[len("subgraph ") :].strip()
        if "[" in rest:
            pass  # Fall through to bracket inspection below
        else:
            if not (rest.startswith('"') and rest.endswith('"')):
                if any(ch in rest for ch in SPECIAL_LABEL_CHARS):
                    errors.append(
                        f"{filepath}:{line_no}: unquoted subgraph title containing special chars: {stripped}"
                    )
            return

    pos = 0
    n = len(line)
    while pos < n:
        ch = line[pos]
        # Skip double-quoted literals
        if ch == '"':
            pos += 1
            while pos < n:
                if line[pos] == "\\" and pos + 1 < n:
                    pos += 2
                    continue
                if line[pos] == '"':
                    pos += 1
                    break
                pos += 1
            continue

        # Skip edge labels |...|
        if ch == "|":
            end_bar = line.find("|", pos + 1)
            if end_bar != -1:
                pos = end_bar + 1
                continue

        # Check for node ID followed by opening delimiter
        if ch.isalnum() or ch in ("_", "-"):
            id_start = pos
            while pos < n and (line[pos].isalnum() or line[pos] in ("_", "-", ".")):
                pos += 1
            matched_delim: tuple[str, str] | None = None
            for open_d, close_d in NODE_SHAPE_DELIMS:
                if line.startswith(open_d, pos):
                    matched_delim = (open_d, close_d)
                    break
            if matched_delim is not None:
                open_d, close_d = matched_delim
                inner_start = pos + len(open_d)
                # Quoted node label: ID["..."]
                if inner_start < n and line[inner_start] == '"':
                    q_pos = inner_start + 1
                    while q_pos < n:
                        if line[q_pos] == "\\" and q_pos + 1 < n:
                            q_pos += 2
                            continue
                        if line[q_pos] == '"':
                            q_pos += 1
                            break
                        q_pos += 1
                    if line.startswith(close_d, q_pos):
                        pos = q_pos + len(close_d)
                        continue
                # Unquoted node label: read until closing delimiter
                close_idx = line.find(close_d, inner_start)
                if close_idx != -1:
                    inner_text = line[inner_start:close_idx]
                    if any(sc in inner_text for sc in SPECIAL_LABEL_CHARS):
                        errors.append(
                            f"{filepath}:{line_no}: Mermaid node '{line[id_start:pos]}' label contains special chars "
                            f"without double quotes: {open_d}{inner_text}{close_d}"
                        )
                    pos = close_idx + len(close_d)
                    continue
            continue

        pos += 1


def check_mermaid_block(block_lines: list[tuple[int, str]], filepath: str, errors: list[str]) -> None:
    non_empty = [(ln, txt) for ln, txt in block_lines if txt.strip() and not txt.strip().startswith("%%")]
    if not non_empty:
        errors.append(f"{filepath}:{block_lines[0][0] if block_lines else 1}: empty mermaid block")
        return

    header_line_no, header_raw = non_empty[0]
    header = header_raw.strip()
    if not any(header == h or header.startswith(h + " ") for h in SUPPORTED_MERMAID_HEADERS):
        errors.append(f"{filepath}:{header_line_no}: unsupported Mermaid diagram header '{header}'")

    is_flowchart = header.startswith("flowchart") or header.startswith("graph")
    subgraph_depth = 0

    for line_no, line in block_lines:
        if HTML_TAG_PATTERN.search(line):
            errors.append(f"{filepath}:{line_no}: forbidden HTML tag in Mermaid block: {line.strip()}")

        stripped = line.strip()
        if is_flowchart:
            if re.match(r"^subgraph\b", stripped):
                subgraph_depth += 1
            elif re.match(r"^end\s*$", stripped):
                subgraph_depth -= 1
                if subgraph_depth < 0:
                    errors.append(f"{filepath}:{line_no}: unmatched 'end' in Mermaid flowchart")
            _validate_mermaid_flowchart_line(line, filepath, line_no, errors)

    if is_flowchart and subgraph_depth != 0:
        errors.append(
            f"{filepath}:{header_line_no}: unbalanced Mermaid subgraph/end blocks (remaining depth={subgraph_depth})"
        )


def run_check_docs(repo_root: Path) -> None:
    ls_proc = run_git(repo_root, ["ls-files", "*.md"])
    md_files = [line.strip() for line in ls_proc.stdout.splitlines() if line.strip()]

    errors: list[str] = []
    checked_count = 0
    fence_re = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")

    for rel_path in md_files:
        full_path = repo_root / rel_path
        if not full_path.is_file():
            continue
        checked_count += 1
        lines = full_path.read_text(encoding="utf-8").splitlines()

        open_fence_char: str | None = None
        open_fence_len = 0
        open_fence_line = 0
        in_mermaid = False
        mermaid_lines: list[tuple[int, str]] = []

        for idx, line in enumerate(lines, start=1):
            for pat in FORBIDDEN_PLACEHOLDER_PATTERNS:
                m = pat.search(line)
                if m:
                    errors.append(f"{rel_path}:{idx}: forbidden placeholder '{m.group(0)}'")

            fm = fence_re.match(line)
            if fm:
                fence_str, info = fm.group(1), fm.group(2).strip()
                f_char, f_len = fence_str[0], len(fence_str)
                if open_fence_char is None:
                    open_fence_char = f_char
                    open_fence_len = f_len
                    open_fence_line = idx
                    if info.lower() == "mermaid" and f_char == "`" and f_len == 3:
                        in_mermaid = True
                        mermaid_lines = []
                    else:
                        in_mermaid = False
                    continue
                if f_char == open_fence_char and f_len >= open_fence_len and not info:
                    if in_mermaid:
                        check_mermaid_block(mermaid_lines, rel_path, errors)
                    open_fence_char = None
                    open_fence_len = 0
                    in_mermaid = False
                    mermaid_lines = []
                    continue

            if in_mermaid:
                mermaid_lines.append((idx, line))

        if open_fence_char is not None:
            errors.append(
                f"{rel_path}:{open_fence_line}: unclosed fenced code block ('{open_fence_char * open_fence_len}')"
            )

    if errors:
        detail = "\n".join(f"  - {e}" for e in errors)
        raise GuardFailure(f"DOCS_L1_VIOLATION:\n{detail}", exit_code=1)

    print(f"[docs] OK: validated {checked_count} tracked Markdown file(s) (fences, placeholders, Mermaid).")


def run_check_cargo(repo_root: Path) -> None:
    cargo_toml = repo_root / "Cargo.toml"
    if not cargo_toml.is_file():
        print(f"[cargo] Cargo.toml not found at {repo_root}; skipping Cargo checks.")
        return

    commands = [
        ["cargo", "fmt", "--all", "--", "--check"],
        ["cargo", "clippy", "--workspace", "--all-targets", "--", "-D", "warnings"],
        ["cargo", "test", "--workspace"],
    ]
    for cmd in commands:
        print(f"[cargo] Running: {' '.join(cmd)}")
        try:
            proc = subprocess.run(cmd, cwd=str(repo_root))
        except FileNotFoundError as exc:
            raise GuardFailure(f"CARGO_ERROR: cargo executable not found: {exc}", exit_code=1) from exc
        if proc.returncode != 0:
            raise GuardFailure(
                f"CARGO_CHECK_FAILED: command '{' '.join(cmd)}' exited with code {proc.returncode}",
                exit_code=proc.returncode,
            )

    print("[cargo] OK: fmt, clippy, and workspace tests all passed.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="EpochFS governance, linear history, docs, and Cargo CI guard.")
    parser.add_argument("--config", help="Path to zone_ownership.json")
    parser.add_argument("--check-config", action="store_true", help="Validate zone_ownership.json and exclusivity")
    parser.add_argument(
        "--mode",
        choices=("pre-push", "pr", "main-push"),
        help="Execution mode for GitHub/local push governance",
    )
    parser.add_argument("--actor", help="Actor GitHub login (overrides EPOCH_DEV_ACTOR / git config user.name)")
    parser.add_argument("--before", help="Base commit OID for --mode main-push")
    parser.add_argument("--after", help="Head commit OID for --mode main-push")
    parser.add_argument("--repo", help="GitHub owner/repo for --mode main-push API lookups")
    parser.add_argument("--associated-prs-json", help="Offline JSON file mapping sha -> PR list (for testing)")
    parser.add_argument(
        "--require-peer-approval",
        action="store_true",
        help="Require non-author approval on associated PR in --mode main-push",
    )
    parser.add_argument("--check-docs", action="store_true", help="Run L1 checks on tracked Markdown files")
    parser.add_argument("--check-cargo", action="store_true", help="Run Cargo fmt/clippy/test if Cargo.toml exists")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if not (args.check_config or args.mode or args.check_docs or args.check_cargo):
        parser.error("specify at least one of --check-config, --mode, --check-docs, or --check-cargo")

    repo_root = detect_repo_root()

    try:
        need_config = args.check_config or args.mode is not None
        cfg: ZoneConfig | None = None
        probe_paths: list[str] = []
        if need_config:
            cfg_path = resolve_config_path(repo_root, args.config)
            cfg, probe_paths = load_zone_config(cfg_path)

        if args.check_config:
            assert cfg is not None
            run_check_config(repo_root, cfg, probe_paths)

        if args.mode == "pre-push":
            assert cfg is not None
            run_pre_push(repo_root, cfg, args.actor)
        elif args.mode == "pr":
            assert cfg is not None
            run_pr_mode(repo_root, cfg, probe_paths)
        elif args.mode == "main-push":
            assert cfg is not None
            mock_json = Path(args.associated_prs_json).resolve() if args.associated_prs_json else None
            run_main_push(
                repo_root,
                cfg,
                args.before,
                args.after,
                args.actor,
                args.repo,
                mock_json,
                args.require_peer_approval,
            )

        if args.check_docs:
            run_check_docs(repo_root)

        if args.check_cargo:
            run_check_cargo(repo_root)

    except GuardFailure as exc:
        print(exc.message, file=sys.stderr)
        return exc.exit_code

    return 0


if __name__ == "__main__":
    sys.exit(main())
