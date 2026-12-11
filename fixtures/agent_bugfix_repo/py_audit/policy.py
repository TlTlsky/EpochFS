"""Threshold and ignore-rule classification helpers."""

from fnmatch import fnmatch
from typing import Iterable


def is_threshold_exceeded(value_bytes: int, limit_bytes: int) -> bool:
    """Return True when value_bytes strictly exceeds limit_bytes."""
    if value_bytes < 0 or limit_bytes < 0:
        raise ValueError("byte sizes must be non-negative")
    return value_bytes > limit_bytes


def classify_policy_path(rel_path: str, ignore_rules: Iterable[str]) -> str:
    """Classify a workspace-relative path as `git`, `secret`, `bypass`, or `tracked`."""
    normalized = rel_path.removeprefix("./").lstrip("/")
    if normalized == ".git" or normalized.startswith(".git/"):
        return "git"
    basename = normalized.rsplit("/", 1)[-1]
    for raw_rule in ignore_rules:
        rule = raw_rule.strip()
        if not rule or rule.startswith("#"):
            continue
        if rule.startswith("secret:"):
            pat = rule.split(":", 1)[1].strip()
            if fnmatch(basename, pat) or fnmatch(normalized, pat):
                return "secret"
        else:
            if rule.startswith("**/") and rule.endswith("/**"):
                seg = rule[3:-3]
                if seg in normalized.split("/"):
                    return "bypass"
            elif fnmatch(basename, rule) or fnmatch(normalized, rule):
                return "bypass"
    return "tracked"
