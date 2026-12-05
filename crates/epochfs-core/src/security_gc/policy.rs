//! Sensitive path rules and security policy helpers (§5.9).

use std::path::Path;

/// Built-in basename/glob rules for sensitive files excluded from CAS and ReadSets.
pub const DEFAULT_SENSITIVE_RULES: &[&str] = &[
    ".env",
    ".env.*",
    "*.pem",
    "*.key",
    "*credentials*",
    "id_rsa*",
];

/// Prefix in `.epochfsignore` lines that declares an additional sensitive-path rule.
pub const SECRET_RULE_PREFIX: &str = "secret:";

/// Parsed non-empty, non-comment line from `.epochfsignore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IgnoreLine<'a> {
    Sensitive(&'a str),
    Bypass(&'a str),
}

/// Returns the default sensitive-path exclusion rules as owned strings.
#[must_use]
pub fn default_sensitive_rules() -> Vec<String> {
    DEFAULT_SENSITIVE_RULES
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

/// Parses a single line from `.epochfsignore`, distinguishing `secret:<glob>` directives.
#[must_use]
pub(crate) fn parse_ignore_line(raw: &str) -> Option<IgnoreLine<'_>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix(SECRET_RULE_PREFIX) {
        let pat = rest.trim();
        if pat.is_empty() {
            return None;
        }
        return Some(IgnoreLine::Sensitive(pat));
    }
    Some(IgnoreLine::Bypass(trimmed))
}

/// Normalizes a rule pattern by stripping a leading `./` or `/`.
#[must_use]
pub(crate) fn normalize_rule(rule: &str) -> &str {
    rule.strip_prefix("./")
        .unwrap_or(rule)
        .trim_start_matches('/')
}

/// Matches a sensitive-path `rule` against workspace-relative path `rel_path`.
///
/// Single-segment rules (containing no `/`) are matched against the path's basename at any depth;
/// multi-segment or directory rules (`dir/`, `dir/**`) match using path-segment globs.
#[must_use]
pub(crate) fn sensitive_rule_matches(rule: &str, rel_path: &str) -> bool {
    let pat = normalize_rule(rule);
    if pat.is_empty() {
        return false;
    }
    if let Some(prefix) = pat.strip_suffix("/**") {
        if prefix.is_empty() {
            return true;
        }
        let mut pat_segs: Vec<&str> = prefix.split('/').filter(|s| !s.is_empty()).collect();
        pat_segs.push("**");
        let path_segs: Vec<&str> = rel_path.split('/').collect();
        return match_segments(&pat_segs, &path_segs);
    }
    if pat.ends_with('/') {
        let prefix = pat.trim_end_matches('/');
        if prefix.is_empty() {
            return false;
        }
        let mut pat_segs: Vec<&str> = prefix.split('/').filter(|s| !s.is_empty()).collect();
        pat_segs.push("**");
        let path_segs: Vec<&str> = rel_path.split('/').collect();
        return match_segments(&pat_segs, &path_segs);
    }
    if !pat.contains('/') {
        let basename = rel_path.rsplit('/').next().unwrap_or(rel_path);
        return glob_match_segment(pat, basename);
    }
    let pat_segs: Vec<&str> = pat.split('/').filter(|s| !s.is_empty()).collect();
    let path_segs: Vec<&str> = rel_path.split('/').collect();
    match_segments(&pat_segs, &path_segs)
}

/// Matches path segments against pattern segments, supporting `**`, `*`, and `?`.
#[must_use]
pub(crate) fn match_segments(pat_segs: &[&str], path_segs: &[&str]) -> bool {
    if pat_segs.is_empty() {
        return path_segs.is_empty();
    }
    if pat_segs[0] == "**" {
        if pat_segs.len() == 1 {
            return true;
        }
        for i in 0..=path_segs.len() {
            if match_segments(&pat_segs[1..], &path_segs[i..]) {
                return true;
            }
        }
        return false;
    }
    if path_segs.is_empty() {
        return false;
    }
    glob_match_segment(pat_segs[0], path_segs[0]) && match_segments(&pat_segs[1..], &path_segs[1..])
}

/// Matches a single path segment against a `*` / `?` glob pattern.
#[must_use]
pub(crate) fn glob_match_segment(pat: &str, text: &str) -> bool {
    let p = pat.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Reads optional `secret:` rules from `<lower_dir>/.epochfsignore` if accessible,
/// returning defaults followed by any extra valid `secret:` rules.
#[must_use]
pub fn active_sensitive_rules_or_default(lower_dir: Option<&Path>) -> Vec<String> {
    let Some(dir) = lower_dir else {
        return default_sensitive_rules();
    };
    crate::coalesce::PathRouter::load(dir)
        .map(|r| r.sensitive_rules().to_vec())
        .unwrap_or_else(|_| default_sensitive_rules())
}
