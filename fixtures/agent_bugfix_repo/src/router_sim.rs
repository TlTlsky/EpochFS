//! Path segment matcher simulating `.epochfsignore` routing.

/// Classification produced by [`classify_path`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteKind {
    GitProtected,
    Bypassed,
    Tracked,
}

/// Returns `true` when any path segment equals `segment`.
#[must_use]
pub fn has_path_segment(rel_path: &str, segment: &str) -> bool {
    rel_path
        .strip_prefix("./")
        .unwrap_or(rel_path)
        .trim_start_matches('/')
        .split('/')
        .any(|part| !part.is_empty() && part == segment)
}

/// Classifies `rel_path` into `.git` protected, build/cache bypassed, or tracked.
#[must_use]
pub fn classify_path(rel_path: &str) -> RouteKind {
    let norm = rel_path
        .strip_prefix("./")
        .unwrap_or(rel_path)
        .trim_start_matches('/');
    if norm == ".git" || norm.starts_with(".git/") {
        return RouteKind::GitProtected;
    }
    if has_path_segment(norm, "target")
        || has_path_segment(norm, "__pycache__")
        || has_path_segment(norm, ".pytest_cache")
        || norm.ends_with(".pyc")
        || norm.ends_with(".secret")
    {
        return RouteKind::Bypassed;
    }
    RouteKind::Tracked
}
