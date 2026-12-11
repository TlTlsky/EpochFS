//! Audit summary formatter combining checksum, quota, manifest, and route info.

use crate::checksum::fnv1a64_hex;
use crate::manifest::ManifestEntry;
use crate::quota::within_coalesce_window;
use crate::router_sim::{RouteKind, classify_path};

/// Formats a compact human-readable audit summary for a workspace artifact.
#[must_use]
pub fn format_audit_summary(
    rel_path: &str,
    payload: &[u8],
    delta_ms: u64,
    window_ms: u64,
) -> String {
    let entry = ManifestEntry {
        rel_path: rel_path.to_string(),
        size_bytes: payload.len() as u64,
        digest_hex: fnv1a64_hex(payload),
    };
    let route = match classify_path(rel_path) {
        RouteKind::GitProtected => "git",
        RouteKind::Bypassed => "bypass",
        RouteKind::Tracked => "tracked",
    };
    let coalesced = within_coalesce_window(delta_ms, window_ms);
    format!(
        "{} route={} coalesced={}",
        entry.format_line(),
        route,
        coalesced
    )
}
