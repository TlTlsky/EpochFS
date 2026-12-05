//! Integration tests for agent_bugfix_repo (4 tests: 3 pass + 1 preset bug TC-FAIL-2).

use agent_bugfix_repo::checksum::{fnv1a64, fnv1a64_hex};
use agent_bugfix_repo::manifest::ManifestEntry;
use agent_bugfix_repo::quota::{within_coalesce_window, within_storage_quota};
use agent_bugfix_repo::report::format_audit_summary;
use agent_bugfix_repo::router_sim::{RouteKind, classify_path};

#[test]
fn tc_fail_2_inclusive_coalesce_window() {
    // TC-FAIL-2: boundary delta_ms == window_ms must be treated as within window.
    assert!(within_coalesce_window(150, 200));
    assert!(within_coalesce_window(200, 200));
    assert!(!within_coalesce_window(201, 200));
    assert!(within_storage_quota(4096, 4096));
}

#[test]
fn checksum_fnv1a64_deterministic() {
    let h1 = fnv1a64(b"epochfs-audit");
    let h2 = fnv1a64(b"epochfs-audit");
    let h3 = fnv1a64(b"epochfs-other");
    assert_eq!(h1, h2);
    assert_ne!(h1, h3);
    assert_eq!(fnv1a64_hex(b""), "cbf29ce484222325");
}

#[test]
fn manifest_and_router_sim_roundtrip() {
    let entry = ManifestEntry {
        rel_path: "src/quota.rs".to_string(),
        size_bytes: 512,
        digest_hex: "0123456789abcdef".to_string(),
    };
    let line = entry.format_line();
    assert_eq!(ManifestEntry::parse_line(&line).unwrap(), entry);
    assert_eq!(classify_path(".git/index"), RouteKind::GitProtected);
    assert_eq!(
        classify_path("target/debug/deps/lib.rlib"),
        RouteKind::Bypassed
    );
    assert_eq!(classify_path("src/quota.rs"), RouteKind::Tracked);
}

#[test]
fn report_summary_formatting() {
    let summary = format_audit_summary("src/lib.rs", b"hello", 100, 200);
    assert!(summary.contains("src/lib.rs|5|"));
    assert!(summary.contains("route=tracked"));
    assert!(summary.contains("coalesced=true"));
}
