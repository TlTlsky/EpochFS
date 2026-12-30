//! core integration tests: ReadSet live binding, derived claims,
//! write-driven `Fresh`/`Stale` invalidation, culprit selection, handoff bundle
//! verification, SQLite schema migration, and concurrent commit races.

use std::ffi::OsStr;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::intercept::{
    InterceptConfig, SharedInterceptRuntime, ViewSessionCore, open_flags,
};
use epochfs_core::model::{
    ActorId, BranchId, CheckpointEventMeta, ContentHash, EventMeta, EvidenceSource, FileKind,
    FileState, ForkEventMeta, InodeId, OpKind, RelPath, RestoreEventMeta, Result as CoreResult,
    Seq, SessionId, ToolContext, TreeDeltaEntry, TreeItemSnapshot, TrustLevel, WorkspaceEvent,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::readset::{
    COVERAGE_NOTE, ClaimDependency, ClaimFilter, ClaimKind, ClaimStatus, HandoffExportRequest,
    HandoffVerdict, RegisterClaim, StaleCause, compute_bundle_digest, export_handoff,
    latest_readset, list_claims, parse_claim_id, readset_status, register_claim, verify_claim,
    verify_claims, verify_handoff,
};
use epochfs_core::runtime::ROOT_INODE_ID;
use epochfs_core::wal_meta::{MetaDb, WalWriter, encode_event, scan};
use rusqlite::{Connection, params};
use tempfile::tempdir;

fn test_tool(name: &str) -> ToolContext {
    ToolContext {
        tool_name: name.to_string(),
        pid: 1001,
        ppid: 1,
        exe_basename: name.to_string(),
    }
}

fn file_state(bytes: &[u8]) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: bytes.len() as u64,
        mode: 0o644,
        content_hash: Some(ContentHash::of(bytes)),
    }
}

fn dir_state() -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::Dir),
        size: 0,
        mode: 0o755,
        content_hash: None,
    }
}

fn snapshot_file(bytes: &[u8]) -> TreeItemSnapshot {
    TreeItemSnapshot {
        kind: FileKind::File,
        mode: 0o644,
        size: bytes.len() as u64,
        content_hash: Some(ContentHash::of(bytes)),
    }
}

#[allow(clippy::too_many_arguments)]
fn make_event(
    seq: Seq,
    tx_id: u64,
    actor: &str,
    session: &str,
    tool: &str,
    op: OpKind,
    branch: &str,
    rel_path: &str,
    dst_path: Option<&str>,
    before_state: FileState,
    after_state: FileState,
) -> WorkspaceEvent {
    WorkspaceEvent {
        seq,
        tx_id,
        timestamp_ns: 1_700_000_000_000_000_000 + (seq as i64) * 1_000,
        actor_id: ActorId::new(actor),
        session_id: SessionId::new(session),
        tool: test_tool(tool),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: BranchId::new(branch),
        rel_path: RelPath::parse_or_root(rel_path).unwrap(),
        dst_path: dst_path.map(|d| RelPath::new(d).unwrap()),
        inode_id: InodeId(seq + 10),
        before_state,
        after_state,
        meta: EventMeta {
            coalesced_count: 1,
            ..EventMeta::default()
        },
    }
}

fn seed_file(
    db: &mut MetaDb,
    seq: Seq,
    tx_id: u64,
    branch: &str,
    rel_path: &str,
    bytes: &[u8],
) -> ContentHash {
    let ev = make_event(
        seq,
        tx_id,
        "agent:antigravity",
        "agy-seed",
        "write_file",
        OpKind::Create,
        branch,
        rel_path,
        None,
        FileState::default(),
        file_state(bytes),
    );
    db.insert_tx(tx_id, &[ev]).unwrap();
    ContentHash::of(bytes)
}

fn record_read(
    db: &MetaDb,
    session: &str,
    branch: &str,
    rel_path: &str,
    bytes: &[u8],
    first_seq: Seq,
    last_read_ns: i64,
) -> ContentHash {
    let hash = ContentHash::of(bytes);
    db.upsert_readset_entry(
        &SessionId::new(session),
        &BranchId::new(branch),
        &RelPath::new(rel_path).unwrap(),
        &hash,
        first_seq,
        last_read_ns,
    )
    .unwrap();
    hash
}

fn open_test_db(dir: &Path) -> (MetaDb, std::path::PathBuf) {
    let db_path = dir.join("meta.db");
    let db = MetaDb::open(&db_path).unwrap();
    (db, db_path)
}

#[test]
fn test_migration_of_old_schema_db_and_readonly_compat() {
    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("meta.db");

    // Create a legacy legacy meta.db (8-column `claims`, no `claim_deps`, no claims indexes).
    let legacy_hash = ContentHash::of(b"legacy-v1");
    let legacy_dep = ClaimDependency {
        rel_path: RelPath::new("legacy.rs").unwrap(),
        bound_hash: legacy_hash,
        bound_seq: 1,
    };
    let legacy_deps_json = serde_json::to_string(&vec![legacy_dep]).unwrap();
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE meta_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta_kv(key, value) VALUES ('schema_version', '1');
             CREATE TABLE events (seq INTEGER PRIMARY KEY, tx_id INTEGER NOT NULL, timestamp_ns INTEGER NOT NULL, actor_id TEXT NOT NULL, session_id TEXT NOT NULL, tool_name TEXT NOT NULL, pid INTEGER, ppid INTEGER, exe_basename TEXT, trust_level TEXT NOT NULL, evidence TEXT NOT NULL, op TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, dst_path TEXT, inode_id INTEGER NOT NULL, before_state TEXT NOT NULL, after_state TEXT NOT NULL, meta TEXT NOT NULL);
             CREATE TABLE tree_entries (branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, kind TEXT NOT NULL, mode INTEGER NOT NULL, size INTEGER NOT NULL, blake3 TEXT, updated_seq INTEGER NOT NULL, PRIMARY KEY(branch_id, rel_path));
             CREATE TABLE checkpoints (cp_id INTEGER PRIMARY KEY, name TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, tree_root TEXT NOT NULL, in_flight_handles TEXT NOT NULL DEFAULT '[]', note TEXT, created_ns INTEGER NOT NULL, UNIQUE(branch_id, name));
             CREATE TABLE branches (branch_id TEXT PRIMARY KEY, parent_branch TEXT, parent_seq INTEGER, fork_event_seq INTEGER NOT NULL, head_tree_root TEXT NOT NULL, created_ns INTEGER NOT NULL);
             CREATE TABLE readsets (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, content_hash TEXT NOT NULL, first_seq INTEGER NOT NULL, last_read_ns INTEGER NOT NULL, PRIMARY KEY(session_id, branch_id, rel_path, content_hash));
             CREATE TABLE claims (claim_id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL, summary TEXT NOT NULL, deps TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Fresh','Stale')), created_seq INTEGER NOT NULL, stale_reason TEXT);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES ('main', 'legacy.rs', 'File', 420, 9, ?1, 1)",
            params![legacy_hash.to_hex()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO readsets (session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns) VALUES ('agy-old', 'main', 'legacy.rs', ?1, 1, 100)",
            params![legacy_hash.to_hex()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO claims (claim_id, session_id, kind, summary, deps, status, created_seq, stale_reason) VALUES (1, 'agy-old', 'Summary', 'old claim', ?1, 'Fresh', 1, NULL)",
            params![legacy_deps_json],
        )
        .unwrap();
    }

    // Read-only access BEFORE migration must tolerate missing `claim_deps` and missing `claims` columns.
    {
        let ro = MetaDb::open_read_only(&db_path).unwrap();
        let listed = list_claims(&ro, &ClaimFilter::default()).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].branch_id.as_str(), "main");
        assert_eq!(listed[0].actor_id, None);
        assert_eq!(listed[0].created_ns, 0);
        assert_eq!(listed[0].stale_seq, None);
        assert_eq!(listed[0].dependencies.len(), 1);

        let rs = readset_status(
            &ro,
            Some(&SessionId::new("agy-old")),
            &BranchId::new("main"),
            false,
        )
        .unwrap();
        assert_eq!(rs.len(), 1);
        assert_eq!(rs[0].status, ClaimStatus::Fresh);
    }

    // Read-write open triggers `migrate_claims_schema` and `v1 -> v2` readsets migration.
    let mut db = MetaDb::open(&db_path).unwrap();
    assert_eq!(db.schema_version().unwrap(), "2");

    // Verify new columns, `claim_deps`, and indexes exist and backfilled claim #1 is tracked.
    let col_count: i64 = db
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('claims') WHERE name IN ('branch_id', 'actor_id', 'created_ns', 'stale_seq')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(col_count, 4);

    let dep_count: i64 = db
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM claim_deps WHERE claim_id = 1 AND rel_path = 'legacy.rs'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(dep_count, 1);

    // Mutating `legacy.rs` via `insert_tx` marks the migrated legacy claim Stale.
    let write_ev = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "legacy.rs",
        None,
        file_state(b"legacy-v1"),
        file_state(b"legacy-v2"),
    );
    db.insert_tx(2, &[write_ev]).unwrap();

    let updated = list_claims(&db, &ClaimFilter::default()).unwrap();
    assert_eq!(updated[0].status, ClaimStatus::Stale);
    assert_eq!(updated[0].stale_seq, Some(2));
    assert_eq!(updated[0].stale_reasons[0].reason, StaleCause::Modified);
}

#[test]
fn test_bind_whole_readset_and_paths_subset_plus_parsers() {
    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());

    let h_a_v1 = seed_file(&mut db, 1, 1, "main", "a.txt", b"a-v1");
    let _h_b = seed_file(&mut db, 2, 2, "main", "b.txt", b"b-v1");
    let h_c = seed_file(&mut db, 3, 3, "main", "sub/c.txt", b"c-v1");

    // Session reads `a.txt` twice (latest_readset picks max `last_read_ns`, tiebreaking `first_seq`), plus `b.txt` and `sub/c.txt`.
    record_read(&db, "agy-s1", "main", "a.txt", b"a-v1", 1, 100);
    let write_a_v2 = make_event(
        4,
        4,
        "agent:antigravity",
        "agy-s1",
        "write_file",
        OpKind::Write,
        "main",
        "a.txt",
        None,
        file_state(b"a-v1"),
        file_state(b"a-v2"),
    );
    db.insert_tx(4, &[write_a_v2]).unwrap();
    let h_a_v2 = record_read(&db, "agy-s1", "main", "a.txt", b"a-v2", 4, 200);
    assert_ne!(h_a_v1, h_a_v2);
    record_read(&db, "agy-s1", "main", "b.txt", b"b-v1", 2, 150);
    record_read(&db, "agy-s1", "main", "sub/c.txt", b"c-v1", 3, 180);

    let latest = latest_readset(&db, &SessionId::new("agy-s1"), &BranchId::new("main")).unwrap();
    assert_eq!(latest.len(), 3);
    let a_entry = latest
        .iter()
        .find(|e| e.rel_path.as_str() == "a.txt")
        .unwrap();
    assert_eq!(a_entry.content_hash, h_a_v2);
    assert_eq!(a_entry.first_seq, 4);

    let rs_all = readset_status(
        &db,
        Some(&SessionId::new("agy-s1")),
        &BranchId::new("main"),
        true,
    )
    .unwrap();
    assert_eq!(rs_all.len(), 4);

    // Whole-ReadSet claim binding.
    let whole = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "Analyzed all three files\n\twith newline and tab".to_string(),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(whole.display_id, format!("clm-{}", whole.claim_id));
    assert_eq!(whole.status, ClaimStatus::Fresh);
    assert_eq!(whole.created_seq, 4);
    assert_eq!(whole.dependencies.len(), 3);

    // Subset `--paths` binding with `./` normalization and duplicate deduplication preserving order.
    let subset = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: None,
            kind: ClaimKind::TestResult,
            summary: "Subset test claim".to_string(),
            paths: Some(vec![
                RelPath::new("./sub/c.txt").unwrap(),
                RelPath::new("a.txt").unwrap(),
                RelPath::new("sub/c.txt").unwrap(),
            ]),
        },
    )
    .unwrap();
    assert_eq!(subset.actor_id, None);
    assert_eq!(subset.dependencies.len(), 2);
    assert_eq!(subset.dependencies[0].rel_path.as_str(), "sub/c.txt");
    assert_eq!(subset.dependencies[0].bound_hash, h_c);
    assert_eq!(subset.dependencies[1].rel_path.as_str(), "a.txt");
    assert_eq!(subset.dependencies[1].bound_hash, h_a_v2);

    // Summary validation & parser helpers.
    assert!(
        register_claim(
            &mut db,
            RegisterClaim {
                branch_id: BranchId::new("main"),
                session_id: SessionId::new("agy-s1"),
                actor_id: None,
                kind: ClaimKind::CodeReview,
                summary: String::new(),
                paths: None,
            }
        )
        .is_err()
    );
    assert!(
        register_claim(
            &mut db,
            RegisterClaim {
                branch_id: BranchId::new("main"),
                session_id: SessionId::new("agy-s1"),
                actor_id: None,
                kind: ClaimKind::CodeReview,
                summary: "bad\x07bell".to_string(),
                paths: None,
            }
        )
        .is_err()
    );
    assert!(
        register_claim(
            &mut db,
            RegisterClaim {
                branch_id: BranchId::new("main"),
                session_id: SessionId::new("agy-s1"),
                actor_id: None,
                kind: ClaimKind::CodeReview,
                summary: "x".repeat(4097),
                paths: None,
            }
        )
        .is_err()
    );

    assert_eq!(parse_claim_id("clm-12").unwrap(), 12);
    assert_eq!(parse_claim_id("CLM-7").unwrap(), 7);
    assert_eq!(parse_claim_id("42").unwrap(), 42);
    assert!(parse_claim_id("0").is_err());
    assert!(parse_claim_id("clm-abc").is_err());

    assert_eq!("summary".parse::<ClaimKind>().unwrap(), ClaimKind::Summary);
    assert_eq!(
        "risk-analysis".parse::<ClaimKind>().unwrap(),
        ClaimKind::RiskAnalysis
    );
    assert_eq!(
        "TestResult".parse::<ClaimKind>().unwrap(),
        ClaimKind::TestResult
    );
    assert_eq!(
        "test-result".parse::<ClaimKind>().unwrap(),
        ClaimKind::TestResult
    );
    assert_eq!(
        "code-review".parse::<ClaimKind>().unwrap(),
        ClaimKind::CodeReview
    );
}

#[test]
fn test_refuses_to_forge_unread_path_or_empty_readset() {
    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());

    seed_file(&mut db, 1, 1, "main", "read.txt", b"hello");
    seed_file(&mut db, 2, 2, "main", "unread.txt", b"secret");
    record_read(&db, "agy-s1", "main", "read.txt", b"hello", 1, 100);

    // `agy-s1` cannot bind `unread.txt`.
    let err = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: None,
            kind: ClaimKind::RiskAnalysis,
            summary: "Trying to forge unread file".to_string(),
            paths: Some(vec![
                RelPath::new("read.txt").unwrap(),
                RelPath::new("unread.txt").unwrap(),
            ]),
        },
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("not in session ReadSet; read it through the mount first"),
        "unexpected error: {err}"
    );

    // `agy-s2` has an empty ReadSet even though `agy-s1` read `read.txt`.
    assert!(
        register_claim(
            &mut db,
            RegisterClaim {
                branch_id: BranchId::new("main"),
                session_id: SessionId::new("agy-s2"),
                actor_id: None,
                kind: ClaimKind::Summary,
                summary: "Empty readset".to_string(),
                paths: None,
            }
        )
        .is_err()
    );
    assert!(
        register_claim(
            &mut db,
            RegisterClaim {
                branch_id: BranchId::new("main"),
                session_id: SessionId::new("agy-s2"),
                actor_id: None,
                kind: ClaimKind::Summary,
                summary: "Cross-session forge".to_string(),
                paths: Some(vec![RelPath::new("read.txt").unwrap()]),
            }
        )
        .is_err()
    );
}

#[test]
fn test_write_driven_stale_marking_all_ops_main_and_fork_branch() {
    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());

    seed_file(&mut db, 1, 1, "main", "w.txt", b"w1");
    seed_file(&mut db, 2, 2, "main", "u.txt", b"u1");
    seed_file(&mut db, 3, 3, "main", "r_src.txt", b"r1");
    seed_file(&mut db, 4, 4, "main", "rst.txt", b"rst1");
    seed_file(&mut db, 5, 5, "main", "dir/child.txt", b"d1");
    seed_file(&mut db, 6, 6, "main", "rec.txt", b"rec1");

    for p in [
        "w.txt",
        "u.txt",
        "r_src.txt",
        "rst.txt",
        "dir/child.txt",
        "rec.txt",
    ] {
        let bytes = match p {
            "w.txt" => b"w1".as_slice(),
            "u.txt" => b"u1".as_slice(),
            "r_src.txt" => b"r1".as_slice(),
            "rst.txt" => b"rst1".as_slice(),
            "dir/child.txt" => b"d1".as_slice(),
            _ => b"rec1".as_slice(),
        };
        record_read(&db, "agy-s1", "main", p, bytes, 6, 100);
    }

    let mk = |db: &mut MetaDb, branch: &str, path: &str| {
        register_claim(
            db,
            RegisterClaim {
                branch_id: BranchId::new(branch),
                session_id: SessionId::new("agy-s1"),
                actor_id: Some(ActorId::new("agent:antigravity")),
                kind: ClaimKind::Summary,
                summary: format!("claim on {branch}:{path}"),
                paths: Some(vec![RelPath::new(path).unwrap()]),
            },
        )
        .unwrap()
    };

    let c_write = mk(&mut db, "main", "w.txt");
    let c_unlink = mk(&mut db, "main", "u.txt");
    let c_rename = mk(&mut db, "main", "r_src.txt");
    let c_restore = mk(&mut db, "main", "rst.txt");
    let c_dir = mk(&mut db, "main", "dir/child.txt");
    let c_rec = mk(&mut db, "main", "rec.txt");

    // Read and Checkpoint events must NOT mark any claims stale.
    let read_ev = make_event(
        7,
        7,
        "agent:antigravity",
        "agy-s2",
        "read_file",
        OpKind::Read,
        "main",
        "w.txt",
        None,
        file_state(b"w1"),
        file_state(b"w1"),
    );
    let mut cp_ev = make_event(
        8,
        7,
        "agent:antigravity",
        "agy-s2",
        "checkpoint",
        OpKind::Checkpoint,
        "main",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    cp_ev.meta.checkpoint = Some(CheckpointEventMeta {
        name: "cp-clean".to_string(),
        note: None,
        in_flight_handles: Vec::new(),
    });
    db.insert_tx(7, &[read_ev, cp_ev]).unwrap();
    for c in [&c_write, &c_unlink, &c_rename, &c_restore, &c_dir, &c_rec] {
        let fetched = list_claims(
            &db,
            &ClaimFilter {
                ids: vec![c.claim_id],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(fetched[0].status, ClaimStatus::Fresh);
    }

    // 1. Write on main.
    let ev_w = make_event(
        9,
        8,
        "agent:antigravity",
        "agy-s2",
        "edit_file",
        OpKind::Write,
        "main",
        "w.txt",
        None,
        file_state(b"w1"),
        file_state(b"w2"),
    );
    db.insert_tx(8, &[ev_w]).unwrap();
    let got_w = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_write.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_w.status, ClaimStatus::Stale);
    assert_eq!(got_w.stale_seq, Some(9));
    assert_eq!(got_w.stale_reasons[0].reason, StaleCause::Modified);
    assert_eq!(
        got_w.stale_reasons[0].changed_by.as_deref(),
        Some("agent:antigravity/agy-s2")
    );
    assert_eq!(got_w.stale_reasons[0].op, Some(OpKind::Write));

    // 2. Unlink on main.
    let ev_u = make_event(
        10,
        9,
        "agent:antigravity",
        "agy-s2",
        "unlink",
        OpKind::Unlink,
        "main",
        "u.txt",
        None,
        file_state(b"u1"),
        FileState::default(),
    );
    db.insert_tx(9, &[ev_u]).unwrap();
    let got_u = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_unlink.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_u.status, ClaimStatus::Stale);
    assert_eq!(got_u.stale_reasons[0].reason, StaleCause::Deleted);
    assert_eq!(got_u.stale_reasons[0].op, Some(OpKind::Unlink));

    // 3. Rename moving bound path away (`r_src.txt` -> `r_dst.txt`) + parent dir rename (`dir` -> `dir2`).
    let ev_r = make_event(
        11,
        10,
        "agent:antigravity",
        "agy-s3",
        "mv",
        OpKind::Rename,
        "main",
        "r_src.txt",
        Some("r_dst.txt"),
        FileState::default(),
        file_state(b"r1"),
    );
    let ev_dir_r = make_event(
        12,
        10,
        "agent:antigravity",
        "agy-s3",
        "mv",
        OpKind::Rename,
        "main",
        "dir",
        Some("dir2"),
        dir_state(),
        dir_state(),
    );
    db.insert_tx(10, &[ev_r, ev_dir_r]).unwrap();
    let got_r = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_rename.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_r.status, ClaimStatus::Stale);
    assert_eq!(got_r.stale_reasons[0].reason, StaleCause::Deleted);
    assert_eq!(got_r.stale_reasons[0].changed_at_seq, Some(11));
    assert_eq!(got_r.stale_reasons[0].op, Some(OpKind::Rename));

    let got_dir = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_dir.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_dir.status, ClaimStatus::Stale);
    assert_eq!(got_dir.stale_reasons[0].reason, StaleCause::Deleted);
    assert_eq!(got_dir.stale_reasons[0].changed_at_seq, Some(12));
    assert_eq!(got_dir.stale_reasons[0].op, Some(OpKind::Rename));

    // 4. Restore event on main.
    let mut ev_rst = make_event(
        13,
        11,
        "user:local",
        "human-main",
        "epochfs",
        OpKind::Restore,
        "main",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    ev_rst.meta.restore = Some(RestoreEventMeta {
        target_rev: "@cp:cp-clean".to_string(),
        target_seq: 1,
        paths: vec![RelPath::new("rst.txt").unwrap()],
        restored_files: 1,
        deleted_files: 0,
        deltas: vec![TreeDeltaEntry {
            rel_path: RelPath::new("rst.txt").unwrap(),
            before: Some(snapshot_file(b"rst1")),
            after: Some(snapshot_file(b"rst-restored")),
        }],
    });
    db.insert_tx(11, &[ev_rst]).unwrap();
    let got_rst = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_restore.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_rst.status, ClaimStatus::Stale);
    assert_eq!(got_rst.stale_reasons[0].reason, StaleCause::Modified);
    assert_eq!(got_rst.stale_reasons[0].op, Some(OpKind::Restore));
    assert_eq!(
        got_rst.stale_reasons[0].changed_by.as_deref(),
        Some("user:local/human-main")
    );

    // 5. RecoverySync-style event after tree baseline divergence (e.g., baseline replaced on recovery).
    let mut entries = db.list_tree_entries(&BranchId::new("main")).unwrap();
    for entry in &mut entries {
        if entry.rel_path.as_str() == "rec.txt" {
            entry.content_hash = Some(ContentHash::of(b"rec-reverted"));
        }
    }
    db.replace_baseline_entries(&BranchId::new("main"), &entries)
        .unwrap();
    let ev_rec = make_event(
        14,
        12,
        "system:epochfs",
        "recovery",
        "epochfs-recovery",
        OpKind::RecoverySync,
        "main",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    db.insert_tx(12, &[ev_rec]).unwrap();
    let got_rec = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_rec.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_rec.status, ClaimStatus::Stale);
    assert_eq!(got_rec.stale_reasons[0].reason, StaleCause::Modified);
    assert_eq!(got_rec.stale_reasons[0].op, Some(OpKind::RecoverySync));
    assert_eq!(got_rec.stale_reasons[0].changed_at_seq, Some(14));

    // 6. Fork branch stale marking + NotAFile (file replaced with Dir).
    let mut ev_fork = make_event(
        15,
        13,
        "user:local",
        "human-main",
        "epochfs",
        OpKind::Fork,
        "feat-branch",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    ev_fork.meta.fork = Some(ForkEventMeta {
        parent_branch: BranchId::new("main"),
        parent_seq: 14,
        source_rev: "@seq:14".to_string(),
    });
    db.insert_tx(13, &[ev_fork]).unwrap();

    record_read(&db, "agy-s1", "feat-branch", "w.txt", b"w2", 15, 200);
    let c_fork = mk(&mut db, "feat-branch", "w.txt");
    assert_eq!(c_fork.status, ClaimStatus::Fresh);

    let ev_mkdir = make_event(
        16,
        14,
        "agent:antigravity",
        "agy-s4",
        "mkdir",
        OpKind::Mkdir,
        "feat-branch",
        "w.txt",
        None,
        file_state(b"w2"),
        dir_state(),
    );
    db.insert_tx(14, &[ev_mkdir]).unwrap();

    let got_fork = &list_claims(
        &db,
        &ClaimFilter {
            ids: vec![c_fork.claim_id],
            ..Default::default()
        },
    )
    .unwrap()[0];
    assert_eq!(got_fork.status, ClaimStatus::Stale);
    assert_eq!(got_fork.stale_reasons[0].reason, StaleCause::NotAFile);
    assert_eq!(
        got_fork.stale_reasons[0].changed_by.as_deref(),
        Some("agent:antigravity/agy-s4")
    );
}

#[test]
fn test_hook_fires_on_apply_committed_wal_replay() {
    let tmp = tempdir().unwrap();
    let wal_path = tmp.path().join("wal").join("wal.log");
    let db_path = tmp.path().join("meta.db");

    let mut db = MetaDb::open(&db_path).unwrap();
    let (mut wal, _) = WalWriter::open(&wal_path).unwrap();

    // Seed baseline v1 in both WAL and SQLite.
    let ev1 = make_event(
        1,
        1,
        "agent:antigravity",
        "agy-s1",
        "create",
        OpKind::Create,
        "main",
        "replay.rs",
        None,
        FileState::default(),
        file_state(b"v1"),
    );
    let tx1 = wal.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();
    assert_eq!(tx1, 1);
    wal.sync().unwrap();
    db.insert_tx(1, &[ev1]).unwrap();

    record_read(&db, "agy-s1", "main", "replay.rs", b"v1", 1, 100);
    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::CodeReview,
            summary: "Reviewed replay.rs v1".to_string(),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Fresh);

    // Simulate crash after WAL commit of tx 2 BEFORE SQLite materialization.
    let ev2 = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "replay.rs",
        None,
        file_state(b"v1"),
        file_state(b"v2"),
    );
    let tx2 = wal.append_tx(&[encode_event(&ev2).unwrap()]).unwrap();
    assert_eq!(tx2, 2);
    wal.sync().unwrap();

    // Replay WAL onto SQLite -> `apply_committed` calls `insert_tx` -> claim turns Stale.
    let report = scan(&wal_path).unwrap();
    let replayed = db.apply_committed(&report).unwrap();
    assert_eq!(replayed, 1);

    let after = list_claims(
        &db,
        &ClaimFilter {
            ids: vec![claim.claim_id],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(after[0].status, ClaimStatus::Stale);
    assert_eq!(after[0].stale_seq, Some(2));
    assert_eq!(
        after[0].stale_reasons[0].changed_by.as_deref(),
        Some("agent:antigravity/agy-s2")
    );
}

#[test]
fn test_culprit_selection_with_revert_history_selects_v3_writer() {
    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());

    let branch = BranchId::new("main");
    let path = RelPath::new("target.rs").unwrap();

    // seq 1: v1 created by s0; s1 reads v1 (bound_seq = 1, bound_hash = H(v1)).
    let h_v1 = seed_file(&mut db, 1, 1, "main", "target.rs", b"v1");
    record_read(&db, "agy-s1", "main", "target.rs", b"v1", 1, 100);

    // seq 2: s2 writes v2.
    let ev2 = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "target.rs",
        None,
        file_state(b"v1"),
        file_state(b"v2"),
    );
    // seq 3: s3 reverts back to v1.
    let ev3 = make_event(
        3,
        3,
        "agent:antigravity",
        "agy-s3",
        "write_file",
        OpKind::Write,
        "main",
        "target.rs",
        None,
        file_state(b"v2"),
        file_state(b"v1"),
    );
    // seq 4: s4 writes v3 (this is the culprit after the last v1!).
    let ev4 = make_event(
        4,
        4,
        "agent:antigravity",
        "agy-s4",
        "write_file",
        OpKind::Write,
        "main",
        "target.rs",
        None,
        file_state(b"v1"),
        file_state(b"v3"),
    );
    // seq 5: s5 writes v4 (subsequent write must NOT overwrite v3 culprit).
    let ev5 = make_event(
        5,
        5,
        "agent:antigravity",
        "agy-s5",
        "write_file",
        OpKind::Write,
        "main",
        "target.rs",
        None,
        file_state(b"v3"),
        file_state(b"v4"),
    );
    db.insert_tx(2, &[ev2]).unwrap();
    db.insert_tx(3, &[ev3]).unwrap();
    db.insert_tx(4, &[ev4]).unwrap();
    db.insert_tx(5, &[ev5]).unwrap();

    // Direct culprit lookup resets on seq 3 (v1) and picks seq 4 (agy-s4, v3).
    let culprit = db
        .find_culprit_for_dep(&branch, &path, &h_v1, 1)
        .unwrap()
        .expect("culprit expected");
    assert_eq!(culprit.session_id.as_str(), "agy-s4");
    assert_eq!(culprit.seq, 4);

    // Also verify end-to-end via Stale-at-birth `register_claim`!
    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch,
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "Claim based on v1 read".to_string(),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Stale);
    assert_eq!(
        claim.stale_reasons[0].changed_by_session.as_ref(),
        Some(&SessionId::new("agy-s4"))
    );
    assert_eq!(claim.stale_reasons[0].changed_at_seq, Some(4));
}

#[test]
fn test_sticky_stale_remains_stale_after_revert() {
    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());

    seed_file(&mut db, 1, 1, "main", "sticky.rs", b"v1");
    record_read(&db, "agy-s1", "main", "sticky.rs", b"v1", 1, 100);

    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: None,
            kind: ClaimKind::RiskAnalysis,
            summary: "Risk analysis of sticky.rs v1".to_string(),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Fresh);

    // s2 modifies sticky.rs to v2 -> claim becomes Stale.
    let ev2 = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "sticky.rs",
        None,
        file_state(b"v1"),
        file_state(b"v2"),
    );
    db.insert_tx(2, &[ev2]).unwrap();

    // s2 reverts sticky.rs back to v1 -> live tree matches v1 again.
    let ev3 = make_event(
        3,
        3,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "sticky.rs",
        None,
        file_state(b"v2"),
        file_state(b"v1"),
    );
    db.insert_tx(3, &[ev3]).unwrap();

    // ReadSet status reflects current live tree (Fresh), while Claim stays Sticky Stale!
    let rs = readset_status(
        &db,
        Some(&SessionId::new("agy-s1")),
        &BranchId::new("main"),
        false,
    )
    .unwrap();
    assert_eq!(rs[0].status, ClaimStatus::Fresh);

    let report = verify_claim(&mut db, claim.claim_id).unwrap();
    assert_eq!(report.status, ClaimStatus::Stale);
    assert_eq!(report.stored_status, ClaimStatus::Stale);
    assert_eq!(report.stale_reasons.len(), 1);
    assert_eq!(report.stale_reasons[0].changed_at_seq, Some(2));
    assert_eq!(
        report.stale_reasons[0].changed_by.as_deref(),
        Some("agent:antigravity/agy-s2")
    );
}

#[test]
fn test_stale_at_birth_when_tree_diverges_before_register() {
    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());

    let h_v1 = seed_file(&mut db, 1, 1, "main", "race.rs", b"v1");
    record_read(&db, "agy-s1", "main", "race.rs", b"v1", 1, 100);

    // Another session updates race.rs before s1 registers its claim.
    let ev2 = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "race.rs",
        None,
        file_state(b"v1"),
        file_state(b"v2"),
    );
    db.insert_tx(2, &[ev2]).unwrap();

    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::TestResult,
            summary: "Tests passed on v1".to_string(),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Stale);
    assert_eq!(claim.created_seq, 2);
    assert_eq!(claim.stale_seq, Some(2));
    assert_eq!(claim.stale_reasons.len(), 1);
    assert_eq!(claim.stale_reasons[0].bound_hash, h_v1);
    assert_eq!(
        claim.stale_reasons[0].current_hash,
        Some(ContentHash::of(b"v2"))
    );
    assert_eq!(claim.stale_reasons[0].reason, StaleCause::Modified);
    assert_eq!(
        claim.stale_reasons[0].changed_by.as_deref(),
        Some("agent:antigravity/agy-s2")
    );
}

#[test]
fn test_bundle_digest_roundtrip_and_tamper_detection() {
    let tmp = tempdir().unwrap();
    let (mut db, db_path) = open_test_db(tmp.path());

    seed_file(&mut db, 1, 1, "main", "a.rs", b"a-v1");
    seed_file(&mut db, 2, 2, "main", "b.rs", b"b-v1");
    seed_file(&mut db, 3, 3, "main", "c.rs", b"c-v1");
    seed_file(&mut db, 4, 4, "main", "d.rs", b"d-v1");

    let mut cp_ev = make_event(
        5,
        5,
        "user:local",
        "human-main",
        "epochfs",
        OpKind::Checkpoint,
        "main",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    cp_ev.meta.checkpoint = Some(CheckpointEventMeta {
        name: "cp1".to_string(),
        note: None,
        in_flight_handles: Vec::new(),
    });
    db.insert_tx(5, &[cp_ev]).unwrap();

    record_read(&db, "agy-s1", "main", "a.rs", b"a-v1", 1, 100);
    record_read(&db, "agy-s1", "main", "b.rs", b"b-v1", 2, 100);
    record_read(&db, "agy-s1", "main", "c.rs", b"c-v1", 3, 100);
    record_read(&db, "agy-s1", "main", "d.rs", b"d-v1", 4, 100);

    let fresh_claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "a.rs summary".to_string(),
            paths: Some(vec![RelPath::new("a.rs").unwrap()]),
        },
    )
    .unwrap();
    let stale_claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::CodeReview,
            summary: "b.rs review".to_string(),
            paths: Some(vec![RelPath::new("b.rs").unwrap()]),
        },
    )
    .unwrap();

    // Mutate `b.rs` (bound by stale_claim) and `d.rs` (unclaimed readset entry).
    let ev_b = make_event(
        6,
        6,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "b.rs",
        None,
        file_state(b"b-v1"),
        file_state(b"b-v2"),
    );
    let ev_d = make_event(
        7,
        6,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "d.rs",
        None,
        file_state(b"d-v1"),
        file_state(b"d-v2"),
    );
    db.insert_tx(6, &[ev_b, ev_d]).unwrap();

    // Missing checkpoint fails.
    assert!(
        export_handoff(
            &mut db,
            HandoffExportRequest {
                workspace_id: "ws-1".to_string(),
                branch_id: BranchId::new("main"),
                session_id: SessionId::new("agy-s1"),
                checkpoint: Some("missing-cp".to_string()),
            }
        )
        .is_err()
    );

    let bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-1".to_string(),
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            checkpoint: Some("cp1".to_string()),
        },
    )
    .unwrap();
    assert_eq!(bundle.format, "epochfs-handoff/v1");
    assert_eq!(bundle.claims.len(), 1);
    assert_eq!(bundle.claims[0].claim_id, fresh_claim.claim_id);
    assert_eq!(bundle.excluded_stale_claims, vec![stale_claim.claim_id]);
    assert_eq!(bundle.readset.len(), 2); // a.rs + c.rs
    assert_eq!(bundle.export_warnings.len(), 2); // b.rs + d.rs
    assert_eq!(bundle.coverage_note, COVERAGE_NOTE);
    assert_eq!(bundle.bundle_digest, compute_bundle_digest(&bundle));
    assert_eq!(bundle.checkpoint.as_ref().unwrap().name, "cp1");

    // Read-only verify accepts clean bundle.
    let ro = MetaDb::open_read_only(&db_path).unwrap();
    let ok_rep = verify_handoff(&ro, &bundle, None, "ws-1", true).unwrap();
    assert_eq!(ok_rep.verdict, HandoffVerdict::Accept);
    assert_eq!(ok_rep.status, ClaimStatus::Fresh);
    assert!(ok_rep.integrity_ok);
    assert!(ok_rep.workspace_match);
    assert!(ok_rep.tree_root_match);
    assert_eq!(ok_rep.checkpoint_present, Some(true));
    assert_eq!(ok_rep.covered_dependencies_count, 2);

    // Tampered summary -> Reject (`integrity_ok: false`).
    let mut tampered = bundle.clone();
    tampered.claims[0].summary = "forged summary".to_string();
    let tampered_rep = verify_handoff(&ro, &tampered, None, "ws-1", false).unwrap();
    assert_eq!(tampered_rep.verdict, HandoffVerdict::Reject);
    assert!(!tampered_rep.integrity_ok);

    // Wrong format -> Reject.
    let mut bad_fmt = bundle.clone();
    bad_fmt.format = "epochfs-handoff/v999".to_string();
    bad_fmt.bundle_digest = compute_bundle_digest(&bad_fmt);
    let bad_fmt_rep = verify_handoff(&ro, &bad_fmt, None, "ws-1", false).unwrap();
    assert_eq!(bad_fmt_rep.verdict, HandoffVerdict::Reject);
    assert!(!bad_fmt_rep.integrity_ok);

    // Wrong workspace_id -> Reject.
    let ws_rep = verify_handoff(&ro, &bundle, None, "ws-other", false).unwrap();
    assert_eq!(ws_rep.verdict, HandoffVerdict::Reject);
    assert!(!ws_rep.workspace_match);

    // Unrelated file change breaks `tree_root_match`, accepted unless `strict_tree`.
    seed_file(&mut db, 8, 7, "main", "unrelated.txt", b"extra");
    let non_strict = verify_handoff(&ro, &bundle, None, "ws-1", false).unwrap();
    assert_eq!(non_strict.verdict, HandoffVerdict::Accept);
    assert!(!non_strict.tree_root_match);
    let strict = verify_handoff(&ro, &bundle, None, "ws-1", true).unwrap();
    assert_eq!(strict.verdict, HandoffVerdict::Reject);
    assert!(!strict.tree_root_match);

    // Changing `c.rs` (readset item not in claims) -> Reject with `readset_changes`.
    let ev_c = make_event(
        9,
        8,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "c.rs",
        None,
        file_state(b"c-v1"),
        file_state(b"c-v2"),
    );
    db.insert_tx(8, &[ev_c]).unwrap();
    let rs_changed = verify_handoff(&ro, &bundle, None, "ws-1", false).unwrap();
    assert_eq!(rs_changed.verdict, HandoffVerdict::Reject);
    assert_eq!(rs_changed.readset_changes.len(), 1);
    assert_eq!(rs_changed.readset_changes[0].path.as_str(), "c.rs");

    // Changing `a.rs` (claim dependency) -> Reject with stale claim report.
    let ev_a = make_event(
        10,
        9,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "a.rs",
        None,
        file_state(b"a-v1"),
        file_state(b"a-v2"),
    );
    db.insert_tx(9, &[ev_a]).unwrap();
    let clm_changed = verify_handoff(&ro, &bundle, None, "ws-1", false).unwrap();
    assert_eq!(clm_changed.verdict, HandoffVerdict::Reject);
    assert_eq!(clm_changed.claims[0].status, ClaimStatus::Stale);
}

#[test]
fn test_threaded_race_register_claim_vs_insert_tx_zero_false_fresh() {
    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("meta.db");

    {
        let mut db = MetaDb::open(&db_path).unwrap();
        seed_file(&mut db, 1, 1, "main", "race.txt", b"v0");
    }

    let mut prev_bytes = b"v0".to_vec();

    for iter in 0..40u64 {
        let seq = iter + 2;
        let tx_id = iter + 2;
        let next_bytes = format!("v{}", iter + 1).into_bytes();
        {
            let db = MetaDb::open(&db_path).unwrap();
            record_read(
                &db,
                "agy-s1",
                "main",
                "race.txt",
                &prev_bytes,
                seq - 1,
                100 + iter as i64,
            );
        }

        let barrier = Arc::new(Barrier::new(2));
        let p_claim = db_path.clone();
        let b_claim = Arc::clone(&barrier);
        let t_claim = thread::spawn(move || {
            let mut db = MetaDb::open(&p_claim).unwrap();
            b_claim.wait();
            register_claim(
                &mut db,
                RegisterClaim {
                    branch_id: BranchId::new("main"),
                    session_id: SessionId::new("agy-s1"),
                    actor_id: Some(ActorId::new("agent:antigravity")),
                    kind: ClaimKind::Summary,
                    summary: format!("race iter {iter}"),
                    paths: Some(vec![RelPath::new("race.txt").unwrap()]),
                },
            )
            .unwrap()
        });

        let p_write = db_path.clone();
        let b_write = Arc::clone(&barrier);
        let prev_clone = prev_bytes.clone();
        let next_clone = next_bytes.clone();
        let t_write = thread::spawn(move || {
            let mut db = MetaDb::open(&p_write).unwrap();
            let ev = make_event(
                seq,
                tx_id,
                "agent:antigravity",
                "agy-s2",
                "write_file",
                OpKind::Write,
                "main",
                "race.txt",
                None,
                file_state(&prev_clone),
                file_state(&next_clone),
            );
            b_write.wait();
            db.insert_tx(tx_id, &[ev]).unwrap();
        });

        let registered = t_claim.join().unwrap();
        t_write.join().unwrap();

        // Regardless of which thread acquired BEGIN IMMEDIATE first, after both complete
        // the claim MUST be Stale in meta.db (0 false Fresh).
        let ro = MetaDb::open_read_only(&db_path).unwrap();
        let stored = list_claims(
            &ro,
            &ClaimFilter {
                ids: vec![registered.claim_id],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            stored[0].status,
            ClaimStatus::Stale,
            "false Fresh detected at iteration {iter}"
        );

        let mut rw = MetaDb::open(&db_path).unwrap();
        let verified = verify_claims(
            &mut rw,
            &ClaimFilter {
                ids: vec![registered.claim_id],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(verified[0].status, ClaimStatus::Stale);

        prev_bytes = next_bytes;
    }
}

struct RdwrProbe;

impl AttributionProbe for RdwrProbe {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        Ok(AttributedIdentity {
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new(view_id),
            tool: ToolContext {
                tool_name: "test".to_string(),
                pid,
                ppid: 1,
                exe_basename: "test".to_string(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
        })
    }
}

#[test]
fn test_rdwr_read_handle_captures_readset_only_when_clean() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (mut journal, _) = epochfs_core::wal_meta::Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

    // Seed initial baseline files into lower_dir + CAS + meta.db.
    let rel_clean = RelPath::new("clean_rdwr.txt").unwrap();
    let clean_bytes = b"clean-rdwr-bytes";
    let dirty_bytes = b"dirty-rdwr-bytes";
    fs::write(lower_dir.join("clean_rdwr.txt"), clean_bytes).unwrap();
    fs::write(lower_dir.join("dirty_rdwr.txt"), dirty_bytes).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &BranchId::new("main"))
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(40),
        },
        Arc::new(RdwrProbe),
    )
    .unwrap();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-rdwr");

    // 1. Open `clean_rdwr.txt` O_RDWR and read -> captures ReadSet entry!
    let clean_entry = view
        .lookup_op(ROOT_INODE_ID, OsStr::new("clean_rdwr.txt"))
        .unwrap();
    let (fh_clean, _) = view
        .open_existing(101, 1000, clean_entry.ino, open_flags::O_RDWR)
        .unwrap();
    let got = view.read_handle(fh_clean, 0, 64).unwrap();
    assert_eq!(got, clean_bytes);
    view.release_handle(101, 1000, fh_clean).unwrap();

    // 2. Open `dirty_rdwr.txt` O_RDWR | O_TRUNC and read -> must NOT record base hash in ReadSet.
    let dirty_entry = view
        .lookup_op(ROOT_INODE_ID, OsStr::new("dirty_rdwr.txt"))
        .unwrap();
    let (fh_dirty, _) = view
        .open_existing(
            101,
            1000,
            dirty_entry.ino,
            open_flags::O_RDWR | open_flags::O_TRUNC,
        )
        .unwrap();
    assert!(view.read_handle(fh_dirty, 0, 64).unwrap().is_empty());
    view.release_handle(101, 1000, fh_dirty).unwrap();

    let entries = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().list_readset(
                Some(&SessionId::new("agy-rdwr")),
                Some(&BranchId::new("main")),
            )
        })
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].rel_path, rel_clean);
    assert_eq!(entries[0].content_hash, ContentHash::of(clean_bytes));
}

#[test]
fn test_readset_a_b_a_content_revert_rebinds_latest_a_and_starts_fresh() {
    use epochfs_core::wal_meta::Journal;

    // 1. SQLite-level test under identical coarse nanosecond clock ticks (`last_read_ns == 100`).
    let tmp_db = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp_db.path());
    let h_a = seed_file(&mut db, 1, 1, "main", "cycle.txt", b"version-A");
    record_read(&db, "agy-s1", "main", "cycle.txt", b"version-A", 1, 100);

    let ev_b = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "cycle.txt",
        None,
        file_state(b"version-A"),
        file_state(b"version-B"),
    );
    db.insert_tx(2, &[ev_b]).unwrap();
    record_read(&db, "agy-s1", "main", "cycle.txt", b"version-B", 2, 100);

    let ev_a_again = make_event(
        3,
        3,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "cycle.txt",
        None,
        file_state(b"version-B"),
        file_state(b"version-A"),
    );
    db.insert_tx(3, &[ev_a_again]).unwrap();
    record_read(&db, "agy-s1", "main", "cycle.txt", b"version-A", 3, 100);

    let latest = latest_readset(&db, &SessionId::new("agy-s1"), &BranchId::new("main")).unwrap();
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0].content_hash, h_a);

    let clm = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "Claim after A -> B -> A under identical clock tick".to_string(),
            paths: Some(vec![RelPath::new("cycle.txt").unwrap()]),
        },
    )
    .unwrap();
    assert_eq!(clm.status, ClaimStatus::Fresh);
    assert_eq!(clm.dependencies[0].bound_hash, h_a);

    // 2. VFS-level test across 5 rounds of `A -> B -> A` through `ViewSessionCore`.
    struct CycleProbe;
    impl AttributionProbe for CycleProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let sess = if pid == 101 {
                "agy-reader"
            } else {
                "agy-writer"
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new(sess),
                tool: test_tool("vfs-test"),
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let tmp_vfs = tempdir().unwrap();
    let state_dir = tmp_vfs.path().join("state");
    let lower_dir = tmp_vfs.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("aba.txt"), b"A-payload").unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_millis(20),
        },
        Arc::new(CycleProbe),
    )
    .unwrap();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let attr = view
        .lookup_op(ROOT_INODE_ID, OsStr::new("aba.txt"))
        .unwrap();

    let vfs_write = |v: &mut ViewSessionCore, bytes: &[u8]| {
        let (wfh, _) = v
            .open_existing(
                202,
                1000,
                attr.ino,
                open_flags::O_WRONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        v.write_handle(202, wfh, 0, bytes).unwrap();
        v.flush_handle(202, 1000, wfh).unwrap();
        v.release_handle(202, 1000, wfh).unwrap();
        shared.flush_coalescer().unwrap();
    };
    let vfs_read = |v: &mut ViewSessionCore| -> Vec<u8> {
        let (rfh, _) = v
            .open_existing(101, 1000, attr.ino, open_flags::O_RDONLY)
            .unwrap();
        let data = v.read_handle(rfh, 0, 128).unwrap();
        v.release_handle(101, 1000, rfh).unwrap();
        data
    };

    for round in 0..5usize {
        let bytes_a = format!("round-{round}-A").into_bytes();
        let bytes_b = format!("round-{round}-B").into_bytes();
        let hash_a = ContentHash::of(&bytes_a);

        vfs_write(&mut view, &bytes_a);
        assert_eq!(vfs_read(&mut view), bytes_a);

        vfs_write(&mut view, &bytes_b);
        assert_eq!(vfs_read(&mut view), bytes_b);

        vfs_write(&mut view, &bytes_a);
        assert_eq!(vfs_read(&mut view), bytes_a);

        let (rs, claim) = {
            let mut vfs_db = MetaDb::open(state_dir.join("meta.db")).unwrap();
            let rs = readset_status(&vfs_db, Some(&SessionId::new("agy-reader")), &branch, false)
                .unwrap();
            let claim = register_claim(
                &mut vfs_db,
                RegisterClaim {
                    branch_id: branch.clone(),
                    session_id: SessionId::new("agy-reader"),
                    actor_id: Some(ActorId::new("agent:antigravity")),
                    kind: ClaimKind::Summary,
                    summary: format!("VFS A->B->A round {round}"),
                    paths: Some(vec![RelPath::new("aba.txt").unwrap()]),
                },
            )
            .unwrap();
            (rs, claim)
        };

        assert_eq!(rs.len(), 1);
        assert_eq!(rs[0].content_hash, hash_a, "round {round} readset hash");
        assert_eq!(
            rs[0].status,
            ClaimStatus::Fresh,
            "round {round} readset status"
        );
        assert_eq!(
            claim.status,
            ClaimStatus::Fresh,
            "round {round} claim status"
        );
        assert_eq!(claim.dependencies[0].bound_hash, hash_a);
    }
}

#[test]
fn test_retained_rdonly_fd_rebinds_readset_on_a_b_a_and_detects_stale_reread_on_a_b() {
    use epochfs_core::wal_meta::Journal;

    struct RetainedFdProbe;
    impl AttributionProbe for RetainedFdProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let sess = if pid == 101 {
                "agy-reader"
            } else {
                "agy-writer"
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new(sess),
                tool: test_tool("vfs-retained-fd"),
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("versions.txt"), b"version-A").unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_millis(20),
        },
        Arc::new(RetainedFdProbe),
    )
    .unwrap();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let attr = view
        .lookup_op(ROOT_INODE_ID, OsStr::new("versions.txt"))
        .unwrap();

    let writer_commit = |v: &mut ViewSessionCore, bytes: &[u8]| {
        let (wfh, _) = v
            .open_existing(
                202,
                1000,
                attr.ino,
                open_flags::O_WRONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        v.write_handle(202, wfh, 0, bytes).unwrap();
        v.flush_handle(202, 1000, wfh).unwrap();
        v.release_handle(202, 1000, wfh).unwrap();
        shared.flush_coalescer().unwrap();
    };

    let hash_a = ContentHash::of(b"version-A");
    let hash_b = ContentHash::of(b"version-B");

    // 1. Reader opens `fdA` (`O_RDONLY`), reads `A` (in two chunks to exercise sequential fast path),
    // and keeps `fdA` open.
    let (fd_a, _) = view
        .open_existing(101, 1000, attr.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(view.read_handle(fd_a, 0, 4).unwrap(), b"vers");
    assert_eq!(view.read_handle(fd_a, 4, 64).unwrap(), b"ion-A");

    // 2. Writer commits `B`. Reader opens `fdB`, reads `B`, and closes `fdB` (`ReadSet` -> `B`).
    writer_commit(&mut view, b"version-B");
    let (fd_b, _) = view
        .open_existing(101, 1000, attr.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(view.read_handle(fd_b, 0, 64).unwrap(), b"version-B");
    view.release_handle(101, 1000, fd_b).unwrap();

    // Case (b): While live workspace is still `B`, reader re-reads offset 0 on retained `fdA`
    // (observing snapshot `A`!). `ReadSet` must rebind back to `A`, so a claim against live `B`
    // is immediately `Stale` (NOT falsely `Fresh`).
    assert_eq!(view.read_handle(fd_a, 0, 64).unwrap(), b"version-A");
    {
        let mut db = MetaDb::open(state_dir.join("meta.db")).unwrap();
        let rs_stale =
            readset_status(&db, Some(&SessionId::new("agy-reader")), &branch, false).unwrap();
        assert_eq!(rs_stale.len(), 1);
        assert_eq!(rs_stale[0].content_hash, hash_a);
        assert_eq!(rs_stale[0].current_hash, Some(hash_b));
        assert_eq!(rs_stale[0].status, ClaimStatus::Stale);

        let stale_claim = register_claim(
            &mut db,
            RegisterClaim {
                branch_id: branch.clone(),
                session_id: SessionId::new("agy-reader"),
                actor_id: Some(ActorId::new("agent:antigravity")),
                kind: ClaimKind::Summary,
                summary: "Derived from stale snapshot fdA while workspace is at B".to_string(),
                paths: Some(vec![RelPath::new("versions.txt").unwrap()]),
            },
        )
        .unwrap();
        assert_eq!(stale_claim.status, ClaimStatus::Stale);
        assert_eq!(stale_claim.dependencies[0].bound_hash, hash_a);
    }

    // Re-read `B` on a fresh fd so `ReadSet` is once again bound to `B` before testing `A -> B -> A`.
    let (fd_b2, _) = view
        .open_existing(101, 1000, attr.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(view.read_handle(fd_b2, 0, 64).unwrap(), b"version-B");
    view.release_handle(101, 1000, fd_b2).unwrap();

    // Case (a): Writer restores `versions.txt` back to `A`. Reader reads offset 0 on retained `fdA`
    // (returning `A`). `ReadSet` must rebind from `B` back to `A` and produce a `Fresh` claim!
    writer_commit(&mut view, b"version-A");
    assert_eq!(view.read_handle(fd_a, 0, 64).unwrap(), b"version-A");
    view.release_handle(101, 1000, fd_a).unwrap();

    {
        let mut db = MetaDb::open(state_dir.join("meta.db")).unwrap();
        let rs_fresh =
            readset_status(&db, Some(&SessionId::new("agy-reader")), &branch, false).unwrap();
        assert_eq!(rs_fresh.len(), 1);
        assert_eq!(rs_fresh[0].content_hash, hash_a);
        assert_eq!(rs_fresh[0].current_hash, Some(hash_a));
        assert_eq!(rs_fresh[0].status, ClaimStatus::Fresh);

        let fresh_claim = register_claim(
            &mut db,
            RegisterClaim {
                branch_id: branch.clone(),
                session_id: SessionId::new("agy-reader"),
                actor_id: Some(ActorId::new("agent:antigravity")),
                kind: ClaimKind::Summary,
                summary: "Claim after A -> B -> A via retained O_RDONLY fdA".to_string(),
                paths: Some(vec![RelPath::new("versions.txt").unwrap()]),
            },
        )
        .unwrap();
        assert_eq!(fresh_claim.status, ClaimStatus::Fresh);
        assert_eq!(fresh_claim.dependencies[0].bound_hash, hash_a);
    }
}

/// Issue #7 exact sequence across two views (writer / reader), without any intermediate re-read on
/// the retained fd: A (fdA kept) -> B (read on a second fd, closed) -> A, then read fdA again.
#[test]
fn test_retained_rdonly_fd_across_two_views_rebinds_readset_after_a_b_a() {
    use epochfs_core::wal_meta::Journal;

    struct ViewProbe;
    impl AttributionProbe for ViewProbe {
        fn resolve(&self, view_id: &str, _pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(view_id),
                tool: test_tool("vfs-two-views"),
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("versions.txt"), b"version-A").unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_millis(20),
        },
        Arc::new(ViewProbe),
    )
    .unwrap();
    let mut writer = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "writer");
    let mut reader = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "reader");
    let w_ino = writer
        .lookup_op(ROOT_INODE_ID, OsStr::new("versions.txt"))
        .unwrap()
        .ino;
    let r_ino = reader
        .lookup_op(ROOT_INODE_ID, OsStr::new("versions.txt"))
        .unwrap()
        .ino;

    let commit = |v: &mut ViewSessionCore, bytes: &[u8]| {
        let (fh, _) = v
            .open_existing(202, 1000, w_ino, open_flags::O_WRONLY | open_flags::O_TRUNC)
            .unwrap();
        v.write_handle(202, fh, 0, bytes).unwrap();
        v.flush_handle(202, 1000, fh).unwrap();
        v.release_handle(202, 1000, fh).unwrap();
        shared.flush_coalescer().unwrap();
    };
    let reader_session = SessionId::new("reader");
    let bound_hash = || {
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let rs = readset_status(&db, Some(&reader_session), &branch, false).unwrap();
        assert_eq!(rs.len(), 1);
        (rs[0].content_hash, rs[0].status)
    };
    let hash_a = ContentHash::of(b"version-A");
    let hash_b = ContentHash::of(b"version-B");

    // 1. Reader keeps `fdA` after reading A.
    let (fd_a, _) = reader
        .open_existing(101, 1000, r_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(reader.read_handle(fd_a, 0, 64).unwrap(), b"version-A");
    assert_eq!(bound_hash(), (hash_a, ClaimStatus::Fresh));

    // 2. Writer commits B; reader reads it on another fd and closes that fd.
    commit(&mut writer, b"version-B");
    let (fd_b, _) = reader
        .open_existing(101, 1000, r_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(reader.read_handle(fd_b, 0, 64).unwrap(), b"version-B");
    reader.release_handle(101, 1000, fd_b).unwrap();
    assert_eq!(bound_hash(), (hash_b, ClaimStatus::Fresh));

    // 3. Writer restores A; reader re-reads offset 0 on the retained `fdA`.
    commit(&mut writer, b"version-A");
    assert_eq!(reader.read_handle(fd_a, 0, 64).unwrap(), b"version-A");

    // 4. ReadSet and a new claim bind the A the reader last actually read, hence `Fresh`.
    assert_eq!(bound_hash(), (hash_a, ClaimStatus::Fresh));
    let mut db = MetaDb::open(state_dir.join("meta.db")).unwrap();
    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: reader_session.clone(),
            actor_id: Some(ActorId::new("agent:reader")),
            kind: ClaimKind::TestResult,
            summary: "Checked retained fd".to_string(),
            paths: Some(vec![RelPath::new("versions.txt").unwrap()]),
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Fresh);
    assert_eq!(claim.dependencies[0].bound_hash, hash_a);
    reader.release_handle(101, 1000, fd_a).unwrap();
}

#[test]
fn test_readset_v2_migration_idempotent_and_batch_upsert_semantics() {
    use epochfs_core::model::ReadSetEntry;

    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("v1_readsets.db");
    let h_v1 = ContentHash::of(b"legacy-v1-read");
    let h_v2 = ContentHash::of(b"batch-v2-read");

    // 1. Construct a strict v1 database (`schema_version = '1'`, 6-column `readsets`).
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE meta_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta_kv(key, value) VALUES ('schema_version', '1');
             CREATE TABLE events (seq INTEGER PRIMARY KEY, tx_id INTEGER NOT NULL, timestamp_ns INTEGER NOT NULL, actor_id TEXT NOT NULL, session_id TEXT NOT NULL, tool_name TEXT NOT NULL, pid INTEGER, ppid INTEGER, exe_basename TEXT, trust_level TEXT NOT NULL, evidence TEXT NOT NULL, op TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, dst_path TEXT, inode_id INTEGER NOT NULL, before_state TEXT NOT NULL, after_state TEXT NOT NULL, meta TEXT NOT NULL);
             CREATE TABLE tree_entries (branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, kind TEXT NOT NULL, mode INTEGER NOT NULL, size INTEGER NOT NULL, blake3 TEXT, updated_seq INTEGER NOT NULL, PRIMARY KEY(branch_id, rel_path));
             CREATE TABLE checkpoints (cp_id INTEGER PRIMARY KEY, name TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, tree_root TEXT NOT NULL, in_flight_handles TEXT NOT NULL DEFAULT '[]', note TEXT, created_ns INTEGER NOT NULL, UNIQUE(branch_id, name));
             CREATE TABLE branches (branch_id TEXT PRIMARY KEY, parent_branch TEXT, parent_seq INTEGER, fork_event_seq INTEGER NOT NULL, head_tree_root TEXT NOT NULL, created_ns INTEGER NOT NULL);
             CREATE TABLE readsets (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, content_hash TEXT NOT NULL, first_seq INTEGER NOT NULL, last_read_ns INTEGER NOT NULL, PRIMARY KEY(session_id, branch_id, rel_path, content_hash));
             CREATE TABLE claims (claim_id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL, summary TEXT NOT NULL, deps TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Fresh','Stale')), created_seq INTEGER NOT NULL, stale_reason TEXT, branch_id TEXT NOT NULL DEFAULT 'main', actor_id TEXT NOT NULL DEFAULT '', created_ns INTEGER NOT NULL DEFAULT 0, stale_seq INTEGER);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO readsets (session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns) VALUES ('sess-v1', 'main', 'src/old.rs', ?1, 7, 500)",
            params![h_v1.to_hex()],
        )
        .unwrap();
    }

    // 2. Pre-migration read-only open succeeds with default v2 attribution values.
    {
        let ro = MetaDb::open_read_only(&db_path).unwrap();
        assert_eq!(ro.schema_version().unwrap(), "1");
        let entries = ro.list_readset(None, None).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].session_id.as_str(), "sess-v1");
        assert_eq!(entries[0].actor_id.as_str(), "");
        assert_eq!(entries[0].last_tool_name, "");
        assert_eq!(entries[0].trust_level, TrustLevel::L1);
    }

    // 3. Read-write open performs atomic v1 -> v2 online migration and preserves existing rows.
    let db = MetaDb::open(&db_path).unwrap();
    assert_eq!(db.schema_version().unwrap(), "2");
    let col_count: i64 = db
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('readsets') WHERE name IN ('actor_id', 'last_tool_name', 'trust_level')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(col_count, 3);
    let migrated = db.list_readset(None, None).unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(migrated[0].first_seq, 7);
    assert_eq!(migrated[0].last_read_ns, 500);
    assert_eq!(migrated[0].actor_id.as_str(), "");
    assert_eq!(migrated[0].last_tool_name, "");
    assert_eq!(migrated[0].trust_level, TrustLevel::L1);

    // 4. Re-opening is completely idempotent.
    drop(db);
    let db = MetaDb::open(&db_path).unwrap();
    assert_eq!(db.schema_version().unwrap(), "2");

    // 5. `batch_upsert_readset_entries` preserves MIN(first_seq), MAX(last_read_ns),
    // non-empty actor_id / last_tool_name, and updates trust_level.
    db.batch_upsert_readset_entries(&[
        ReadSetEntry {
            session_id: SessionId::new("sess-v1"),
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("src/old.rs").unwrap(),
            content_hash: h_v1,
            first_seq: 12,
            last_read_ns: 900,
            actor_id: ActorId::new("agent:antigravity"),
            last_tool_name: "python3".to_string(),
            trust_level: TrustLevel::L3,
        },
        ReadSetEntry {
            session_id: SessionId::new("sess-v1"),
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("src/new.rs").unwrap(),
            content_hash: h_v2,
            first_seq: 10,
            last_read_ns: 800,
            actor_id: ActorId::new("agent:claude-code"),
            last_tool_name: "rg".to_string(),
            trust_level: TrustLevel::L2,
        },
    ])
    .unwrap();

    // Conflict update with smaller `first_seq`, smaller `last_read_ns`, and empty actor/tool.
    db.batch_upsert_readset_entries(&[
        ReadSetEntry {
            session_id: SessionId::new("sess-v1"),
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("src/old.rs").unwrap(),
            content_hash: h_v1,
            first_seq: 3,
            last_read_ns: 600,
            actor_id: ActorId::new(""),
            last_tool_name: String::new(),
            trust_level: TrustLevel::L3,
        },
        ReadSetEntry {
            session_id: SessionId::new("sess-v1"),
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("src/new.rs").unwrap(),
            content_hash: h_v2,
            first_seq: 15,
            last_read_ns: 1200,
            actor_id: ActorId::new("agent:codex"),
            last_tool_name: "pytest".to_string(),
            trust_level: TrustLevel::L3,
        },
    ])
    .unwrap();

    let rows = db
        .list_readset(
            Some(&SessionId::new("sess-v1")),
            Some(&BranchId::new("main")),
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    let old_row = rows
        .iter()
        .find(|r| r.rel_path.as_str() == "src/old.rs")
        .unwrap();
    assert_eq!(old_row.first_seq, 3, "MIN(7, 12, 3) == 3");
    assert_eq!(old_row.last_read_ns, 900, "MAX(500, 900, 600) == 900");
    assert_eq!(old_row.actor_id.as_str(), "agent:antigravity");
    assert_eq!(old_row.last_tool_name, "python3");
    assert_eq!(old_row.trust_level, TrustLevel::L3);

    let new_row = rows
        .iter()
        .find(|r| r.rel_path.as_str() == "src/new.rs")
        .unwrap();
    assert_eq!(new_row.first_seq, 10, "MIN(10, 15) == 10");
    assert_eq!(new_row.last_read_ns, 1200, "MAX(800, 1200) == 1200");
    assert_eq!(new_row.actor_id.as_str(), "agent:codex");
    assert_eq!(new_row.last_tool_name, "pytest");
    assert_eq!(new_row.trust_level, TrustLevel::L3);
}

#[test]
fn test_pending_readset_buffer_3col_attribution_batch_cap_periodic_and_all_barriers() {
    use std::time::Instant;

    use epochfs_core::runtime::READSET_BATCH_CAP;
    use epochfs_core::security_gc::gc::{GcOptions, run_gc};
    use epochfs_core::wal_meta::Journal;
    use rusqlite::OpenFlags;

    struct AttributedReadProbe;
    impl AttributionProbe for AttributedReadProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let (tool_name, trust) = match pid {
                101 => ("pytest", TrustLevel::L3),
                102 => ("cargo-test", TrustLevel::L2),
                _ => ("writer-tool", TrustLevel::L3),
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(format!("sess-{view_id}")),
                tool: ToolContext {
                    tool_name: tool_name.to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: tool_name.to_string(),
                },
                trust_level: trust,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let raw_sqlite_readset_count = |db_file: &Path| -> i64 {
        let conn = Connection::open_with_flags(db_file, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        conn.query_row("SELECT COUNT(*) FROM readsets", [], |r| r.get(0))
            .unwrap()
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    for idx in 0..12 {
        fs::write(
            lower_dir.join(format!("f{idx}.txt")),
            format!("payload-{idx}"),
        )
        .unwrap();
    }

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    // Long 10s periodic window so NO background timer fires during immediate barrier checks!
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas.clone(),
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(AttributedReadProbe),
    )
    .unwrap();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "antigravity");
    let db_file = state_dir.join("meta.db");

    let read_file_once = |v: &mut ViewSessionCore, pid: u32, name: &str, flags: i32| {
        let attr = v.lookup_op(ROOT_INODE_ID, OsStr::new(name)).unwrap();
        let (fh, _) = v.open_existing(pid, 1000, attr.ino, flags).unwrap();
        let _ = v.read_handle(fh, 0, 64).unwrap();
        v.release_handle(pid, 1000, fh).unwrap();
    };

    // 1. Pure reads buffer in memory (`pending_readset_len == 2`, raw SQLite rows == 0).
    read_file_once(&mut view, 101, "f0.txt", open_flags::O_RDONLY);
    read_file_once(&mut view, 102, "f1.txt", open_flags::O_RDWR);
    assert_eq!(shared.engine().pending_readset_len(), 2);
    assert_eq!(raw_sqlite_readset_count(&db_file), 0);

    // Barrier (4): `readset_status` flushes immediately before 10s window and exposes 3-column attribution.
    {
        let ro = MetaDb::open_read_only(&db_file).unwrap();
        let rs = readset_status(
            &ro,
            Some(&SessionId::new("sess-antigravity")),
            &branch,
            false,
        )
        .unwrap();
        assert_eq!(shared.engine().pending_readset_len(), 0);
        assert_eq!(raw_sqlite_readset_count(&db_file), 2);
        assert_eq!(rs.len(), 2);

        let e0 = rs.iter().find(|e| e.rel_path.as_str() == "f0.txt").unwrap();
        assert_eq!(e0.actor_id.as_str(), "agent:antigravity");
        assert_eq!(e0.last_tool_name, "pytest");
        assert_eq!(e0.trust_level, TrustLevel::L3);

        let e1 = rs.iter().find(|e| e.rel_path.as_str() == "f1.txt").unwrap();
        assert_eq!(e1.actor_id.as_str(), "agent:antigravity");
        assert_eq!(e1.last_tool_name, "cargo-test");
        assert_eq!(e1.trust_level, TrustLevel::L2);
    }

    // Barrier (1) & (2): `register_claim`, `list_claims`, `verify_claims`.
    read_file_once(&mut view, 101, "f2.txt", open_flags::O_RDONLY);
    assert_eq!(shared.engine().pending_readset_len(), 1);
    {
        let mut db = MetaDb::open(&db_file).unwrap();
        let clm = register_claim(
            &mut db,
            RegisterClaim {
                branch_id: branch.clone(),
                session_id: SessionId::new("sess-antigravity"),
                actor_id: Some(ActorId::new("agent:antigravity")),
                kind: ClaimKind::TestResult,
                summary: "f2 immediate barrier claim".to_string(),
                paths: Some(vec![RelPath::new("f2.txt").unwrap()]),
            },
        )
        .unwrap();
        assert_eq!(clm.status, ClaimStatus::Fresh);
        assert_eq!(shared.engine().pending_readset_len(), 0);
        assert_eq!(raw_sqlite_readset_count(&db_file), 3);

        read_file_once(&mut view, 101, "f3.txt", open_flags::O_RDONLY);
        assert_eq!(shared.engine().pending_readset_len(), 1);
        let _ = list_claims(&db, &ClaimFilter::default()).unwrap();
        assert_eq!(shared.engine().pending_readset_len(), 0);

        read_file_once(&mut view, 101, "f4.txt", open_flags::O_RDONLY);
        assert_eq!(shared.engine().pending_readset_len(), 1);
        let _ = verify_claims(&mut db, &ClaimFilter::default()).unwrap();
        assert_eq!(shared.engine().pending_readset_len(), 0);
    }

    // Barrier (3): `export_handoff` & `verify_handoff`.
    read_file_once(&mut view, 101, "f5.txt", open_flags::O_RDONLY);
    assert_eq!(shared.engine().pending_readset_len(), 1);
    {
        let mut db = MetaDb::open(&db_file).unwrap();
        let bundle = export_handoff(
            &mut db,
            HandoffExportRequest {
                workspace_id: "ws-barrier".to_string(),
                branch_id: branch.clone(),
                session_id: SessionId::new("sess-antigravity"),
                checkpoint: None,
            },
        )
        .unwrap();
        assert_eq!(shared.engine().pending_readset_len(), 0);
        assert!(
            bundle
                .readset
                .iter()
                .any(|r| r.rel_path.as_str() == "f5.txt")
        );

        read_file_once(&mut view, 101, "f6.txt", open_flags::O_RDONLY);
        assert_eq!(shared.engine().pending_readset_len(), 1);
        let rep = verify_handoff(&db, &bundle, None, "ws-barrier", false).unwrap();
        assert_eq!(rep.verdict, HandoffVerdict::Accept);
        assert_eq!(shared.engine().pending_readset_len(), 0);
    }

    // Barrier (6): `create_checkpoint_live`.
    read_file_once(&mut view, 101, "f7.txt", open_flags::O_RDONLY);
    assert_eq!(shared.engine().pending_readset_len(), 1);
    shared
        .create_checkpoint_live("cp-barrier", None, None)
        .unwrap();
    assert_eq!(shared.engine().pending_readset_len(), 0);
    assert_eq!(raw_sqlite_readset_count(&db_file), 8);

    // Barrier (7): `fsync_handle` and `fsyncdir_op`.
    {
        let attr8 = view.lookup_op(ROOT_INODE_ID, OsStr::new("f8.txt")).unwrap();
        let (fh8, _) = view
            .open_existing(101, 1000, attr8.ino, open_flags::O_RDONLY)
            .unwrap();
        let _ = view.read_handle(fh8, 0, 64).unwrap();
        assert_eq!(shared.engine().pending_readset_len(), 1);
        view.fsync_handle(101, 1000, fh8, false).unwrap();
        assert_eq!(shared.engine().pending_readset_len(), 0);
        assert_eq!(raw_sqlite_readset_count(&db_file), 9);
        view.release_handle(101, 1000, fh8).unwrap();

        read_file_once(&mut view, 101, "f9.txt", open_flags::O_RDONLY);
        assert_eq!(shared.engine().pending_readset_len(), 1);
        let dir_fh = view.opendir_op(ROOT_INODE_ID).unwrap();
        view.fsyncdir_op(ROOT_INODE_ID, dir_fh, false).unwrap();
        view.releasedir_op(dir_fh);
        assert_eq!(shared.engine().pending_readset_len(), 0);
        assert_eq!(raw_sqlite_readset_count(&db_file), 10);
    }

    // Barrier (8): `run_gc` flushes pending ReadSets before scanning live CAS references.
    read_file_once(&mut view, 101, "f10.txt", open_flags::O_RDONLY);
    assert_eq!(shared.engine().pending_readset_len(), 1);
    let _gc_rep = run_gc(
        &state_dir,
        &GcOptions {
            branch: None,
            dry_run: true,
            grace_secs: 0,
            keep_events: None,
        },
    )
    .unwrap();
    assert_eq!(shared.engine().pending_readset_len(), 0);
    assert_eq!(raw_sqlite_readset_count(&db_file), 11);

    // `READSET_BATCH_CAP` (256) automatic background flush under the 10s periodic window!
    let batch_count = READSET_BATCH_CAP + 4;
    for idx in 0..batch_count {
        let name = format!("cap_{idx}.txt");
        let payload = format!("cap-payload-{idx}");
        fs::write(lower_dir.join(&name), payload.as_bytes()).unwrap();
        cas.put_bytes(payload.as_bytes()).unwrap();
        read_file_once(&mut view, 101, &name, open_flags::O_RDONLY);
    }
    let start = Instant::now();
    while raw_sqlite_readset_count(&db_file) < (11 + READSET_BATCH_CAP as i64) {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "BATCH_CAP=256 failed to trigger background flush before 10s window"
        );
        thread::sleep(Duration::from_millis(10));
    }

    // Barrier (9): `shutdown` flushes remaining tail entries (`+ 4` + `f11.txt`) synchronously.
    read_file_once(&mut view, 101, "f11.txt", open_flags::O_RDONLY);
    drop(view);
    shared.shutdown();
    assert_eq!(raw_sqlite_readset_count(&db_file), 12 + batch_count as i64);

    // Periodic ~60ms background tick flush without hitting BATCH_CAP or explicit barrier.
    let tmp_tick = tempdir().unwrap();
    let tick_state = tmp_tick.path().join("state");
    let tick_lower = tmp_tick.path().join("lower");
    fs::create_dir_all(&tick_lower).unwrap();
    fs::write(tick_lower.join("tick.txt"), b"periodic-tick").unwrap();
    let (mut tick_journal, _) = Journal::open(&tick_state).unwrap();
    let tick_cas = CasStore::open(&tick_state, CasConfig::default()).unwrap();
    let tick_router = PathRouter::load(&tick_lower).unwrap();
    tick_journal
        .ensure_baseline_seeded(&tick_lower, &tick_cas, &tick_router, &branch)
        .unwrap();
    let tick_shared = SharedInterceptRuntime::new(
        tick_lower,
        tick_journal,
        tick_cas,
        InterceptConfig {
            state_dir: tick_state.clone(),
            branch_id: branch,
            coalesce_window: Duration::from_millis(60),
        },
        Arc::new(AttributedReadProbe),
    )
    .unwrap();
    let mut tick_view = ViewSessionCore::with_shared_runtime(Arc::clone(&tick_shared), "tickview");
    read_file_once(&mut tick_view, 101, "tick.txt", open_flags::O_RDONLY);
    assert_eq!(tick_shared.engine().pending_readset_len(), 1);
    let tick_db_file = tick_state.join("meta.db");
    let wait_start = Instant::now();
    while raw_sqlite_readset_count(&tick_db_file) < 1 {
        assert!(
            wait_start.elapsed() < Duration::from_secs(2),
            "periodic flusher tick did not drain pending ReadSet buffer"
        );
        thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(tick_shared.engine().pending_readset_len(), 0);
}

#[test]
fn test_pending_readset_buffer_preserves_open_rdonly_a_b_a_dynamic_rebinding_with_3col_attribution()
{
    use epochfs_core::wal_meta::Journal;

    struct RebindProbe;
    impl AttributionProbe for RebindProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let tool = match pid {
                101 => "python3",
                102 => "rg",
                _ => "editor",
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(view_id),
                tool: ToolContext {
                    tool_name: tool.to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: tool.to_string(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("limit.conf"), b"100\n").unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    // Use a 10s coalesce_window so the entire A -> B -> A sequence on retained fdA happens
    // inside `PendingReadSetBuffer` before being flushed by the claim barrier!
    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(RebindProbe),
    )
    .unwrap();
    let mut reader = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "reader-v2");
    let mut writer = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "writer-v2");

    let r_ino = reader
        .lookup_op(ROOT_INODE_ID, OsStr::new("limit.conf"))
        .unwrap()
        .ino;
    let w_ino = writer
        .lookup_op(ROOT_INODE_ID, OsStr::new("limit.conf"))
        .unwrap()
        .ino;

    let write_and_fsync = |v: &mut ViewSessionCore, data: &[u8]| {
        let (wfh, _) = v
            .open_existing(201, 1000, w_ino, open_flags::O_WRONLY | open_flags::O_TRUNC)
            .unwrap();
        v.write_handle(201, wfh, 0, data).unwrap();
        // Seal without fsync + flush coalescer path only so PendingReadSetBuffer stays buffered!
        v.flush_handle(201, 1000, wfh).unwrap();
        v.release_handle(201, 1000, wfh).unwrap();
        shared
            .engine()
            .flush_path_or_prefix(&branch, &RelPath::new("limit.conf").unwrap())
            .unwrap();
    };

    let h_100 = ContentHash::of(b"100\n");
    let h_200 = ContentHash::of(b"200\n");

    // 1. Reader opens fd_a (pid 101 -> tool "python3"), reads "100\n", and retains fd_a open.
    let (fd_a, _) = reader
        .open_existing(101, 1000, r_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(reader.read_handle(fd_a, 0, 32).unwrap(), b"100\n");

    // 2. Writer updates to "200\n"; Reader opens fd_b (pid 102 -> tool "rg"), reads "200\n", closes fd_b.
    write_and_fsync(&mut writer, b"200\n");
    let (fd_b, _) = reader
        .open_existing(102, 1000, r_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(reader.read_handle(fd_b, 0, 32).unwrap(), b"200\n");
    reader.release_handle(102, 1000, fd_b).unwrap();

    // 3. Writer reverts to "100\n"; Reader re-reads on retained fd_a!
    write_and_fsync(&mut writer, b"100\n");
    assert_eq!(reader.read_handle(fd_a, 0, 32).unwrap(), b"100\n");
    reader.release_handle(101, 1000, fd_a).unwrap();

    // Both `h_100` and `h_200` are still in `PendingReadSetBuffer` prior to barrier.
    assert_eq!(shared.engine().pending_readset_len(), 2);

    // 4. Barrier flushes in-memory `A -> B -> A` batch and binds Fresh `h_100` with 3-col attribution!
    let mut db = MetaDb::open(state_dir.join("meta.db")).unwrap();
    let rs = readset_status(&db, Some(&SessionId::new("reader-v2")), &branch, false).unwrap();
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0].content_hash, h_100);
    assert_eq!(rs[0].status, ClaimStatus::Fresh);
    assert_eq!(
        rs[0].first_seq, 0,
        "MIN(first_seq) from initial baseline read preserved"
    );
    assert_eq!(rs[0].actor_id.as_str(), "agent:reader-v2");
    assert_eq!(rs[0].last_tool_name, "python3");
    assert_eq!(rs[0].trust_level, TrustLevel::L3);

    let all_rs = readset_status(&db, Some(&SessionId::new("reader-v2")), &branch, true).unwrap();
    assert_eq!(all_rs.len(), 2);
    let b_entry = all_rs.iter().find(|e| e.content_hash == h_200).unwrap();
    assert_eq!(b_entry.last_tool_name, "rg");
    assert!(rs[0].last_read_ns > b_entry.last_read_ns);

    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch,
            session_id: SessionId::new("reader-v2"),
            actor_id: Some(ActorId::new("agent:reader-v2")),
            kind: ClaimKind::TestResult,
            summary: "Buffered A->B->A retained fd dynamic rebinding".to_string(),
            paths: Some(vec![RelPath::new("limit.conf").unwrap()]),
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Fresh);
    assert_eq!(claim.dependencies[0].bound_hash, h_100);
}

#[test]
fn test_kernel_cache_invalidator_fires_outside_locks_across_all_six_mutation_classes() {
    use std::ffi::OsString;
    use std::sync::{Mutex, Weak};

    use epochfs_core::intercept::SetattrSpec;
    use epochfs_core::model::ConflictKeepStrategy;
    use epochfs_core::platform::KernelCacheInvalidator;
    use epochfs_core::staging::PendingFileTime;
    use epochfs_core::version::RestoreOptions;
    use epochfs_core::wal_meta::Journal;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum RecordedInvalidation {
        Inode {
            exclude_view: Option<String>,
            ino: u64,
        },
        Entry {
            exclude_view: Option<String>,
            parent_ino: u64,
            name: OsString,
        },
    }

    struct RecordingCacheInvalidator {
        runtime: Weak<SharedInterceptRuntime>,
        events: Mutex<Vec<RecordedInvalidation>>,
    }

    impl RecordingCacheInvalidator {
        fn assert_all_locks_released(&self, ctx: &str) {
            let rt = self
                .runtime
                .upgrade()
                .expect("SharedInterceptRuntime alive during callback");
            assert!(
                !rt.any_core_lock_held(),
                "Deadlock-Free Rule violated during {ctx}: internal lock was still held!"
            );
        }

        fn take(&self) -> Vec<RecordedInvalidation> {
            std::mem::take(&mut *self.events.lock().unwrap())
        }
    }

    impl KernelCacheInvalidator for RecordingCacheInvalidator {
        fn invalidate_inode(&self, exclude_view: Option<&str>, ino: u64) {
            self.assert_all_locks_released("invalidate_inode");
            self.events
                .lock()
                .unwrap()
                .push(RecordedInvalidation::Inode {
                    exclude_view: exclude_view.map(str::to_owned),
                    ino,
                });
        }

        fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr) {
            self.assert_all_locks_released("invalidate_entry");
            self.events
                .lock()
                .unwrap()
                .push(RecordedInvalidation::Entry {
                    exclude_view: exclude_view.map(str::to_owned),
                    parent_ino,
                    name: name.to_os_string(),
                });
        }
    }

    struct TwoViewProbe;
    impl AttributionProbe for TwoViewProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(view_id),
                tool: ToolContext {
                    tool_name: "vfs-inval-test".to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: "vfs-inval-test".to_string(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_millis(20),
        },
        Arc::new(TwoViewProbe),
    )
    .unwrap();

    let recorder = Arc::new(RecordingCacheInvalidator {
        runtime: Arc::downgrade(&shared),
        events: Mutex::new(Vec::new()),
    });
    shared.set_cache_invalidator(Arc::clone(&recorder) as Arc<dyn KernelCacheInvalidator>);

    let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "view-a");
    let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "view-b");

    // 1. Class: Create / Mkdir / Symlink -> `invalidate_entry(Some("view-a"), parent, name)`
    let dir_attr = view_a
        .mkdir_op(101, 1000, ROOT_INODE_ID, OsStr::new("sub"), 0o755, 0)
        .unwrap();
    assert_eq!(
        recorder.take(),
        vec![RecordedInvalidation::Entry {
            exclude_view: Some("view-a".into()),
            parent_ino: ROOT_INODE_ID,
            name: OsString::from("sub"),
        }]
    );

    let sym_attr = match view_a.symlink_op(
        101,
        1000,
        dir_attr.ino,
        OsStr::new("link.txt"),
        Path::new("target.txt"),
    ) {
        Ok(attr) => {
            assert_eq!(
                recorder.take(),
                vec![RecordedInvalidation::Entry {
                    exclude_view: Some("view-a".into()),
                    parent_ino: dir_attr.ino,
                    name: OsString::from("link.txt"),
                }]
            );
            Some(attr)
        }
        #[cfg(windows)]
        Err(err) if err == epochfs_core::intercept::errno::EPERM => {
            // Unprivileged Windows NTFS cannot create symlinks (ERROR_PRIVILEGE_NOT_HELD -> EPERM);
            // degrade only the symlink sub-assertion while still verifying all remaining classes.
            assert!(recorder.take().is_empty());
            None
        }
        Err(err) => panic!("symlink_op failed unexpectedly with errno {err}"),
    };

    let (file_attr, fh_create, _) = view_a
        .create_file(
            101,
            1000,
            dir_attr.ino,
            OsStr::new("a.txt"),
            0o644,
            0,
            open_flags::O_WRONLY,
        )
        .unwrap();
    assert_eq!(
        recorder.take(),
        vec![RecordedInvalidation::Entry {
            exclude_view: Some("view-a".into()),
            parent_ino: dir_attr.ino,
            name: OsString::from("a.txt"),
        }]
    );

    // 2. Class: Write / Truncate seal -> `invalidate_inode(Some("view-a"), file_attr.ino)`
    view_a.write_handle(101, fh_create, 0, b"hello-v1").unwrap();
    assert!(
        recorder.take().is_empty(),
        "staging write before seal must not fire invalidation"
    );
    view_a.flush_handle(101, 1000, fh_create).unwrap();
    view_a.release_handle(101, 1000, fh_create).unwrap();
    assert_eq!(
        recorder.take(),
        vec![RecordedInvalidation::Inode {
            exclude_view: Some("view-a".into()),
            ino: file_attr.ino,
        }]
    );

    // Create checkpoint `cp-v1` while `sub/a.txt` is at `hello-v1`.
    shared.create_checkpoint_live("cp-v1", None, None).unwrap();

    // 3. Class: Chmod / Utimens / Truncate (`setattr_op`) -> `invalidate_inode(Some("view-a"), ino)`
    view_a
        .setattr_op(
            101,
            1000,
            file_attr.ino,
            SetattrSpec {
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        recorder.take(),
        vec![RecordedInvalidation::Inode {
            exclude_view: Some("view-a".into()),
            ino: file_attr.ino,
        }]
    );

    view_a
        .setattr_op(
            101,
            1000,
            file_attr.ino,
            SetattrSpec {
                mtime: PendingFileTime::Now,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        recorder.take(),
        vec![RecordedInvalidation::Inode {
            exclude_view: Some("view-a".into()),
            ino: file_attr.ino,
        }]
    );

    // 4. Class: Rename (including overwriting an existing destination inode)
    let (dst_attr, dst_fh, _) = view_a
        .create_file(
            101,
            1000,
            ROOT_INODE_ID,
            OsStr::new("moved.txt"),
            0o644,
            0,
            open_flags::O_WRONLY,
        )
        .unwrap();
    view_a.write_handle(101, dst_fh, 0, b"old-dst").unwrap();
    view_a.release_handle(101, 1000, dst_fh).unwrap();
    let _ = recorder.take();

    view_a
        .rename_op(
            101,
            1000,
            dir_attr.ino,
            OsStr::new("a.txt"),
            ROOT_INODE_ID,
            OsStr::new("moved.txt"),
            0,
        )
        .unwrap();
    let rename_events = recorder.take();
    assert!(rename_events.contains(&RecordedInvalidation::Entry {
        exclude_view: Some("view-a".into()),
        parent_ino: dir_attr.ino,
        name: OsString::from("a.txt"),
    }));
    assert!(rename_events.contains(&RecordedInvalidation::Entry {
        exclude_view: Some("view-a".into()),
        parent_ino: ROOT_INODE_ID,
        name: OsString::from("moved.txt"),
    }));
    assert!(rename_events.contains(&RecordedInvalidation::Inode {
        exclude_view: Some("view-a".into()),
        ino: file_attr.ino,
    }));
    assert!(rename_events.contains(&RecordedInvalidation::Inode {
        exclude_view: Some("view-a".into()),
        ino: dst_attr.ino,
    }));

    // 5. Class: Unlink / Rmdir -> `invalidate_entry` + `invalidate_inode`
    let (unlink_name, unlink_ino) = if let Some(attr) = sym_attr {
        (OsString::from("link.txt"), attr.ino)
    } else {
        let (tmp_attr, tmp_fh, _) = view_a
            .create_file(
                101,
                1000,
                dir_attr.ino,
                OsStr::new("unlink_target.txt"),
                0o644,
                0,
                open_flags::O_WRONLY,
            )
            .unwrap();
        view_a.release_handle(101, 1000, tmp_fh).unwrap();
        let _ = recorder.take();
        (OsString::from("unlink_target.txt"), tmp_attr.ino)
    };
    view_a
        .remove_entry_op(101, 1000, dir_attr.ino, &unlink_name, false)
        .unwrap();
    assert_eq!(
        recorder.take(),
        vec![
            RecordedInvalidation::Entry {
                exclude_view: Some("view-a".into()),
                parent_ino: dir_attr.ino,
                name: unlink_name,
            },
            RecordedInvalidation::Inode {
                exclude_view: Some("view-a".into()),
                ino: unlink_ino,
            },
        ]
    );

    view_a
        .remove_entry_op(101, 1000, ROOT_INODE_ID, OsStr::new("sub"), true)
        .unwrap();
    assert_eq!(
        recorder.take(),
        vec![
            RecordedInvalidation::Entry {
                exclude_view: Some("view-a".into()),
                parent_ino: ROOT_INODE_ID,
                name: OsString::from("sub"),
            },
            RecordedInvalidation::Inode {
                exclude_view: Some("view-a".into()),
                ino: dir_attr.ino,
            },
        ]
    );

    // 6a. Class: Control-plane `restore_live` -> `exclude_view == None` broadcast!
    shared
        .restore_live(RestoreOptions {
            rev: "cp-v1".to_string(),
            force: true,
            ..Default::default()
        })
        .unwrap();
    let restore_events = recorder.take();
    assert!(
        restore_events.contains(&RecordedInvalidation::Entry {
            exclude_view: None,
            parent_ino: ROOT_INODE_ID,
            name: OsString::from("moved.txt"),
        }),
        "restore_events: {restore_events:?}"
    );
    assert!(
        restore_events.contains(&RecordedInvalidation::Inode {
            exclude_view: None,
            ino: file_attr.ino,
        }),
        "restore_events: {restore_events:?}"
    );

    // 6b. Class: Control-plane `resolve_conflict_live` -> `exclude_view == None` broadcast!
    let restored_sub = view_a.lookup_op(ROOT_INODE_ID, OsStr::new("sub")).unwrap();
    let restored_a = view_a
        .lookup_op(restored_sub.ino, OsStr::new("a.txt"))
        .unwrap();
    let _ = view_b.lookup_op(ROOT_INODE_ID, OsStr::new("sub")).unwrap();
    let (fh_a_cfl, _) = view_a
        .open_existing(
            101,
            1000,
            restored_a.ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    let (fh_b_cfl, _) = view_b
        .open_existing(
            202,
            1000,
            restored_a.ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    view_a
        .write_handle(101, fh_a_cfl, 0, b"view-a-150")
        .unwrap();
    view_a.release_handle(101, 1000, fh_a_cfl).unwrap();
    view_b
        .write_handle(202, fh_b_cfl, 0, b"view-b-200")
        .unwrap();
    view_b.release_handle(202, 1000, fh_b_cfl).unwrap();

    // Look up the generated sidecar so it also has a live inode in `SharedInodeTable`.
    let dir_entries = view_a.read_dir_entries(restored_sub.ino).unwrap();
    let sidecar_name = dir_entries
        .iter()
        .find(|e| e.name.to_string_lossy().contains(".epochfs-conflict."))
        .expect("sidecar created")
        .name
        .clone();
    let sidecar_attr = view_a.lookup_op(restored_sub.ino, &sidecar_name).unwrap();
    let _ = recorder.take();

    let conflicts = shared
        .engine()
        .with_journal_mut(true, |j| {
            j.db().list_conflicts(
                Some(&branch),
                epochfs_core::model::ConflictStatusFilter::Open,
                None,
            )
        })
        .unwrap();
    assert_eq!(conflicts.len(), 1);

    shared
        .resolve_conflict_live(
            &conflicts[0].conflict_id,
            ConflictKeepStrategy::Prev,
            true,
            None,
        )
        .unwrap();
    let resolve_events = recorder.take();
    assert!(
        resolve_events.contains(&RecordedInvalidation::Entry {
            exclude_view: None,
            parent_ino: restored_sub.ino,
            name: OsString::from("a.txt"),
        }),
        "resolve_events: {resolve_events:?}"
    );
    assert!(
        resolve_events.contains(&RecordedInvalidation::Entry {
            exclude_view: None,
            parent_ino: restored_sub.ino,
            name: sidecar_name,
        }),
        "resolve_events: {resolve_events:?}"
    );
    assert!(
        resolve_events.contains(&RecordedInvalidation::Inode {
            exclude_view: None,
            ino: restored_a.ino,
        }),
        "resolve_events: {resolve_events:?}"
    );
    assert!(
        resolve_events.contains(&RecordedInvalidation::Inode {
            exclude_view: None,
            ino: sidecar_attr.ino,
        }),
        "resolve_events: {resolve_events:?}"
    );
}

#[test]
fn test_wave1_cross_feature_deferred_cas_readset_v2_hardlink_cow_and_lock_free_invalidation() {
    use std::ffi::OsString;
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    use std::sync::{Mutex, Weak};

    use epochfs_core::intercept::SetattrSpec;
    use epochfs_core::platform::KernelCacheInvalidator;
    use epochfs_core::security_gc::gc::{GcOptions, run_gc};
    use epochfs_core::staging::PendingFileTime;
    use epochfs_core::version::{ForkOptions, fork_branch};
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::wal_meta::recovery::{FsckMode, RecoveryOptions, verify_online};

    struct CrossFeatureProbe;
    impl AttributionProbe for CrossFeatureProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let (actor, session, tool) = match view_id {
                "sess-b" => ("agent:claude", "sess-b", "pytest-runner"),
                _ => ("agent:antigravity", "sess-a", "editor-save"),
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
                tool: ToolContext {
                    tool_name: tool.to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: tool.to_string(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    struct LockCheckingInvalidator {
        runtime: Mutex<Weak<SharedInterceptRuntime>>,
        inodes: Mutex<Vec<(Option<String>, u64)>>,
    }

    impl KernelCacheInvalidator for LockCheckingInvalidator {
        fn invalidate_inode(&self, exclude_view: Option<&str>, ino: u64) {
            if let Some(rt) = self.runtime.lock().unwrap().upgrade() {
                assert!(
                    !rt.any_core_lock_held(),
                    "invalidate_inode({exclude_view:?}, {ino}) invoked while internal locks held"
                );
            }
            self.inodes
                .lock()
                .unwrap()
                .push((exclude_view.map(str::to_owned), ino));
        }

        fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr) {
            if let Some(rt) = self.runtime.lock().unwrap().upgrade() {
                assert!(
                    !rt.any_core_lock_held(),
                    "invalidate_entry({exclude_view:?}, {parent_ino}, {}) invoked while internal locks held",
                    OsString::from(name).to_string_lossy()
                );
            }
        }
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("limit.conf"), b"100\n").unwrap();
    fs::write(lower_dir.join("config.toml"), b"v1\n").unwrap();

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    let (mut journal, _) = Journal::open_for_branch(&state_dir, &branch).unwrap();
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas.clone(),
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(CrossFeatureProbe),
    )
    .unwrap();
    let inv = Arc::new(LockCheckingInvalidator {
        runtime: Mutex::new(Arc::downgrade(&shared)),
        inodes: Mutex::new(Vec::new()),
    });
    shared.set_cache_invalidator(Arc::clone(&inv) as Arc<dyn KernelCacheInvalidator>);

    let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-a");
    let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-b");

    // 1. Session B retains an open O_RDONLY handle `fd_b_initial` on "100\n".
    let limit_b = view_b
        .lookup_op(ROOT_INODE_ID, OsStr::new("limit.conf"))
        .unwrap();
    let (fd_b_initial, _) = view_b
        .open_existing(202, 1000, limit_b.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(view_b.read_handle(fd_b_initial, 0, 32).unwrap(), b"100\n");

    // 2. Session A writes "200\n" without fsync -> deferred CAS snapshot, lock-free cache invalidation!
    let limit_a = view_a
        .lookup_op(ROOT_INODE_ID, OsStr::new("limit.conf"))
        .unwrap();
    let write_unfsynced = |v: &mut ViewSessionCore, ino: u64, data: &[u8]| {
        let (wfh, _) = v
            .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_TRUNC)
            .unwrap();
        v.write_handle(101, wfh, 0, data).unwrap();
        v.flush_handle(101, 1000, wfh).unwrap();
        v.release_handle(101, 1000, wfh).unwrap();
    };
    let h_100 = ContentHash::of(b"100\n");
    let h_200 = ContentHash::of(b"200\n");
    inv.inodes.lock().unwrap().clear();
    write_unfsynced(&mut view_a, limit_a.ino, b"200\n");
    assert!(
        !cas.contains(&h_200),
        "non-fsync close must stay deferred before cross-session read"
    );
    assert!(
        inv.inodes
            .lock()
            .unwrap()
            .contains(&(Some("sess-a".to_string()), limit_a.ino)),
        "deferred write seal must still fire lock-free invalidate_inode"
    );

    // 3. Session B opens and reads "limit.conf" -> solidifies Session A's deferred write to CAS+WAL FIRST
    //    and records h_200 + 3-column attribution into PendingReadSetBuffer!
    let (fd_b_new, _) = view_b
        .open_existing(202, 1000, limit_b.ino, open_flags::O_RDONLY)
        .unwrap();
    assert!(
        cas.contains(&h_200),
        "cross-session open must solidify deferred CAS write immediately"
    );
    assert_eq!(view_b.read_handle(fd_b_new, 0, 32).unwrap(), b"200\n");
    view_b.release_handle(202, 1000, fd_b_new).unwrap();
    assert_eq!(shared.engine().pending_readset_len(), 2);

    // 4. Session A reverts "limit.conf" to "100\n" WITHOUT fsync (deferred!) and Session B re-reads
    //    retained `fd_b_initial` (`A -> B -> A` dynamic rebinding on unsolidified revert!).
    write_unfsynced(&mut view_a, limit_a.ino, b"100\n");
    assert!(
        shared
            .engine()
            .has_pending_write(&branch, &RelPath::new("limit.conf").unwrap())
    );
    assert_eq!(view_b.read_handle(fd_b_initial, 0, 32).unwrap(), b"100\n");
    view_b.release_handle(202, 1000, fd_b_initial).unwrap();
    assert!(
        !shared
            .engine()
            .has_pending_write(&branch, &RelPath::new("limit.conf").unwrap()),
        "retained O_RDONLY dynamic rebinding must solidify cross-session pending write first"
    );

    let mut db = MetaDb::open(state_dir.join("meta.db")).unwrap();
    let rs_b = readset_status(&db, Some(&SessionId::new("sess-b")), &branch, false).unwrap();
    assert_eq!(rs_b.len(), 1);
    assert_eq!(rs_b[0].content_hash, h_100);
    assert_eq!(rs_b[0].status, ClaimStatus::Fresh);
    assert_eq!(rs_b[0].actor_id.as_str(), "agent:claude");
    assert_eq!(rs_b[0].last_tool_name, "pytest-runner");
    assert_eq!(rs_b[0].trust_level, TrustLevel::L3);

    // 5. Same-session deferred write + same-session read + barriers (`claim`, `fork`, `fsck`, `gc`)
    //    + `setattr_op` Break-Link CoW with lock-free cache invalidation!
    let cfg_a = view_a
        .lookup_op(ROOT_INODE_ID, OsStr::new("config.toml"))
        .unwrap();
    let h_cfg_v2 = ContentHash::of(b"v2-deferred\n");
    write_unfsynced(&mut view_a, cfg_a.ino, b"v2-deferred\n");
    assert!(!cas.contains(&h_cfg_v2));

    let (cfg_rfh, _) = view_a
        .open_existing(101, 1000, cfg_a.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(
        view_a.read_handle(cfg_rfh, 0, 64).unwrap(),
        b"v2-deferred\n"
    );
    view_a.release_handle(101, 1000, cfg_rfh).unwrap();

    // `register_claim` barrier flushes deferred CAS write BEFORE `PendingReadSetBuffer`,
    // so the same-session claim on `config.toml` is immediately `Fresh` and backed by CAS!
    let clm_a = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: SessionId::new("sess-a"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::TestResult,
            summary: "Same-session deferred write + read claim".to_string(),
            paths: Some(vec![RelPath::new("config.toml").unwrap()]),
        },
    )
    .unwrap();
    assert!(cas.contains(&h_cfg_v2));
    assert_eq!(clm_a.status, ClaimStatus::Fresh);
    assert_eq!(clm_a.dependencies[0].bound_hash, h_cfg_v2);

    // Fork branch `feat-cow` after another unfsynced deferred write on `config.toml`:
    // `fork_branch` barrier flushes deferred CAS write + pending ReadSets first, then hardlinks!
    let h_cfg_v3 = ContentHash::of(b"v3-before-fork\n");
    write_unfsynced(&mut view_a, cfg_a.ino, b"v3-before-fork\n");
    assert!(!cas.contains(&h_cfg_v3));

    fork_branch(
        &state_dir,
        &lower_dir,
        &branch,
        &ForkOptions {
            new_branch: "feat-cow".to_string(),
            source_rev: "@head".to_string(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    assert!(cas.contains(&h_cfg_v3));

    let fork_cfg_path = state_dir.join("forks/feat-cow/config.toml");
    let src_cfg_path = lower_dir.join("config.toml");
    assert_eq!(fs::read(&fork_cfg_path).unwrap(), b"v3-before-fork\n");
    assert_eq!(fs::read(&src_cfg_path).unwrap(), b"v3-before-fork\n");
    #[cfg(unix)]
    {
        let src_meta = fs::symlink_metadata(&src_cfg_path).unwrap();
        let fork_meta = fs::symlink_metadata(&fork_cfg_path).unwrap();
        let cas_meta = fs::symlink_metadata(cas.object_path(&h_cfg_v3)).unwrap();
        assert_eq!(src_meta.ino(), fork_meta.ino());
        assert_eq!(src_meta.nlink(), 2);
        assert_ne!(src_meta.ino(), cas_meta.ino());
        assert_eq!(cas_meta.nlink(), 1);
    }

    // `setattr_op` (`chmod` + `utimens`) breaks the hardlink (`nlink -> 1`) without mutating fork,
    // and fires `KernelCacheInvalidator` outside all internal locks!
    inv.inodes.lock().unwrap().clear();
    view_a
        .setattr_op(
            101,
            1000,
            cfg_a.ino,
            SetattrSpec {
                mode: Some(0o600),
                mtime: PendingFileTime::Exact {
                    secs: 1_700_000_123,
                    nsecs: 0,
                },
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        inv.inodes
            .lock()
            .unwrap()
            .contains(&(Some("sess-a".to_string()), cfg_a.ino))
    );
    #[cfg(unix)]
    {
        let src_meta = fs::symlink_metadata(&src_cfg_path).unwrap();
        let fork_meta = fs::symlink_metadata(&fork_cfg_path).unwrap();
        assert_ne!(src_meta.ino(), fork_meta.ino());
        assert_eq!(src_meta.nlink(), 1);
        assert_eq!(fork_meta.nlink(), 1);
        assert_eq!(src_meta.mode() & 0o777, 0o600);
        assert_eq!(fork_meta.mode() & 0o777, 0o644);
    }

    // Online `fsck` (`verify_online`) and `run_gc` dry-run barriers both succeed with zero dangling refs.
    write_unfsynced(&mut view_a, limit_a.ino, b"300\n");
    let fsck_rep = verify_online(
        &state_dir,
        &lower_dir,
        &branch,
        &RecoveryOptions {
            mode: FsckMode::OnlineVerify,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fsck_rep.ok, "online fsck errors: {:?}", fsck_rep.errors);
    assert_eq!(fsck_rep.dangling_refs, 0);

    let gc_rep = run_gc(
        &state_dir,
        &GcOptions {
            branch: None,
            dry_run: true,
            grace_secs: 0,
            keep_events: None,
        },
    )
    .unwrap();
    assert!(gc_rep.live_objects >= 4);

    drop(view_a);
    drop(view_b);
    shared.shutdown();
}

#[test]
fn cache_invalidator_covers_non_head_git_passthrough_and_conflict_sidecar() {
    use std::ffi::OsString;
    use std::sync::{Mutex, Weak};

    use epochfs_core::platform::KernelCacheInvalidator;
    use epochfs_core::wal_meta::Journal;

    struct DualSessionProbe;
    impl AttributionProbe for DualSessionProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let (actor, session) = match view_id {
                "sess-b" => ("agent:claude", "sess-b"),
                _ => ("agent:antigravity", "sess-a"),
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
                tool: ToolContext {
                    tool_name: "git".to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: "git".to_string(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    struct RecordingInvalidator {
        runtime: Mutex<Weak<SharedInterceptRuntime>>,
        inodes: Mutex<Vec<(Option<String>, u64)>>,
        entries: Mutex<Vec<(Option<String>, u64, OsString)>>,
    }

    impl KernelCacheInvalidator for RecordingInvalidator {
        fn invalidate_inode(&self, exclude_view: Option<&str>, ino: u64) {
            if let Some(rt) = self.runtime.lock().unwrap().upgrade() {
                assert!(!rt.any_core_lock_held());
            }
            self.inodes
                .lock()
                .unwrap()
                .push((exclude_view.map(str::to_owned), ino));
        }

        fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr) {
            if let Some(rt) = self.runtime.lock().unwrap().upgrade() {
                assert!(!rt.any_core_lock_held());
            }
            self.entries.lock().unwrap().push((
                exclude_view.map(str::to_owned),
                parent_ino,
                OsString::from(name),
            ));
        }
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let lower_dir = tmp.path().join("lower");
    fs::create_dir_all(lower_dir.join(".git/logs")).unwrap();
    fs::create_dir_all(lower_dir.join("sub")).unwrap();
    fs::write(lower_dir.join(".git/logs/HEAD"), b"reflog-0\n").unwrap();
    fs::write(lower_dir.join("sub/item.txt"), b"100\n").unwrap();

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    let (mut journal, _) = Journal::open_for_branch(&state_dir, &branch).unwrap();
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();

    let inv = Arc::new(RecordingInvalidator {
        runtime: Mutex::new(Weak::new()),
        inodes: Mutex::new(Vec::new()),
        entries: Mutex::new(Vec::new()),
    });
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch,
            coalesce_window: Duration::ZERO,
        },
        Arc::new(DualSessionProbe),
    )
    .unwrap();
    *inv.runtime.lock().unwrap() = Arc::downgrade(&shared);
    shared.set_cache_invalidator(Arc::clone(&inv) as Arc<dyn KernelCacheInvalidator>);

    let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-a");
    let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-b");

    // 1. In-place append on `.git/logs/HEAD` (non-HEAD git file) must invalidate its inode on close.
    let git_dir = view_b.lookup_op(ROOT_INODE_ID, OsStr::new(".git")).unwrap();
    let logs_dir = view_b.lookup_op(git_dir.ino, OsStr::new("logs")).unwrap();
    let reflog = view_b.lookup_op(logs_dir.ino, OsStr::new("HEAD")).unwrap();
    inv.inodes.lock().unwrap().clear();
    let (fh_git, _) = view_b
        .open_existing(
            202,
            1000,
            reflog.ino,
            open_flags::O_WRONLY | open_flags::O_APPEND,
        )
        .unwrap();
    view_b.write_handle(202, fh_git, 9, b"reflog-1\n").unwrap();
    view_b.release_handle(202, 1000, fh_git).unwrap();
    assert!(
        inv.inodes
            .lock()
            .unwrap()
            .contains(&(Some("sess-b".to_string()), reflog.ino)),
        "expected inode invalidation for dirty .git/logs/HEAD, got {:?}",
        *inv.inodes.lock().unwrap()
    );

    // 2. Concurrent write conflict creating `sub/item.txt.epochfs-conflict.*` must invalidate `sub` parent entry & inode.
    let sub_a = view_a.lookup_op(ROOT_INODE_ID, OsStr::new("sub")).unwrap();
    let item_a = view_a.lookup_op(sub_a.ino, OsStr::new("item.txt")).unwrap();
    let sub_b = view_b.lookup_op(ROOT_INODE_ID, OsStr::new("sub")).unwrap();
    let item_b = view_b.lookup_op(sub_b.ino, OsStr::new("item.txt")).unwrap();

    let (fh_a, _) = view_a
        .open_existing(
            101,
            1000,
            item_a.ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    let (fh_b, _) = view_b
        .open_existing(
            202,
            1000,
            item_b.ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    view_a.write_handle(101, fh_a, 0, b"150\n").unwrap();
    view_a.release_handle(101, 1000, fh_a).unwrap();

    inv.inodes.lock().unwrap().clear();
    inv.entries.lock().unwrap().clear();
    view_b.write_handle(202, fh_b, 0, b"200\n").unwrap();
    view_b.release_handle(202, 1000, fh_b).unwrap();

    let entries = inv.entries.lock().unwrap().clone();
    let inodes = inv.inodes.lock().unwrap().clone();
    assert!(
        entries.iter().any(|(excl, p_ino, name)| {
            excl.is_none()
                && *p_ino == sub_b.ino
                && name
                    .to_string_lossy()
                    .starts_with("item.txt.epochfs-conflict.sess-a.")
        }),
        "expected broadcast parent entry invalidation for conflict sidecar, got {entries:?}"
    );
    assert!(
        inodes.contains(&(None, sub_b.ino)),
        "expected broadcast parent inode invalidation for conflict sidecar, got {inodes:?}"
    );

    drop(view_a);
    drop(view_b);
    shared.shutdown();
}

#[test]
fn e06_handoff_verify_rejects_old_bundle_after_a_b_a_revert_and_accepts_reregistered() {
    let tmp = tempdir().unwrap();
    let (mut db, _db_path) = open_test_db(tmp.path());

    let branch = BranchId::new("main");
    let session = SessionId::new("agy-s1");
    seed_file(&mut db, 1, 1, "main", "foo.txt", b"content-A\n");
    record_read(&db, "agy-s1", "main", "foo.txt", b"content-A\n", 1, 100);

    // Export a readset-only bundle BEFORE claim registration too (covers readset-only check_dep_against_db).
    let old_rs_only_bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-e06".to_string(),
            branch_id: branch.clone(),
            session_id: session.clone(),
            checkpoint: None,
        },
    )
    .unwrap();
    assert!(old_rs_only_bundle.claims.is_empty());
    assert_eq!(old_rs_only_bundle.readset.len(), 1);

    let clm1 = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: session.clone(),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "verified content-A".to_string(),
            paths: Some(vec![RelPath::new("foo.txt").unwrap()]),
        },
    )
    .unwrap();
    assert_eq!(clm1.status, ClaimStatus::Fresh);

    let old_bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-e06".to_string(),
            branch_id: branch.clone(),
            session_id: session.clone(),
            checkpoint: None,
        },
    )
    .unwrap();

    // Two independent mutating writes: A -> B -> A.
    let ev_b = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "foo.txt",
        None,
        file_state(b"content-A\n"),
        file_state(b"content-B\n"),
    );
    let ev_a = make_event(
        3,
        3,
        "agent:antigravity",
        "agy-s2",
        "write_file",
        OpKind::Write,
        "main",
        "foo.txt",
        None,
        file_state(b"content-B\n"),
        file_state(b"content-A\n"),
    );
    db.insert_tx(2, &[ev_b]).unwrap();
    db.insert_tx(3, &[ev_a]).unwrap();

    // 1. Old bundle MUST be Rejected (`Stale`) even with `--strict-tree`-equivalent (tree root matches!).
    let old_rep = verify_handoff(&db, &old_bundle, None, "ws-e06", true).unwrap();
    assert_eq!(old_rep.verdict, HandoffVerdict::Reject, "{old_rep:?}");
    assert_eq!(old_rep.status, ClaimStatus::Stale);
    assert!(old_rep.tree_root_match);
    assert_eq!(old_rep.claims[0].status, ClaimStatus::Stale);
    assert_eq!(old_rep.claims[0].stored_status, ClaimStatus::Stale);

    // 2. Readset-only old bundle MUST ALSO be Rejected due to intervening seq 2 > bound_seq 1.
    let old_rs_rep = verify_handoff(&db, &old_rs_only_bundle, None, "ws-e06", false).unwrap();
    assert_eq!(old_rs_rep.verdict, HandoffVerdict::Reject, "{old_rs_rep:?}");
    assert_eq!(old_rs_rep.status, ClaimStatus::Stale);
    assert_eq!(old_rs_rep.readset_changes.len(), 1);

    // 3. Re-reading A, registering clm-2, and exporting new_bundle MUST Accept/Fresh.
    record_read(&db, "agy-s1", "main", "foo.txt", b"content-A\n", 3, 200);
    let clm2 = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: session.clone(),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "re-verified content-A".to_string(),
            paths: Some(vec![RelPath::new("foo.txt").unwrap()]),
        },
    )
    .unwrap();
    assert_eq!(clm2.status, ClaimStatus::Fresh);

    let new_bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-e06".to_string(),
            branch_id: branch,
            session_id: session,
            checkpoint: None,
        },
    )
    .unwrap();
    assert_eq!(new_bundle.claims.len(), 1);
    assert_eq!(new_bundle.claims[0].claim_id, clm2.claim_id);
    assert_eq!(new_bundle.excluded_stale_claims, vec![clm1.claim_id]);

    let new_rep = verify_handoff(&db, &new_bundle, None, "ws-e06", true).unwrap();
    assert_eq!(new_rep.verdict, HandoffVerdict::Accept, "{new_rep:?}");
    assert_eq!(new_rep.status, ClaimStatus::Fresh);
}

#[test]
fn e09_export_and_verify_reject_missing_branch_and_allow_real_empty_branch() {
    use epochfs_core::cas::{CasConfig, CasStore};
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::version::{ForkOptions, fork_branch};
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::workspace::write_workspace_json;

    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "ws-e09", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
    }

    // Create a real empty forked branch `empty-feat`.
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "empty-feat".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    let mut db = MetaDb::open(state.join("meta.db")).unwrap();

    // Misspelled nonexistent branch `mian` MUST error on BOTH export_handoff and verify_handoff.
    let err_exp = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-e09".to_string(),
            branch_id: BranchId::new("mian"),
            session_id: SessionId::new("s1"),
            checkpoint: None,
        },
    )
    .unwrap_err();
    assert!(
        err_exp.to_string().contains("mian"),
        "expected branch error for mian: {err_exp}"
    );

    // Real empty branch `empty-feat` MUST succeed for export and strict-tree verify.
    let empty_bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-e09".to_string(),
            branch_id: BranchId::new("empty-feat"),
            session_id: SessionId::new("s1"),
            checkpoint: None,
        },
    )
    .unwrap();
    let ok_empty = verify_handoff(&db, &empty_bundle, None, "ws-e09", true).unwrap();
    assert_eq!(ok_empty.verdict, HandoffVerdict::Accept);

    // Verifying any bundle against nonexistent `mian` MUST error.
    let err_ver = verify_handoff(
        &db,
        &empty_bundle,
        Some(&BranchId::new("mian")),
        "ws-e09",
        true,
    )
    .unwrap_err();
    assert!(
        err_ver.to_string().contains("mian"),
        "expected branch error for mian: {err_ver}"
    );
}

#[test]
fn e06_single_tx_a_b_a_and_ancestor_dir_chmod_restore() {
    use epochfs_core::readset::evaluate_claims_read_only;

    let tmp = tempdir().unwrap();
    let (mut db, _) = open_test_db(tmp.path());
    let branch = BranchId::new("main");
    let session = SessionId::new("agy-s1");

    // Seed foo.txt = A and d/sub.txt = keep under dir d (0o700).
    seed_file(&mut db, 1, 1, "main", "foo.txt", b"A\n");
    let ev_dir = make_event(
        2,
        2,
        "agent:antigravity",
        "agy-seed",
        "mkdir",
        OpKind::Mkdir,
        "main",
        "d",
        None,
        FileState::default(),
        FileState {
            exists: true,
            kind: Some(FileKind::Dir),
            size: 0,
            mode: 0o700,
            content_hash: None,
        },
    );
    let ev_sub = make_event(
        3,
        2,
        "agent:antigravity",
        "agy-seed",
        "write_file",
        OpKind::Create,
        "main",
        "d/sub.txt",
        None,
        FileState::default(),
        file_state(b"keep\n"),
    );
    db.insert_tx(2, &[ev_dir, ev_sub]).unwrap();

    record_read(&db, "agy-s1", "main", "foo.txt", b"A\n", 1, 100);
    record_read(&db, "agy-s1", "main", "d/sub.txt", b"keep\n", 3, 100);

    let clm_foo = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: session.clone(),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "bound foo.txt=A".to_string(),
            paths: Some(vec![RelPath::new("foo.txt").unwrap()]),
        },
    )
    .unwrap();
    let clm_sub = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: session.clone(),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: "bound d/sub.txt=keep".to_string(),
            paths: Some(vec![RelPath::new("d/sub.txt").unwrap()]),
        },
    )
    .unwrap();

    let bundle_foo = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-e06-batch".to_string(),
            branch_id: branch.clone(),
            session_id: session.clone(),
            checkpoint: None,
        },
    )
    .unwrap();

    // Commit [Write(A->B), Write(B->A)] in ONE transaction AND an ancestor dir-chmod Restore on `d`.
    let ev_b = make_event(
        4,
        3,
        "agent:antigravity",
        "agy-other",
        "write_file",
        OpKind::Write,
        "main",
        "foo.txt",
        None,
        file_state(b"A\n"),
        file_state(b"B\n"),
    );
    let ev_a = make_event(
        5,
        3,
        "agent:antigravity",
        "agy-other",
        "write_file",
        OpKind::Write,
        "main",
        "foo.txt",
        None,
        file_state(b"B\n"),
        file_state(b"A\n"),
    );
    let mut ev_restore_dir = make_event(
        6,
        4,
        "agent:antigravity",
        "agy-other",
        "restore",
        OpKind::Restore,
        "main",
        "d",
        None,
        dir_state(),
        dir_state(),
    );
    ev_restore_dir.meta.restore = Some(RestoreEventMeta {
        target_rev: "@head".to_string(),
        target_seq: 2,
        paths: vec![RelPath::new("d").unwrap()],
        restored_files: 0,
        deleted_files: 0,
        deltas: vec![TreeDeltaEntry {
            rel_path: RelPath::new("d").unwrap(),
            before: Some(TreeItemSnapshot {
                kind: FileKind::Dir,
                mode: 0o700,
                size: 0,
                content_hash: None,
            }),
            after: Some(TreeItemSnapshot {
                kind: FileKind::Dir,
                mode: 0o755,
                size: 0,
                content_hash: None,
            }),
        }],
    });
    db.insert_tx(3, &[ev_b, ev_a]).unwrap();
    db.insert_tx(4, &[ev_restore_dir]).unwrap();

    // `verify_claims`, `evaluate_claims_read_only`, and `verify_handoff` MUST agree:
    // - `clm_foo` -> Stale (intervening write B@seq=4 inside single tx)
    // - `clm_sub` -> Fresh (ancestor dir `d` stayed `FileKind::Dir` across Restore)
    let ro = evaluate_claims_read_only(
        &db,
        &ClaimFilter {
            branch_id: Some(branch.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let ro_foo = ro.iter().find(|c| c.claim_id == clm_foo.claim_id).unwrap();
    let ro_sub = ro.iter().find(|c| c.claim_id == clm_sub.claim_id).unwrap();
    assert_eq!(ro_foo.status, ClaimStatus::Stale, "{ro_foo:?}");
    assert_eq!(ro_sub.status, ClaimStatus::Fresh, "{ro_sub:?}");

    let rep_handoff = verify_handoff(&db, &bundle_foo, None, "ws-e06-batch", true).unwrap();
    assert_eq!(rep_handoff.verdict, HandoffVerdict::Reject);
    let h_foo = rep_handoff
        .claims
        .iter()
        .find(|c| c.claim_id == clm_foo.claim_id)
        .unwrap();
    let h_sub = rep_handoff
        .claims
        .iter()
        .find(|c| c.claim_id == clm_sub.claim_id)
        .unwrap();
    assert_eq!(h_foo.status, ClaimStatus::Stale, "{h_foo:?}");
    assert_eq!(h_sub.status, ClaimStatus::Fresh, "{h_sub:?}");

    let ver_reports = verify_claims(
        &mut db,
        &ClaimFilter {
            branch_id: Some(branch),
            ..Default::default()
        },
    )
    .unwrap();
    let v_foo = ver_reports
        .iter()
        .find(|c| c.claim_id == clm_foo.claim_id)
        .unwrap();
    let v_sub = ver_reports
        .iter()
        .find(|c| c.claim_id == clm_sub.claim_id)
        .unwrap();
    assert_eq!(v_foo.status, ClaimStatus::Stale, "{v_foo:?}");
    assert_eq!(v_sub.status, ClaimStatus::Fresh, "{v_sub:?}");

    let stored_foo = list_claims(
        &db,
        &ClaimFilter {
            ids: vec![clm_foo.claim_id],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(stored_foo[0].status, ClaimStatus::Stale);
}
