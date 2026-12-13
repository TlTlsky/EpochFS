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

    // Read-write open triggers `migrate_claims_schema` while keeping schema_version == "1".
    let mut db = MetaDb::open(&db_path).unwrap();
    assert_eq!(db.schema_version().unwrap(), "1");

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
