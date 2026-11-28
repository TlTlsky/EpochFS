use std::collections::BTreeSet;
use std::fs;

use epochfs_core::model::{
    ActorId, BranchId, ConflictStatus, ContentHash, EpochError, EventMeta, EvidenceSource,
    FileKind, FileState, InodeId, OpKind, RelPath, Seq, SessionId, ToolContext, TrustLevel, TxId,
    WorkspaceEvent,
};
use epochfs_core::wal_meta::{Journal, MetaDb, WalWriter, encode_event, scan};
use tempfile::tempdir;

fn make_event(
    seq: Seq,
    tx_id: TxId,
    op: OpKind,
    rel_path: RelPath,
    dst_path: Option<RelPath>,
) -> WorkspaceEvent {
    let before_hash = ContentHash::of(b"before");
    let after_hash = ContentHash::of(b"after");
    WorkspaceEvent {
        seq,
        tx_id,
        timestamp_ns: 1_700_000_000_000_000_000 + seq as i64,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s1"),
        tool: ToolContext {
            tool_name: "edit_file".into(),
            pid: 12345,
            ppid: 1000,
            exe_basename: "language_server".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: BranchId::new("main"),
        rel_path,
        dst_path,
        inode_id: InodeId(4096 + seq),
        before_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: 6,
            mode: 0o644,
            content_hash: Some(before_hash),
        },
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: 5,
            mode: 0o644,
            content_hash: Some(after_hash),
        },
        meta: EventMeta {
            coalesced_count: 2,
            conflict_status: ConflictStatus::WriteWriteConflict {
                base: Some(before_hash),
                prev: Some(before_hash),
                curr: Some(after_hash),
            },
            audit_reason: Some("day2 test".into()),
            git_head_before: Some("deadbeef".into()),
            git_head_after: Some("cafebabe".into()),
        },
    }
}

#[test]
fn meta_db_schema_pragmas_and_permissions() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("meta.db");
    let db = MetaDb::open(&db_path).unwrap();

    assert_eq!(db.schema_version().unwrap(), "1");
    assert_eq!(db.event_count().unwrap(), 0);
    assert_eq!(db.max_seq().unwrap(), None);
    assert_eq!(db.last_applied_tx().unwrap(), None);

    let tables: BTreeSet<String> = {
        let mut stmt = db
            .conn()
            .prepare("SELECT name FROM sqlite_master WHERE type='table'")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    for expected in [
        "meta_kv",
        "events",
        "tree_entries",
        "checkpoints",
        "readsets",
        "claims",
    ] {
        assert!(tables.contains(expected), "missing table {expected}");
    }

    let journal_mode: String = db
        .conn()
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    let synchronous: i64 = db
        .conn()
        .query_row("PRAGMA synchronous", [], |r| r.get(0))
        .unwrap();
    let foreign_keys: i64 = db
        .conn()
        .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
        .unwrap();
    assert_eq!(journal_mode, "wal");
    assert_eq!(synchronous, 2);
    assert_eq!(foreign_keys, 1);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&db_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    // Reopening is idempotent.
    drop(db);
    let reopened = MetaDb::open(&db_path).unwrap();
    assert_eq!(reopened.schema_version().unwrap(), "1");
}

#[test]
fn event_full_struct_roundtrip_including_root_checkpoint_and_rename() {
    let dir = tempdir().unwrap();
    let mut db = MetaDb::open(dir.path().join("meta.db")).unwrap();

    let cp_ev = make_event(1, 1, OpKind::Checkpoint, RelPath::root(), None);
    let rename_ev = make_event(
        2,
        1,
        OpKind::Rename,
        RelPath::new("src/old.rs").unwrap(),
        Some(RelPath::new("src/new.rs").unwrap()),
    );
    db.insert_tx(1, &[cp_ev.clone(), rename_ev.clone()])
        .unwrap();

    assert_eq!(db.event_count().unwrap(), 2);
    assert_eq!(db.max_seq().unwrap(), Some(2));
    assert_eq!(db.last_applied_tx().unwrap(), Some(1));

    let fetched = db.events_after(0, 10).unwrap();
    assert_eq!(fetched, vec![cp_ev.clone(), rename_ev.clone()]);
    assert!(fetched[0].rel_path.is_root());
    assert_eq!(db.events_after(0, 1).unwrap(), vec![cp_ev]);
    assert_eq!(db.events_after(1, 10).unwrap(), vec![rename_ev]);
    assert!(db.events_after(2, 10).unwrap().is_empty());
}

#[test]
fn apply_committed_is_idempotent_and_rejects_undecodable_payload() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal/wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let ev1 = make_event(1, 1, OpKind::Write, RelPath::new("a.rs").unwrap(), None);
    let tx1 = writer.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();
    assert_eq!(tx1, 1);

    let report = scan(&wal_path).unwrap();
    let mut db = MetaDb::open(dir.path().join("meta.db")).unwrap();
    assert_eq!(db.apply_committed(&report).unwrap(), 1);
    assert_eq!(db.apply_committed(&report).unwrap(), 0);
    assert_eq!(db.event_count().unwrap(), 1);
    assert_eq!(db.events_after(0, 10).unwrap(), vec![ev1]);

    // Write a committed tx with garbage payload bytes; apply_committed must return EpochError::Storage.
    let tx2 = writer.append_tx(&[b"not-valid-json".to_vec()]).unwrap();
    assert_eq!(tx2, 2);
    let bad_report = scan(&wal_path).unwrap();
    let err = db.apply_committed(&bad_report).unwrap_err();
    assert!(matches!(err, EpochError::Storage(_)));
}

#[test]
fn journal_crash_replay_and_reopen_idempotency() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let wal_path = state_dir.join("wal/wal.log");

    // Simulate crash after WAL commit but before meta.db materialization.
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();
    let ev1 = make_event(
        10,
        1,
        OpKind::Create,
        RelPath::new("foo.txt").unwrap(),
        None,
    );
    let ev2 = make_event(11, 1, OpKind::Write, RelPath::new("foo.txt").unwrap(), None);
    writer
        .append_tx(&[encode_event(&ev1).unwrap(), encode_event(&ev2).unwrap()])
        .unwrap();
    drop(writer);

    let (journal, open_report) = Journal::open(&state_dir).unwrap();
    assert_eq!(open_report.replayed_txs, 1);
    assert!(!open_report.torn_tail_repaired);
    assert_eq!(open_report.wal_frames, 4);
    assert_eq!(journal.db().event_count().unwrap(), 2);
    assert_eq!(journal.db().events_after(0, 10).unwrap(), vec![ev1, ev2]);
    assert_eq!(journal.next_seq(), 12);
    drop(journal);

    // Reopen must not replay again.
    let (journal2, open_report2) = Journal::open(&state_dir).unwrap();
    assert_eq!(open_report2.replayed_txs, 0);
    assert_eq!(journal2.db().event_count().unwrap(), 2);
    assert_eq!(journal2.next_seq(), 12);
}

#[test]
fn journal_commit_assigns_consecutive_seqs_and_continues_after_reopen() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");

    let (mut journal, report1) = Journal::open(&state_dir).unwrap();
    assert_eq!(report1.replayed_txs, 0);
    assert_eq!(journal.next_seq(), 1);
    assert!(matches!(
        journal.commit(Vec::new()),
        Err(EpochError::InvalidArgument(_))
    ));

    let e1 = make_event(999, 999, OpKind::Checkpoint, RelPath::root(), None);
    let e2 = make_event(
        888,
        888,
        OpKind::Rename,
        RelPath::new("x.rs").unwrap(),
        Some(RelPath::new("y.rs").unwrap()),
    );
    let (tx1, seqs1) = journal.commit(vec![e1, e2]).unwrap();
    assert_eq!(tx1, 1);
    assert_eq!(seqs1, vec![1, 2]);
    assert_eq!(journal.next_seq(), 3);

    let stored = journal.db().events_after(0, 10).unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!((stored[0].seq, stored[0].tx_id), (1, 1));
    assert_eq!((stored[1].seq, stored[1].tx_id), (2, 1));
    drop(journal);

    let (mut journal2, report2) = Journal::open(&state_dir).unwrap();
    assert_eq!(report2.replayed_txs, 0);
    assert_eq!(journal2.next_seq(), 3);

    let e3 = make_event(0, 0, OpKind::Write, RelPath::new("y.rs").unwrap(), None);
    let (tx2, seqs2) = journal2.commit(vec![e3]).unwrap();
    assert_eq!(tx2, 2);
    assert_eq!(seqs2, vec![3]);
    assert_eq!(journal2.next_seq(), 4);
    assert_eq!(journal2.db().event_count().unwrap(), 3);
}

#[test]
fn journal_open_errors_on_corrupt_wal() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Create,
            RelPath::new("a.txt").unwrap(),
            None,
        )])
        .unwrap();
    drop(journal);

    let wal_path = state_dir.join("wal/wal.log");
    let mut raw = fs::read(&wal_path).unwrap();
    // Corrupt mid-log magic byte.
    raw[0] ^= 0xff;
    fs::write(&wal_path, &raw).unwrap();

    let res = Journal::open(&state_dir);
    assert!(matches!(res, Err(EpochError::Storage(_))));
}

#[cfg(unix)]
#[test]
fn ensure_private_dir_allows_symlinked_ancestor_but_rejects_symlink_target() {
    use epochfs_core::cas::{CasConfig, CasStore};
    use std::os::unix::fs::symlink;

    let tmp = tempdir().unwrap();
    let real_home = tmp.path().join("real_home");
    fs::create_dir(&real_home).unwrap();
    let link_home = tmp.path().join("link_home");
    symlink(&real_home, &link_home).unwrap();

    let state_dir = link_home.join("nested/state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Checkpoint,
            RelPath::root(),
            None,
        )])
        .unwrap();

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert!(cas.put_bytes(b"under-symlink-home").unwrap().stored);

    // Direct symlink as state_dir itself is still rejected.
    let link_state = tmp.path().join("link_state");
    symlink(&real_home, &link_state).unwrap();
    assert!(matches!(
        Journal::open(&link_state),
        Err(EpochError::Storage(_))
    ));
}
