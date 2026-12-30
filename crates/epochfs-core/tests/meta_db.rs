use std::collections::BTreeSet;
use std::fs;
use std::time::Duration;
#[cfg(unix)]
use std::time::SystemTime;

use epochfs_core::ensure_private_dir;
use epochfs_core::model::{
    ActorId, BranchId, ConflictStatus, ContentHash, EpochError, EventMeta, EvidenceSource,
    FileKind, FileState, ForkEventMeta, InodeId, OpKind, ReadSetEntry, RelPath, Seq, SessionId,
    ToolContext, TrustLevel, TxId, WorkspaceEvent,
};
use epochfs_core::readset::{
    ClaimFilter, ClaimKind, ClaimStatus, RegisterClaim, list_claims, register_claim,
};
use epochfs_core::wal_meta::{Journal, MetaDb, WalWriter, decode_event, encode_event, scan};
use rusqlite::Connection;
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
            audit_reason: Some("meta_db test".into()),
            git_head_before: Some("deadbeef".into()),
            git_head_after: Some("cafebabe".into()),
            ..EventMeta::default()
        },
    }
}

#[test]
fn meta_db_schema_pragmas_and_permissions() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("meta.db");
    let db = MetaDb::open(&db_path).unwrap();

    assert_eq!(db.schema_version().unwrap(), "2");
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
    let temp_store: i64 = db
        .conn()
        .query_row("PRAGMA temp_store", [], |r| r.get(0))
        .unwrap();
    assert_eq!(journal_mode, "wal");
    // Single-truth durability: `wal.log` is fsynced before every `CommitReceipt` and replayed
    // idempotently on `Journal::open`, so `meta.db` runs `synchronous=NORMAL` (1) instead of FULL.
    assert_eq!(synchronous, 1);
    assert_eq!(temp_store, 2);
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
    assert_eq!(reopened.schema_version().unwrap(), "2");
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
    let r1 = journal.commit(vec![e1, e2]).unwrap();
    assert_eq!(r1.tx_id, 1);
    assert_eq!(r1.seqs, vec![1, 2]);
    assert!(r1.materialized);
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
    let r2 = journal2.commit(vec![e3]).unwrap();
    assert_eq!(r2.tx_id, 2);
    assert_eq!(r2.seqs, vec![3]);
    assert!(r2.materialized);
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

#[test]
fn lock_injection_queues_pending_and_drains_in_order() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .db()
        .conn()
        .busy_timeout(Duration::from_millis(50))
        .unwrap();

    let r_a = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Create,
            RelPath::new("a.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(r_a.materialized);
    assert_eq!(r_a.seqs, vec![1]);
    assert_eq!(journal.pending_txs(), 0);

    // Hold SQLite writer lock via a second connection so materialization fails.
    let locker = Connection::open(state_dir.join("meta.db")).unwrap();
    locker.execute_batch("BEGIN IMMEDIATE;").unwrap();

    let r_b = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Write,
            RelPath::new("b.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(!r_b.materialized);
    assert_eq!(r_b.seqs, vec![2]);
    assert_eq!(journal.pending_txs(), 1);
    assert_eq!(journal.next_seq(), 3);

    // Explicit materialize_pending while locked must fail and preserve the queue.
    assert!(journal.materialize_pending().is_err());
    assert_eq!(journal.pending_txs(), 1);

    // Release SQLite lock and commit c; b must drain before c.
    locker.execute_batch("COMMIT;").unwrap();
    drop(locker);

    let r_c = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Write,
            RelPath::new("c.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(r_c.materialized);
    assert_eq!(r_c.seqs, vec![3]);
    assert_eq!(journal.pending_txs(), 0);
    assert_eq!(journal.next_seq(), 4);

    let db_events = journal.db().events_after(0, 10).unwrap();
    assert_eq!(db_events.len(), 3);
    assert_eq!(
        db_events.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        db_events
            .iter()
            .map(|e| e.rel_path.as_str())
            .collect::<Vec<_>>(),
        vec!["a.txt", "b.txt", "c.txt"]
    );

    // Every WAL committed event seq is unique and matches 1..=3.
    let scan_report = scan(state_dir.join("wal/wal.log")).unwrap();
    let mut wal_seqs = Vec::new();
    for (_tx_id, payloads) in scan_report.committed_tx_payloads() {
        for payload in payloads {
            wal_seqs.push(decode_event(&payload).unwrap().seq);
        }
    }
    let unique_seqs: BTreeSet<Seq> = wal_seqs.iter().copied().collect();
    assert_eq!(wal_seqs, vec![1, 2, 3]);
    assert_eq!(unique_seqs.len(), wal_seqs.len());

    drop(journal);
    let (reopened, reopen_report) = Journal::open(&state_dir).unwrap();
    assert_eq!(reopen_report.replayed_txs, 0);
    assert_eq!(reopened.next_seq(), 4);
    assert_eq!(reopened.db().event_count().unwrap(), 3);
}

#[test]
fn crash_with_pending_tx_replays_on_reopen() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .db()
        .conn()
        .busy_timeout(Duration::from_millis(50))
        .unwrap();

    let r_a = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Create,
            RelPath::new("a.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(r_a.materialized);

    let locker = Connection::open(state_dir.join("meta.db")).unwrap();
    locker.execute_batch("BEGIN IMMEDIATE;").unwrap();

    let r_b = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Write,
            RelPath::new("b.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(!r_b.materialized);
    assert_eq!(journal.pending_txs(), 1);
    assert_eq!(journal.db().event_count().unwrap(), 1);

    // Simulate process drop while b is durable in WAL but unmaterialized in SQLite.
    drop(journal);
    locker.execute_batch("COMMIT;").unwrap();
    drop(locker);

    let (reopened, open_report) = Journal::open(&state_dir).unwrap();
    assert_eq!(open_report.replayed_txs, 1);
    assert_eq!(reopened.next_seq(), 3);
    let events = reopened.db().events_after(0, 10).unwrap();
    assert_eq!(events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(
        events
            .iter()
            .map(|e| e.rel_path.as_str())
            .collect::<Vec<_>>(),
        vec!["a.txt", "b.txt"]
    );
}

#[test]
fn apply_committed_materializes_missing_tx_below_last_applied_tx() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal/wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let ev1 = make_event(
        1,
        1,
        OpKind::Create,
        RelPath::new("first.txt").unwrap(),
        None,
    );
    let ev2 = make_event(
        2,
        2,
        OpKind::Write,
        RelPath::new("second.txt").unwrap(),
        None,
    );
    let tx1 = writer.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();
    let tx2 = writer.append_tx(&[encode_event(&ev2).unwrap()]).unwrap();
    assert_eq!((tx1, tx2), (1, 2));

    let mut db = MetaDb::open(dir.path().join("meta.db")).unwrap();
    // Insert higher tx_id first so last_applied_tx == 2 while tx 1 is absent.
    db.insert_tx(tx2, std::slice::from_ref(&ev2)).unwrap();
    assert_eq!(db.last_applied_tx().unwrap(), Some(2));
    assert_eq!(db.event_count().unwrap(), 1);

    let report = scan(&wal_path).unwrap();
    assert_eq!(db.apply_committed(&report).unwrap(), 1);
    assert_eq!(db.last_applied_tx().unwrap(), Some(2));
    assert_eq!(db.events_after(0, 10).unwrap(), vec![ev1, ev2]);
}

#[cfg(unix)]
#[test]
fn single_writer_lock_rejects_second_open_until_drop() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");

    let (journal1, _) = Journal::open(&state_dir).unwrap();
    let err = match Journal::open(&state_dir) {
        Ok(_) => panic!("second Journal::open must fail with Conflict"),
        Err(e) => e,
    };
    assert!(matches!(err, EpochError::Conflict(_)), "got {err:?}");
    assert!(
        err.to_string()
            .contains("workspace state dir is locked by another epochfs process")
    );

    drop(journal1);
    let (_journal2, _) = Journal::open(&state_dir).unwrap();
}

#[cfg(unix)]
#[test]
fn inspect_is_read_only_and_reports_lock_pending_and_torn_tail() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");

    // Missing state_dir returns clean zeroed status.
    let empty = Journal::inspect(&state_dir).unwrap();
    assert_eq!(empty.wal_frames, 0);
    assert_eq!(empty.wal_valid_len, 0);
    assert_eq!(empty.wal_file_len, 0);
    assert_eq!(empty.tail, "clean");
    assert_eq!(empty.committed_txs, 0);
    assert_eq!(empty.unmaterialized_txs, 0);
    assert_eq!(empty.event_count, 0);
    assert_eq!(empty.max_seq, None);
    assert_eq!(empty.schema_version, None);
    assert!(!empty.locked);
    assert!(!state_dir.exists());

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .db()
        .conn()
        .busy_timeout(Duration::from_millis(50))
        .unwrap();
    journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Create,
            RelPath::new("a.txt").unwrap(),
            None,
        )])
        .unwrap();

    // Queue one unmaterialized durable tx to verify inspect counts it accurately.
    let locker = Connection::open(state_dir.join("meta.db")).unwrap();
    locker.execute_batch("BEGIN IMMEDIATE;").unwrap();
    journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Write,
            RelPath::new("b.txt").unwrap(),
            None,
        )])
        .unwrap();
    locker.execute_batch("COMMIT;").unwrap();
    drop(locker);

    let wal_path = state_dir.join("wal/wal.log");
    let db_path = state_dir.join("meta.db");
    let wal_before = fs::read(&wal_path).unwrap();
    let db_before = fs::read(&db_path).unwrap();
    let wal_mtime_before: SystemTime = fs::metadata(&wal_path).unwrap().modified().unwrap();
    let db_mtime_before: SystemTime = fs::metadata(&db_path).unwrap().modified().unwrap();

    let status = Journal::inspect(&state_dir).unwrap();
    assert!(status.locked);
    assert_eq!(status.tail, "clean");
    assert_eq!(status.wal_frames, 6);
    assert_eq!(status.wal_valid_len, wal_before.len() as u64);
    assert_eq!(status.wal_file_len, wal_before.len() as u64);
    assert_eq!(status.committed_txs, 2);
    assert_eq!(status.unmaterialized_txs, 1);
    assert_eq!(status.event_count, 1);
    assert_eq!(status.max_seq, Some(1));
    assert_eq!(status.schema_version.as_deref(), Some("2"));
    assert!(status.incomplete_txs.is_empty());
    assert!(status.invalid_txs.is_empty());

    assert_eq!(fs::read(&wal_path).unwrap(), wal_before);
    assert_eq!(fs::read(&db_path).unwrap(), db_before);
    assert_eq!(
        fs::metadata(&wal_path).unwrap().modified().unwrap(),
        wal_mtime_before
    );
    assert_eq!(
        fs::metadata(&db_path).unwrap().modified().unwrap(),
        db_mtime_before
    );

    drop(journal);
    let after_drop = Journal::inspect(&state_dir).unwrap();
    assert!(!after_drop.locked);

    // Append torn bytes to WAL and verify inspect reports torn@... without truncating.
    let mut torn_wal = fs::read(&wal_path).unwrap();
    let valid_len = torn_wal.len() as u64;
    torn_wal.extend_from_slice(b"EPWL\x01\x01partial");
    fs::write(&wal_path, &torn_wal).unwrap();
    let torn_mtime = fs::metadata(&wal_path).unwrap().modified().unwrap();

    let torn_status = Journal::inspect(&state_dir).unwrap();
    assert_eq!(
        torn_status.tail,
        format!("torn@{valid_len}:TruncatedHeader")
    );
    assert_eq!(torn_status.wal_valid_len, valid_len);
    assert_eq!(torn_status.wal_file_len, torn_wal.len() as u64);
    assert_eq!(fs::read(&wal_path).unwrap(), torn_wal);
    assert_eq!(
        fs::metadata(&wal_path).unwrap().modified().unwrap(),
        torn_mtime
    );
}

#[test]
fn crate_root_ensure_private_dir_works() {
    let dir = tempdir().unwrap();
    let nested = dir.path().join("a/b");
    assert!(ensure_private_dir(&nested, 0o700).unwrap());
    assert!(!ensure_private_dir(&nested, 0o700).unwrap());
}

#[test]
fn materialize_pending_skips_tx_already_materialized_by_external_writer() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .db()
        .conn()
        .busy_timeout(Duration::from_millis(50))
        .unwrap();

    let r1 = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Create,
            RelPath::new("a.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(r1.materialized);

    // Hold SQLite writer lock so tx 2 queues in `journal.pending`.
    let locker = Connection::open(state_dir.join("meta.db")).unwrap();
    locker.execute_batch("BEGIN IMMEDIATE;").unwrap();
    let r2 = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Write,
            RelPath::new("b.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(!r2.materialized);
    assert_eq!(journal.pending_txs(), 1);
    locker.execute_batch("COMMIT;").unwrap();
    drop(locker);

    // Simulate another writer (e.g., open_shared_writer) materializing tx 2 externally.
    let (ext_journal, ext_report) = Journal::open_shared_writer(&state_dir).unwrap();
    assert_eq!(ext_report.replayed_txs, 1);
    assert!(ext_journal.db().tx_exists(r2.tx_id).unwrap());
    drop(ext_journal);

    // `materialize_pending` must skip the already-materialized tx without failing on duplicate seq/tx_id.
    assert_eq!(journal.materialize_pending().unwrap(), 0);
    assert_eq!(journal.pending_txs(), 0);

    let r3 = journal
        .commit(vec![make_event(
            0,
            0,
            OpKind::Create,
            RelPath::new("c.txt").unwrap(),
            None,
        )])
        .unwrap();
    assert!(r3.materialized);
    assert_eq!(r3.seqs, vec![3]);
    assert_eq!(journal.db().event_count().unwrap(), 3);
}

#[test]
fn legacy_legacy_v1_meta_db_read_only_compat() {
    use epochfs_core::model::ConflictStatusFilter;

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("legacy_meta.db");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "\
        CREATE TABLE meta_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO meta_kv(key, value) VALUES ('schema_version', '1');
        CREATE TABLE events (seq INTEGER PRIMARY KEY, tx_id INTEGER NOT NULL, timestamp_ns INTEGER NOT NULL, actor_id TEXT NOT NULL, session_id TEXT NOT NULL, tool_name TEXT NOT NULL, pid INTEGER, ppid INTEGER, exe_basename TEXT, trust_level TEXT NOT NULL, evidence TEXT NOT NULL, op TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, dst_path TEXT, inode_id INTEGER NOT NULL, before_state TEXT NOT NULL, after_state TEXT NOT NULL, meta TEXT NOT NULL);
        CREATE TABLE tree_entries (branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, kind TEXT NOT NULL, mode INTEGER NOT NULL, size INTEGER NOT NULL, blake3 TEXT, updated_seq INTEGER NOT NULL, PRIMARY KEY(branch_id, rel_path));
        CREATE TABLE checkpoints (cp_id INTEGER PRIMARY KEY, name TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, tree_root TEXT NOT NULL, in_flight_handles TEXT NOT NULL DEFAULT '[]', note TEXT, created_ns INTEGER NOT NULL, UNIQUE(branch_id, name));
        CREATE TABLE branches (branch_id TEXT PRIMARY KEY, parent_branch TEXT, parent_seq INTEGER, fork_event_seq INTEGER NOT NULL, head_tree_root TEXT NOT NULL, created_ns INTEGER NOT NULL);
        ",
    )
    .unwrap();
    drop(conn);

    let db = MetaDb::open_read_only(&db_path).unwrap();
    assert!(
        db.list_conflicts(None, ConflictStatusFilter::All, None)
            .unwrap()
            .is_empty()
    );
    assert!(
        db.get_conflict_by_id_or_seq(&BranchId::new("main"), "cfl-1")
            .unwrap()
            .is_none()
    );
    assert!(
        db.get_conflict_by_id_or_seq(&BranchId::new("main"), "@seq:1")
            .unwrap()
            .is_none()
    );
    assert!(
        db.get_conflict_by_id_or_seq(&BranchId::new("main"), "1")
            .unwrap()
            .is_none()
    );
    assert!(db.list_readset(None, None).unwrap().is_empty());

    assert!(matches!(
        db.get_conflict_by_id_or_seq(&BranchId::new("main"), "  "),
        Err(EpochError::InvalidArgument(_))
    ));
    assert!(matches!(
        db.get_conflict_by_id_or_seq(&BranchId::new("main"), "@seq:notanumber"),
        Err(EpochError::InvalidArgument(_))
    ));
}

#[test]
fn open_read_only_offline_handles_uri_special_chars_and_creates_no_sidecars() {
    let tmp = tempdir().unwrap();
    #[cfg(unix)]
    let dir_name = "we?ird #dir %41 &mode=rw ü";
    #[cfg(not(unix))]
    let dir_name = "weird #dir %41 &mode=rw ü";
    let dir = tmp.path().join(dir_name);
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("meta.db");
    {
        let db = MetaDb::open(&db_path).unwrap();
        assert_eq!(db.schema_version().unwrap(), "2");
    }
    let names = |d: &std::path::Path| {
        let mut v: Vec<_> = fs::read_dir(d)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        v.sort();
        v
    };
    assert_eq!(names(&dir), vec![std::ffi::OsString::from("meta.db")]);

    let db = MetaDb::open_read_only_offline(&db_path).unwrap();
    assert_eq!(db.schema_version().unwrap(), "2");
    assert!(
        db.conn().execute("DELETE FROM meta_kv", []).is_err(),
        "offline connection must be read-only"
    );
    drop(db);
    assert_eq!(names(&dir), vec![std::ffi::OsString::from("meta.db")]);

    assert!(matches!(
        MetaDb::open_read_only_offline(dir.join("absent.db")),
        Err(EpochError::NotFound(_))
    ));
}

// ---------------------------------------------------------------------------
// Round-2 single-truth WAL: batched SQLite materialization + group-commit journal.
// ---------------------------------------------------------------------------

fn ev_on(
    seq: Seq,
    tx_id: TxId,
    op: OpKind,
    branch: &str,
    rel: &str,
    content: &[u8],
) -> WorkspaceEvent {
    let mut ev = make_event(seq, tx_id, op, RelPath::new(rel).unwrap(), None);
    ev.branch_id = BranchId::new(branch);
    ev.after_state.content_hash = Some(ContentHash::of(content));
    ev.after_state.size = content.len() as u64;
    ev.meta.conflict_status = ConflictStatus::None;
    ev
}

fn batch_fixture() -> Vec<(TxId, Vec<WorkspaceEvent>)> {
    let mut fork = ev_on(3, 2, OpKind::Fork, "feat", "x", b"");
    fork.rel_path = RelPath::root();
    fork.meta.fork = Some(ForkEventMeta {
        parent_branch: BranchId::new("main"),
        parent_seq: 2,
        source_rev: "main@2".into(),
    });
    vec![
        (
            1,
            vec![
                ev_on(1, 1, OpKind::Create, "main", "a.txt", b"a1"),
                ev_on(2, 1, OpKind::Create, "main", "dir/b.txt", b"b1"),
            ],
        ),
        (2, vec![fork]),
        (
            3,
            vec![
                ev_on(4, 3, OpKind::Write, "feat", "x.txt", b"x1"),
                ev_on(5, 3, OpKind::Unlink, "main", "a.txt", b""),
            ],
        ),
        (
            4,
            vec![ev_on(6, 4, OpKind::Write, "feat", "dir/b.txt", b"b2")],
        ),
    ]
}

fn bind_claim_on_a(db: &mut MetaDb) {
    db.batch_upsert_readset_entries(&[ReadSetEntry {
        session_id: SessionId::new("agy-s1"),
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new("a.txt").unwrap(),
        content_hash: ContentHash::of(b"a1"),
        first_seq: 1,
        last_read_ns: 10,
        actor_id: ActorId::new("agent:antigravity"),
        last_tool_name: "view_file".into(),
        trust_level: TrustLevel::L3,
        sources: epochfs_core::model::ReadSources::UNKNOWN,
        first_read_ns: 0,
    }])
    .unwrap();
    register_claim(
        db,
        RegisterClaim {
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: None,
            kind: ClaimKind::Summary,
            summary: "a.txt analyzed".into(),
            paths: Some(vec![RelPath::new("a.txt").unwrap()]),
        },
    )
    .unwrap();
}

#[test]
fn insert_tx_batch_matches_sequential_insert_tx_including_claims_and_branch_roots() {
    let dir = tempdir().unwrap();
    let txs = batch_fixture();

    let mut seq_db = MetaDb::open(dir.path().join("seq.db")).unwrap();
    seq_db.insert_tx(txs[0].0, &txs[0].1).unwrap();
    bind_claim_on_a(&mut seq_db);
    for (tx_id, events) in &txs[1..] {
        seq_db.insert_tx(*tx_id, events).unwrap();
    }

    let mut batch_db = MetaDb::open(dir.path().join("batch.db")).unwrap();
    batch_db.insert_tx_batch(&txs[..1]).unwrap();
    bind_claim_on_a(&mut batch_db);
    batch_db.insert_tx_batch(&txs[1..]).unwrap();
    batch_db.insert_tx_batch(&[]).unwrap();

    let main = BranchId::new("main");
    let feat = BranchId::new("feat");
    assert_eq!(
        batch_db.events_after(0, 100).unwrap(),
        seq_db.events_after(0, 100).unwrap()
    );
    assert_eq!(batch_db.event_count().unwrap(), 6);
    assert_eq!(batch_db.last_applied_tx().unwrap(), Some(4));
    for b in [&main, &feat] {
        assert_eq!(
            batch_db.list_tree_entries(b).unwrap(),
            seq_db.list_tree_entries(b).unwrap()
        );
    }
    let feat_head = batch_db.get_branch(&feat).unwrap().unwrap().head_tree_root;
    assert_eq!(
        feat_head,
        seq_db.get_branch(&feat).unwrap().unwrap().head_tree_root
    );
    assert_eq!(feat_head, batch_db.compute_tree_root(&feat).unwrap());

    let filter = ClaimFilter::default();
    let seq_claims = list_claims(&seq_db, &filter).unwrap();
    let batch_claims = list_claims(&batch_db, &filter).unwrap();
    assert_eq!(batch_claims.len(), 1);
    assert_eq!(batch_claims[0].status, ClaimStatus::Stale);
    assert_eq!(batch_claims[0].stale_seq, Some(5));
    assert_eq!(batch_claims[0].stale_seq, seq_claims[0].stale_seq);
    assert_eq!(batch_claims[0].stale_reasons, seq_claims[0].stale_reasons);
}

#[test]
fn has_any_tree_entries_and_checkpoint_wal_truncate() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("meta.db");
    let mut db = MetaDb::open(&db_path).unwrap();
    let main = BranchId::new("main");
    assert!(!db.has_any_tree_entries(&main).unwrap());
    db.insert_tx_batch(&batch_fixture()[..1]).unwrap();
    assert!(db.has_any_tree_entries(&main).unwrap());
    assert!(!db.has_any_tree_entries(&BranchId::new("feat")).unwrap());

    let wal_len = |p: &std::path::Path| {
        let mut name = p.as_os_str().to_os_string();
        name.push("-wal");
        fs::metadata(std::path::PathBuf::from(name)).map_or(0, |m| m.len())
    };
    assert!(wal_len(&db_path) > 0);
    db.checkpoint_wal_truncate().unwrap();
    assert_eq!(wal_len(&db_path), 0);
    assert_eq!(db.event_count().unwrap(), 2);
}

#[test]
fn journal_commit_batch_assigns_contiguous_seqs_single_sync_and_replays_idempotently() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    assert!(journal.commit_batch(Vec::new()).unwrap().is_empty());
    assert!(matches!(
        journal.commit_batch(vec![Vec::new()]),
        Err(EpochError::InvalidArgument(_))
    ));

    let receipts = journal
        .commit_batch(vec![
            vec![
                ev_on(0, 0, OpKind::Create, "main", "a.txt", b"a1"),
                ev_on(0, 0, OpKind::Create, "main", "b.txt", b"b1"),
            ],
            vec![ev_on(0, 0, OpKind::Write, "main", "a.txt", b"a2")],
            vec![ev_on(0, 0, OpKind::Unlink, "main", "b.txt", b"")],
        ])
        .unwrap();
    assert_eq!(
        receipts
            .iter()
            .map(|r| (r.tx_id, r.seqs.clone(), r.materialized))
            .collect::<Vec<_>>(),
        vec![
            (1, vec![1, 2], true),
            (2, vec![3], true),
            (3, vec![4], true)
        ]
    );
    assert_eq!(journal.next_seq(), 5);
    assert_eq!(journal.db().last_applied_tx().unwrap(), Some(3));
    let tree = journal
        .db()
        .list_tree_entries(&BranchId::new("main"))
        .unwrap();
    assert_eq!(tree.len(), 1);
    assert_eq!(tree[0].content_hash, Some(ContentHash::of(b"a2")));

    // Oversized payload in any batch rejects the whole group before anything becomes durable.
    let mut huge = ev_on(0, 0, OpKind::Write, "main", "huge.txt", b"h");
    huge.meta.audit_reason = Some("x".repeat(epochfs_core::wal_meta::MAX_PAYLOAD_LEN + 64));
    assert!(
        journal
            .commit_batch(vec![
                vec![ev_on(0, 0, OpKind::Write, "main", "ok.txt", b"ok")],
                vec![huge],
            ])
            .is_err()
    );
    assert_eq!(journal.next_seq(), 5);
    let r = journal
        .commit(vec![ev_on(0, 0, OpKind::Write, "main", "c.txt", b"c")])
        .unwrap();
    assert_eq!(r.seqs, vec![5]);
    drop(journal);

    let report = scan(state_dir.join("wal/wal.log")).unwrap();
    assert_eq!(report.committed_txs.len(), 4);
    assert!(report.incomplete_txs.is_empty());

    // meta.db lags wal.log (simulated power loss of un-fsynced SQLite WAL): replay restores every
    // committed tx exactly once with contiguous seqs.
    let lagging_db = state_dir.join("meta.db");
    for suffix in ["", "-wal", "-shm"] {
        let mut name = lagging_db.as_os_str().to_os_string();
        name.push(suffix);
        let _ = fs::remove_file(std::path::PathBuf::from(name));
    }
    let (reopened, open_report) = Journal::open(&state_dir).unwrap();
    assert_eq!(open_report.replayed_txs, 4);
    assert_eq!(reopened.next_seq(), 6);
    let seqs: Vec<Seq> = reopened
        .db()
        .events_after(0, 100)
        .unwrap()
        .iter()
        .map(|e| e.seq)
        .collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    drop(reopened);
    let (again, again_report) = Journal::open(&state_dir).unwrap();
    assert_eq!(again_report.replayed_txs, 0);
    assert_eq!(again.db().event_count().unwrap(), 5);
    again.checkpoint_sqlite_wal().unwrap();
}

#[test]
fn wal_writer_rollback_restores_watermark_cursor_last_frame_offset() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal/wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();
    let ev1 = ev_on(1, 1, OpKind::Create, "main", "a.txt", b"a1");
    writer.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();
    let cursor_before = writer.watermark_cursor();
    let pos = writer.position();

    let tx2 = writer.next_tx_id().unwrap();
    writer
        .append(epochfs_core::wal_meta::FrameKind::Prepare, tx2, &[])
        .unwrap();
    assert_ne!(
        writer.watermark_cursor().last_frame_offset,
        cursor_before.last_frame_offset
    );

    writer.rollback(pos).unwrap();
    assert_eq!(
        writer.watermark_cursor().last_frame_offset,
        cursor_before.last_frame_offset
    );
    assert_eq!(writer.watermark_cursor().valid_len, cursor_before.valid_len);
    assert_eq!(
        writer.watermark_cursor().last_frame_seq,
        cursor_before.last_frame_seq
    );
}
