use std::fs;
use std::path::Path;

fn set_mode(path: &Path, mode: u32) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }
    #[cfg(not(unix))]
    {
        let meta = fs::metadata(path).unwrap();
        if meta.is_dir() {
            return;
        }
        let mut permissions = meta.permissions();
        permissions.set_readonly(mode & 0o222 == 0);
        fs::set_permissions(path, permissions).unwrap();
    }
}

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EventMeta, EvidenceSource, FileKind, FileState, InodeId,
    OpKind, RelPath, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::version::{
    CheckpointOptions, ForkOptions, HistoryFilterExt, RestoreOptions,
    create_checkpoint_with_journal, fork_branch, restore_with_journal,
};
use epochfs_core::wal_meta::recovery::{
    FsckMode, LostFoundManifest, RecoveryOptions, clear_mounted, mark_mounted, recover_branch,
    verify_online,
};
use epochfs_core::wal_meta::{FrameKind, Journal, RestoreIntent, WalWriter, encode_event, scan};
use tempfile::tempdir;

fn test_tool() -> ToolContext {
    ToolContext {
        tool_name: "test".into(),
        pid: 1001,
        ppid: 1,
        exe_basename: "epochfs-test".into(),
    }
}

fn file_state(data: &[u8], mode: u32) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: data.len() as u64,
        mode,
        content_hash: Some(ContentHash::of(data)),
    }
}

fn make_event(
    op: OpKind,
    branch: &str,
    rel_path: &str,
    before_state: FileState,
    after_state: FileState,
) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s1"),
        tool: test_tool(),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: BranchId::new(branch),
        rel_path: RelPath::parse_or_root(rel_path).unwrap(),
        dst_path: None,
        inode_id: InodeId(1),
        before_state,
        after_state,
        meta: EventMeta {
            coalesced_count: 1,
            ..EventMeta::default()
        },
    }
}

fn write_and_commit_file(
    journal: &mut Journal,
    cas: &CasStore,
    work_dir: &Path,
    branch: &str,
    rel: &str,
    bytes: &[u8],
) {
    let abs = work_dir.join(rel);
    if let Some(parent) = abs.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let before = if abs.exists() {
        let prev = fs::read(&abs).unwrap();
        cas.put_bytes(&prev).unwrap();
        file_state(&prev, 0o644)
    } else {
        FileState::default()
    };
    fs::write(&abs, bytes).unwrap();
    set_mode(&abs, 0o644);
    cas.put_bytes(bytes).unwrap();
    let op = if before.exists {
        OpKind::Write
    } else {
        OpKind::Create
    };
    let ev = make_event(op, branch, rel, before, file_state(bytes, 0o644));
    journal.commit(vec![ev]).unwrap();
}

#[test]
fn prepare_only_wal_tx_is_aborted_lower_reverted_and_second_recovery_is_noop() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"v1").unwrap();
    set_mode(&work_dir.join("a.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    let aborted_tx_id;
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp0".into(),
                note: None,
                in_flight_handles: Vec::new(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();
    }

    // Fabricate FI-2 crash: write dirty bytes to lower + Prepare + Payload without Commit.
    {
        fs::write(work_dir.join("a.txt"), b"dirty-v2").unwrap();
        cas.put_bytes(b"dirty-v2").unwrap();
        let (mut wal, _) = WalWriter::open(state_dir.join("wal").join("wal.log")).unwrap();
        aborted_tx_id = wal.next_tx_id().unwrap();
        let mut ev = make_event(
            OpKind::Write,
            "main",
            "a.txt",
            file_state(b"v1", 0o644),
            file_state(b"dirty-v2", 0o644),
        );
        ev.seq = 2;
        ev.tx_id = aborted_tx_id;
        wal.append(FrameKind::Prepare, aborted_tx_id, &[]).unwrap();
        wal.append(
            FrameKind::Payload,
            aborted_tx_id,
            &encode_event(&ev).unwrap(),
        )
        .unwrap();
        wal.sync().unwrap();
    }

    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    assert_eq!(open_report.incomplete_txs, vec![aborted_tx_id]);

    let report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();

    assert!(report.ok, "unexpected errors: {:?}", report.errors);
    assert_eq!(report.wal.incomplete_txs, 1);
    assert_eq!(report.wal.aborted_txs, 1);
    assert_eq!(report.wal.invalid_txs, 0);
    assert_eq!(report.dangling_refs, 0);
    assert!(report.lower_sync.triggered);
    assert_eq!(report.lower_sync.reason.as_deref(), Some("incomplete_tx"));
    assert_eq!(report.lower_sync.reverted_paths, 1);
    assert_eq!(report.lower_sync.quarantined_paths, 1);
    let rec_seq = report
        .lower_sync
        .recovery_event_seq
        .expect("RecoverySync seq");

    // Lower file is reverted back to committed v1.
    assert_eq!(fs::read(work_dir.join("a.txt")).unwrap(), b"v1");

    // Quarantined dirty bytes and manifest exist with strict permissions.
    let lf_dir = Path::new(report.lower_sync.lost_found_dir.as_ref().unwrap());
    assert_eq!(fs::read(lf_dir.join("lower/a.txt")).unwrap(), b"dirty-v2");
    let manifest: LostFoundManifest =
        serde_json::from_slice(&fs::read(lf_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest.items.len(), 1);
    assert_eq!(manifest.items[0].kind, "lower_dirty");
    assert_eq!(manifest.items[0].original_path, "a.txt");
    assert_eq!(manifest.items[0].reason, "incomplete_tx");
    assert_eq!(manifest.items[0].tx_id, Some(aborted_tx_id));
    assert_eq!(manifest.items[0].blake3, ContentHash::of(b"dirty-v2"));

    // RecoverySync event recorded without mutating tree_entries.
    let events = journal
        .db()
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            op: Some(OpKind::RecoverySync),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].seq, rec_seq);
    assert_eq!(
        events[0].meta.audit_reason.as_deref(),
        Some("RecoverySync(reverted_uncommitted)")
    );
    let rec_meta = events[0].meta.recovery.as_ref().unwrap();
    assert_eq!(rec_meta.aborted_txs, vec![aborted_tx_id]);
    assert_eq!(
        rec_meta.reverted_paths,
        vec![RelPath::new("a.txt").unwrap()]
    );
    assert!(!rec_meta.reverted_paths_truncated);
    assert_eq!(rec_meta.quarantined_count, 1);

    let entry = journal
        .db()
        .get_tree_entry(&main_branch, &RelPath::new("a.txt").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(entry.content_hash, Some(ContentHash::of(b"v1")));

    // Subsequent commit never reuses the aborted tx_id.
    drop(journal);
    let (mut journal2, open_report2) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    assert!(open_report2.incomplete_txs.is_empty());

    // Idempotency: second recovery is a complete no-op.
    let report2 = recover_branch(
        &mut journal2,
        &open_report2,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(report2.ok);
    assert_eq!(report2.wal.incomplete_txs, 0);
    assert_eq!(report2.wal.aborted_txs, 0);
    assert!(!report2.lower_sync.triggered);
    assert_eq!(report2.lower_sync.reverted_paths, 0);
    assert!(report2.lower_sync.lost_found_dir.is_none());
    assert!(report2.lower_sync.recovery_event_seq.is_none());

    // New commit allocates strictly greater tx_id.
    write_and_commit_file(&mut journal2, &cas, &work_dir, "main", "b.txt", b"ok");
    let wal_scan = scan(state_dir.join("wal").join("wal.log")).unwrap();
    assert!(*wal_scan.committed_txs.last().unwrap() > aborted_tx_id);
}

#[test]
fn restore_prepare_without_commit_and_half_applied_tree_converges_and_retries() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"cp0-a").unwrap();
    fs::write(work_dir.join("b.txt"), b"cp0-b").unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp0".into(),
                note: None,
                in_flight_handles: Vec::new(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();
        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "a.txt", b"v2-a");
        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "b.txt", b"v2-b");
        write_and_commit_file(
            &mut journal,
            &cas,
            &work_dir,
            "main",
            "extra.txt",
            b"v2-extra",
        );
    }

    // Fabricate FI-4: WAL has Prepare(RestoreIntent) without Commit, and lower has a.txt half-reverted.
    let restore_tx_id;
    {
        let (mut wal, _) = WalWriter::open(state_dir.join("wal").join("wal.log")).unwrap();
        restore_tx_id = wal.next_tx_id().unwrap();
        let intent = RestoreIntent {
            branch_id: main_branch.clone(),
            target_rev: "cp0".into(),
            target_seq: 1,
            paths: Vec::new(),
        };
        wal.append(
            FrameKind::Prepare,
            restore_tx_id,
            &serde_json::to_vec(&intent).unwrap(),
        )
        .unwrap();
        wal.sync().unwrap();
        fs::write(work_dir.join("a.txt"), b"cp0-a").unwrap();
    }

    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();

    assert!(report.ok);
    assert_eq!(report.wal.aborted_txs, 1);
    assert!(report.lower_sync.triggered);
    assert_eq!(
        report.lower_sync.reason.as_deref(),
        Some("interrupted_restore")
    );
    assert_eq!(fs::read(work_dir.join("a.txt")).unwrap(), b"v2-a");
    assert_eq!(fs::read(work_dir.join("b.txt")).unwrap(), b"v2-b");
    assert_eq!(fs::read(work_dir.join("extra.txt")).unwrap(), b"v2-extra");

    // Retrying restore cp0 converges cleanly to cp0.
    let rr = restore_with_journal(
        &mut journal,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RestoreOptions {
            rev: "cp0".into(),
            ..RestoreOptions::default()
        },
    )
    .unwrap();
    assert_eq!(rr.target_rev, "cp0");
    assert_eq!(fs::read(work_dir.join("a.txt")).unwrap(), b"cp0-a");
    assert_eq!(fs::read(work_dir.join("b.txt")).unwrap(), b"cp0-b");
    assert!(!work_dir.join("extra.txt").exists());
}

#[test]
fn interrupted_replacement_quarantines_an_independent_undo_file() {
    let tmp = tempdir().unwrap();
    let state = tmp.path().join("state");
    let work = tmp.path().join("lower");
    fs::create_dir(&work).unwrap();
    let original = work.join("keep.txt");
    fs::write(&original, b"hello").unwrap();
    set_mode(&original, 0o444);
    let main = BranchId::new("main");
    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work).unwrap();
    let (mut journal, open) = Journal::open_for_branch(&state, &main).unwrap();
    journal
        .ensure_baseline_seeded(&work, &cas, &router, &main)
        .unwrap();

    // The backup link exists but the replacement has not happened yet.
    let name = ".epochfs-promote.undo.999999999.1";
    let undo = work.join(name);
    fs::hard_link(&original, &undo).unwrap();
    let report = recover_branch(
        &mut journal,
        &open,
        &state,
        &work,
        &main,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(report.ok, "{:?}", report.errors);
    assert_eq!(report.temp.promote_quarantined, 1);
    assert!(!undo.exists());
    let root = report.lower_sync.lost_found_dir.unwrap();
    let saved = Path::new(&root).join("promote").join(name);
    assert_eq!(fs::read(&saved).unwrap(), b"hello");
    fs::write(&saved, b"local").unwrap();
    assert_eq!(fs::read(&original).unwrap(), b"hello");
    assert!(fs::metadata(&original).unwrap().permissions().readonly());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_ne!(
            fs::metadata(&original).unwrap().ino(),
            fs::metadata(&saved).unwrap().ino()
        );
    }
}

#[test]
fn stale_temp_files_cleaned_quarantined_and_live_cas_part_skipped() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("keep.txt"), b"hello").unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    journal
        .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
        .unwrap();

    // Fabricate stale temp files + live parent-pid .part (Unix) + protected .git/bypass files.
    let dead_part = cas.tmp_dir().join("999999999-123-1.part");
    fs::write(&dead_part, b"partial-cas").unwrap();
    #[cfg(unix)]
    let live_part = {
        let parent_pid = unsafe { libc::getppid() as u32 };
        let p = cas.tmp_dir().join(format!("{parent_pid}-123-2.part"));
        fs::write(&p, b"live-cas").unwrap();
        p
    };

    let stage_dir = state_dir.join("staging").join("main");
    fs::create_dir_all(&stage_dir).unwrap();
    fs::write(stage_dir.join("77.stage"), b"staged-bytes").unwrap();

    fs::create_dir_all(work_dir.join("sub")).unwrap();
    fs::write(work_dir.join(".epochfs-promote.999999999.1"), b"prom1").unwrap();
    fs::write(work_dir.join("sub/.epochfs-promote.999999999.2"), b"prom2").unwrap();

    let fork_tmp = state_dir.join("forks").join(".fork-tmp-999999999-1");
    fs::create_dir_all(&fork_tmp).unwrap();
    fs::write(fork_tmp.join("f.txt"), b"x").unwrap();
    fs::write(state_dir.join(".workspace.json.tmp.999999999.1"), b"{}").unwrap();
    let sessions_dir = state_dir.join("sessions");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::write(sessions_dir.join(".tok.json.tmp.999999999.1"), b"{}").unwrap();

    fs::create_dir_all(work_dir.join(".git")).unwrap();
    fs::write(work_dir.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::create_dir_all(work_dir.join("target")).unwrap();
    fs::write(work_dir.join("target/build.o"), b"obj").unwrap();

    let report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();

    assert!(report.errors.is_empty(), "errors: {:?}", report.errors);
    assert_eq!(report.temp.cas_tmp_removed, 1);
    #[cfg(unix)]
    assert_eq!(report.temp.skipped_live, 1);
    assert_eq!(report.temp.staging_quarantined, 1);
    assert_eq!(report.temp.promote_quarantined, 2);
    assert_eq!(report.temp.state_tmp_removed, 3);
    assert!(!dead_part.exists());
    #[cfg(unix)]
    assert!(live_part.exists());
    assert!(!stage_dir.join("77.stage").exists());
    assert!(!work_dir.join(".epochfs-promote.999999999.1").exists());
    assert!(!work_dir.join("sub/.epochfs-promote.999999999.2").exists());
    assert!(!fork_tmp.exists());
    assert!(work_dir.join(".git/HEAD").exists());
    assert!(work_dir.join("target/build.o").exists());

    let lf_dir = Path::new(report.lower_sync.lost_found_dir.as_ref().unwrap());
    assert_eq!(
        fs::read(lf_dir.join("staging/77.stage")).unwrap(),
        b"staged-bytes"
    );
    assert_eq!(
        fs::read(lf_dir.join("promote/.epochfs-promote.999999999.1")).unwrap(),
        b"prom1"
    );
    assert_eq!(
        fs::read(lf_dir.join("promote/sub/.epochfs-promote.999999999.2")).unwrap(),
        b"prom2"
    );
    let manifest: LostFoundManifest =
        serde_json::from_slice(&fs::read(lf_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest.items.len(), 3);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(lf_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(lf_dir.join("manifest.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[test]
fn leftover_mounted_marker_offline_check_vs_repair_and_bypass_preservation() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join(".epochfsignore"), b"*.tmp\n").unwrap();
    fs::write(work_dir.join("a.txt"), b"v1").unwrap();
    fs::write(work_dir.join("mode.sh"), b"echo hi").unwrap();
    set_mode(&work_dir.join("mode.sh"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    journal
        .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
        .unwrap();

    // Simulate active mount then kill -9 with coalesce-buffered dirty changes.
    mark_mounted(&state_dir, &main_branch).unwrap();
    fs::write(work_dir.join("a.txt"), b"coalesced-dirty").unwrap();
    set_mode(&work_dir.join("mode.sh"), 0o755);
    fs::create_dir_all(work_dir.join("untracked_dir")).unwrap();
    fs::write(work_dir.join("untracked_dir/new.txt"), b"extra").unwrap();
    fs::create_dir_all(work_dir.join("bypass_dir")).unwrap();
    fs::write(work_dir.join("bypass_dir/scratch.tmp"), b"keep-bypass").unwrap();

    // OfflineCheck must compute drift without mutating anything.
    let check_report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!check_report.ok, "unresolved drift must fail the check");
    assert_eq!(check_report.mode, FsckMode::OfflineCheck);
    assert!(check_report.lower_sync.triggered);
    assert!(check_report.lower_sync.drifted_paths >= 3);
    assert_eq!(check_report.lower_sync.reverted_paths, 0);
    assert_eq!(check_report.lower_sync.quarantined_paths, 0);
    assert!(check_report.lower_sync.lost_found_dir.is_none());
    assert!(!check_report.warnings.is_empty());
    assert_eq!(
        fs::read(work_dir.join("a.txt")).unwrap(),
        b"coalesced-dirty"
    );
    assert!(state_dir.join("recovery/main.mounted").exists());

    // OfflineRepair quarantines dirty files, fixes mode-only without quarantine, keeps bypass dir, clears .mounted.
    let repair_report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(repair_report.ok, "errors: {:?}", repair_report.errors);
    assert!(repair_report.lower_sync.triggered);
    assert_eq!(
        repair_report.lower_sync.reason.as_deref(),
        Some("unclean_shutdown")
    );
    assert_eq!(repair_report.lower_sync.quarantined_paths, 2);
    #[cfg(unix)]
    assert!(repair_report.lower_sync.reverted_paths >= 3);
    #[cfg(not(unix))]
    assert!(repair_report.lower_sync.reverted_paths >= 2);
    assert_eq!(fs::read(work_dir.join("a.txt")).unwrap(), b"v1");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(work_dir.join("mode.sh"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o644
        );
    }
    assert!(!work_dir.join("untracked_dir").exists());
    assert_eq!(
        fs::read(work_dir.join("bypass_dir/scratch.tmp")).unwrap(),
        b"keep-bypass"
    );
    assert!(!state_dir.join("recovery/main.mounted").exists());

    // clear_mounted is idempotent.
    clear_mounted(&state_dir, &work_dir, &main_branch).unwrap();
}

#[test]
fn deleted_and_corrupt_cas_object_detected_and_bypass_ignored() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"alpha").unwrap();
    set_mode(&work_dir.join("a.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    let alpha_hash = ContentHash::of(b"alpha");
    let beta_hash = ContentHash::of(b"beta");

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp0".into(),
                note: None,
                in_flight_handles: Vec::new(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();

        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "a.txt", b"beta");
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp1".into(),
                note: None,
                in_flight_handles: Vec::new(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();

        // BypassWrite with a hash that is NOT in CAS must never be flagged as dangling.
        let bypass_ev = make_event(
            OpKind::BypassWrite,
            "main",
            "target/out.o",
            FileState::default(),
            file_state(b"not-stored-in-cas", 0o644),
        );
        journal.commit(vec![bypass_ev]).unwrap();
    }

    // Delete alpha object from CAS.
    let alpha_obj = cas.object_path(&alpha_hash);
    set_mode(&alpha_obj, 0o600);
    fs::remove_file(&alpha_obj).unwrap();

    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let dangling_report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!dangling_report.ok);
    assert_eq!(dangling_report.dangling_refs, 1);
    assert_eq!(dangling_report.dangling[0].hash, alpha_hash);
    assert!(
        dangling_report
            .damaged_checkpoints
            .contains(&"cp0".to_string())
    );
    assert!(
        !dangling_report
            .damaged_checkpoints
            .contains(&"cp1".to_string())
    );

    // Restore alpha, then corrupt beta bytes in CAS to test verify_content.
    cas.put_bytes(b"alpha").unwrap();
    let beta_obj = cas.object_path(&beta_hash);
    set_mode(&beta_obj, 0o600);
    fs::write(&beta_obj, b"corrupted").unwrap();

    let fast_ok = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fast_ok.ok);
    assert_eq!(fast_ok.cas.objects_verified, 0);

    let verified = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!verified.ok);
    assert_eq!(verified.cas.hash_mismatches, 1);
    assert!(verified.damaged_checkpoints.contains(&"cp1".to_string()));
}

#[test]
fn unknown_branch_tx_marks_needs_sync_for_other_branches_and_verify_online_is_readonly() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"v1").unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp0".into(),
                note: None,
                in_flight_handles: Vec::new(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();
    }

    fork_branch(
        &state_dir,
        &work_dir,
        &main_branch,
        &ForkOptions {
            new_branch: "feat".into(),
            source_rev: "cp0".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    // Append an empty Prepare frame (unknown branch).
    {
        let (mut wal, _) = WalWriter::open(state_dir.join("wal").join("wal.log")).unwrap();
        let tx = wal.next_tx_id().unwrap();
        wal.append(FrameKind::Prepare, tx, &[]).unwrap();
        wal.sync().unwrap();
    }

    {
        let (mut journal, open_report) =
            Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        let report = recover_branch(
            &mut journal,
            &open_report,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report.ok);
        assert_eq!(report.wal.aborted_txs, 1);
        assert!(state_dir.join("recovery/feat.needs_sync").exists());

        // Now simulate mounted online verification with coalescer drift + temp residue.
        mark_mounted(&state_dir, &main_branch).unwrap();
        fs::write(work_dir.join("a.txt"), b"online-coalesce-lag").unwrap();
        fs::write(cas.tmp_dir().join("999999999-1-1.part"), b"tmp").unwrap();

        let online = verify_online(
            &state_dir,
            &work_dir,
            &main_branch,
            &RecoveryOptions {
                mode: FsckMode::OnlineVerify,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            online.ok,
            "online verify should warn, not fail: {:?}",
            online.errors
        );
        assert_eq!(online.mode, FsckMode::OnlineVerify);
        assert!(!online.lower_sync.triggered);
        assert_eq!(online.lower_sync.drifted_paths, 1);
        assert_eq!(online.temp.residue_remaining, 1);
        assert!(!online.warnings.is_empty());
        // Nothing was mutated by verify_online.
        assert_eq!(
            fs::read(work_dir.join("a.txt")).unwrap(),
            b"online-coalesce-lag"
        );
        assert!(cas.tmp_dir().join("999999999-1-1.part").exists());
    }
}

#[test]
fn check_offline_read_only_leaves_three_byte_torn_wal_and_meta_db_untouched() {
    use epochfs_core::wal_meta::check_offline_read_only;

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"v1").unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
    }

    let wal_path = state_dir.join("wal").join("wal.log");
    let db_path = state_dir.join("meta.db");
    let _ = fs::remove_file(state_dir.join("lock"));
    let _ = fs::remove_file(state_dir.join("wal").join("commit.lock"));
    fs::write(&wal_path, b"EPO").unwrap();
    let db_before = fs::read(&db_path).unwrap();

    let report = check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
    assert!(report.ok, "errors: {:?}", report.errors);
    assert_eq!(report.mode, FsckMode::OfflineCheck);
    assert!(!report.wal.torn_tail_repaired);
    assert!(
        report.warnings.iter().any(|w| w.contains("torn tail")),
        "expected torn tail warning, got {:?}",
        report.warnings
    );
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), 3);
    assert_eq!(fs::read(&wal_path).unwrap(), b"EPO");
    assert_eq!(fs::read(&db_path).unwrap(), db_before);
    assert!(!state_dir.join("lock").exists());
    assert!(!state_dir.join("wal").join("commit.lock").exists());
}

#[test]
fn check_offline_read_only_detects_missing_cas_in_unreplayed_committed_wal_without_mutating_disk() {
    use epochfs_core::wal_meta::check_offline_read_only;

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"v1").unwrap();
    set_mode(&work_dir.join("a.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
    }

    let wal_path = state_dir.join("wal").join("wal.log");
    let db_path = state_dir.join("meta.db");
    let missing_payload = b"missing-cas-for-pending-wal";
    let missing_hash = ContentHash::of(missing_payload);
    assert!(!cas.contains(&missing_hash));

    {
        let (mut wal, _) = WalWriter::open(&wal_path).unwrap();
        let mut ev = make_event(
            OpKind::Create,
            "main",
            "pending.txt",
            FileState::default(),
            file_state(missing_payload, 0o644),
        );
        ev.seq = 1;
        ev.tx_id = 1;
        let tx_id = wal.append_tx(&[encode_event(&ev).unwrap()]).unwrap();
        assert_eq!(tx_id, 1);
    }

    let _ = fs::remove_file(state_dir.join("lock"));
    let _ = fs::remove_file(state_dir.join("wal").join("commit.lock"));

    let db_bytes_before = fs::read(&db_path).unwrap();
    let db_mtime_before = fs::metadata(&db_path).unwrap().modified().unwrap();
    let wal_bytes_before = fs::read(&wal_path).unwrap();
    let wal_mtime_before = fs::metadata(&wal_path).unwrap().modified().unwrap();

    for verify_content in [false, true] {
        let report =
            check_offline_read_only(&state_dir, &work_dir, &main_branch, verify_content).unwrap();
        assert!(!report.ok, "expected failure for missing CAS: {report:?}");
        assert_eq!(report.mode, FsckMode::OfflineCheck);
        assert_eq!(report.wal.committed_txs, 1);
        assert_eq!(report.wal.replayed_txs, 0);
        assert!(
            report
                .warnings
                .iter()
                .any(|w| w.contains("pending replay into meta.db")),
            "expected pending replay warning, got {:?}",
            report.warnings
        );
        assert_eq!(report.dangling_refs, 1);
        assert_eq!(report.dangling.len(), 1);
        assert_eq!(report.dangling[0].hash, missing_hash);
        assert_eq!(
            report.dangling[0].references,
            vec![
                "event:1:after:pending.txt".to_string(),
                "tree:main:pending.txt".to_string(),
            ]
        );
    }

    assert_eq!(fs::read(&db_path).unwrap(), db_bytes_before);
    assert_eq!(
        fs::metadata(&db_path).unwrap().modified().unwrap(),
        db_mtime_before
    );
    assert_eq!(fs::read(&wal_path).unwrap(), wal_bytes_before);
    assert_eq!(
        fs::metadata(&wal_path).unwrap().modified().unwrap(),
        wal_mtime_before
    );
    assert!(!state_dir.join("lock").exists());
    assert!(!state_dir.join("wal").join("commit.lock").exists());

    // Normal OfflineRepair replays the tx and reports identical dangling references.
    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    assert_eq!(open_report.replayed_txs, 1);
    let repair_report = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!repair_report.ok);
    assert_eq!(repair_report.wal.replayed_txs, 1);
    assert_eq!(repair_report.dangling_refs, 1);
    assert_eq!(repair_report.dangling[0].hash, missing_hash);
    assert_eq!(
        repair_report.dangling[0].references,
        vec![
            "event:1:after:pending.txt".to_string(),
            "tree:main:pending.txt".to_string(),
        ]
    );
}

#[test]
fn check_offline_read_only_catches_corrupt_cas_and_undecodable_wal_and_projects_lower_sync() {
    use epochfs_core::wal_meta::check_offline_read_only;

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("a.txt"), b"v1").unwrap();
    set_mode(&work_dir.join("a.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
    }

    // Simulate crash after WAL commit + lower write (`AFTER_WAL_COMMIT_BEFORE_SQLITE`) while mounted.
    mark_mounted(&state_dir, &main_branch).unwrap();
    let pending_bytes = b"committed-in-wal-only";
    let pending_hash = ContentHash::of(pending_bytes);
    cas.put_bytes(pending_bytes).unwrap();
    fs::write(work_dir.join("pending.txt"), pending_bytes).unwrap();
    set_mode(&work_dir.join("pending.txt"), 0o644);

    let wal_path = state_dir.join("wal").join("wal.log");
    let db_path = state_dir.join("meta.db");
    {
        let (mut wal, _) = WalWriter::open(&wal_path).unwrap();
        let mut ev = make_event(
            OpKind::Create,
            "main",
            "pending.txt",
            FileState::default(),
            file_state(pending_bytes, 0o644),
        );
        ev.seq = 1;
        ev.tx_id = 1;
        wal.append_tx(&[encode_event(&ev).unwrap()]).unwrap();
    }

    // Projected lower_sync sees pending.txt as WAL-committed (0 drifted paths), and CAS verify passes.
    let clean_check = check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
    assert!(
        clean_check.ok,
        "unexpected errors: {:?}",
        clean_check.errors
    );
    assert!(clean_check.lower_sync.triggered);
    assert_eq!(clean_check.lower_sync.drifted_paths, 0);

    // Corrupt the CAS blob referenced solely by the unreplayed committed WAL tx.
    let pending_obj = cas.object_path(&pending_hash);
    set_mode(&pending_obj, 0o600);
    fs::write(&pending_obj, b"corrupted-wal-only-blob").unwrap();

    let db_before = fs::read(&db_path).unwrap();
    let wal_before = fs::read(&wal_path).unwrap();

    let fast_check = check_offline_read_only(&state_dir, &work_dir, &main_branch, false).unwrap();
    assert!(fast_check.ok);
    assert_eq!(fast_check.cas.objects_verified, 0);

    let verified_check =
        check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
    assert!(!verified_check.ok);
    assert_eq!(verified_check.cas.hash_mismatches, 1);
    assert!(
        verified_check
            .errors
            .iter()
            .any(|e| e.contains("CAS content hash mismatch")),
        "expected hash mismatch error, got {:?}",
        verified_check.errors
    );
    assert_eq!(fs::read(&db_path).unwrap(), db_before);
    assert_eq!(fs::read(&wal_path).unwrap(), wal_before);

    // Restore valid CAS blob, then append a committed WAL tx with undecodable event payload.
    fs::write(&pending_obj, pending_bytes).unwrap();
    {
        let (mut wal, _) = WalWriter::open(&wal_path).unwrap();
        wal.append_tx(&[b"not-valid-event-json".to_vec()]).unwrap();
    }
    let corrupt_payload_check =
        check_offline_read_only(&state_dir, &work_dir, &main_branch, false).unwrap();
    assert!(!corrupt_payload_check.ok);
    assert!(
        corrupt_payload_check
            .errors
            .iter()
            .any(|e| e.contains("undecodable WAL event payload")),
        "expected undecodable payload error, got {:?}",
        corrupt_payload_check.errors
    );
}

/// Recursively snapshots `(relative path, mode, file bytes)` so tests can assert a directory is untouched.
fn snapshot_dir(root: &Path) -> std::collections::BTreeMap<String, (u32, Option<Vec<u8>>)> {
    fn walk(
        root: &Path,
        dir: &Path,
        out: &mut std::collections::BTreeMap<String, (u32, Option<Vec<u8>>)>,
    ) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let rel = path.strip_prefix(root).unwrap().display().to_string();
            #[cfg(unix)]
            let mode = {
                use std::os::unix::fs::PermissionsExt;
                meta.permissions().mode()
            };
            #[cfg(not(unix))]
            let mode = if meta.is_dir() {
                0o755
            } else if meta.permissions().readonly() {
                0o444
            } else {
                0o644
            };
            if meta.is_dir() {
                out.insert(rel, (mode, None));
                walk(root, &path, out);
            } else {
                out.insert(rel, (mode, Some(fs::read(&path).unwrap())));
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    walk(root, root, &mut out);
    out
}

/// Asserts `dir` matches `before` exactly, naming only the differing entries on failure.
fn assert_dir_unchanged(
    dir: &Path,
    before: &std::collections::BTreeMap<String, (u32, Option<Vec<u8>>)>,
) {
    let after = snapshot_dir(dir);
    let changed: Vec<&String> = before
        .keys()
        .chain(after.keys())
        .filter(|k| before.get(*k) != after.get(*k))
        .collect();
    assert!(changed.is_empty(), "state dir entries changed: {changed:?}");
}

/// Makes `dir` read+execute only (`0500`) and restores `0700` on drop, even if the test panics.
struct ReadOnlyDirGuard<'a>(&'a Path);

impl<'a> ReadOnlyDirGuard<'a> {
    fn new(dir: &'a Path) -> Self {
        set_mode(dir, 0o500);
        Self(dir)
    }
}

impl Drop for ReadOnlyDirGuard<'_> {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(self.0, fs::Permissions::from_mode(0o700));
        }
        #[cfg(not(unix))]
        let _ = self.0;
    }
}

#[test]
fn check_offline_read_only_succeeds_in_non_writable_state_dir_without_sqlite_sidecars() {
    use epochfs_core::wal_meta::check_offline_read_only;

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("hello.txt"), b"seed\n").unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
    }
    let db_wal = state_dir.join("meta.db-wal");
    let db_shm = state_dir.join("meta.db-shm");
    assert!(!db_wal.exists() && !db_shm.exists());

    // 1. Clean, read-only state dir: check completes and leaves every byte/mode/entry untouched.
    let before = snapshot_dir(&state_dir);
    {
        let _ro = ReadOnlyDirGuard::new(&state_dir);
        let report = check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
        assert!(report.ok, "errors: {:?}", report.errors);
        assert_eq!(report.mode, FsckMode::OfflineCheck);
        assert!(report.cas.objects_verified > 0);
    }
    assert_dir_unchanged(&state_dir, &before);
    // 2. Writable state dir: still no `meta.db-wal`/`-shm` sidecars are created.
    let report = check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
    assert!(report.ok, "errors: {:?}", report.errors);
    assert_dir_unchanged(&state_dir, &before);

    // 3. Read-only state dir with an unreplayed committed WAL tx (ephemeral replay path) still
    // reports the missing CAS object without touching the state dir.
    let missing_hash = ContentHash::of(b"missing-cas-under-readonly-state");
    {
        let (mut wal, _) = WalWriter::open(state_dir.join("wal").join("wal.log")).unwrap();
        let mut ev = make_event(
            OpKind::Create,
            "main",
            "pending.txt",
            FileState::default(),
            file_state(b"missing-cas-under-readonly-state", 0o644),
        );
        ev.seq = 1_000;
        ev.tx_id = 1_000;
        wal.append_tx(&[encode_event(&ev).unwrap()]).unwrap();
    }
    let before = snapshot_dir(&state_dir);
    {
        let _ro = ReadOnlyDirGuard::new(&state_dir);
        let report = check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
        assert!(!report.ok);
        assert!(
            report
                .warnings
                .iter()
                .any(|w| w.contains("pending replay into meta.db")),
            "warnings: {:?}",
            report.warnings
        );
        assert_eq!(report.dangling_refs, 1);
        assert_eq!(report.dangling[0].hash, missing_hash);
    }
    assert_dir_unchanged(&state_dir, &before);
}

#[test]
fn check_offline_read_only_reads_committed_frames_in_existing_sqlite_wal() {
    use epochfs_core::wal_meta::check_offline_read_only;
    use rusqlite::config::DbConfig;

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("hello.txt"), b"seed\n").unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
    }

    // Keep committed pages in `meta.db-wal` (not checkpointed into `meta.db`): an extra connection
    // that never checkpoints on close outlives the journal's connection.
    let db_path = state_dir.join("meta.db");
    let pinned = rusqlite::Connection::open(&db_path).unwrap();
    pinned
        .set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    pinned
        .query_row("SELECT count(*) FROM meta_kv", [], |r| r.get::<_, i64>(0))
        .unwrap();
    let missing = b"only-in-sqlite-wal";
    let missing_hash = ContentHash::of(missing);
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        let ev = make_event(
            OpKind::Create,
            "main",
            "wal-only.txt",
            FileState::default(),
            file_state(missing, 0o644),
        );
        journal.commit(vec![ev]).unwrap();
    }
    drop(pinned);
    let db_wal = state_dir.join("meta.db-wal");
    assert!(
        fs::metadata(&db_wal).unwrap().len() > 0,
        "test setup expects committed frames left in meta.db-wal"
    );

    // Also covers a leftover `meta.db-wal` without `meta.db-shm`, which a plain read-only SQLite
    // connection cannot open in a non-writable directory.
    for drop_shm in [false, true] {
        if drop_shm {
            fs::remove_file(state_dir.join("meta.db-shm")).unwrap();
        }
        let before = snapshot_dir(&state_dir);
        {
            let _ro = ReadOnlyDirGuard::new(&state_dir);
            let report =
                check_offline_read_only(&state_dir, &work_dir, &main_branch, true).unwrap();
            // The tx is visible through `meta.db-wal`, so nothing is pending replay and the
            // dangling reference comes straight from the committed SQLite WAL frames.
            assert!(
                !report
                    .warnings
                    .iter()
                    .any(|w| w.contains("pending replay into meta.db")),
                "warnings: {:?}",
                report.warnings
            );
            assert!(!report.ok);
            assert_eq!(report.dangling_refs, 1);
            assert_eq!(report.dangling[0].hash, missing_hash);
            assert!(
                report.dangling[0]
                    .references
                    .contains(&"tree:main:wal-only.txt".to_string()),
                "references: {:?}",
                report.dangling[0].references
            );
        }
        assert_dir_unchanged(&state_dir, &before);
    }
}

#[test]
fn deferred_cas_window_sigkill_quarantines_lower_cleans_pending_and_leaves_zero_orphan_or_dangling_cas()
 {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("doc.txt"), b"committed-A\n").unwrap();
    set_mode(&work_dir.join("doc.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp-A".into(),
                note: None,
                in_flight_handles: Vec::new(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();
    }

    // Simulate SIGKILL while an un-fsynced write `dirty-B` is still in the 200ms deferred CAS window:
    // - `recovery/main.mounted` exists
    // - `lower_dir/doc.txt` was atomically promoted to `dirty-B`
    // - `staging/deferred/main/doc.txt-deadbeef-1.pending` exists
    // - neither `cas/` nor `wal.log` received `dirty-B`
    mark_mounted(&state_dir, &main_branch).unwrap();
    let dirty_b = b"unfsynced-deferred-window-B\n";
    let dirty_hash = ContentHash::of(dirty_b);
    fs::write(work_dir.join("doc.txt"), dirty_b).unwrap();
    let deferred_dir = state_dir.join("staging").join("deferred").join("main");
    fs::create_dir_all(&deferred_dir).unwrap();
    let pending_file = deferred_dir.join("doc.txt-deadbeef0123-1.pending");
    fs::write(&pending_file, dirty_b).unwrap();
    assert!(!cas.contains(&dirty_hash));

    // 1. Read-only OfflineCheck detects drifted lower file and pending deferred temp without mutating disk.
    let (mut journal, open_report) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let check_rep = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!check_rep.ok, "unresolved drift must fail the check");
    assert!(check_rep.errors.is_empty());
    assert_eq!(check_rep.dangling_refs, 0);
    assert_eq!(check_rep.temp.residue_remaining, 1);
    assert_eq!(check_rep.lower_sync.drifted_paths, 1);
    assert!(pending_file.exists());
    assert_eq!(fs::read(work_dir.join("doc.txt")).unwrap(), dirty_b);

    // 2. OfflineRepair isolates `dirty-B` to `lost+found/`, removes `staging/deferred/main/*.pending`,
    //    restores `lower_dir/doc.txt` to `committed-A\n`, and leaves zero dangling or orphan CAS objects.
    let repair_rep = recover_branch(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(repair_rep.ok, "repair errors: {:?}", repair_rep.errors);
    assert_eq!(repair_rep.dangling_refs, 0);
    assert_eq!(repair_rep.temp.state_tmp_removed, 1);
    assert_eq!(repair_rep.temp.residue_remaining, 0);
    assert!(!pending_file.exists());
    assert_eq!(repair_rep.lower_sync.reverted_paths, 1);
    assert_eq!(repair_rep.lower_sync.quarantined_paths, 1);
    assert_eq!(
        fs::read(work_dir.join("doc.txt")).unwrap(),
        b"committed-A\n"
    );
    assert!(
        !cas.contains(&dirty_hash),
        "uncommitted deferred write must never pollute cas/"
    );

    let lf_dir = Path::new(repair_rep.lower_sync.lost_found_dir.as_ref().unwrap());
    assert_eq!(fs::read(lf_dir.join("lower/doc.txt")).unwrap(), dirty_b);
    let manifest: LostFoundManifest =
        serde_json::from_slice(&fs::read(lf_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest.items.len(), 1);
    assert_eq!(manifest.items[0].original_path, "doc.txt");
    assert_eq!(manifest.items[0].blake3, dirty_hash);

    // 3. Second restart / recovery is 100% idempotent.
    drop(journal);
    let (mut journal2, open_report2) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let repair_rep2 = recover_branch(
        &mut journal2,
        &open_report2,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(repair_rep2.ok);
    assert_eq!(repair_rep2.dangling_refs, 0);
    assert_eq!(repair_rep2.temp.state_tmp_removed, 0);
    assert!(!repair_rep2.lower_sync.triggered);
    assert_eq!(repair_rep2.lower_sync.reverted_paths, 0);
    assert!(repair_rep2.lower_sync.recovery_event_seq.is_none());
}

#[test]
fn incremental_fsck_watermark_speedup_readonly_zero_side_effects_and_fault_parity() {
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use epochfs_core::runtime::EngineState;
    use epochfs_core::wal_meta::recovery::{
        FSCK_WATERMARK_FILE, FsckWatermarkFile, check_offline_read_only_with_options,
        read_fsck_watermark,
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();

    // Seed 60 distinct files and 300 historical events + checkpoints so full vs incremental delta is clear.
    for i in 0..60 {
        let p = work_dir.join(format!("file_{i:03}.txt"));
        fs::write(&p, format!("seed-content-{i:03}-{}", "x".repeat(512))).unwrap();
        set_mode(&p, 0o644);
    }

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        for step in 0..300usize {
            let idx = step % 60;
            let payload = format!("hist-step-{step:04}-file-{idx:03}-{}", "y".repeat(1024));
            write_and_commit_file(
                &mut journal,
                &cas,
                &work_dir,
                "main",
                &format!("file_{idx:03}.txt"),
                payload.as_bytes(),
            );
            if (step + 1) % 75 == 0 {
                create_checkpoint_with_journal(
                    &mut journal,
                    &main_branch,
                    &CheckpointOptions {
                        name: format!("cp-{}", step + 1),
                        ..Default::default()
                    },
                )
                .unwrap();
            }
        }
    }

    let wm_path = state_dir.join(FSCK_WATERMARK_FILE);
    assert!(!wm_path.exists());

    // (2) `--check-only` (`OfflineCheck`) and `OnlineVerify` MUST NOT create `fsck_watermark.json`,
    // and `--incremental` without a watermark must smoothly degrade to full (`incremental_used == false`).
    let check_degraded = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    assert!(check_degraded.ok);
    assert!(check_degraded.incremental_requested);
    assert!(!check_degraded.incremental_used);
    assert_eq!(check_degraded.watermark_seq, None);
    assert!(
        !wm_path.exists(),
        "--check-only must never create fsck_watermark.json"
    );

    let online_degraded = verify_online(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OnlineVerify,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    assert!(online_degraded.ok);
    assert!(online_degraded.incremental_requested);
    assert!(!online_degraded.incremental_used);
    assert!(
        !wm_path.exists(),
        "OnlineVerify must never create fsck_watermark.json"
    );

    // (1) Full offline `fsck` (`OfflineRepair`) establishes `fsck_watermark.json` atomically.
    let full_start = Instant::now();
    let full_rep = {
        let (mut journal, open_rep) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: false,
            },
        )
        .unwrap()
    };
    let full_elapsed = full_start.elapsed();
    assert!(full_rep.ok, "full fsck errors: {:?}", full_rep.errors);
    assert!(!full_rep.incremental_requested);
    assert!(!full_rep.incremental_used);
    assert!(
        wm_path.is_file(),
        "OfflineRepair ok=true must write watermark"
    );

    let wm_main = read_fsck_watermark(&state_dir, &main_branch).expect("main watermark");
    assert_eq!(wm_main.verified_seq, 304);
    assert_eq!(wm_main.verified_checkpoint.as_deref(), Some("cp-300"));
    assert!(wm_main.verified_wal_len > 0);

    // Append 2 new events on `main` after `wm_main.verified_seq` (304) -> seq 305, 306 (6 new WAL frames, 2 new CAS objects).
    let delta_payload_1 = b"post-watermark-new-object-alpha";
    let delta_payload_2 = b"post-watermark-new-object-beta";
    let delta_hash_2 = ContentHash::of(delta_payload_2);
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        write_and_commit_file(
            &mut journal,
            &cas,
            &work_dir,
            "main",
            "new_post_wm_1.txt",
            delta_payload_1,
        );
        write_and_commit_file(
            &mut journal,
            &cas,
            &work_dir,
            "main",
            "new_post_wm_2.txt",
            delta_payload_2,
        );
    }
    let wm_before_readonly = fs::read(&wm_path).unwrap();

    // `--check-only --incremental` even under a 0500 read-only `state_dir` works with zero side effects!
    let inc_check_start = Instant::now();
    let inc_check = {
        let _ro = ReadOnlyDirGuard::new(&state_dir);
        check_offline_read_only_with_options(
            &state_dir,
            &work_dir,
            &main_branch,
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content: true,
                incremental: true,
            },
        )
        .unwrap()
    };
    let inc_check_elapsed = inc_check_start.elapsed();
    assert!(inc_check.ok, "inc_check errors: {:?}", inc_check.errors);
    assert!(inc_check.incremental_requested);
    assert!(inc_check.incremental_used);
    assert_eq!(inc_check.watermark_seq, Some(304));
    assert_eq!(
        inc_check.wal.frames, 6,
        "incremental WAL scan must only scan the 6 newly appended frames (full scanned {})",
        full_rep.wal.frames
    );
    assert_eq!(
        inc_check.cas.objects_verified, 2,
        "incremental CAS verify must only hash the 2 newly referenced CAS objects (full verified {})",
        full_rep.cas.objects_verified
    );
    assert!(
        inc_check_elapsed < full_elapsed,
        "expected incremental fsck ({inc_check_elapsed:?}) to be faster than full ({full_elapsed:?})"
    );
    assert_eq!(
        fs::read(&wm_path).unwrap(),
        wm_before_readonly,
        "--check-only must never mutate fsck_watermark.json"
    );

    // OnlineVerify `--incremental` also must never mutate `fsck_watermark.json`.
    let inc_online = verify_online(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OnlineVerify,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    assert!(inc_online.ok);
    assert!(inc_online.incremental_used);
    assert_eq!(inc_online.watermark_seq, Some(304));
    assert_eq!(inc_online.cas.objects_verified, 2);
    assert_eq!(fs::read(&wm_path).unwrap(), wm_before_readonly);

    // Fork a secondary branch `feat`: multi-branch watermarks must not overwrite each other.
    fork_branch(
        &state_dir,
        &work_dir,
        &main_branch,
        &ForkOptions {
            new_branch: "feat".into(),
            source_rev: "cp-300".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let feat_branch = BranchId::new("feat");
    let feat_dir = state_dir.join("forks/feat");
    assert!(
        read_fsck_watermark(&state_dir, &feat_branch).is_none(),
        "feat has no watermark yet"
    );
    {
        let feat_router = PathRouter::load(&feat_dir).unwrap();
        let (mut j_feat, open_feat) = Journal::open_for_branch(&state_dir, &feat_branch).unwrap();
        let rep_feat = recover_branch(
            &mut j_feat,
            &open_feat,
            &state_dir,
            &feat_dir,
            &feat_branch,
            &cas,
            &feat_router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: false,
                incremental: true,
            },
        )
        .unwrap();
        assert!(rep_feat.ok);
        assert!(rep_feat.incremental_requested);
        assert!(
            !rep_feat.incremental_used,
            "missing branch watermark must fall back to full fsck"
        );
    }
    let wm_doc: FsckWatermarkFile = serde_json::from_slice(&fs::read(&wm_path).unwrap()).unwrap();
    assert!(wm_doc.branches.contains_key("main"));
    assert!(wm_doc.branches.contains_key("feat"));
    assert_eq!(wm_doc.branches["main"].verified_seq, 304);

    // (3a) Delete 1 newly referenced CAS object (`delta_hash_2`): `--incremental` and full `fsck`
    // must report the EXACT same `dangling_refs`, `dangling`, and `errors`!
    let obj_2 = cas.object_path(&delta_hash_2);
    set_mode(&obj_2, 0o600);
    fs::remove_file(&obj_2).unwrap();

    let inc_dangling = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    let full_dangling = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: false,
        },
    )
    .unwrap();
    assert!(!inc_dangling.ok);
    assert!(inc_dangling.incremental_used);
    assert_eq!(inc_dangling.dangling_refs, 1);
    assert_eq!(inc_dangling.dangling_refs, full_dangling.dangling_refs);
    assert_eq!(inc_dangling.dangling, full_dangling.dangling);
    assert_eq!(inc_dangling.errors, full_dangling.errors);

    // OfflineRepair with dangling error (`ok == false`) must NOT advance watermark!
    {
        let wm_cursor = read_fsck_watermark(&state_dir, &main_branch).map(|w| w.wal_cursor());
        let (mut journal, open_rep, used_wm) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, wm_cursor).unwrap();
        assert!(used_wm);
        let failed_repair = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: true,
            },
        )
        .unwrap();
        assert!(!failed_repair.ok);
        assert_eq!(failed_repair.dangling, full_dangling.dangling);
        assert_eq!(failed_repair.errors, full_dangling.errors);
    }
    assert_eq!(
        read_fsck_watermark(&state_dir, &main_branch)
            .unwrap()
            .verified_seq,
        304,
        "failed fsck must never advance watermark"
    );

    // Restore missing CAS object -> OfflineRepair `--incremental` succeeds and advances watermark to 307!
    cas.put_bytes(delta_payload_2).unwrap();
    {
        let wm_cursor = read_fsck_watermark(&state_dir, &main_branch).map(|w| w.wal_cursor());
        let (mut journal, open_rep, used_wm) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, wm_cursor).unwrap();
        assert!(used_wm);
        let ok_repair = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: true,
            },
        )
        .unwrap();
        assert!(ok_repair.ok);
        assert!(ok_repair.incremental_used);
        assert_eq!(ok_repair.watermark_seq, Some(304));
    }
    assert_eq!(
        read_fsck_watermark(&state_dir, &main_branch)
            .unwrap()
            .verified_seq,
        307,
        "successful OfflineRepair --incremental must advance watermark to max_seq"
    );

    // (3b) Truncate / corrupt tail of WAL after watermark: `--incremental` and full `fsck` report identical errors/warnings!
    let wal_path = state_dir.join("wal").join("wal.log");
    let clean_wal_bytes = fs::read(&wal_path).unwrap();
    // Append a corrupt non-zero tail after `verified_wal_len`.
    {
        let mut extended = clean_wal_bytes.clone();
        extended.extend_from_slice(b"BAD_MAGIC_CORRUPT_TAIL_FRAME_BYTES_NONZERO!!");
        fs::write(&wal_path, &extended).unwrap();
    }
    let inc_corrupt = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            incremental: true,
        },
    )
    .unwrap();
    let full_corrupt = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            incremental: false,
        },
    )
    .unwrap();
    assert!(!inc_corrupt.ok);
    assert!(inc_corrupt.incremental_used);
    assert_eq!(inc_corrupt.errors, full_corrupt.errors);

    // Truncate WAL below `verified_wal_len` -> smoothly falls back to full scan and matches full fsck 100%.
    fs::write(&wal_path, &clean_wal_bytes[..clean_wal_bytes.len() - 7]).unwrap();
    let inc_truncated = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            incremental: true,
        },
    )
    .unwrap();
    let full_truncated = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            incremental: false,
        },
    )
    .unwrap();
    assert!(!inc_truncated.incremental_used);
    assert_eq!(inc_truncated.errors, full_truncated.errors);
    assert_eq!(inc_truncated.warnings, full_truncated.warnings);
    fs::write(&wal_path, &clean_wal_bytes).unwrap();

    // (4) `JournalLockMetrics` contention (>10us) & avg/max calculation on EngineState + Journal.
    let (journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let engine = EngineState::new_with_cas(journal, cas, Duration::ZERO);
    let barrier = Arc::new(Barrier::new(3));
    let mut workers = Vec::new();
    for tid in 0..3u64 {
        let eng = Arc::clone(&engine);
        let bar = Arc::clone(&barrier);
        workers.push(std::thread::spawn(move || {
            bar.wait();
            eng.with_journal_mut(false, |_j| {
                std::thread::sleep(Duration::from_millis(2));
                Ok(())
            })
            .unwrap();
            let _ = tid;
        }));
    }
    for w in workers {
        w.join().unwrap();
    }
    let lock_stats = engine.lock_stats();
    assert!(
        lock_stats.acquire_count >= 4,
        "expected >= 4 lock acquisitions, got {lock_stats:?}"
    );
    assert!(
        lock_stats.contended_count >= 1,
        "expected >= 1 contended acquisition (>10us), got {lock_stats:?}"
    );
    assert!(lock_stats.wait_max_us >= 1_000.0, "got {lock_stats:?}");
    assert!(lock_stats.wait_avg_us > 0.0, "got {lock_stats:?}");
}

#[test]
fn verify_online_readonly_0500_zero_side_effects_and_unreplayed_committed_wal_check() {
    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("base.txt"), b"seeded-v1\n").unwrap();
    set_mode(&work_dir.join("base.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();
    {
        let (mut journal, open_rep) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: false,
            },
        )
        .unwrap();
    }

    // 1. When `wal/commit.lock` does NOT exist and `state_dir` + `state_dir/wal` are `0o500`,
    // `verify_online` must succeed without creating `commit.lock` or SQLite `-wal`/`-shm` sidecars.
    let wal_dir = state_dir.join("wal");
    let commit_lock_path = wal_dir.join("commit.lock");
    let _ = fs::remove_file(&commit_lock_path);
    assert!(!commit_lock_path.exists());

    let before_no_lock = snapshot_dir(&state_dir);
    {
        let _ro_wal = ReadOnlyDirGuard::new(&wal_dir);
        let _ro_state = ReadOnlyDirGuard::new(&state_dir);
        for incremental in [false, true] {
            let rep = verify_online(
                &state_dir,
                &work_dir,
                &main_branch,
                &RecoveryOptions {
                    mode: FsckMode::OnlineVerify,
                    verify_content: true,
                    incremental,
                },
            )
            .unwrap();
            assert!(rep.ok, "unexpected errors: {:?}", rep.errors);
            assert_eq!(rep.mode, FsckMode::OnlineVerify);
            assert_eq!(rep.incremental_used, incremental);
        }
    }
    assert!(!commit_lock_path.exists());
    assert_dir_unchanged(&state_dir, &before_no_lock);

    // 2. Append an unmaterialized committed WAL tx referencing a missing CAS object, keep an existing
    // `0o400` `wal/commit.lock` inside `0o500` `wal/` and `state_dir`, and verify `verify_online`
    // replays into an ephemeral snapshot, catches the dangling CAS hash, and mutates zero bytes/modes.
    let missing_bytes = b"online-unreplayed-missing-cas-payload";
    let missing_hash = ContentHash::of(missing_bytes);
    assert!(!cas.contains(&missing_hash));
    {
        let (mut wal, _) = WalWriter::open(wal_dir.join("wal.log")).unwrap();
        let mut ev = make_event(
            OpKind::Create,
            "main",
            "online_pending.txt",
            FileState::default(),
            file_state(missing_bytes, 0o644),
        );
        ev.seq = 1;
        ev.tx_id = 1;
        let tx_id = wal.append_tx(&[encode_event(&ev).unwrap()]).unwrap();
        assert_eq!(tx_id, 1);
    }
    fs::write(&commit_lock_path, b"").unwrap();
    set_mode(&commit_lock_path, 0o400);

    let before_with_pending = snapshot_dir(&state_dir);
    {
        let _ro_wal = ReadOnlyDirGuard::new(&wal_dir);
        let _ro_state = ReadOnlyDirGuard::new(&state_dir);
        for incremental in [false, true] {
            let rep = verify_online(
                &state_dir,
                &work_dir,
                &main_branch,
                &RecoveryOptions {
                    mode: FsckMode::OnlineVerify,
                    verify_content: true,
                    incremental,
                },
            )
            .unwrap();
            assert!(
                !rep.ok,
                "expected missing CAS failure (incremental={incremental}): {rep:?}"
            );
            assert!(
                rep.warnings
                    .iter()
                    .any(|w| w.contains("pending replay into meta.db")),
                "expected pending replay warning, got {:?}",
                rep.warnings
            );
            assert_eq!(rep.dangling_refs, 1);
            assert_eq!(rep.dangling[0].hash, missing_hash);
            assert_eq!(
                rep.dangling[0].references,
                vec![
                    "event:1:after:online_pending.txt".to_string(),
                    "tree:main:online_pending.txt".to_string(),
                ]
            );
            // `online_pending.txt` is in projected tree_entries (via ephemeral replay) but absent in work_dir.
            assert_eq!(rep.lower_sync.drifted_paths, 1);
        }
    }
    assert_dir_unchanged(&state_dir, &before_with_pending);
    set_mode(&commit_lock_path, 0o600);
}

#[test]
fn equal_length_lower_drift_blocks_watermark_advance_and_keeps_full_vs_incremental_parity() {
    use epochfs_core::wal_meta::recovery::{
        FSCK_WATERMARK_FILE, check_offline_read_only_with_options, read_fsck_watermark,
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    // Commit seq=1 (`a.txt` = "AAAA") and establish baseline watermark at verified_seq = 1.
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "a.txt", b"AAAA");
    }
    {
        let (mut journal, open_rep) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        let clean = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: false,
            },
        )
        .unwrap();
        assert!(clean.ok);
        assert_eq!(clean.lower_sync.drifted_paths, 0);
    }
    assert_eq!(
        read_fsck_watermark(&state_dir, &main_branch)
            .unwrap()
            .verified_seq,
        1
    );

    // Commit seq=2 (`b.txt` = "1111"), then externally tamper `b.txt` to equal-length "2222" (4B, 0644).
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "b.txt", b"1111");
    }
    fs::write(work_dir.join("b.txt"), b"2222").unwrap();
    set_mode(&work_dir.join("b.txt"), 0o644);

    // Clean-offline full OfflineCheck and `--incremental` OfflineCheck must have identical lower_sync findings.
    let full_check = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: false,
        },
    )
    .unwrap();
    let inc_check = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    assert!(!full_check.ok && !inc_check.ok);
    assert!(full_check.errors.is_empty() && inc_check.errors.is_empty());
    assert!(!full_check.incremental_used);
    assert!(inc_check.incremental_used);
    assert_eq!(full_check.lower_sync.checked_paths, 2);
    assert_eq!(inc_check.lower_sync.checked_paths, 2);
    assert_eq!(full_check.lower_sync.drifted_paths, 1);
    assert_eq!(inc_check.lower_sync.drifted_paths, 1);
    assert_eq!(full_check.warnings, inc_check.warnings);

    // Two consecutive `OfflineRepair --incremental` runs must BOTH report the equal-length drift
    // and refuse to advance `fsck_watermark.json` past verified_seq = 1.
    for round in 1..=2 {
        let wm_cursor = read_fsck_watermark(&state_dir, &main_branch).map(|w| w.wal_cursor());
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, wm_cursor).unwrap();
        let rep = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: true,
            },
        )
        .unwrap();
        assert!(
            !rep.ok && rep.errors.is_empty(),
            "round {round}: {:?}",
            rep.errors
        );
        assert!(rep.incremental_used, "round {round} must use watermark");
        assert_eq!(
            rep.lower_sync.drifted_paths, 1,
            "round {round} lost equal-length drift warning"
        );
        assert!(
            rep.warnings
                .iter()
                .any(|w| w.contains("lower work tree differs from committed metadata on 1 path(s)")),
            "round {round} warnings: {:?}",
            rep.warnings
        );
        assert_eq!(
            read_fsck_watermark(&state_dir, &main_branch)
                .unwrap()
                .verified_seq,
            1,
            "round {round} must not advance watermark while lower_dir is drifted"
        );
    }

    // Restoring `b.txt` to committed bytes allows `OfflineRepair --incremental` to advance watermark to 2.
    fs::write(work_dir.join("b.txt"), b"1111").unwrap();
    set_mode(&work_dir.join("b.txt"), 0o644);
    {
        let wm_cursor = read_fsck_watermark(&state_dir, &main_branch).map(|w| w.wal_cursor());
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, wm_cursor).unwrap();
        let rep = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: true,
            },
        )
        .unwrap();
        assert!(rep.ok);
        assert_eq!(rep.lower_sync.drifted_paths, 0);
    }
    let upgraded_wm = read_fsck_watermark(&state_dir, &main_branch).unwrap();
    assert_eq!(upgraded_wm.verified_seq, 2);
    assert!(upgraded_wm.verified_last_frame_offset.is_some());

    // Hand-authored flat JSON without `verified_last_frame_offset` on a non-empty WAL must degrade
    // smoothly to a full WAL scan (`incremental_used == false`) and get upgraded by OfflineRepair.
    let flat_json = serde_json::json!({
        "branch": "main",
        "verified_seq": 2,
        "verified_wal_len": upgraded_wm.verified_wal_len,
        "verified_at_ns": 1_700_000_000_000_000_000i64
    });
    fs::write(
        state_dir.join(FSCK_WATERMARK_FILE),
        serde_json::to_vec_pretty(&flat_json).unwrap(),
    )
    .unwrap();

    let degraded_check = check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: false,
            incremental: true,
        },
    )
    .unwrap();
    assert!(degraded_check.ok);
    assert!(degraded_check.incremental_requested);
    assert!(
        !degraded_check.incremental_used,
        "flat watermark without verified_last_frame_offset on non-empty WAL must degrade to full scan"
    );

    {
        let (mut journal, open_rep) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        let rep = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: false,
                incremental: true,
            },
        )
        .unwrap();
        assert!(rep.ok);
        assert!(!rep.incremental_used);
    }
    assert!(
        read_fsck_watermark(&state_dir, &main_branch)
            .unwrap()
            .verified_last_frame_offset
            .is_some(),
        "OfflineRepair must populate full cursor after flat-JSON degradation"
    );
}

#[test]
fn multi_branch_watermark_concurrent_persistence_and_sibling_writer_isolation() {
    use std::sync::{Arc, Barrier};

    use epochfs_core::wal_meta::recovery::{
        FSCK_WATERMARK_FILE, FsckWatermarkFile, read_fsck_watermark,
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();
    fs::write(work_dir.join("seed.txt"), b"initial-seed\n").unwrap();
    set_mode(&work_dir.join("seed.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp-root".into(),
                ..Default::default()
            },
        )
        .unwrap();
    }

    let branch_names = ["feat-a", "feat-b", "feat-c", "feat-d"];
    for name in branch_names {
        fork_branch(
            &state_dir,
            &work_dir,
            &main_branch,
            &ForkOptions {
                new_branch: name.into(),
                source_rev: "cp-root".into(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();
    }

    // 1. Concurrent `recover_branch` across 4 forked branches + simultaneous live commits on `main`
    // must never lose any branch's watermark entry, never truncate `main`'s in-flight WAL frames,
    // and never bind an unverified seq beyond a valid WAL frame boundary.
    let barrier = Arc::new(Barrier::new(branch_names.len() + 1));
    let mut handles = Vec::new();

    for name in branch_names {
        let sd = state_dir.clone();
        let b_id = BranchId::new(name);
        let b_dir = sd.join("forks").join(name);
        let bar = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let cas_local = CasStore::open(&sd, CasConfig::default()).unwrap();
            let router_local = PathRouter::load(&b_dir).unwrap();
            bar.wait();
            for _ in 0..4 {
                let (mut j, open_rep) = Journal::open_for_branch(&sd, &b_id).unwrap();
                let rep = recover_branch(
                    &mut j,
                    &open_rep,
                    &sd,
                    &b_dir,
                    &b_id,
                    &cas_local,
                    &router_local,
                    &RecoveryOptions {
                        mode: FsckMode::OfflineRepair,
                        verify_content: true,
                        incremental: false,
                    },
                )
                .unwrap();
                assert!(rep.ok, "branch {b_id} recovery failed: {:?}", rep.errors);
            }
        }));
    }

    // Pre-populate CAS blobs before spawning same-PID threads (`clean_temp_files` treats `<self_pid>-*.part`
    // in `cas/tmp/` as same-process crash leftovers; real multi-branch daemons run under distinct PIDs).
    for step in 0..12 {
        let body = format!("sibling-live-write-{step}\n");
        cas.put_bytes(body.as_bytes()).unwrap();
    }

    // Concurrent sibling writer on `main` committing WAL + SQLite txs while fork recoveries run.
    let writer_handle = {
        let sd = state_dir.clone();
        let wd = work_dir.clone();
        let bar = Arc::clone(&barrier);
        let main_b = main_branch.clone();
        std::thread::spawn(move || {
            let (mut j_main, _) = Journal::open_for_branch(&sd, &main_b).unwrap();
            bar.wait();
            for step in 0..12 {
                let body = format!("sibling-live-write-{step}\n");
                let rel = format!("live_{step}.txt");
                let abs = wd.join(&rel);
                fs::write(&abs, body.as_bytes()).unwrap();
                set_mode(&abs, 0o644);
                let ev = make_event(
                    OpKind::Create,
                    "main",
                    &rel,
                    FileState::default(),
                    file_state(body.as_bytes(), 0o644),
                );
                j_main.commit(vec![ev]).unwrap();
            }
        })
    };

    for h in handles {
        h.join().unwrap();
    }
    writer_handle.join().unwrap();

    // All 4 fork branches must be present in `fsck_watermark.json` with valid WAL cursors,
    // and the shared WAL must have zero torn/corrupt frames and all 12 sibling writes intact.
    let wm_doc: FsckWatermarkFile =
        serde_json::from_slice(&fs::read(state_dir.join(FSCK_WATERMARK_FILE)).unwrap()).unwrap();
    for name in branch_names {
        let b_id = BranchId::new(name);
        let wm = read_fsck_watermark(&state_dir, &b_id)
            .unwrap_or_else(|| panic!("missing watermark for {name}: {wm_doc:?}"));
        assert!(wm.verified_seq >= 5);
        assert!(wm.verified_wal_len > 0);
        assert!(wm.verified_last_frame_offset.is_some());
        assert!(
            scan(state_dir.join("wal/wal.log")).unwrap().valid_len >= wm.verified_wal_len,
            "watermark wal_len exceeded actual WAL"
        );
    }

    let final_scan = scan(state_dir.join("wal/wal.log")).unwrap();
    assert_eq!(
        final_scan.tail,
        epochfs_core::wal_meta::TailState::Clean,
        "concurrent recover_branch must never corrupt or truncate sibling WAL"
    );
    assert!(final_scan.invalid_txs.is_empty());
    assert!(final_scan.incomplete_txs.is_empty());

    // 2. Also verify `RecoverySync` (from quarantining staging residue with zero lower drift)
    // updates the persisted watermark cursor cleanly under `commit.lock` so the next `--incremental`
    // scan sees 0 delta WAL frames.
    let stage_dir = state_dir.join("staging").join("main");
    fs::create_dir_all(&stage_dir).unwrap();
    fs::write(stage_dir.join("99.stage"), b"leftover-stage").unwrap();
    let rec_seq = {
        let (mut j_main, open_rep) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        let rep = recover_branch(
            &mut j_main,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: false,
            },
        )
        .unwrap();
        assert!(rep.ok);
        assert_eq!(rep.temp.staging_quarantined, 1);
        rep.lower_sync
            .recovery_event_seq
            .expect("RecoverySync committed")
    };
    let wm_main = read_fsck_watermark(&state_dir, &main_branch).unwrap();
    assert_eq!(wm_main.verified_seq, rec_seq);

    let post_rec_inc = epochfs_core::wal_meta::recovery::check_offline_read_only_with_options(
        &state_dir,
        &work_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    assert!(post_rec_inc.ok);
    assert!(post_rec_inc.incremental_used);
    assert_eq!(post_rec_inc.wal.frames, 0);
}

#[test]
fn clean_unmount_seal_enables_fast_remount_on_large_tree_and_mark_mounted_clears_seal() {
    use std::time::Instant;

    use epochfs_core::wal_meta::recovery::{
        clean_unmount_wal_cursor_hint, read_fsck_watermark, record_clean_unmount,
        recover_branch_for_mount,
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();

    // Populate 3,000 files across 30 subdirectories (mirrors E6 files layout).
    for d in 0..30 {
        let sub = work_dir.join(format!("d_{d:03}"));
        fs::create_dir_all(&sub).unwrap();
        for f in 0..100 {
            let p = sub.join(format!("f_{:05}.txt", d * 100 + f));
            fs::write(&p, format!("payload-{d}-{f}\n")).unwrap();
            set_mode(&p, 0o644);
        }
    }

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        mark_mounted(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        for step in 0..20 {
            let rel = format!("d_000/f_{:05}.txt", step % 10);
            let body = format!("updated-step-{step}\n");
            write_and_commit_file(&mut journal, &cas, &work_dir, "main", &rel, body.as_bytes());
        }
        // While branch lock + `.mounted` are held, `record_clean_unmount` must fail and write no seal.
        assert!(record_clean_unmount(&state_dir, &work_dir, &main_branch).is_err());
    }

    let seal_path = state_dir.join("recovery").join("main.clean_unmount.json");
    assert!(
        !seal_path.exists(),
        "clean unmount seal must not exist while .mounted is present"
    );

    // Still refuses while `.mounted` exists even after journal is dropped.
    assert!(record_clean_unmount(&state_dir, &work_dir, &main_branch).is_err());
    assert!(!seal_path.exists());

    // Refuses while `cas/tmp/*.part` or `staging/main/*.stage` or `staging/deferred/main/*.pending` exist.
    clear_mounted(&state_dir, &work_dir, &main_branch).unwrap();
    let cas_part = state_dir.join("cas/tmp/999999-1.part");
    fs::create_dir_all(cas_part.parent().unwrap()).unwrap();
    fs::write(&cas_part, b"part").unwrap();
    assert!(record_clean_unmount(&state_dir, &work_dir, &main_branch).is_err());
    assert!(!seal_path.exists());
    fs::remove_file(&cas_part).unwrap();

    let stage_file = state_dir.join("staging/main/1.stage");
    fs::create_dir_all(stage_file.parent().unwrap()).unwrap();
    fs::write(&stage_file, b"stage").unwrap();
    assert!(record_clean_unmount(&state_dir, &work_dir, &main_branch).is_err());
    fs::remove_file(&stage_file).unwrap();

    let deferred_file = state_dir.join("staging/deferred/main/1.pending");
    fs::create_dir_all(deferred_file.parent().unwrap()).unwrap();
    fs::write(&deferred_file, b"pending").unwrap();
    assert!(record_clean_unmount(&state_dir, &work_dir, &main_branch).is_err());
    fs::remove_file(&deferred_file).unwrap();

    // Clean unmount succeeds and writes seal + watermark + checkpoints meta.db-wal.
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();
    assert!(seal_path.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::symlink_metadata(&seal_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    let wm = read_fsck_watermark(&state_dir, &main_branch).expect("watermark persisted");
    assert_eq!(wm.verified_seq, 20);
    let hint = clean_unmount_wal_cursor_hint(&state_dir, &main_branch).expect("cursor hint");
    assert_eq!(hint, wm.wal_cursor());

    // Remount uses O(1) watermark open + clean-unmount fast path.
    let t0 = Instant::now();
    let (mut journal, open_report, used_wm) =
        Journal::open_for_branch_with_watermark(&state_dir, &main_branch, Some(hint)).unwrap();
    assert!(used_wm);
    let rep = recover_branch_for_mount(
        &mut journal,
        &open_report,
        &state_dir,
        &work_dir,
        &main_branch,
        &cas,
        &router,
    )
    .unwrap();
    let elapsed_ms = t0.elapsed().as_millis();
    assert!(rep.ok, "unexpected errors: {:?}", rep.errors);
    assert!(rep.incremental_requested);
    assert!(rep.incremental_used, "expected clean-unmount fast path");
    assert_eq!(rep.watermark_seq, Some(20));
    assert!(!rep.lower_sync.triggered);
    assert_eq!(rep.lower_sync.drifted_paths, 0);
    assert!(
        elapsed_ms < 500,
        "clean fast remount on 3,000 files took {elapsed_ms}ms"
    );

    // `mark_mounted` MUST delete `<branch>.clean_unmount.json` BEFORE writing `.mounted`.
    mark_mounted(&state_dir, &main_branch).unwrap();
    assert!(
        !seal_path.exists(),
        "mark_mounted must remove clean_unmount.json"
    );
    assert!(
        state_dir.join("recovery/main.mounted").is_file(),
        "mark_mounted must write main.mounted"
    );
    assert!(
        clean_unmount_wal_cursor_hint(&state_dir, &main_branch).is_none(),
        "cursor hint must be None while mounted"
    );
}

#[test]
fn mount_recovery_falls_back_to_full_repair_on_every_crash_and_tamper_combination() {
    use epochfs_core::wal_meta::recovery::{
        check_offline_read_only, clean_unmount_wal_cursor_hint, record_clean_unmount,
        recover_branch_for_mount,
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(work_dir.join("sub")).unwrap();
    fs::write(work_dir.join("a.txt"), b"committed-a\n").unwrap();
    fs::write(work_dir.join("sub/b.txt"), b"committed-b\n").unwrap();
    set_mode(&work_dir.join("a.txt"), 0o644);
    set_mode(&work_dir.join("sub/b.txt"), 0o644);

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    // Seed baseline + commit 1 write + clean unmount seal.
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        write_and_commit_file(
            &mut journal,
            &cas,
            &work_dir,
            "main",
            "a.txt",
            b"committed-a-v2\n",
        );
    }
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();

    // Case 1: SIGKILL during active mount (mark_mounted removed seal and wrote `.mounted`)
    // + tamper `a.txt`, delete `sub/b.txt`, add unauthorized `evil.txt`.
    mark_mounted(&state_dir, &main_branch).unwrap();
    fs::write(work_dir.join("a.txt"), b"tampered-a!!\n").unwrap();
    fs::remove_file(work_dir.join("sub/b.txt")).unwrap();
    fs::write(work_dir.join("evil.txt"), b"unauthorized\n").unwrap();
    {
        let hint = clean_unmount_wal_cursor_hint(&state_dir, &main_branch);
        assert!(hint.is_none());
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, hint).unwrap();
        let rep = recover_branch_for_mount(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
        )
        .unwrap();
        assert!(rep.ok, "errors: {:?}", rep.errors);
        assert!(!rep.incremental_used, "SIGKILL must bypass fast path");
        assert!(rep.lower_sync.triggered);
        assert_eq!(rep.lower_sync.drifted_paths, 3);
        assert_eq!(rep.lower_sync.reverted_paths, 3);
        assert_eq!(rep.lower_sync.quarantined_paths, 2);
        let lf = Path::new(rep.lower_sync.lost_found_dir.as_ref().unwrap());
        assert_eq!(fs::read(lf.join("lower/a.txt")).unwrap(), b"tampered-a!!\n");
        assert_eq!(
            fs::read(lf.join("lower/evil.txt")).unwrap(),
            b"unauthorized\n"
        );
    }
    assert_eq!(
        fs::read(work_dir.join("a.txt")).unwrap(),
        b"committed-a-v2\n"
    );
    assert_eq!(
        fs::read(work_dir.join("sub/b.txt")).unwrap(),
        b"committed-b\n"
    );
    assert!(!work_dir.join("evil.txt").exists());

    // Re-seal cleanly.
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();

    // Case 2: Seal STILL exists on disk, but `.mounted` ALSO exists (manual/corrupt state) + tamper.
    fs::write(state_dir.join("recovery/main.mounted"), b"99999\n").unwrap();
    fs::write(work_dir.join("a.txt"), b"tampered-case2\n").unwrap();
    {
        let hint = clean_unmount_wal_cursor_hint(&state_dir, &main_branch);
        assert!(hint.is_none());
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, hint).unwrap();
        let rep = recover_branch_for_mount(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
        )
        .unwrap();
        assert!(rep.ok);
        assert!(!rep.incremental_used);
        assert!(rep.lower_sync.triggered);
        assert_eq!(rep.lower_sync.reverted_paths, 1);
    }
    assert_eq!(
        fs::read(work_dir.join("a.txt")).unwrap(),
        b"committed-a-v2\n"
    );

    // Re-seal cleanly.
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();

    // Case 3: Seal exists, but WAL has an incomplete transaction + tampered lower_dir.
    {
        let (mut wal, _) = WalWriter::open(state_dir.join("wal/wal.log")).unwrap();
        let tx_id = wal.next_tx_id().unwrap();
        let mut ev = make_event(
            OpKind::Write,
            "main",
            "a.txt",
            file_state(b"committed-a-v2\n", 0o644),
            file_state(b"incomplete-wal\n", 0o644),
        );
        ev.seq = 999;
        ev.tx_id = tx_id;
        wal.append(FrameKind::Prepare, tx_id, &[]).unwrap();
        wal.append(FrameKind::Payload, tx_id, &encode_event(&ev).unwrap())
            .unwrap();
        wal.sync().unwrap();
    }
    fs::write(work_dir.join("a.txt"), b"incomplete-wal\n").unwrap();
    {
        let hint = clean_unmount_wal_cursor_hint(&state_dir, &main_branch);
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, hint).unwrap();
        let rep = recover_branch_for_mount(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
        )
        .unwrap();
        assert!(rep.ok, "errors: {:?}", rep.errors);
        assert!(!rep.incremental_used);
        assert_eq!(rep.wal.aborted_txs, 1);
        assert!(rep.lower_sync.triggered);
        assert_eq!(rep.lower_sync.reverted_paths, 1);
    }
    assert_eq!(
        fs::read(work_dir.join("a.txt")).unwrap(),
        b"committed-a-v2\n"
    );

    // Re-seal cleanly.
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();

    // Case 4: Seal exists, but staging + cas/tmp + top-level `.epochfs-promote.*` residue exist.
    fs::create_dir_all(state_dir.join("staging/main")).unwrap();
    fs::write(state_dir.join("staging/main/7.stage"), b"leftover-stage").unwrap();
    fs::create_dir_all(state_dir.join("cas/tmp")).unwrap();
    fs::write(state_dir.join("cas/tmp/999999-2.part"), b"leftover-part").unwrap();
    fs::write(
        work_dir.join(".epochfs-promote.77.tmp"),
        b"leftover-promote",
    )
    .unwrap();
    {
        let hint = clean_unmount_wal_cursor_hint(&state_dir, &main_branch);
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, hint).unwrap();
        let rep = recover_branch_for_mount(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
        )
        .unwrap();
        assert!(rep.ok, "errors: {:?}", rep.errors);
        assert!(!rep.incremental_used, "temp residue must bypass fast path");
        assert_eq!(rep.temp.cas_tmp_removed, 1);
        assert_eq!(rep.temp.staging_quarantined, 1);
        assert_eq!(rep.temp.promote_quarantined, 1);
    }

    // Re-seal cleanly, then Case 5: add an extra file in `sub/` (changes top-level dir `sub` mtime).
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(15));
    fs::write(work_dir.join("sub/extra.txt"), b"offline-added\n").unwrap();
    {
        let hint = clean_unmount_wal_cursor_hint(&state_dir, &main_branch);
        let (mut journal, open_rep, _) =
            Journal::open_for_branch_with_watermark(&state_dir, &main_branch, hint).unwrap();
        let rep = recover_branch_for_mount(
            &mut journal,
            &open_rep,
            &state_dir,
            &work_dir,
            &main_branch,
            &cas,
            &router,
        )
        .unwrap();
        assert!(!rep.ok && rep.errors.is_empty());
        assert!(
            !rep.incremental_used,
            "top-level dir mtime change must bypass fast path"
        );
        assert_eq!(rep.lower_sync.drifted_paths, 1);
    }
    fs::remove_file(work_dir.join("sub/extra.txt")).unwrap();

    // Case 6: Explicit offline `fsck` (`check_offline_read_only`) ALWAYS inspects `work_dir` even
    // when `.clean_unmount.json` exists and an equal-length nested file was overwritten in place.
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();
    fs::write(work_dir.join("sub/b.txt"), b"COMMITTED-B\n").unwrap();
    set_mode(&work_dir.join("sub/b.txt"), 0o644);
    let check_rep = check_offline_read_only(&state_dir, &work_dir, &main_branch, false).unwrap();
    assert!(!check_rep.ok && check_rep.errors.is_empty());
    assert_eq!(
        check_rep.lower_sync.drifted_paths, 1,
        "explicit offline fsck must still catch equal-length nested file tampering"
    );
}

#[test]
fn single_pass_collect_cas_references_matches_reference_oracle_across_checkpoints_forks_and_errors()
{
    use std::collections::{BTreeMap, BTreeSet};

    use epochfs_core::model::ConflictStatusFilter;
    use epochfs_core::wal_meta::MetaDb;
    use epochfs_core::wal_meta::recovery::{
        check_offline_read_only, collect_cas_references, collect_event_cas_hashes,
    };

    type OracleRefMap = BTreeMap<ContentHash, (BTreeSet<String>, BTreeSet<String>)>;
    type OracleResult = (OracleRefMap, BTreeSet<String>, usize);

    /// Reference oracle matching the original per-checkpoint `reconstruct_tree_at_seq` algorithm.
    fn oracle_collect(db: &MetaDb, threshold: u64, include_events: bool) -> OracleResult {
        let mut ref_map: OracleRefMap = BTreeMap::new();
        let mut damaged_cps: BTreeSet<String> = BTreeSet::new();
        let mut err_count = 0usize;

        {
            let mut stmt = db
                .conn()
                .prepare("SELECT branch_id, rel_path, kind, size, blake3 FROM tree_entries")
                .unwrap();
            let mut rows = stmt.query([]).unwrap();
            while let Some(row) = rows.next().unwrap() {
                let branch: String = row.get(0).unwrap();
                let rel_path: String = row.get(1).unwrap();
                let kind_str: String = row.get(2).unwrap();
                let size_i64: i64 = row.get(3).unwrap();
                let blake3_hex: Option<String> = row.get(4).unwrap();
                let kind: FileKind =
                    serde_json::from_value(serde_json::Value::String(kind_str)).unwrap();
                let size = u64::try_from(size_i64).unwrap();
                if matches!(kind, FileKind::File | FileKind::Symlink)
                    && (kind == FileKind::Symlink || size <= threshold)
                {
                    match blake3_hex.as_deref().map(str::parse::<ContentHash>) {
                        Some(Ok(h)) => {
                            ref_map
                                .entry(h)
                                .or_default()
                                .0
                                .insert(format!("tree:{branch}:{rel_path}"));
                        }
                        _ => err_count += 1,
                    }
                }
            }
        }

        for cp in db.list_checkpoints(None).unwrap() {
            match db.reconstruct_tree_at_seq(&cp.branch_id, cp.seq) {
                Ok(entries) => {
                    let mut sorted = entries.clone();
                    sorted.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
                    let computed = if sorted.is_empty() {
                        ContentHash::of(b"")
                    } else {
                        let mut hasher = blake3::Hasher::new();
                        for e in &sorted {
                            let ks = match e.kind {
                                FileKind::File => "File",
                                FileKind::Dir => "Dir",
                                FileKind::Symlink => "Symlink",
                            };
                            let hx = e
                                .content_hash
                                .as_ref()
                                .map(ContentHash::to_hex)
                                .unwrap_or_default();
                            hasher.update(
                                format!("{}\0{ks}\0{:o}\0{hx}\n", e.rel_path.as_str(), e.mode)
                                    .as_bytes(),
                            );
                        }
                        ContentHash::from_bytes(*hasher.finalize().as_bytes())
                    };
                    if computed != cp.tree_root {
                        damaged_cps.insert(cp.name.clone());
                        err_count += 1;
                    }
                    for entry in entries {
                        if matches!(entry.kind, FileKind::File | FileKind::Symlink)
                            && (entry.kind == FileKind::Symlink || entry.size <= threshold)
                        {
                            match entry.content_hash {
                                Some(h) => {
                                    let slot = ref_map.entry(h).or_default();
                                    slot.0.insert(format!(
                                        "checkpoint:{}:{}:{}",
                                        cp.branch_id, cp.name, entry.rel_path
                                    ));
                                    slot.1.insert(cp.name.clone());
                                }
                                None => {
                                    damaged_cps.insert(cp.name.clone());
                                    err_count += 1;
                                }
                            }
                        }
                    }
                }
                Err(_) => {
                    damaged_cps.insert(cp.name.clone());
                    err_count += 1;
                }
            }
        }

        if include_events {
            let mut after = 0;
            loop {
                let batch = db.events_after(after, 500).unwrap();
                if batch.is_empty() {
                    break;
                }
                for ev in &batch {
                    after = ev.seq;
                    for h in collect_event_cas_hashes(ev, threshold) {
                        ref_map.entry(h).or_default();
                    }
                }
                if batch.len() < 500 {
                    break;
                }
            }
        }

        for c in db
            .list_conflicts(None, ConflictStatusFilter::All, None)
            .unwrap()
        {
            if let Some(h) = c.base_hash
                && c.base_size.unwrap_or(0) <= threshold
            {
                ref_map.entry(h).or_default().0.insert(format!(
                    "conflict:{}:{}:{}:base",
                    c.conflict_id, c.branch_id, c.rel_path
                ));
            }
            if let Some(h) = c.prev_hash
                && c.prev_size.unwrap_or(0) <= threshold
            {
                ref_map.entry(h).or_default().0.insert(format!(
                    "conflict:{}:{}:{}:prev",
                    c.conflict_id, c.branch_id, c.rel_path
                ));
            }
            if let Some(h) = c.curr_hash
                && c.curr_size.unwrap_or(0) <= threshold
            {
                ref_map.entry(h).or_default().0.insert(format!(
                    "conflict:{}:{}:{}:curr",
                    c.conflict_id, c.branch_id, c.rel_path
                ));
            }
        }

        (ref_map, damaged_cps, err_count)
    }

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(work_dir.join("dir_a")).unwrap();
    for i in 0..8 {
        let p = work_dir.join(format!("dir_a/f{i}.txt"));
        fs::write(&p, format!("seed-{i}\n")).unwrap();
        set_mode(&p, 0o644);
    }

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    // Build 120 events + 12 checkpoints on `main` (including Rename, Unlink, Restore),
    // plus a forked branch `feat` with its own writes & checkpoints.
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        journal
            .ensure_baseline_seeded(&work_dir, &cas, &router, &main_branch)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp-00".into(),
                ..Default::default()
            },
        )
        .unwrap();

        for step in 1..=100 {
            let rel = format!("dir_a/f{}.txt", step % 8);
            let body = format!("main-v{step}\n");
            write_and_commit_file(&mut journal, &cas, &work_dir, "main", &rel, body.as_bytes());
            if step % 10 == 0 {
                create_checkpoint_with_journal(
                    &mut journal,
                    &main_branch,
                    &CheckpointOptions {
                        name: format!("cp-{:02}", step / 10),
                        ..Default::default()
                    },
                )
                .unwrap();
            }
        }

        // Rename a file and record a checkpoint after rename.
        let src_bytes = fs::read(work_dir.join("dir_a/f0.txt")).unwrap();
        fs::rename(
            work_dir.join("dir_a/f0.txt"),
            work_dir.join("dir_a/f0_renamed.txt"),
        )
        .unwrap();
        let mut rename_ev = make_event(
            OpKind::Rename,
            "main",
            "dir_a/f0.txt",
            FileState::default(),
            file_state(&src_bytes, 0o644),
        );
        rename_ev.dst_path = Some(RelPath::new("dir_a/f0_renamed.txt").unwrap());
        journal.commit(vec![rename_ev]).unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp-after-rename".into(),
                ..Default::default()
            },
        )
        .unwrap();

        // Restore back to `cp-03` and create another checkpoint.
        restore_with_journal(
            &mut journal,
            &work_dir,
            &main_branch,
            &cas,
            &router,
            &RestoreOptions {
                rev: "@cp:cp-03".into(),
                ..Default::default()
            },
        )
        .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_branch,
            &CheckpointOptions {
                name: "cp-after-restore".into(),
                ..Default::default()
            },
        )
        .unwrap();
    }

    // Fork `feat` from `cp-05` and add writes + checkpoints on `feat`.
    fork_branch(
        &state_dir,
        &work_dir,
        &main_branch,
        &ForkOptions {
            new_branch: "feat".into(),
            source_rev: "@cp:cp-05".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let feat_branch = BranchId::new("feat");
    let feat_dir = state_dir.join("forks/feat");
    {
        let (mut j_feat, _) = Journal::open_for_branch(&state_dir, &feat_branch).unwrap();
        for step in 1..=20 {
            let rel = format!("dir_a/f{}.txt", (step % 4) + 1);
            let body = format!("feat-v{step}\n");
            write_and_commit_file(&mut j_feat, &cas, &feat_dir, "feat", &rel, body.as_bytes());
            if step % 5 == 0 {
                create_checkpoint_with_journal(
                    &mut j_feat,
                    &feat_branch,
                    &CheckpointOptions {
                        name: format!("feat-cp-{step}"),
                        ..Default::default()
                    },
                )
                .unwrap();
            }
        }
    }

    // Verify 100% parity on clean multi-branch DB (`include_events = true` and `false`).
    let threshold = cas.config().large_file_threshold;
    {
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        for include_events in [false, true] {
            let got = collect_cas_references(&db, threshold, include_events).unwrap();
            let (exp_map, exp_damaged, exp_errs) = oracle_collect(&db, threshold, include_events);
            assert_eq!(got.damaged_checkpoints, exp_damaged);
            assert_eq!(got.errors.len(), exp_errs);
            let got_hashes: BTreeSet<_> = got.ref_map.keys().copied().collect();
            let exp_hashes: BTreeSet<_> = exp_map.keys().copied().collect();
            assert_eq!(
                got_hashes, exp_hashes,
                "hash set mismatch for include_events={include_events}"
            );
            for (h, info) in &got.ref_map {
                let (exp_refs, exp_cps) = &exp_map[h];
                assert_eq!(
                    &info.checkpoints, exp_cps,
                    "checkpoint attribution mismatch for hash {h}"
                );
                if !include_events {
                    assert_eq!(
                        &info.references, exp_refs,
                        "reference labels mismatch for hash {h}"
                    );
                }
            }
        }
    }

    // Inject corruptions into SQLite:
    // 1) Tamper `cp-04` tree_root
    // 2) Add a synthetic delegated checkpoint on `feat` at `seq <= parent_seq` (pointing to cp-02's seq)
    // 3) Add an out-of-range checkpoint on `main` (`seq = max_seq + 50`)
    // 4) Add a gap checkpoint on `feat` (`parent_seq < seq < fork_event_seq`)
    {
        let db = MetaDb::open(state_dir.join("meta.db")).unwrap();
        let bad_root = ContentHash::of(b"corrupted-root").to_hex();
        db.conn()
            .execute(
                "UPDATE checkpoints SET tree_root = ?1 WHERE branch_id = 'main' AND name = 'cp-04'",
                [&bad_root],
            )
            .unwrap();
        let cp02 = db
            .get_checkpoint(&main_branch, "cp-02")
            .unwrap()
            .expect("cp-02");
        db.conn()
            .execute(
                "INSERT INTO checkpoints (name, branch_id, seq, tree_root, in_flight_handles, note, created_ns) VALUES (?1, 'feat', ?2, ?3, '[]', NULL, 1)",
                rusqlite::params!["feat-delegated-cp02", cp02.seq as i64, cp02.tree_root.to_hex()],
            )
            .unwrap();
        let max_seq = db.max_seq().unwrap().unwrap();
        db.conn()
            .execute(
                "INSERT INTO checkpoints (name, branch_id, seq, tree_root, in_flight_handles, note, created_ns) VALUES (?1, 'main', ?2, ?3, '[]', NULL, 1)",
                rusqlite::params!["cp-oob", (max_seq + 50) as i64, bad_root],
            )
            .unwrap();
        let feat_rec = db.get_branch(&feat_branch).unwrap().unwrap();
        let gap_seq = feat_rec.parent_seq.unwrap() + 1;
        assert!(gap_seq < feat_rec.fork_event_seq);
        db.conn()
            .execute(
                "INSERT INTO checkpoints (name, branch_id, seq, tree_root, in_flight_handles, note, created_ns) VALUES (?1, 'feat', ?2, ?3, '[]', NULL, 1)",
                rusqlite::params!["feat-gap", gap_seq as i64, bad_root],
            )
            .unwrap();

        let got = collect_cas_references(&db, threshold, true).unwrap();
        let (exp_map, exp_damaged, exp_errs) = oracle_collect(&db, threshold, true);
        assert_eq!(got.damaged_checkpoints, exp_damaged);
        assert!(got.damaged_checkpoints.contains("cp-04"));
        assert!(got.damaged_checkpoints.contains("cp-oob"));
        assert!(got.damaged_checkpoints.contains("feat-gap"));
        assert!(
            !got.damaged_checkpoints.contains("feat-delegated-cp02"),
            "delegated fork checkpoint at seq <= parent_seq must verify cleanly against parent branch"
        );
        assert_eq!(got.errors.len(), exp_errs);
        let got_hashes: BTreeSet<_> = got.ref_map.keys().copied().collect();
        let exp_hashes: BTreeSet<_> = exp_map.keys().copied().collect();
        assert_eq!(got_hashes, exp_hashes);
        for (h, info) in &got.ref_map {
            assert_eq!(info.checkpoints, exp_map[h].1);
        }
    }

    // Also verify `check_offline_read_only` reports all damaged checkpoints.
    let rep = check_offline_read_only(&state_dir, &work_dir, &main_branch, false).unwrap();
    assert!(!rep.ok);
    assert!(rep.damaged_checkpoints.contains(&"cp-04".to_string()));
    assert!(rep.damaged_checkpoints.contains(&"cp-oob".to_string()));
    assert!(rep.damaged_checkpoints.contains(&"feat-gap".to_string()));
}

#[test]
fn stale_meta_db_behind_clean_unmount_seal_reopens_journal_without_watermark_and_replays_wal() {
    use epochfs_core::wal_meta::recovery::{
        open_and_recover_branch_for_mount, record_clean_unmount,
    };

    let tmp = tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let work_dir = tmp.path().join("lower");
    fs::create_dir_all(&work_dir).unwrap();

    let main_branch = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&work_dir).unwrap();

    // 1. Commit seq=1 (`a.txt` = "v1\n"), checkpoint meta.db, and snapshot stale meta.db.
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "a.txt", b"v1\n");
    }
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();
    let stale_db_bytes = fs::read(state_dir.join("meta.db")).unwrap();

    // 2. Commit seq=2 (`a.txt` = "v2\n") and seal clean unmount at seq=2.
    {
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
        write_and_commit_file(&mut journal, &cas, &work_dir, "main", "a.txt", b"v2\n");
    }
    record_clean_unmount(&state_dir, &work_dir, &main_branch).unwrap();

    // 3. Externally roll back `meta.db` to the seq=1 snapshot while leaving `wal.log`,
    //    `fsck_watermark.json`, and `main.clean_unmount.json` at seq=2.
    let _ = fs::remove_file(state_dir.join("meta.db-wal"));
    let _ = fs::remove_file(state_dir.join("meta.db-shm"));
    fs::write(state_dir.join("meta.db"), &stale_db_bytes).unwrap();

    // 4. Mount recovery must detect `db.max_seq() != seal.verified_seq`, reopen Journal WITHOUT
    //    watermark, replay tx 2 from `wal.log` into `meta.db`, and finish with `ok == true`.
    let (journal, open_rep, rec_rep) =
        open_and_recover_branch_for_mount(&state_dir, &work_dir, &main_branch, &cas, &router)
            .unwrap();
    assert!(rec_rep.ok, "unexpected errors: {:?}", rec_rep.errors);
    assert!(
        !rec_rep.incremental_used,
        "stale meta.db must bypass fast mount"
    );
    assert_eq!(
        open_rep.replayed_txs, 1,
        "fallback reopen without watermark must replay tx 2 from wal.log"
    );
    assert_eq!(journal.db().max_seq().unwrap(), Some(2));
    let entry = journal
        .db()
        .get_tree_entry(&main_branch, &RelPath::new("a.txt").unwrap())
        .unwrap()
        .expect("a.txt in tree_entries");
    assert_eq!(entry.content_hash, Some(ContentHash::of(b"v2\n")));
    assert!(!state_dir.join("recovery/main.clean_unmount.json").exists());
}
