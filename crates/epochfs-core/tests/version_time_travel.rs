use std::collections::BTreeSet;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::Path;

fn set_mode(path: &Path, mode: u32) {
    #[cfg(unix)]
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    #[cfg(not(unix))]
    let _ = (path, mode);
}

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{
    ActorId, BranchId, CheckpointEventMeta, ContentHash, EpochError, EventMeta, EvidenceSource,
    FileKind, FileState, ForkEventMeta, InFlightHandleInfo, InodeId, OpKind, RelPath,
    RestoreEventMeta, SessionId, ToolContext, TreeDeltaEntry, TreeItemSnapshot, TrustLevel,
    WorkspaceEvent,
};
use epochfs_core::version::{
    CheckpointOptions, DiffChangeKind, ForkOptions, HistoryFilterExt, RestoreOptions, RevisionSpec,
    RevisionTarget, branch_work_dir, collect_workspace_stats, create_checkpoint,
    create_checkpoint_with_journal, diff_revisions, diff_revisions_with_context, fork_branch,
    restore_workspace, validate_checkpoint_name,
};
use epochfs_core::wal_meta::{Journal, MetaDb, RestoreIntent, WalWriter, encode_event, scan};
use tempfile::tempdir;

type TreeSnap = Vec<(String, FileKind, u32, Option<ContentHash>)>;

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

fn dir_state(mode: u32) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::Dir),
        size: 0,
        mode,
        content_hash: None,
    }
}

fn sym_state(target: &[u8]) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::Symlink),
        size: target.len() as u64,
        mode: 0o777,
        content_hash: Some(ContentHash::of(target)),
    }
}

fn make_event(
    op: OpKind,
    branch: &str,
    rel_path: &str,
    dst_path: Option<&str>,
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
        dst_path: dst_path.map(|p| RelPath::new(p).unwrap()),
        inode_id: InodeId(42),
        before_state,
        after_state,
        meta: EventMeta::default(),
    }
}

fn tree_snapshot_map(entries: &[epochfs_core::version::TreeEntry]) -> TreeSnap {
    let mut out: Vec<_> = entries
        .iter()
        .map(|e| {
            (
                e.rel_path.as_str().to_owned(),
                e.kind,
                e.mode,
                e.content_hash,
            )
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

#[test]
fn event_meta_version_serde_backwards_compat_and_roundtrip() {
    let default_json = serde_json::to_value(EventMeta::default()).unwrap();
    let obj = default_json.as_object().unwrap();
    assert!(!obj.contains_key("checkpoint"));
    assert!(!obj.contains_key("restore"));
    assert!(!obj.contains_key("fork"));

    let meta = EventMeta {
        coalesced_count: 1,
        checkpoint: Some(CheckpointEventMeta {
            name: "v1".into(),
            note: Some("before refactor".into()),
            in_flight_handles: vec![InFlightHandleInfo {
                pid: 4242,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s1"),
                rel_path: RelPath::new("src/main.rs").unwrap(),
                dirty: true,
            }],
        }),
        restore: Some(RestoreEventMeta {
            target_rev: "@cp:v1".into(),
            target_seq: 5,
            paths: vec![RelPath::new("src/main.rs").unwrap()],
            restored_files: 1,
            deleted_files: 0,
            deltas: vec![TreeDeltaEntry {
                rel_path: RelPath::new("src/main.rs").unwrap(),
                before: Some(TreeItemSnapshot {
                    kind: FileKind::File,
                    mode: 0o644,
                    size: 3,
                    content_hash: Some(ContentHash::of(b"new")),
                }),
                after: Some(TreeItemSnapshot {
                    kind: FileKind::File,
                    mode: 0o644,
                    size: 3,
                    content_hash: Some(ContentHash::of(b"old")),
                }),
            }],
        }),
        fork: Some(ForkEventMeta {
            parent_branch: BranchId::new("main"),
            parent_seq: 5,
            source_rev: "@cp:v1".into(),
        }),
        ..EventMeta::default()
    };

    let encoded = serde_json::to_string(&meta).unwrap();
    let decoded: EventMeta = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, meta);
}

#[test]
fn revision_spec_parser_and_checkpoint_name_validation() {
    for valid in ["v1", "pre_edit-2.0", "cp_123"] {
        validate_checkpoint_name(valid).unwrap();
    }
    for bad in ["", ".", "..", "a/b", r"a\b", "a:b", "a@b", "a b", "a\0b"] {
        assert!(
            validate_checkpoint_name(bad).is_err(),
            "expected err for {bad:?}"
        );
    }

    assert_eq!(
        RevisionSpec::parse("@seq:0").unwrap(),
        RevisionSpec {
            branch: None,
            target: RevisionTarget::Seq(0),
        }
    );
    assert_eq!(
        RevisionSpec::parse("main@seq:42").unwrap(),
        RevisionSpec {
            branch: Some(BranchId::new("main")),
            target: RevisionTarget::Seq(42),
        }
    );
    assert_eq!(
        RevisionSpec::parse("feat-1@cp:base_cp").unwrap(),
        RevisionSpec {
            branch: Some(BranchId::new("feat-1")),
            target: RevisionTarget::Checkpoint("base_cp".into()),
        }
    );
    assert_eq!(
        RevisionSpec::parse("@work").unwrap(),
        RevisionSpec {
            branch: None,
            target: RevisionTarget::Work,
        }
    );
    assert_eq!(
        RevisionSpec::parse("feat-1@head").unwrap(),
        RevisionSpec {
            branch: Some(BranchId::new("feat-1")),
            target: RevisionTarget::Head,
        }
    );
    assert_eq!(
        RevisionSpec::parse("v1.0").unwrap(),
        RevisionSpec {
            branch: None,
            target: RevisionTarget::Checkpoint("v1.0".into()),
        }
    );

    for bad in [
        "",
        "@",
        "@unknown",
        "feat@v1",
        "@seq:",
        "@seq:abc",
        "@seq:-1",
        "@cp:",
        "@cp:a/b",
        "../escape@head",
    ] {
        assert!(
            RevisionSpec::parse(bad).is_err(),
            "expected err for {bad:?}"
        );
    }
}

#[test]
fn reconstruct_tree_at_seq_across_all_ops_and_wal_replay() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("dir_a")).unwrap();
    fs::create_dir_all(lower.join("dir_b")).unwrap();
    fs::write(lower.join("a.txt"), b"v0\n").unwrap();
    fs::write(lower.join("dir_a/one.txt"), b"one\n").unwrap();
    fs::write(lower.join("dir_b/two.txt"), b"two\n").unwrap();
    #[cfg(unix)]
    symlink("a.txt", lower.join("link_a")).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();

    // Baseline symlink target bytes must be persisted in CAS!
    #[cfg(unix)]
    {
        let link_entry = journal
            .db()
            .get_tree_entry(&main, &RelPath::new("link_a").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(
            cas.get(&link_entry.content_hash.unwrap()).unwrap(),
            b"a.txt"
        );
    }

    let mut snapshots: Vec<TreeSnap> = Vec::new();
    snapshots.push(tree_snapshot_map(
        &journal.db().list_tree_entries(&main).unwrap(),
    )); // seq 0

    let v1 = b"v1-edited\n";
    cas.put_bytes(v1).unwrap();
    let new_bytes = b"created\n";
    cas.put_bytes(new_bytes).unwrap();
    let trunc_bytes = b"v1";
    cas.put_bytes(trunc_bytes).unwrap();
    cas.put_bytes(b"dir_b/two.txt").unwrap();

    let mut ex_ev = make_event(
        OpKind::Rename,
        "main",
        "dir_a",
        Some("dir_b"),
        dir_state(0o755),
        dir_state(0o755),
    );
    ex_ev.meta.audit_reason = Some("rename_exchange".into());

    let mut sym_ev = make_event(
        OpKind::Symlink,
        "main",
        "sym_new",
        None,
        FileState::default(),
        sym_state(b"new.txt"),
    );
    sym_ev.after_state.mode = 0o777;
    cas.put_bytes(b"new.txt").unwrap();

    let events = vec![
        // seq 1: Write a.txt
        make_event(
            OpKind::Write,
            "main",
            "a.txt",
            None,
            file_state(b"v0\n", 0o644),
            file_state(v1, 0o644),
        ),
        // seq 2: Chmod a.txt
        make_event(
            OpKind::Chmod,
            "main",
            "a.txt",
            None,
            file_state(v1, 0o644),
            file_state(v1, 0o755),
        ),
        // seq 3: Create b.txt
        make_event(
            OpKind::Create,
            "main",
            "b.txt",
            None,
            FileState::default(),
            file_state(new_bytes, 0o644),
        ),
        // seq 4: Truncate a.txt
        make_event(
            OpKind::Truncate,
            "main",
            "a.txt",
            None,
            file_state(v1, 0o755),
            file_state(trunc_bytes, 0o755),
        ),
        // seq 5: Rename b.txt -> c.txt
        make_event(
            OpKind::Rename,
            "main",
            "b.txt",
            Some("c.txt"),
            FileState::default(),
            file_state(new_bytes, 0o644),
        ),
        // seq 6: rename_exchange dir_a <-> dir_b
        ex_ev,
        // seq 7: Symlink sym_new
        sym_ev,
        // seq 8: Unlink c.txt
        make_event(
            OpKind::Unlink,
            "main",
            "c.txt",
            None,
            file_state(new_bytes, 0o644),
            FileState::default(),
        ),
        // seq 9: Mkdir temp_dir
        make_event(
            OpKind::Mkdir,
            "main",
            "temp_dir",
            None,
            FileState::default(),
            dir_state(0o755),
        ),
        // seq 10: Rmdir temp_dir
        make_event(
            OpKind::Rmdir,
            "main",
            "temp_dir",
            None,
            dir_state(0o755),
            FileState::default(),
        ),
    ];

    for ev in events {
        journal.commit(vec![ev]).unwrap();
        snapshots.push(tree_snapshot_map(
            &journal.db().list_tree_entries(&main).unwrap(),
        ));
    }

    assert_eq!(snapshots.len(), 11);
    for (seq, expected) in snapshots.iter().enumerate() {
        let reconstructed = journal
            .db()
            .reconstruct_tree_at_seq(&main, seq as u64)
            .unwrap();
        assert_eq!(
            tree_snapshot_map(&reconstructed),
            *expected,
            "mismatch at seq {seq}"
        );
    }

    // Out-of-range seq returns NotFound.
    assert!(matches!(
        journal.db().reconstruct_tree_at_seq(&main, 999),
        Err(EpochError::NotFound(_))
    ));
}

#[test]
fn diff_revisions_readonly_myers_fallback_binary_symlink_and_mode() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    fs::write(lower.join("code.txt"), b"line1\nline2\nline3\n").unwrap();
    fs::write(lower.join("bin.dat"), b"\x00\x01\x02\xff").unwrap();
    fs::write(lower.join("exec.sh"), b"#!/bin/sh\necho hi\n").unwrap();
    set_mode(&lower.join("exec.sh"), 0o644);
    #[cfg(unix)]
    symlink("target_v1", lower.join("sym")).unwrap();

    // Large file to trigger Myers D > 2048 fallback.
    let mut big_v1 = String::new();
    for i in 0..2600 {
        big_v1.push_str(&format!("old_{i}\n"));
    }
    fs::write(lower.join("big.txt"), big_v1.as_bytes()).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();
    let cp0 = create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "base".into(),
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
    drop(journal);
    assert_eq!(cp0.name, "base");

    // Mutate lower_dir offline (without committing to meta.db or cas/) to test @work scanner.
    fs::write(
        lower.join("code.txt"),
        b"line1\nline2_changed\nline3\nline4\n",
    )
    .unwrap();
    fs::write(lower.join("bin.dat"), b"\x00\x09\x08").unwrap();
    set_mode(&lower.join("exec.sh"), 0o755);
    #[cfg(unix)]
    {
        fs::remove_file(lower.join("sym")).unwrap();
        symlink("target_v2", lower.join("sym")).unwrap();
    }
    fs::write(lower.join("added.txt"), b"hello\n").unwrap();

    let mut big_v2 = String::new();
    for i in 0..2600 {
        big_v2.push_str(&format!("new_{i}\n"));
    }
    fs::write(lower.join("big.txt"), big_v2.as_bytes()).unwrap();

    // Snapshot cas/ and meta.db mtime/counts before diff_revisions.
    let cas_tmp_before: Vec<_> = fs::read_dir(state.join("cas/tmp"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    let meta_mtime_before = fs::metadata(state.join("meta.db"))
        .unwrap()
        .modified()
        .unwrap();
    let stats_before = collect_workspace_stats(&state, &main).unwrap();

    let diff = diff_revisions(&state, &lower, &main, "@cp:base", "@work", &[]).unwrap();

    // Verify diff_revisions is strictly read-only.
    let cas_tmp_after: Vec<_> = fs::read_dir(state.join("cas/tmp"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(cas_tmp_before, cas_tmp_after);
    assert_eq!(
        fs::metadata(state.join("meta.db"))
            .unwrap()
            .modified()
            .unwrap(),
        meta_mtime_before
    );
    let stats_after = collect_workspace_stats(&state, &main).unwrap();
    assert_eq!(stats_before.cas_objects, stats_after.cas_objects);

    assert_eq!(diff.summary.files_added, 1);
    #[cfg(unix)]
    {
        assert_eq!(diff.summary.files_modified, 4); // big.txt, bin.dat, code.txt, sym
        assert_eq!(diff.summary.mode_changes, 1); // exec.sh
    }
    #[cfg(not(unix))]
    {
        assert_eq!(diff.summary.files_modified, 3); // big.txt, bin.dat, code.txt
        assert_eq!(diff.summary.mode_changes, 0);
    }

    let by_path: std::collections::BTreeMap<_, _> = diff
        .files
        .iter()
        .map(|f| (f.rel_path.as_str(), f))
        .collect();

    assert_eq!(by_path["added.txt"].change, DiffChangeKind::Added);
    assert!(by_path["added.txt"].patch.contains("new file mode 100644"));

    assert_eq!(by_path["bin.dat"].change, DiffChangeKind::Modified);
    assert!(by_path["bin.dat"].is_binary);
    assert!(by_path["bin.dat"].patch.contains("Binary files"));

    #[cfg(unix)]
    {
        assert_eq!(by_path["exec.sh"].change, DiffChangeKind::ModeChanged);
        assert!(by_path["exec.sh"].patch.contains("old mode 100644"));
        assert!(by_path["exec.sh"].patch.contains("new mode 100755"));

        assert_eq!(by_path["sym"].change, DiffChangeKind::Modified);
        assert!(
            by_path["sym"].patch.contains(
                "@@ -1,1 +1,1 @@\n-target_v1\n\\ No newline at end of file\n+target_v2\n\\ No newline at end of file\n"
            ),
            "unexpected symlink patch:\n{}",
            by_path["sym"].patch
        );
        assert!(!by_path["sym"].patch.contains("symlink -> "));
    }

    assert!(by_path["code.txt"].patch.contains("-line2"));
    assert!(by_path["code.txt"].patch.contains("+line2_changed"));

    assert!(by_path["big.txt"].patch.contains("-old_0"));
    assert!(by_path["big.txt"].patch.contains("+new_2599"));

    // Subset path filtering works too.
    let sub = diff_revisions(
        &state,
        &lower,
        &main,
        "@cp:base",
        "@work",
        &[RelPath::new("code.txt").unwrap()],
    )
    .unwrap();
    assert_eq!(sub.files.len(), 1);
    assert_eq!(sub.files[0].rel_path.as_str(), "code.txt");
}

#[test]
fn restore_preflight_0555_dirs_git_bypass_subset_and_two_phase_abort() {
    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join(".git/objects")).unwrap();
    fs::create_dir_all(lower.join("target/debug")).unwrap();
    fs::create_dir_all(lower.join("ro_dir")).unwrap();

    fs::write(lower.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(lower.join("target/debug/app.o"), b"obj").unwrap();
    fs::write(lower.join("ro_dir/keep.txt"), b"v1-keep\n").unwrap();
    fs::write(lower.join("app.txt"), b"app-v1\n").unwrap();
    #[cfg(unix)]
    symlink("app.txt", lower.join("app_link")).unwrap();
    set_mode(&lower.join("ro_dir"), 0o555);

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();
    drop(journal);

    create_checkpoint(
        &state,
        &main,
        &CheckpointOptions {
            name: "clean".into(),
            note: Some("baseline cp".into()),
            in_flight_handles: Vec::new(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    // Mutate tree via journal events: update app.txt, add extra.txt, mutate ro_dir/keep.txt.
    let app_v2 = b"app-v2\n";
    let extra_bytes = b"extra\n";
    let keep_v2 = b"v2-keep\n";
    cas.put_bytes(app_v2).unwrap();
    cas.put_bytes(extra_bytes).unwrap();
    cas.put_bytes(keep_v2).unwrap();

    fs::write(lower.join("app.txt"), app_v2).unwrap();
    fs::write(lower.join("extra.txt"), extra_bytes).unwrap();
    set_mode(&lower.join("ro_dir"), 0o755);
    fs::write(lower.join("ro_dir/keep.txt"), keep_v2).unwrap();
    set_mode(&lower.join("ro_dir"), 0o555);
    #[cfg(unix)]
    fs::remove_file(lower.join("app_link")).unwrap();

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut batch = vec![
            make_event(
                OpKind::Write,
                "main",
                "app.txt",
                None,
                file_state(b"app-v1\n", 0o644),
                file_state(app_v2, 0o644),
            ),
            make_event(
                OpKind::Create,
                "main",
                "extra.txt",
                None,
                FileState::default(),
                file_state(extra_bytes, 0o644),
            ),
            make_event(
                OpKind::Write,
                "main",
                "ro_dir/keep.txt",
                None,
                file_state(b"v1-keep\n", 0o644),
                file_state(keep_v2, 0o644),
            ),
        ];
        #[cfg(unix)]
        batch.push(make_event(
            OpKind::Unlink,
            "main",
            "app_link",
            None,
            sym_state(b"app.txt"),
            FileState::default(),
        ));
        journal.commit(batch).unwrap();
    }

    // 1. Pre-flight .git/index.lock check must abort with ZERO side effects.
    let wal_len_before = fs::metadata(state.join("wal/wal.log")).unwrap().len();
    fs::write(lower.join(".git/index.lock"), b"").unwrap();
    let err = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "clean".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(matches!(err, EpochError::Conflict(_)));
    assert_eq!(
        fs::metadata(state.join("wal/wal.log")).unwrap().len(),
        wal_len_before
    );
    assert_eq!(fs::read(lower.join("app.txt")).unwrap(), app_v2);
    fs::remove_file(lower.join(".git/index.lock")).unwrap();

    // 2. Two-phase WAL Prepare -> Abort test.
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let seq_before = journal.next_seq();
        let intent = RestoreIntent {
            branch_id: main.clone(),
            target_rev: "clean".into(),
            target_seq: 1,
            paths: Vec::new(),
        };
        let err = journal
            .commit_restore_with_prepare(&intent, |_db, _seq| {
                Err(EpochError::Storage("simulated materializer failure".into()))
            })
            .unwrap_err();
        assert!(matches!(err, EpochError::Storage(_)));
        assert_eq!(journal.next_seq(), seq_before);
    }
    let wal_scan = scan(state.join("wal/wal.log")).unwrap();
    assert!(wal_scan.incomplete_txs.is_empty());
    assert!(wal_scan.invalid_txs.is_empty());

    // 3. Subset restore of app.txt only.
    let sub_report = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "clean".into(),
            paths: vec![RelPath::new("app.txt").unwrap()],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(sub_report.restored_files, 1);
    assert_eq!(sub_report.deleted_files, 0);
    assert_eq!(fs::read(lower.join("app.txt")).unwrap(), b"app-v1\n");
    assert_eq!(fs::read(lower.join("ro_dir/keep.txt")).unwrap(), keep_v2);
    assert!(lower.join("extra.txt").exists());

    // 4. Full rollback to `clean`: handles 0555 dir, symlinks, deletes extra.txt, skips .git & target.
    let full_report = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "clean".into(),
            is_rollback: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(full_report.skipped_git);
    assert!(full_report.skipped_bypass);
    assert_eq!(fs::read(lower.join("app.txt")).unwrap(), b"app-v1\n");
    assert_eq!(
        fs::read(lower.join("ro_dir/keep.txt")).unwrap(),
        b"v1-keep\n"
    );
    #[cfg(unix)]
    assert_eq!(
        fs::metadata(lower.join("ro_dir"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o555
    );
    assert!(!lower.join("extra.txt").exists());
    #[cfg(unix)]
    assert_eq!(
        fs::read_link(lower.join("app_link")).unwrap(),
        Path::new("app.txt")
    );
    assert!(lower.join(".git/HEAD").exists());
    assert!(lower.join("target/debug/app.o").exists());

    // Verify materialized file is NOT hard-linked to 0400 CAS object!
    let cas_obj = cas.object_path(&ContentHash::of(b"app-v1\n"));
    #[cfg(unix)]
    {
        let cas_meta = fs::metadata(&cas_obj).unwrap();
        let work_meta = fs::metadata(lower.join("app.txt")).unwrap();
        assert_ne!(cas_meta.ino(), work_meta.ino());
        assert_eq!(cas_meta.permissions().mode() & 0o777, 0o400);
        assert_eq!(work_meta.permissions().mode() & 0o777, 0o644);
    }

    // Check audit event metadata & history_ext query.
    let ro_db = MetaDb::open_read_only(state.join("meta.db")).unwrap();
    let restores = ro_db
        .query_history_ext(&HistoryFilterExt {
            op: Some(OpKind::Restore),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(restores.len(), 2);
    assert_eq!(restores[0].actor_id.as_str(), "system:epochfs");
    assert_eq!(restores[0].session_id.as_str(), "restore");
    assert!(
        restores[0]
            .meta
            .audit_reason
            .as_deref()
            .unwrap()
            .starts_with("rollback ")
    );

    // Pre-flight CAS corruption check: missing CAS object must abort without mutating work_dir.
    set_mode(&cas_obj, 0o600);
    fs::remove_file(&cas_obj).unwrap();
    fs::write(lower.join("app.txt"), b"dirty\n").unwrap();
    let cas_err = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "clean".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(matches!(cas_err, EpochError::NotFound(_)));
    assert_eq!(fs::read(lower.join("app.txt")).unwrap(), b"dirty\n");

    // Make ro_dir writable so tempdir cleanup succeeds cleanly.
    set_mode(&lower.join("ro_dir"), 0o755);
}

#[test]
fn fork_branch_multibranch_locks_ancestors_shared_wal_and_stats() {
    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    fs::write(lower.join("base.txt"), b"base-content").unwrap(); // 12B

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
    }

    let cp_before = create_checkpoint(
        &state,
        &main,
        &CheckpointOptions {
            name: "cp_before".into(),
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

    // Event seq 2 on main.
    let v2 = b"main-v2-bytes"; // 13B
    cas.put_bytes(v2).unwrap();
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .commit(vec![make_event(
                OpKind::Write,
                "main",
                "base.txt",
                None,
                file_state(b"base-content", 0o644),
                file_state(v2, 0o644),
            )])
            .unwrap();
    }

    // Invalid fork inputs rejected.
    assert!(matches!(
        fork_branch(
            &state,
            &lower,
            &main,
            &ForkOptions {
                new_branch: "main".into(),
                source_rev: "@head".into(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            }
        ),
        Err(EpochError::InvalidArgument(_))
    ));
    assert!(matches!(
        fork_branch(
            &state,
            &lower,
            &main,
            &ForkOptions {
                new_branch: "feat-1".into(),
                source_rev: "@work".into(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            }
        ),
        Err(EpochError::InvalidArgument(_))
    ));

    // Fork `feat-1` from `cp_before` (parent_seq = 1, while main is at seq 2 -> fork_event_seq = 3!).
    let feat_rec = fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "feat-1".into(),
            source_rev: "@cp:cp_before".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    assert_eq!(feat_rec.branch_id.as_str(), "feat-1");
    assert_eq!(feat_rec.parent_branch, Some(main.clone()));
    assert_eq!(feat_rec.parent_seq, Some(cp_before.seq));
    assert_eq!(feat_rec.fork_event_seq, 3);
    assert_eq!(
        fs::read(state.join("forks/feat-1/base.txt")).unwrap(),
        b"base-content"
    );

    // Duplicate fork rejected.
    assert!(matches!(
        fork_branch(
            &state,
            &lower,
            &main,
            &ForkOptions {
                new_branch: "feat-1".into(),
                source_rev: "@head".into(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            }
        ),
        Err(EpochError::Conflict(_))
    ));

    // Create checkpoint on main AFTER fork (`seq = 4`): must NOT be visible as ancestor on `feat-1`.
    create_checkpoint(
        &state,
        &main,
        &CheckpointOptions {
            name: "cp_after".into(),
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

    let feat_id = BranchId::new("feat-1");

    // Multi-branch locking + cross-journal WAL sync!
    {
        let (mut j_main, _) = Journal::open_for_branch(&state, &main).unwrap();
        let (mut j_feat, _) = Journal::open_for_branch(&state, &feat_id).unwrap();

        // Second open on feat-1 must conflict.
        assert!(matches!(
            Journal::open_for_branch(&state, &feat_id),
            Err(EpochError::Conflict(_))
        ));

        let status = Journal::inspect(&state).unwrap();
        assert!(status.locked);

        let feat_file = b"feat-only"; // 9B
        cas.put_bytes(feat_file).unwrap();
        let r_f = j_feat
            .commit(vec![make_event(
                OpKind::Create,
                "feat-1",
                "feat.txt",
                None,
                FileState::default(),
                file_state(feat_file, 0o644),
            )])
            .unwrap();
        let main_file = b"main-only";
        cas.put_bytes(main_file).unwrap();
        let r_m = j_main
            .commit(vec![make_event(
                OpKind::Create,
                "main",
                "main_only.txt",
                None,
                FileState::default(),
                file_state(main_file, 0o644),
            )])
            .unwrap();
        assert_eq!(r_f.seqs, vec![5]);
        assert_eq!(r_m.seqs, vec![6]);

        // Both journals should have unique seqs and see both events in meta.db after sync_external_growth.
        let all_seqs: BTreeSet<_> = j_main
            .db()
            .events_after(0, 100)
            .unwrap()
            .into_iter()
            .map(|e| e.seq)
            .collect();
        assert_eq!(all_seqs, BTreeSet::from([1, 2, 3, 4, 5, 6]));
    }

    assert!(!Journal::inspect(&state).unwrap().locked);

    // Ancestor checkpoint resolution, reconstruction across fork boundary, list_branches, and stats!
    let db = MetaDb::open_read_only(state.join("meta.db")).unwrap();
    assert!(
        db.resolve_checkpoint_with_ancestors(&feat_id, "cp_before")
            .unwrap()
            .is_some()
    );
    assert!(
        db.resolve_checkpoint_with_ancestors(&feat_id, "cp_after")
            .unwrap()
            .is_none()
    );

    // Reconstruct feat-1 at seq <= parent_seq (seq 1) recurses to main; gap seq 2 errors InvalidArgument.
    let at_parent = db.reconstruct_tree_at_seq(&feat_id, 1).unwrap();
    assert_eq!(at_parent.len(), 1);
    assert_eq!(at_parent[0].rel_path.as_str(), "base.txt");
    assert!(matches!(
        db.reconstruct_tree_at_seq(&feat_id, 2),
        Err(EpochError::InvalidArgument(_))
    ));
    let at_fork = db.reconstruct_tree_at_seq(&feat_id, 3).unwrap();
    assert_eq!(at_fork.len(), 1);
    assert_eq!(at_fork[0].rel_path.as_str(), "base.txt");

    let branches = db.list_branches().unwrap();
    assert_eq!(branches.len(), 2);
    assert_eq!(branches[0].branch_id.as_str(), "main");
    assert_eq!(branches[0].fork_event_seq, 0);
    assert_eq!(branches[1].branch_id.as_str(), "feat-1");
    assert_eq!(branches[1].fork_event_seq, 3);

    // Forked branch stats count untouched inherited entries (base.txt = 12B at updated_seq=3) + feat.txt (9B) = 21B.
    let feat_stats = collect_workspace_stats(&state, &feat_id).unwrap();
    assert_eq!(feat_stats.tree_entries, 2);
    assert_eq!(feat_stats.tree_logical_bytes, 21);
    assert_eq!(feat_stats.cas_logical_bytes, 21);

    // Verify `Journal::inspect` reports locked when ONLY non-main branch lock is held!
    let (_j_feat_only, _) = Journal::open_for_branch(&state, &feat_id).unwrap();
    assert!(Journal::inspect(&state).unwrap().locked);
}

#[test]
fn wal_replay_reconstructs_checkpoint_restore_and_fork_into_fresh_meta_db() {
    let tmp = tempdir().unwrap();
    let wal_path = tmp.path().join("wal/wal.log");
    let db_path = tmp.path().join("meta.db");

    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();
    let mut ev1 = make_event(
        OpKind::Create,
        "main",
        "a.txt",
        None,
        FileState::default(),
        file_state(b"hello", 0o644),
    );
    ev1.seq = 1;
    ev1.tx_id = 1;
    writer.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();

    let mut ev2 = make_event(
        OpKind::Checkpoint,
        "main",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    ev2.seq = 2;
    ev2.tx_id = 2;
    ev2.meta.checkpoint = Some(CheckpointEventMeta {
        name: "cp1".into(),
        note: Some("replay cp".into()),
        in_flight_handles: Vec::new(),
    });
    writer.append_tx(&[encode_event(&ev2).unwrap()]).unwrap();

    let mut ev3 = make_event(
        OpKind::Write,
        "main",
        "a.txt",
        None,
        file_state(b"hello", 0o644),
        file_state(b"world!", 0o644),
    );
    ev3.seq = 3;
    ev3.tx_id = 3;
    writer.append_tx(&[encode_event(&ev3).unwrap()]).unwrap();

    let mut ev4 = make_event(
        OpKind::Restore,
        "main",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    ev4.seq = 4;
    ev4.tx_id = 4;
    ev4.meta.restore = Some(RestoreEventMeta {
        target_rev: "@cp:cp1".into(),
        target_seq: 2,
        paths: Vec::new(),
        restored_files: 1,
        deleted_files: 0,
        deltas: vec![TreeDeltaEntry {
            rel_path: RelPath::new("a.txt").unwrap(),
            before: Some(TreeItemSnapshot {
                kind: FileKind::File,
                mode: 0o644,
                size: 6,
                content_hash: Some(ContentHash::of(b"world!")),
            }),
            after: Some(TreeItemSnapshot {
                kind: FileKind::File,
                mode: 0o644,
                size: 5,
                content_hash: Some(ContentHash::of(b"hello")),
            }),
        }],
    });
    writer.append_tx(&[encode_event(&ev4).unwrap()]).unwrap();

    let mut ev5 = make_event(
        OpKind::Fork,
        "feat-replay",
        "",
        None,
        FileState::default(),
        FileState::default(),
    );
    ev5.seq = 5;
    ev5.tx_id = 5;
    ev5.meta.fork = Some(ForkEventMeta {
        parent_branch: BranchId::new("main"),
        parent_seq: 2,
        source_rev: "@cp:cp1".into(),
    });
    writer.append_tx(&[encode_event(&ev5).unwrap()]).unwrap();
    drop(writer);

    let report = scan(&wal_path).unwrap();
    let mut db = MetaDb::open(&db_path).unwrap();
    assert_eq!(db.apply_committed(&report).unwrap(), 5);

    let main_id = BranchId::new("main");
    let feat_id = BranchId::new("feat-replay");
    assert_eq!(db.get_checkpoint(&main_id, "cp1").unwrap().unwrap().seq, 2);
    assert_eq!(
        db.get_tree_entry(&main_id, &RelPath::new("a.txt").unwrap())
            .unwrap()
            .unwrap()
            .content_hash,
        Some(ContentHash::of(b"hello"))
    );
    assert_eq!(
        db.get_tree_entry(&feat_id, &RelPath::new("a.txt").unwrap())
            .unwrap()
            .unwrap()
            .content_hash,
        Some(ContentHash::of(b"hello"))
    );
    assert_eq!(db.get_branch(&feat_id).unwrap().unwrap().fork_event_seq, 5);
    // Unwind main across OpKind::Restore back to seq 3!
    let at_3 = db.reconstruct_tree_at_seq(&main_id, 3).unwrap();
    assert_eq!(at_3[0].content_hash, Some(ContentHash::of(b"world!")));
}

#[test]
fn concurrent_fork_branch_eliminates_toctou_and_replays_cleanly() {
    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    fs::write(lower.join("file.txt"), b"shared-base\n").unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
    }

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let state_c = state.clone();
        let lower_c = lower.clone();
        let main_c = main.clone();
        let b_c = std::sync::Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            b_c.wait();
            fork_branch(
                &state_c,
                &lower_c,
                &main_c,
                &ForkOptions {
                    new_branch: "race-feat".into(),
                    source_rev: "@head".into(),
                    actor_id: None,
                    session_id: None,
                    tool: None,
                    trust_level: None,
                    evidence: None,
                },
            )
        }));
    }

    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    let conflict_count = results
        .iter()
        .filter(|r| matches!(r, Err(EpochError::Conflict(_))))
        .count();
    assert_eq!(ok_count, 1, "expected exactly 1 fork winner: {results:?}");
    assert_eq!(
        conflict_count, 1,
        "expected exactly 1 Conflict loser: {results:?}"
    );

    // Verify no leftover `.fork-tmp-*` directories and valid materialized branch.
    for entry in fs::read_dir(state.join("forks")).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.starts_with(".fork-tmp-"), "stale temp dir: {name}");
    }
    assert_eq!(
        fs::read(branch_work_dir(&state, &lower, &BranchId::new("race-feat")).join("file.txt"))
            .unwrap(),
        b"shared-base\n"
    );

    // Reopen journal cleanly and verify WAL replay works from fresh meta.db.
    let (reopened, report) = Journal::open(&state).unwrap();
    assert_eq!(report.replayed_txs, 0);
    assert_eq!(reopened.db().list_branches().unwrap().len(), 2);
}

#[test]
fn diff_revisions_with_context_honors_zero_and_large_context_lines() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    let mut lines_v1 = String::new();
    for i in 1..=20 {
        lines_v1.push_str(&format!("L{i:02}\n"));
    }
    fs::write(lower.join("doc.txt"), lines_v1.as_bytes()).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
    }

    let mut lines_v2 = String::new();
    for i in 1..=20 {
        if i == 10 {
            lines_v2.push_str("L10_MOD\n");
        } else {
            lines_v2.push_str(&format!("L{i:02}\n"));
        }
    }
    fs::write(lower.join("doc.txt"), lines_v2.as_bytes()).unwrap();

    let d0 = diff_revisions_with_context(&state, &lower, &main, "@seq:0", "@work", &[], 0).unwrap();
    assert!(d0.unified_text.contains("@@ -10,1 +10,1 @@"));
    assert!(!d0.unified_text.contains(" L09"));

    let d8 = diff_revisions_with_context(&state, &lower, &main, "@seq:0", "@work", &[], 8).unwrap();
    assert!(d8.unified_text.contains("@@ -2,17 +2,17 @@"));
    assert!(d8.unified_text.contains(" L02"));
    assert!(d8.unified_text.contains(" L18"));
}

// Guards subprocess `fork()`/`execve()` windows so sibling test threads asserting immediate
// `flock` release via `Journal::inspect` never observe a transient fd refcount during `fork()`.
static SUBPROCESS_SPAWN_LOCK: std::sync::RwLock<()> = std::sync::RwLock::new(());

fn init_hermetic_git_repo(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    let _guard = SUBPROCESS_SPAWN_LOCK.write().unwrap();
    #[cfg(unix)]
    let null_cfg = "/dev/null";
    #[cfg(not(unix))]
    let null_cfg = "NUL";
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["init", "-q"])
        .env("GIT_CONFIG_GLOBAL", null_cfg)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("invoke git init");
    drop(_guard);
    assert!(
        out.status.success(),
        "git init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn run_git_apply(repo_dir: &Path, patch_text: &str) -> std::process::Output {
    let patch_path = repo_dir.join(".epochfs_test_change.patch");
    fs::write(&patch_path, patch_text.as_bytes()).unwrap();
    let _guard = SUBPROCESS_SPAWN_LOCK.write().unwrap();
    #[cfg(unix)]
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg("umask 022 && exec git -C \"$1\" -c core.autocrlf=false -c core.filemode=true apply .epochfs_test_change.patch")
        .arg("sh")
        .arg(repo_dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("invoke git apply");
    #[cfg(not(unix))]
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(repo_dir)
        .args([
            "-c",
            "core.autocrlf=false",
            "-c",
            "core.filemode=false",
            "apply",
            ".epochfs_test_change.patch",
        ])
        .env("GIT_CONFIG_GLOBAL", "NUL")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("invoke git apply");
    drop(_guard);
    assert!(
        out.status.success(),
        "git apply failed (status {:?}):\nstderr: {}\npatch:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stderr),
        patch_text
    );
    fs::remove_file(&patch_path).unwrap();
    out
}

#[cfg(unix)]
#[test]
fn diff_file_modes_apply_cleanly_with_git_apply() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    // Seed baseline files before checkpoint `before`:
    // - `del_reg.txt` (0644) to be deleted
    // - `del_priv.txt` (0600) to be deleted
    // - `chmod_only.sh` (0644 -> 0755, mode-only)
    // - `chmod_priv_exec.sh` (0600 -> 0700, mode-only with non-standard perms)
    // - `chmod_and_edit.sh` (0755 -> 0644 + content modification)
    // - `chmod_nonexec.txt` (0644 -> 0600, non-exec mode tweak without content change)
    // - `old_link` (symlink to be deleted)
    fs::write(lower.join("del_reg.txt"), b"remove me\n").unwrap();
    fs::set_permissions(lower.join("del_reg.txt"), fs::Permissions::from_mode(0o644)).unwrap();

    fs::write(lower.join("del_priv.txt"), b"secret remove\n").unwrap();
    fs::set_permissions(
        lower.join("del_priv.txt"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();

    fs::write(lower.join("chmod_only.sh"), b"#!/bin/sh\necho ok\n").unwrap();
    fs::set_permissions(
        lower.join("chmod_only.sh"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::write(lower.join("chmod_priv_exec.sh"), b"#!/bin/sh\necho priv\n").unwrap();
    fs::set_permissions(
        lower.join("chmod_priv_exec.sh"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();

    fs::write(lower.join("chmod_and_edit.sh"), b"#!/bin/sh\necho v1\n").unwrap();
    fs::set_permissions(
        lower.join("chmod_and_edit.sh"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    fs::write(lower.join("chmod_nonexec.txt"), b"stay non-exec\n").unwrap();
    fs::set_permissions(
        lower.join("chmod_nonexec.txt"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    symlink("old_target", lower.join("old_link")).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "before".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Perform mutations and commit to journal so both `@cp:before..@cp:after` and `@cp:before..@work` are tested.
    fs::write(lower.join("add_reg.txt"), b"new\n").unwrap();
    fs::set_permissions(lower.join("add_reg.txt"), fs::Permissions::from_mode(0o644)).unwrap();

    fs::write(lower.join("add_script.sh"), b"#!/bin/sh\necho run\n").unwrap();
    fs::set_permissions(
        lower.join("add_script.sh"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    fs::write(lower.join("add_priv.txt"), b"private\n").unwrap();
    fs::set_permissions(
        lower.join("add_priv.txt"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();

    fs::remove_file(lower.join("del_reg.txt")).unwrap();
    fs::remove_file(lower.join("del_priv.txt")).unwrap();

    fs::set_permissions(
        lower.join("chmod_only.sh"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    fs::set_permissions(
        lower.join("chmod_priv_exec.sh"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();

    fs::write(lower.join("chmod_and_edit.sh"), b"#!/bin/sh\necho v2\n").unwrap();
    fs::set_permissions(
        lower.join("chmod_and_edit.sh"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::set_permissions(
        lower.join("chmod_nonexec.txt"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();

    fs::remove_file(lower.join("old_link")).unwrap();
    symlink("new_target", lower.join("new_link")).unwrap();

    for p in [
        "add_reg.txt",
        "add_script.sh",
        "add_priv.txt",
        "chmod_and_edit.sh",
    ] {
        cas.put_file(&lower.join(p)).unwrap();
    }
    cas.put_bytes(b"new_target").unwrap();

    journal
        .commit(vec![
            make_event(
                OpKind::Create,
                "main",
                "add_reg.txt",
                None,
                FileState::default(),
                file_state(b"new\n", 0o644),
            ),
            make_event(
                OpKind::Create,
                "main",
                "add_script.sh",
                None,
                FileState::default(),
                file_state(b"#!/bin/sh\necho run\n", 0o755),
            ),
            make_event(
                OpKind::Create,
                "main",
                "add_priv.txt",
                None,
                FileState::default(),
                file_state(b"private\n", 0o600),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "del_reg.txt",
                None,
                file_state(b"remove me\n", 0o644),
                FileState::default(),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "del_priv.txt",
                None,
                file_state(b"secret remove\n", 0o600),
                FileState::default(),
            ),
            make_event(
                OpKind::Chmod,
                "main",
                "chmod_only.sh",
                None,
                file_state(b"#!/bin/sh\necho ok\n", 0o644),
                file_state(b"#!/bin/sh\necho ok\n", 0o755),
            ),
            make_event(
                OpKind::Chmod,
                "main",
                "chmod_priv_exec.sh",
                None,
                file_state(b"#!/bin/sh\necho priv\n", 0o600),
                file_state(b"#!/bin/sh\necho priv\n", 0o700),
            ),
            make_event(
                OpKind::Write,
                "main",
                "chmod_and_edit.sh",
                None,
                file_state(b"#!/bin/sh\necho v1\n", 0o755),
                file_state(b"#!/bin/sh\necho v2\n", 0o644),
            ),
            make_event(
                OpKind::Chmod,
                "main",
                "chmod_nonexec.txt",
                None,
                file_state(b"stay non-exec\n", 0o644),
                file_state(b"stay non-exec\n", 0o600),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "old_link",
                None,
                sym_state(b"old_target"),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "new_link",
                None,
                FileState::default(),
                sym_state(b"new_target"),
            ),
        ])
        .unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "after".into(),
            ..Default::default()
        },
    )
    .unwrap();
    drop(journal);

    for to_rev in ["@cp:after", "@work"] {
        let diff = diff_revisions(&state, &lower, &main, "@cp:before", to_rev, &[]).unwrap();
        let by_path: std::collections::BTreeMap<_, _> = diff
            .files
            .iter()
            .map(|f| (f.rel_path.as_str(), f))
            .collect();

        assert!(
            by_path["add_reg.txt"]
                .patch
                .contains("new file mode 100644")
        );
        assert!(
            by_path["add_script.sh"]
                .patch
                .contains("new file mode 100755")
        );
        assert!(
            by_path["add_priv.txt"]
                .patch
                .contains("new file mode 100644")
        );
        assert!(
            by_path["del_reg.txt"]
                .patch
                .contains("deleted file mode 100644")
        );
        assert!(
            by_path["del_priv.txt"]
                .patch
                .contains("deleted file mode 100644")
        );
        assert!(by_path["chmod_only.sh"].patch.contains("old mode 100644"));
        assert!(by_path["chmod_only.sh"].patch.contains("new mode 100755"));
        assert!(
            by_path["chmod_priv_exec.sh"]
                .patch
                .contains("old mode 100644")
        );
        assert!(
            by_path["chmod_priv_exec.sh"]
                .patch
                .contains("new mode 100755")
        );
        assert!(
            by_path["chmod_and_edit.sh"]
                .patch
                .contains("old mode 100755")
        );
        assert!(
            by_path["chmod_and_edit.sh"]
                .patch
                .contains("new mode 100644")
        );
        assert_eq!(
            by_path["chmod_nonexec.txt"].change,
            DiffChangeKind::ModeChanged
        );
        assert_eq!(by_path["chmod_nonexec.txt"].old_mode, Some(0o644));
        assert_eq!(by_path["chmod_nonexec.txt"].new_mode, Some(0o600));
        assert!(by_path["chmod_nonexec.txt"].patch.is_empty());
        assert!(
            by_path["old_link"]
                .patch
                .contains("deleted file mode 120000")
        );
        assert!(by_path["new_link"].patch.contains("new file mode 120000"));

        // Verify applying every regular-file patch individually AND together in a real git repo!
        let repo = tmp.path().join(format!(
            "git_apply_modes_{}",
            to_rev.trim_start_matches('@').replace(':', "_")
        ));
        init_hermetic_git_repo(&repo);

        fs::write(repo.join("del_reg.txt"), b"remove me\n").unwrap();
        fs::set_permissions(repo.join("del_reg.txt"), fs::Permissions::from_mode(0o644)).unwrap();

        fs::write(repo.join("del_priv.txt"), b"secret remove\n").unwrap();
        fs::set_permissions(repo.join("del_priv.txt"), fs::Permissions::from_mode(0o600)).unwrap();

        fs::write(repo.join("chmod_only.sh"), b"#!/bin/sh\necho ok\n").unwrap();
        fs::set_permissions(
            repo.join("chmod_only.sh"),
            fs::Permissions::from_mode(0o644),
        )
        .unwrap();

        fs::write(repo.join("chmod_priv_exec.sh"), b"#!/bin/sh\necho priv\n").unwrap();
        fs::set_permissions(
            repo.join("chmod_priv_exec.sh"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();

        fs::write(repo.join("chmod_and_edit.sh"), b"#!/bin/sh\necho v1\n").unwrap();
        fs::set_permissions(
            repo.join("chmod_and_edit.sh"),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        fs::write(repo.join("chmod_nonexec.txt"), b"stay non-exec\n").unwrap();
        fs::set_permissions(
            repo.join("chmod_nonexec.txt"),
            fs::Permissions::from_mode(0o644),
        )
        .unwrap();

        symlink("old_target", repo.join("old_link")).unwrap();

        let mut combined_patch = String::new();
        for name in [
            "add_reg.txt",
            "add_script.sh",
            "add_priv.txt",
            "chmod_and_edit.sh",
            "chmod_nonexec.txt",
            "chmod_only.sh",
            "chmod_priv_exec.sh",
            "del_priv.txt",
            "del_reg.txt",
            "new_link",
            "old_link",
        ] {
            combined_patch.push_str(&by_path[name].patch);
        }

        let out = run_git_apply(&repo, &combined_patch);
        assert!(
            out.stderr.is_empty(),
            "unexpected git apply warnings: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(fs::symlink_metadata(repo.join("old_link")).is_err());
        assert_eq!(
            fs::read_link(repo.join("new_link")).unwrap(),
            Path::new("new_target")
        );

        let add_reg_meta = fs::symlink_metadata(repo.join("add_reg.txt")).unwrap();
        assert!(
            add_reg_meta.file_type().is_file(),
            "expected regular file, not directory"
        );
        assert_eq!(add_reg_meta.mode() & 0o7777, 0o644);
        assert_eq!(fs::read(repo.join("add_reg.txt")).unwrap(), b"new\n");

        let add_script_meta = fs::symlink_metadata(repo.join("add_script.sh")).unwrap();
        assert!(add_script_meta.file_type().is_file());
        assert_eq!(add_script_meta.mode() & 0o7777, 0o755);
        assert_eq!(
            fs::read(repo.join("add_script.sh")).unwrap(),
            b"#!/bin/sh\necho run\n"
        );

        let add_priv_meta = fs::symlink_metadata(repo.join("add_priv.txt")).unwrap();
        assert!(add_priv_meta.file_type().is_file());
        assert_eq!(add_priv_meta.mode() & 0o7777, 0o644);
        assert_eq!(fs::read(repo.join("add_priv.txt")).unwrap(), b"private\n");

        assert!(!repo.join("del_reg.txt").exists());
        assert!(!repo.join("del_priv.txt").exists());

        let chmod_only_meta = fs::symlink_metadata(repo.join("chmod_only.sh")).unwrap();
        assert!(chmod_only_meta.file_type().is_file());
        assert_eq!(chmod_only_meta.mode() & 0o7777, 0o755);
        assert_eq!(
            fs::read(repo.join("chmod_only.sh")).unwrap(),
            b"#!/bin/sh\necho ok\n"
        );

        let chmod_priv_meta = fs::symlink_metadata(repo.join("chmod_priv_exec.sh")).unwrap();
        assert!(chmod_priv_meta.file_type().is_file());
        assert_ne!(chmod_priv_meta.mode() & 0o100, 0);

        let chmod_edit_meta = fs::symlink_metadata(repo.join("chmod_and_edit.sh")).unwrap();
        assert!(chmod_edit_meta.file_type().is_file());
        assert_eq!(chmod_edit_meta.mode() & 0o7777, 0o644);
        assert_eq!(
            fs::read(repo.join("chmod_and_edit.sh")).unwrap(),
            b"#!/bin/sh\necho v2\n"
        );
    }
}

#[test]
fn diff_preserves_line_endings_and_trailing_newline_markers_under_git_apply() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    let modified_cases: &[(&str, &[u8], &[u8])] = &[
        ("add_lf.txt", b"line", b"line\n"),
        ("drop_lf.txt", b"line\n", b"line"),
        ("lf_to_crlf.txt", b"first\nsecond\n", b"first\r\nsecond\r\n"),
        ("body_drop_lf.txt", b"old\n", b"new"),
        ("body_keep_lf.txt", b"old\n", b"new\n"),
        ("ctx_no_lf.txt", b"top\nmid\ntail", b"TOP\nmid\ntail"),
        ("both_no_lf.txt", b"alpha\nold_tail", b"alpha\nnew_tail"),
        ("empty_to_no_lf.txt", b"", b"born"),
        ("no_lf_to_empty.txt", b"vanish", b""),
    ];

    for &(name, before, _) in modified_cases {
        fs::write(lower.join(name), before).unwrap();
    }
    fs::write(lower.join("del_no_lf.txt"), b"bye_no_lf").unwrap();
    fs::write(lower.join("del_crlf.txt"), b"d1\r\nd2\r\n").unwrap();
    fs::write(lower.join("del_empty.txt"), b"").unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "before".into(),
            ..Default::default()
        },
    )
    .unwrap();

    let mut events = Vec::new();
    for &(name, before, after) in modified_cases {
        fs::write(lower.join(name), after).unwrap();
        cas.put_file(&lower.join(name)).unwrap();
        events.push(make_event(
            OpKind::Write,
            "main",
            name,
            None,
            file_state(before, 0o644),
            file_state(after, 0o644),
        ));
    }

    let added_cases: &[(&str, &[u8])] = &[
        ("add_no_lf.txt", b"fresh_no_lf"),
        ("add_crlf.txt", b"c1\r\nc2\r\n"),
        ("add_empty.txt", b""),
    ];
    for &(name, after) in added_cases {
        fs::write(lower.join(name), after).unwrap();
        cas.put_file(&lower.join(name)).unwrap();
        events.push(make_event(
            OpKind::Create,
            "main",
            name,
            None,
            FileState::default(),
            file_state(after, 0o644),
        ));
    }

    for &(name, before) in &[
        ("del_no_lf.txt", b"bye_no_lf" as &[u8]),
        ("del_crlf.txt", b"d1\r\nd2\r\n"),
        ("del_empty.txt", b""),
    ] {
        fs::remove_file(lower.join(name)).unwrap();
        events.push(make_event(
            OpKind::Unlink,
            "main",
            name,
            None,
            file_state(before, 0o644),
            FileState::default(),
        ));
    }

    journal.commit(events).unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "after".into(),
            ..Default::default()
        },
    )
    .unwrap();
    drop(journal);

    for to_rev in ["@cp:after", "@work"] {
        let diff = diff_revisions(&state, &lower, &main, "@cp:before", to_rev, &[]).unwrap();
        let by_path: std::collections::BTreeMap<_, _> = diff
            .files
            .iter()
            .map(|f| (f.rel_path.as_str(), f))
            .collect();

        // Explicit patch hunk assertions for Issue #17 reproduction matrix:
        assert!(
            by_path["add_lf.txt"]
                .patch
                .contains("@@ -1,1 +1,1 @@\n-line\n\\ No newline at end of file\n+line\n"),
            "unexpected patch:\n{}",
            by_path["add_lf.txt"].patch
        );
        assert!(
            by_path["drop_lf.txt"]
                .patch
                .contains("@@ -1,1 +1,1 @@\n-line\n+line\n\\ No newline at end of file\n"),
            "unexpected patch:\n{}",
            by_path["drop_lf.txt"].patch
        );
        assert!(
            by_path["lf_to_crlf.txt"]
                .patch
                .contains("@@ -1,2 +1,2 @@\n-first\n-second\n+first\r\n+second\r\n"),
            "unexpected patch:\n{}",
            by_path["lf_to_crlf.txt"].patch
        );
        assert!(
            by_path["body_drop_lf.txt"]
                .patch
                .contains("@@ -1,1 +1,1 @@\n-old\n+new\n\\ No newline at end of file\n"),
            "unexpected patch:\n{}",
            by_path["body_drop_lf.txt"].patch
        );
        assert!(
            by_path["body_keep_lf.txt"]
                .patch
                .contains("@@ -1,1 +1,1 @@\n-old\n+new\n"),
            "unexpected patch:\n{}",
            by_path["body_keep_lf.txt"].patch
        );
        assert!(
            !by_path["body_keep_lf.txt"]
                .patch
                .contains("\\ No newline at end of file")
        );
        assert_ne!(
            by_path["body_drop_lf.txt"]
                .patch
                .lines()
                .skip(3)
                .collect::<Vec<_>>(),
            by_path["body_keep_lf.txt"]
                .patch
                .lines()
                .skip(3)
                .collect::<Vec<_>>()
        );
        assert!(
            by_path["ctx_no_lf.txt"]
                .patch
                .contains(" tail\n\\ No newline at end of file\n"),
            "unexpected patch:\n{}",
            by_path["ctx_no_lf.txt"].patch
        );

        // Apply each file's patch individually in an isolated temporary git repository AND apply unified_text as a whole!
        for &(name, before, after) in modified_cases {
            let single_repo = tmp.path().join(format!(
                "single_{}_{}",
                to_rev.trim_start_matches('@').replace(':', "_"),
                name
            ));
            init_hermetic_git_repo(&single_repo);
            fs::write(single_repo.join(name), before).unwrap();
            run_git_apply(&single_repo, &by_path[name].patch);
            assert_eq!(
                fs::read(single_repo.join(name)).unwrap(),
                after,
                "byte mismatch after git apply for {name} ({to_rev})"
            );
        }

        let full_repo = tmp.path().join(format!(
            "full_eol_{}",
            to_rev.trim_start_matches('@').replace(':', "_")
        ));
        init_hermetic_git_repo(&full_repo);
        for &(name, before, _) in modified_cases {
            fs::write(full_repo.join(name), before).unwrap();
        }
        fs::write(full_repo.join("del_no_lf.txt"), b"bye_no_lf").unwrap();
        fs::write(full_repo.join("del_crlf.txt"), b"d1\r\nd2\r\n").unwrap();
        fs::write(full_repo.join("del_empty.txt"), b"").unwrap();

        run_git_apply(&full_repo, &diff.unified_text);

        for &(name, _, after) in modified_cases {
            assert_eq!(
                fs::read(full_repo.join(name)).unwrap(),
                after,
                "full unified_text byte mismatch for {name}"
            );
        }
        assert_eq!(
            fs::read(full_repo.join("body_drop_lf.txt")).unwrap(),
            b"new"
        );
        for &(name, after) in added_cases {
            let meta = fs::symlink_metadata(full_repo.join(name)).unwrap();
            assert!(meta.file_type().is_file());
            assert_eq!(fs::read(full_repo.join(name)).unwrap(), after);
        }
        assert!(!full_repo.join("del_no_lf.txt").exists());
        assert!(!full_repo.join("del_crlf.txt").exists());
        assert!(!full_repo.join("del_empty.txt").exists());
    }
}

#[cfg(unix)]
#[test]
fn diff_symlinks_and_type_changes_apply_cleanly_with_git_apply() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("sub")).unwrap();
    fs::create_dir_all(lower.join("dir_to_file")).unwrap();

    // Target files so symlink target resolution (`fs::read`) can also be verified end-to-end.
    fs::write(lower.join("old_doc.txt"), b"old resolved target\n").unwrap();
    fs::write(lower.join("target_doc.txt"), b"new resolved target\n").unwrap();

    // Baseline symlinks (modify, delete, trailing-newline target, multi-line target).
    symlink("old_doc.txt", lower.join("mod_link")).unwrap();
    symlink("old_doc.txt", lower.join("del_link")).unwrap();
    symlink("old_nl_target\n", lower.join("nl_link")).unwrap();
    symlink("dir_line1\nold_line2", lower.join("multi_link")).unwrap();

    // Baseline entries for TypeChanged transitions:
    // - File (0644 non-empty, 0755 executable, 0644 empty) -> Symlink
    // - Symlink -> File (0644 non-empty, 0755 executable, 0644 empty)
    // - Dir -> File and File -> Dir
    fs::write(lower.join("file_to_sym"), b"was regular\n").unwrap();
    fs::set_permissions(lower.join("file_to_sym"), fs::Permissions::from_mode(0o644)).unwrap();

    fs::write(lower.join("exec_to_sym"), b"#!/bin/sh\necho old\n").unwrap();
    fs::set_permissions(lower.join("exec_to_sym"), fs::Permissions::from_mode(0o755)).unwrap();

    fs::write(lower.join("empty_to_sym"), b"").unwrap();
    fs::set_permissions(
        lower.join("empty_to_sym"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    symlink("old_doc.txt", lower.join("sym_to_file")).unwrap();
    symlink("old_doc.txt", lower.join("sym_to_exec")).unwrap();
    symlink("old_doc.txt", lower.join("sym_to_empty")).unwrap();

    fs::write(lower.join("dir_to_file/child.txt"), b"old dir child\n").unwrap();
    fs::write(lower.join("file_to_dir"), b"was file\n").unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "before".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Apply filesystem mutations for `@work` and commit matching journal events for `@cp:after`.
    symlink("target_doc.txt", lower.join("add_link")).unwrap();
    symlink("../target_doc.txt", lower.join("sub/nested_link")).unwrap();

    fs::remove_file(lower.join("mod_link")).unwrap();
    symlink("target_doc.txt", lower.join("mod_link")).unwrap();

    fs::remove_file(lower.join("del_link")).unwrap();

    fs::remove_file(lower.join("nl_link")).unwrap();
    symlink("new_nl_target\n", lower.join("nl_link")).unwrap();

    fs::remove_file(lower.join("multi_link")).unwrap();
    symlink("dir_line1\nnew_line2", lower.join("multi_link")).unwrap();

    fs::remove_file(lower.join("file_to_sym")).unwrap();
    symlink("target_doc.txt", lower.join("file_to_sym")).unwrap();

    fs::remove_file(lower.join("exec_to_sym")).unwrap();
    symlink("target_doc.txt", lower.join("exec_to_sym")).unwrap();

    fs::remove_file(lower.join("empty_to_sym")).unwrap();
    symlink("target_doc.txt", lower.join("empty_to_sym")).unwrap();

    fs::remove_file(lower.join("sym_to_file")).unwrap();
    fs::write(lower.join("sym_to_file"), b"now regular\n").unwrap();
    fs::set_permissions(lower.join("sym_to_file"), fs::Permissions::from_mode(0o644)).unwrap();

    fs::remove_file(lower.join("sym_to_exec")).unwrap();
    fs::write(lower.join("sym_to_exec"), b"#!/bin/sh\necho new\n").unwrap();
    fs::set_permissions(lower.join("sym_to_exec"), fs::Permissions::from_mode(0o755)).unwrap();

    fs::remove_file(lower.join("sym_to_empty")).unwrap();
    fs::write(lower.join("sym_to_empty"), b"").unwrap();
    fs::set_permissions(
        lower.join("sym_to_empty"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::remove_dir_all(lower.join("dir_to_file")).unwrap();
    fs::write(lower.join("dir_to_file"), b"replaced dir\n").unwrap();
    fs::set_permissions(lower.join("dir_to_file"), fs::Permissions::from_mode(0o644)).unwrap();

    fs::remove_file(lower.join("file_to_dir")).unwrap();
    fs::create_dir_all(lower.join("file_to_dir")).unwrap();
    fs::write(lower.join("file_to_dir/child.txt"), b"new dir child\n").unwrap();

    for sym_target in [
        b"target_doc.txt".as_slice(),
        b"../target_doc.txt".as_slice(),
        b"new_nl_target\n".as_slice(),
        b"dir_line1\nnew_line2".as_slice(),
    ] {
        cas.put_bytes(sym_target).unwrap();
    }
    for reg in [
        "sym_to_file",
        "sym_to_exec",
        "sym_to_empty",
        "dir_to_file",
        "file_to_dir/child.txt",
    ] {
        cas.put_file(&lower.join(reg)).unwrap();
    }

    journal
        .commit(vec![
            make_event(
                OpKind::Symlink,
                "main",
                "add_link",
                None,
                FileState::default(),
                sym_state(b"target_doc.txt"),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "sub/nested_link",
                None,
                FileState::default(),
                sym_state(b"../target_doc.txt"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "mod_link",
                None,
                sym_state(b"old_doc.txt"),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "mod_link",
                None,
                FileState::default(),
                sym_state(b"target_doc.txt"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "del_link",
                None,
                sym_state(b"old_doc.txt"),
                FileState::default(),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "nl_link",
                None,
                sym_state(b"old_nl_target\n"),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "nl_link",
                None,
                FileState::default(),
                sym_state(b"new_nl_target\n"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "multi_link",
                None,
                sym_state(b"dir_line1\nold_line2"),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "multi_link",
                None,
                FileState::default(),
                sym_state(b"dir_line1\nnew_line2"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "file_to_sym",
                None,
                file_state(b"was regular\n", 0o644),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "file_to_sym",
                None,
                FileState::default(),
                sym_state(b"target_doc.txt"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "exec_to_sym",
                None,
                file_state(b"#!/bin/sh\necho old\n", 0o755),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "exec_to_sym",
                None,
                FileState::default(),
                sym_state(b"target_doc.txt"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "empty_to_sym",
                None,
                file_state(b"", 0o644),
                FileState::default(),
            ),
            make_event(
                OpKind::Symlink,
                "main",
                "empty_to_sym",
                None,
                FileState::default(),
                sym_state(b"target_doc.txt"),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "sym_to_file",
                None,
                sym_state(b"old_doc.txt"),
                FileState::default(),
            ),
            make_event(
                OpKind::Create,
                "main",
                "sym_to_file",
                None,
                FileState::default(),
                file_state(b"now regular\n", 0o644),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "sym_to_exec",
                None,
                sym_state(b"old_doc.txt"),
                FileState::default(),
            ),
            make_event(
                OpKind::Create,
                "main",
                "sym_to_exec",
                None,
                FileState::default(),
                file_state(b"#!/bin/sh\necho new\n", 0o755),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "sym_to_empty",
                None,
                sym_state(b"old_doc.txt"),
                FileState::default(),
            ),
            make_event(
                OpKind::Create,
                "main",
                "sym_to_empty",
                None,
                FileState::default(),
                file_state(b"", 0o644),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "dir_to_file/child.txt",
                None,
                file_state(b"old dir child\n", 0o644),
                FileState::default(),
            ),
            make_event(
                OpKind::Rmdir,
                "main",
                "dir_to_file",
                None,
                dir_state(0o755),
                FileState::default(),
            ),
            make_event(
                OpKind::Create,
                "main",
                "dir_to_file",
                None,
                FileState::default(),
                file_state(b"replaced dir\n", 0o644),
            ),
            make_event(
                OpKind::Unlink,
                "main",
                "file_to_dir",
                None,
                file_state(b"was file\n", 0o644),
                FileState::default(),
            ),
            make_event(
                OpKind::Mkdir,
                "main",
                "file_to_dir",
                None,
                FileState::default(),
                dir_state(0o755),
            ),
            make_event(
                OpKind::Create,
                "main",
                "file_to_dir/child.txt",
                None,
                FileState::default(),
                file_state(b"new dir child\n", 0o644),
            ),
        ])
        .unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "after".into(),
            ..Default::default()
        },
    )
    .unwrap();
    drop(journal);

    let seed_before_tree = |repo: &Path| {
        fs::create_dir_all(repo.join("sub")).unwrap();
        fs::create_dir_all(repo.join("dir_to_file")).unwrap();
        fs::write(repo.join("old_doc.txt"), b"old resolved target\n").unwrap();
        fs::write(repo.join("target_doc.txt"), b"new resolved target\n").unwrap();

        symlink("old_doc.txt", repo.join("mod_link")).unwrap();
        symlink("old_doc.txt", repo.join("del_link")).unwrap();
        symlink("old_nl_target\n", repo.join("nl_link")).unwrap();
        symlink("dir_line1\nold_line2", repo.join("multi_link")).unwrap();

        fs::write(repo.join("file_to_sym"), b"was regular\n").unwrap();
        fs::set_permissions(repo.join("file_to_sym"), fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(repo.join("exec_to_sym"), b"#!/bin/sh\necho old\n").unwrap();
        fs::set_permissions(repo.join("exec_to_sym"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(repo.join("empty_to_sym"), b"").unwrap();

        symlink("old_doc.txt", repo.join("sym_to_file")).unwrap();
        symlink("old_doc.txt", repo.join("sym_to_exec")).unwrap();
        symlink("old_doc.txt", repo.join("sym_to_empty")).unwrap();

        fs::write(repo.join("dir_to_file/child.txt"), b"old dir child\n").unwrap();
        fs::write(repo.join("file_to_dir"), b"was file\n").unwrap();
    };

    for to_rev in ["@cp:after", "@work"] {
        let rev_tag = to_rev.trim_start_matches('@').replace(':', "_");
        let diff = diff_revisions(&state, &lower, &main, "@cp:before", to_rev, &[]).unwrap();
        assert!(!diff.unified_text.contains("symlink -> "));
        assert!(!diff.unified_text.contains("old kind "));
        assert!(!diff.unified_text.contains("new kind "));

        let by_path: std::collections::BTreeMap<_, _> = diff
            .files
            .iter()
            .map(|f| (f.rel_path.as_str(), f))
            .collect();

        // Check structured TypeChanged metadata + JSON representation.
        for (path, old_k, new_k, old_m, new_m) in [
            (
                "file_to_sym",
                FileKind::File,
                FileKind::Symlink,
                0o644,
                0o777,
            ),
            (
                "exec_to_sym",
                FileKind::File,
                FileKind::Symlink,
                0o755,
                0o777,
            ),
            (
                "empty_to_sym",
                FileKind::File,
                FileKind::Symlink,
                0o644,
                0o777,
            ),
            (
                "sym_to_file",
                FileKind::Symlink,
                FileKind::File,
                0o777,
                0o644,
            ),
            (
                "sym_to_exec",
                FileKind::Symlink,
                FileKind::File,
                0o777,
                0o755,
            ),
            (
                "sym_to_empty",
                FileKind::Symlink,
                FileKind::File,
                0o777,
                0o644,
            ),
            ("dir_to_file", FileKind::Dir, FileKind::File, 0o755, 0o644),
            ("file_to_dir", FileKind::File, FileKind::Dir, 0o644, 0o755),
        ] {
            let fd = by_path[path];
            assert_eq!(fd.change, DiffChangeKind::TypeChanged, "path={path}");
            assert_eq!(fd.old_kind, Some(old_k), "path={path}");
            assert_eq!(fd.new_kind, Some(new_k), "path={path}");
            assert_eq!(fd.old_mode, Some(old_m), "path={path}");
            assert_eq!(fd.new_mode, Some(new_m), "path={path}");
            let json_val = serde_json::to_value(fd).unwrap();
            assert_eq!(json_val["change"], "TypeChanged");
            assert_eq!(json_val["rel_path"], path);
        }

        // 1. Apply each individual `files[i].patch` one by one in a separate git repository!
        let single_repo = tmp.path().join(format!("single_sym_{rev_tag}"));
        init_hermetic_git_repo(&single_repo);
        seed_before_tree(&single_repo);
        for path in [
            "add_link",
            "sub/nested_link",
            "mod_link",
            "del_link",
            "nl_link",
            "multi_link",
            "file_to_sym",
            "exec_to_sym",
            "empty_to_sym",
            "sym_to_file",
            "sym_to_exec",
            "sym_to_empty",
            "dir_to_file/child.txt",
            "dir_to_file",
            "file_to_dir",
            "file_to_dir/child.txt",
        ] {
            let out = run_git_apply(&single_repo, &by_path[path].patch);
            assert!(
                out.stderr.is_empty(),
                "warnings on {path}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }

        // 2. Apply the full combined `diff.unified_text` in a temporary git repository and assert every entry!
        let full_repo = tmp.path().join(format!("full_sym_{rev_tag}"));
        init_hermetic_git_repo(&full_repo);
        seed_before_tree(&full_repo);
        let out = run_git_apply(&full_repo, &diff.unified_text);
        assert!(
            out.stderr.is_empty(),
            "unexpected git apply warnings: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        assert_eq!(
            fs::read_link(full_repo.join("add_link")).unwrap(),
            Path::new("target_doc.txt")
        );
        assert_eq!(
            fs::read(full_repo.join("add_link")).unwrap(),
            b"new resolved target\n"
        );
        assert_eq!(
            fs::read_link(full_repo.join("sub/nested_link")).unwrap(),
            Path::new("../target_doc.txt")
        );
        assert_eq!(
            fs::read(full_repo.join("sub/nested_link")).unwrap(),
            b"new resolved target\n"
        );
        assert_eq!(
            fs::read_link(full_repo.join("mod_link")).unwrap(),
            Path::new("target_doc.txt")
        );
        assert_eq!(
            fs::read(full_repo.join("mod_link")).unwrap(),
            b"new resolved target\n"
        );
        assert!(fs::symlink_metadata(full_repo.join("del_link")).is_err());

        assert_eq!(
            fs::read_link(full_repo.join("nl_link")).unwrap(),
            Path::new("new_nl_target\n")
        );
        assert_eq!(
            fs::read_link(full_repo.join("multi_link")).unwrap(),
            Path::new("dir_line1\nnew_line2")
        );

        for sym_name in ["file_to_sym", "exec_to_sym", "empty_to_sym"] {
            let meta = fs::symlink_metadata(full_repo.join(sym_name)).unwrap();
            assert!(meta.file_type().is_symlink(), "{sym_name} must be symlink");
            assert_eq!(
                fs::read_link(full_repo.join(sym_name)).unwrap(),
                Path::new("target_doc.txt")
            );
            assert_eq!(
                fs::read(full_repo.join(sym_name)).unwrap(),
                b"new resolved target\n"
            );
        }

        let m_s2f = fs::symlink_metadata(full_repo.join("sym_to_file")).unwrap();
        assert!(m_s2f.file_type().is_file());
        assert_eq!(m_s2f.mode() & 0o7777, 0o644);
        assert_eq!(
            fs::read(full_repo.join("sym_to_file")).unwrap(),
            b"now regular\n"
        );

        let m_s2e = fs::symlink_metadata(full_repo.join("sym_to_exec")).unwrap();
        assert!(m_s2e.file_type().is_file());
        assert_eq!(m_s2e.mode() & 0o7777, 0o755);
        assert_eq!(
            fs::read(full_repo.join("sym_to_exec")).unwrap(),
            b"#!/bin/sh\necho new\n"
        );

        let m_s2empty = fs::symlink_metadata(full_repo.join("sym_to_empty")).unwrap();
        assert!(m_s2empty.file_type().is_file());
        assert_eq!(m_s2empty.mode() & 0o7777, 0o644);
        assert_eq!(fs::read(full_repo.join("sym_to_empty")).unwrap(), b"");

        let m_d2f = fs::symlink_metadata(full_repo.join("dir_to_file")).unwrap();
        assert!(m_d2f.file_type().is_file());
        assert_eq!(
            fs::read(full_repo.join("dir_to_file")).unwrap(),
            b"replaced dir\n"
        );

        let m_f2d = fs::symlink_metadata(full_repo.join("file_to_dir/child.txt")).unwrap();
        assert!(m_f2d.file_type().is_file());
        assert_eq!(
            fs::read(full_repo.join("file_to_dir/child.txt")).unwrap(),
            b"new dir child\n"
        );
    }
}

#[cfg(unix)]
#[test]
fn diff_special_and_tab_paths_quote_headers_and_apply_cleanly_with_git_apply() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    let (mut journal, _) = Journal::open(&state).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &main)
        .unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "s0".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Cover all Issue #21 path categories (quoted and unquoted):
    // (rel_path, expects_c_quoted_header)
    let file_cases: &[(&str, bool)] = &[
        ("notes\tv2.txt", true),
        ("dir\t1/nested\tv2.txt", true),
        ("中文\t测试.txt", true),
        ("trailing_tab.txt\t", true),
        ("\tleading_tab.txt", true),
        ("quote\"file.txt", true),
        ("quote\"and\ttab.txt", true),
        ("multi\nline.txt", true),
        ("ctrl_\x01_\x07_\x08_\x0b_\x0c_\r_\x1f_\x7f.txt", true),
        ("hello world.txt", false),
        ("  leading_space.txt", false),
        ("trailing_space.txt  ", false),
        ("   ", false),
        ("中文目录/测试文件.txt", false),
        ("dir,1/file,2.rs", false),
        ("-leading-dash.txt", false),
    ];

    // Stage 1: Add all special-path files, plus a TAB-named symlink and a TAB-named File->Symlink target.
    let mut add_events = Vec::new();
    for (idx, &(rel, _)) in file_cases.iter().enumerate() {
        let abs = lower.join(rel);
        if let Some(parent) = abs.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let body = format!("v1-content-{idx}\n");
        fs::write(&abs, body.as_bytes()).unwrap();
        cas.put_file(&abs).unwrap();
        add_events.push(make_event(
            OpKind::Create,
            "main",
            rel,
            None,
            FileState::default(),
            file_state(body.as_bytes(), 0o644),
        ));
    }
    symlink("notes\tv2.txt", lower.join("sym\tlink")).unwrap();
    cas.put_bytes(b"notes\tv2.txt").unwrap();
    add_events.push(make_event(
        OpKind::Symlink,
        "main",
        "sym\tlink",
        None,
        FileState::default(),
        sym_state(b"notes\tv2.txt"),
    ));
    fs::write(lower.join("type\tchange"), b"regular-v1\n").unwrap();
    cas.put_file(&lower.join("type\tchange")).unwrap();
    add_events.push(make_event(
        OpKind::Create,
        "main",
        "type\tchange",
        None,
        FileState::default(),
        file_state(b"regular-v1\n", 0o644),
    ));

    journal.commit(add_events).unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "s1".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Stage 2: Modify all special-path files, retarget `sym\tlink`, and TypeChange `type\tchange` -> symlink.
    let mut mod_events = Vec::new();
    for (idx, &(rel, _)) in file_cases.iter().enumerate() {
        let abs = lower.join(rel);
        let old_body = format!("v1-content-{idx}\n");
        let new_body = format!("v2-updated-{idx}\n");
        fs::write(&abs, new_body.as_bytes()).unwrap();
        cas.put_file(&abs).unwrap();
        mod_events.push(make_event(
            OpKind::Write,
            "main",
            rel,
            None,
            file_state(old_body.as_bytes(), 0o644),
            file_state(new_body.as_bytes(), 0o644),
        ));
    }
    fs::remove_file(lower.join("sym\tlink")).unwrap();
    symlink("中文\t测试.txt", lower.join("sym\tlink")).unwrap();
    cas.put_bytes("中文\t测试.txt".as_bytes()).unwrap();
    mod_events.push(make_event(
        OpKind::Unlink,
        "main",
        "sym\tlink",
        None,
        sym_state(b"notes\tv2.txt"),
        FileState::default(),
    ));
    mod_events.push(make_event(
        OpKind::Symlink,
        "main",
        "sym\tlink",
        None,
        FileState::default(),
        sym_state("中文\t测试.txt".as_bytes()),
    ));

    fs::remove_file(lower.join("type\tchange")).unwrap();
    symlink("notes\tv2.txt", lower.join("type\tchange")).unwrap();
    mod_events.push(make_event(
        OpKind::Unlink,
        "main",
        "type\tchange",
        None,
        file_state(b"regular-v1\n", 0o644),
        FileState::default(),
    ));
    mod_events.push(make_event(
        OpKind::Symlink,
        "main",
        "type\tchange",
        None,
        FileState::default(),
        sym_state(b"notes\tv2.txt"),
    ));

    journal.commit(mod_events).unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "s2".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Stage 3: Delete all special-path entries in both `@cp:s3` and `@work`.
    let mut del_events = Vec::new();
    for (idx, &(rel, _)) in file_cases.iter().enumerate() {
        let old_body = format!("v2-updated-{idx}\n");
        fs::remove_file(lower.join(rel)).unwrap();
        del_events.push(make_event(
            OpKind::Unlink,
            "main",
            rel,
            None,
            file_state(old_body.as_bytes(), 0o644),
            FileState::default(),
        ));
    }
    fs::remove_file(lower.join("sym\tlink")).unwrap();
    del_events.push(make_event(
        OpKind::Unlink,
        "main",
        "sym\tlink",
        None,
        sym_state("中文\t测试.txt".as_bytes()),
        FileState::default(),
    ));
    fs::remove_file(lower.join("type\tchange")).unwrap();
    del_events.push(make_event(
        OpKind::Unlink,
        "main",
        "type\tchange",
        None,
        sym_state(b"notes\tv2.txt"),
        FileState::default(),
    ));

    journal.commit(del_events).unwrap();
    create_checkpoint_with_journal(
        &mut journal,
        &main,
        &CheckpointOptions {
            name: "s3".into(),
            ..Default::default()
        },
    )
    .unwrap();
    drop(journal);

    // Verify Stage 0 -> Stage 1 (Added): headers, raw JSON `rel_path`, individual patches, and full patch!
    let diff_add = diff_revisions(&state, &lower, &main, "@cp:s0", "@cp:s1", &[]).unwrap();
    let by_path: std::collections::BTreeMap<_, _> = diff_add
        .files
        .iter()
        .map(|f| (f.rel_path.as_str(), f))
        .collect();
    let json_val = serde_json::to_value(&diff_add).unwrap();
    let json_paths: Vec<&str> = json_val["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["rel_path"].as_str().unwrap())
        .collect();

    for &(rel, expects_quoted) in file_cases {
        let fd = by_path[rel];
        assert_eq!(fd.rel_path.as_str(), rel, "rel_path must stay raw");
        assert!(json_paths.contains(&rel), "JSON rel_path must stay raw");
        assert!(fd.patch.contains("--- /dev/null\n"));
        let first_line = fd.patch.lines().next().unwrap();
        if expects_quoted {
            assert!(
                first_line.starts_with("diff --git \"a/") && first_line.ends_with('"'),
                "expected C-quoted diff --git header for {rel:?}, got: {first_line}"
            );
            assert!(
                fd.patch.contains("\n+++ \"b/"),
                "expected C-quoted +++ header for {rel:?}, got:\n{}",
                fd.patch
            );
        } else {
            assert_eq!(
                first_line,
                format!("diff --git a/{rel} b/{rel}"),
                "unexpected quoting on {rel:?}"
            );
            assert!(fd.patch.contains(&format!("\n+++ b/{rel}\n")));
        }
    }

    let single_repo = tmp.path().join("single_special_add");
    init_hermetic_git_repo(&single_repo);
    for (idx, &(rel, _)) in file_cases.iter().enumerate() {
        run_git_apply(&single_repo, &by_path[rel].patch);
        assert_eq!(
            fs::read(single_repo.join(rel)).unwrap(),
            format!("v1-content-{idx}\n").as_bytes()
        );
    }

    let apply_repo = tmp.path().join("special_paths_repo");
    init_hermetic_git_repo(&apply_repo);
    run_git_apply(&apply_repo, &diff_add.unified_text);

    // Confirm `notes\tv2.txt` was NOT truncated to `notes`!
    assert!(!apply_repo.join("notes").exists());
    for (idx, &(rel, _)) in file_cases.iter().enumerate() {
        assert_eq!(
            fs::read(apply_repo.join(rel)).unwrap(),
            format!("v1-content-{idx}\n").as_bytes()
        );
    }
    assert_eq!(
        fs::read_link(apply_repo.join("sym\tlink")).unwrap(),
        Path::new("notes\tv2.txt")
    );
    assert_eq!(
        fs::read(apply_repo.join("sym\tlink")).unwrap(),
        b"v1-content-0\n"
    );

    // Verify Stage 1 -> Stage 2 (Modified + Symlink retarget + TypeChanged)
    let diff_mod = diff_revisions(&state, &lower, &main, "@cp:s1", "@cp:s2", &[]).unwrap();
    run_git_apply(&apply_repo, &diff_mod.unified_text);
    assert!(!apply_repo.join("notes").exists());
    for (idx, &(rel, _)) in file_cases.iter().enumerate() {
        assert_eq!(
            fs::read(apply_repo.join(rel)).unwrap(),
            format!("v2-updated-{idx}\n").as_bytes()
        );
    }
    assert_eq!(
        fs::read_link(apply_repo.join("sym\tlink")).unwrap(),
        Path::new("中文\t测试.txt")
    );
    assert!(
        fs::symlink_metadata(apply_repo.join("type\tchange"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        fs::read_link(apply_repo.join("type\tchange")).unwrap(),
        Path::new("notes\tv2.txt")
    );

    // Verify Stage 2 -> Stage 3 (`@cp:s3` CAS and `@work` WorkDir) produce identical delete patches and apply cleanly!
    let diff_del_cas = diff_revisions(&state, &lower, &main, "@cp:s2", "@cp:s3", &[]).unwrap();
    let diff_del_work = diff_revisions(&state, &lower, &main, "@cp:s2", "@work", &[]).unwrap();
    assert_eq!(diff_del_cas.unified_text, diff_del_work.unified_text);
    run_git_apply(&apply_repo, &diff_del_work.unified_text);
    for &(rel, _) in file_cases {
        assert!(
            fs::symlink_metadata(apply_repo.join(rel)).is_err(),
            "expected deleted: {rel:?}"
        );
    }
    assert!(fs::symlink_metadata(apply_repo.join("sym\tlink")).is_err());
    assert!(fs::symlink_metadata(apply_repo.join("type\tchange")).is_err());

    // Note: `RelPath::new` intentionally rejects `\` for cross-platform Windows path portability,
    // while `version.rs`'s C-quoting helper escapes `\` -> `\\` (unit-tested in `version::tests`).
    // Verify here that Git applies `"a/back\\slash.txt"` / `"b/back\\slash.txt"` cleanly on Linux.
    assert!(RelPath::new(r"back\slash.txt").is_err());
    let backslash_patch = concat!(
        "diff --git \"a/back\\\\slash.txt\" \"b/back\\\\slash.txt\"\n",
        "new file mode 100644\n",
        "--- /dev/null\n",
        "+++ \"b/back\\\\slash.txt\"\n",
        "@@ -0,0 +1,1 @@\n",
        "+backslash-ok\n",
    );
    run_git_apply(&apply_repo, backslash_patch);
    assert_eq!(
        fs::read(apply_repo.join(r"back\slash.txt")).unwrap(),
        b"backslash-ok\n"
    );
}

#[cfg(unix)]
#[test]
fn fork_branch_hardlink_cow_cas_isolation_checkpoint_divergence_and_cross_fs_fallback() {
    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("ro_dir")).unwrap();

    fs::write(lower.join("unchanged.txt"), b"unchanged-v1\n").unwrap();
    fs::set_permissions(
        lower.join("unchanged.txt"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::write(lower.join("mod_diff_len.txt"), b"short\n").unwrap();
    fs::set_permissions(
        lower.join("mod_diff_len.txt"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::write(lower.join("mod_same_len.txt"), b"AAAA1111\n").unwrap();
    fs::set_permissions(
        lower.join("mod_same_len.txt"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::write(lower.join("mod_mode_only.sh"), b"#!/bin/sh\necho v1\n").unwrap();
    fs::set_permissions(
        lower.join("mod_mode_only.sh"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    fs::write(lower.join("deleted_after_cp.txt"), b"ephemeral-v1\n").unwrap();
    fs::set_permissions(
        lower.join("deleted_after_cp.txt"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();

    fs::write(lower.join("ro_dir/nested.txt"), b"inside-0555\n").unwrap();
    fs::set_permissions(
        lower.join("ro_dir/nested.txt"),
        fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    fs::set_permissions(lower.join("ro_dir"), fs::Permissions::from_mode(0o555)).unwrap();

    symlink("unchanged.txt", lower.join("sym_ref")).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp0".into(),
                ..Default::default()
            },
        )
        .unwrap();
    }

    // 1. Fork `fast-head` from `@head` on the same filesystem:
    //    every regular file must share Unix `ino` with `lower` (`nlink == 2`),
    //    while every corresponding `cas/` object MUST have a distinct `ino` and `nlink == 1`!
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "fast-head".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let fork_head_dir = branch_work_dir(&state, &lower, &BranchId::new("fast-head"));

    for (rel, payload) in [
        ("unchanged.txt", &b"unchanged-v1\n"[..]),
        ("mod_diff_len.txt", &b"short\n"[..]),
        ("mod_same_len.txt", &b"AAAA1111\n"[..]),
        ("mod_mode_only.sh", &b"#!/bin/sh\necho v1\n"[..]),
        ("deleted_after_cp.txt", &b"ephemeral-v1\n"[..]),
        ("ro_dir/nested.txt", &b"inside-0555\n"[..]),
    ] {
        let src_meta = fs::symlink_metadata(lower.join(rel)).unwrap();
        let fork_meta = fs::symlink_metadata(fork_head_dir.join(rel)).unwrap();
        let cas_meta = fs::symlink_metadata(cas.object_path(&ContentHash::of(payload))).unwrap();

        assert_eq!(
            src_meta.ino(),
            fork_meta.ino(),
            "expected same-FS CoW hardlink for {rel}"
        );
        assert_eq!(src_meta.nlink(), 2, "expected nlink == 2 for {rel}");
        assert_eq!(fork_meta.nlink(), 2, "expected nlink == 2 for {rel}");
        assert_ne!(
            cas_meta.ino(),
            src_meta.ino(),
            "CAS object must NEVER share inode with lower/fork for {rel}"
        );
        assert_eq!(
            cas_meta.nlink(),
            1,
            "CAS object must strictly maintain nlink == 1 for {rel}"
        );
        assert_eq!(cas_meta.permissions().mode() & 0o777, 0o400);
    }

    // `ro_dir` keeps `0o555` in the fork, and symlink is materialized as a distinct symlink inode.
    assert_eq!(
        fs::symlink_metadata(fork_head_dir.join("ro_dir"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o555
    );
    let src_sym = fs::symlink_metadata(lower.join("sym_ref")).unwrap();
    let fork_sym = fs::symlink_metadata(fork_head_dir.join("sym_ref")).unwrap();
    assert!(fork_sym.file_type().is_symlink());
    assert_ne!(src_sym.ino(), fork_sym.ino());

    // 2. Forking a child branch `fast-child` from `fast-head@head` hardlinks from `forks/fast-head`
    //    (`nlink == 3` across `lower`, `fast-head`, and `fast-child`; CAS remains `nlink == 1`).
    fork_branch(
        &state,
        &lower,
        &BranchId::new("fast-head"),
        &ForkOptions {
            new_branch: "fast-child".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let fork_child_dir = branch_work_dir(&state, &lower, &BranchId::new("fast-child"));
    assert_eq!(
        fs::symlink_metadata(lower.join("unchanged.txt"))
            .unwrap()
            .ino(),
        fs::symlink_metadata(fork_child_dir.join("unchanged.txt"))
            .unwrap()
            .ino()
    );
    assert_eq!(
        fs::symlink_metadata(lower.join("unchanged.txt"))
            .unwrap()
            .nlink(),
        3
    );
    assert_eq!(
        fs::symlink_metadata(cas.object_path(&ContentHash::of(b"unchanged-v1\n")))
            .unwrap()
            .nlink(),
        1
    );

    // 3. Now advance `main` past `cp0`:
    //    - `mod_diff_len.txt` -> different size & hash
    //    - `mod_same_len.txt` -> exact same 9-byte size, different hash
    //    - `mod_mode_only.sh` -> exact same bytes/hash, mode changed 0644 -> 0755
    //    - `deleted_after_cp.txt` -> unlinked on main
    //    - `added_after_cp.txt` -> newly created on main
    //    Note: replace files in `lower` atomically via temp+rename (like staging promotion) so we don't
    //    clobber `fast-head`/`fast-child` while simulating committed writes on `main`.
    let write_atomic = |target: &Path, bytes: &[u8], mode: u32| {
        let tmp_p = target.with_extension("main-promote-tmp");
        fs::write(&tmp_p, bytes).unwrap();
        fs::set_permissions(&tmp_p, fs::Permissions::from_mode(mode)).unwrap();
        fs::rename(&tmp_p, target).unwrap();
    };
    write_atomic(&lower.join("mod_diff_len.txt"), b"much-longer-v2\n", 0o644);
    write_atomic(&lower.join("mod_same_len.txt"), b"BBBB2222\n", 0o644);
    write_atomic(
        &lower.join("mod_mode_only.sh"),
        b"#!/bin/sh\necho v1\n",
        0o755,
    );
    fs::remove_file(lower.join("deleted_after_cp.txt")).unwrap();
    write_atomic(&lower.join("added_after_cp.txt"), b"post-cp0\n", 0o644);

    cas.put_bytes(b"much-longer-v2\n").unwrap();
    cas.put_bytes(b"BBBB2222\n").unwrap();
    cas.put_bytes(b"post-cp0\n").unwrap();
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .commit(vec![
                make_event(
                    OpKind::Write,
                    "main",
                    "mod_diff_len.txt",
                    None,
                    file_state(b"short\n", 0o644),
                    file_state(b"much-longer-v2\n", 0o644),
                ),
                make_event(
                    OpKind::Write,
                    "main",
                    "mod_same_len.txt",
                    None,
                    file_state(b"AAAA1111\n", 0o644),
                    file_state(b"BBBB2222\n", 0o644),
                ),
                make_event(
                    OpKind::Chmod,
                    "main",
                    "mod_mode_only.sh",
                    None,
                    file_state(b"#!/bin/sh\necho v1\n", 0o644),
                    file_state(b"#!/bin/sh\necho v1\n", 0o755),
                ),
                make_event(
                    OpKind::Unlink,
                    "main",
                    "deleted_after_cp.txt",
                    None,
                    file_state(b"ephemeral-v1\n", 0o600),
                    FileState::default(),
                ),
                make_event(
                    OpKind::Create,
                    "main",
                    "added_after_cp.txt",
                    None,
                    FileState::default(),
                    file_state(b"post-cp0\n", 0o644),
                ),
            ])
            .unwrap();
    }

    // Fork `from-cp0` from historical `@cp:cp0`:
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "from-cp0".into(),
            source_rev: "@cp:cp0".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let fork_cp0_dir = branch_work_dir(&state, &lower, &BranchId::new("from-cp0"));

    // Unchanged files MUST still be hardlinked (`ino` matches `lower`, `nlink == 4`).
    for rel in ["unchanged.txt", "ro_dir/nested.txt"] {
        assert_eq!(
            fs::symlink_metadata(lower.join(rel)).unwrap().ino(),
            fs::symlink_metadata(fork_cp0_dir.join(rel)).unwrap().ino(),
            "unchanged file {rel} should be hardlinked when forking @cp:cp0"
        );
        assert_eq!(fs::symlink_metadata(lower.join(rel)).unwrap().nlink(), 4);
    }

    // Diverged files MUST fall back to CAS (`nlink == 1`, distinct `ino` from `lower` and `cas/`).
    for (rel, expected_bytes, expected_mode) in [
        ("mod_diff_len.txt", &b"short\n"[..], 0o644u32),
        ("mod_same_len.txt", &b"AAAA1111\n"[..], 0o644u32),
        ("mod_mode_only.sh", &b"#!/bin/sh\necho v1\n"[..], 0o644u32),
        ("deleted_after_cp.txt", &b"ephemeral-v1\n"[..], 0o600u32),
    ] {
        let cp0_meta = fs::symlink_metadata(fork_cp0_dir.join(rel)).unwrap();
        let cas_meta =
            fs::symlink_metadata(cas.object_path(&ContentHash::of(expected_bytes))).unwrap();
        assert_eq!(cp0_meta.nlink(), 1, "diverged {rel} must be private copy");
        assert_ne!(cp0_meta.ino(), cas_meta.ino());
        assert_eq!(cas_meta.nlink(), 1);
        if let Ok(main_meta) = fs::symlink_metadata(lower.join(rel)) {
            assert_ne!(cp0_meta.ino(), main_meta.ino());
        }
        assert_eq!(cp0_meta.permissions().mode() & 0o7777, expected_mode);
        assert_eq!(fs::read(fork_cp0_dir.join(rel)).unwrap(), expected_bytes);
    }
    assert!(!fork_cp0_dir.join("added_after_cp.txt").exists());
    // And `main`'s 0755 mode on `mod_mode_only.sh` was NOT reverted by forking `cp0`!
    assert_eq!(
        fs::symlink_metadata(lower.join("mod_mode_only.sh"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o755
    );

    // Make `ro_dir` writable before tempdir cleanup.
    for d in [&lower, &fork_head_dir, &fork_child_dir, &fork_cp0_dir] {
        let _ = fs::set_permissions(d.join("ro_dir"), fs::Permissions::from_mode(0o755));
    }

    // 4. Real OS cross-filesystem (`EXDEV`) fallback test when `/dev/shm` is a distinct mount.
    let target_dev = fs::metadata(tmp.path()).unwrap().dev();
    if let Ok(shm_tmp) = tempfile::TempDir::new_in("/dev/shm")
        && fs::metadata(shm_tmp.path()).unwrap().dev() != target_dev
    {
        let xdev_lower = shm_tmp.path().join("lower_shm");
        let xdev_state = tmp.path().join("state_ext4");
        fs::create_dir_all(&xdev_lower).unwrap();
        fs::write(xdev_lower.join("cross.txt"), b"cross-device-payload\n").unwrap();
        fs::set_permissions(
            xdev_lower.join("cross.txt"),
            fs::Permissions::from_mode(0o750),
        )
        .unwrap();

        let xdev_cas = CasStore::open(&xdev_state, CasConfig::default()).unwrap();
        let xdev_router = PathRouter::load(&xdev_lower).unwrap();
        {
            let (mut j, _) = Journal::open(&xdev_state).unwrap();
            j.ensure_baseline_seeded(&xdev_lower, &xdev_cas, &xdev_router, &main)
                .unwrap();
        }
        // Confirm raw `hard_link` across these two directories genuinely fails with `EXDEV`.
        let probe_dst = xdev_state.join("probe_exdev");
        let raw_err = fs::hard_link(xdev_lower.join("cross.txt"), &probe_dst).unwrap_err();
        assert_eq!(raw_err.raw_os_error(), Some(libc::EXDEV));

        fork_branch(
            &xdev_state,
            &xdev_lower,
            &main,
            &ForkOptions {
                new_branch: "xdev-fork".into(),
                source_rev: "@head".into(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();

        let xdev_fork_file = xdev_state.join("forks/xdev-fork/cross.txt");
        let xdev_meta = fs::symlink_metadata(&xdev_fork_file).unwrap();
        assert_eq!(xdev_meta.nlink(), 1);
        assert_eq!(xdev_meta.permissions().mode() & 0o7777, 0o750);
        assert_eq!(
            fs::read(&xdev_fork_file).unwrap(),
            b"cross-device-payload\n"
        );
    }
}

#[cfg(unix)]
#[test]
fn setattr_op_and_content_write_break_hardlink_cow_with_zero_cross_branch_leakage() {
    use std::ffi::OsStr;
    use std::sync::Arc;
    use std::time::Duration;

    use epochfs_core::intercept::{
        InterceptConfig, SetattrSpec, SharedInterceptRuntime, ViewSessionCore, open_flags,
    };
    use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
    use epochfs_core::runtime::ROOT_INODE_ID;
    use epochfs_core::staging::PendingFileTime;

    struct FixedProbe;
    impl AttributionProbe for FixedProbe {
        fn resolve(
            &self,
            view_id: &str,
            pid: u32,
            _uid: u32,
        ) -> epochfs_core::model::Result<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(format!("sess-{view_id}")),
                tool: ToolContext {
                    tool_name: "cow-test".into(),
                    pid,
                    ppid: 1,
                    exe_basename: "cow-test".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let lower_main = tmp.path().join("lower_main");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower_main.join("target")).unwrap();

    let files: &[(&str, &[u8], u32)] = &[
        ("chmod_child.txt", b"child-chmod-payload\n", 0o644),
        ("chmod_parent.txt", b"parent-chmod-payload\n", 0o644),
        ("chmod_mode200.bin", b"0123456789", 0o200),
        ("utimens_child.txt", b"child-utimens-payload\n", 0o644),
        ("truncate_child.txt", b"0123456789abcdef", 0o644),
        ("write_child.txt", b"original-content\n", 0o644),
        ("fchmod_ro.txt", b"handle-fchmod-ro\n", 0o644),
        ("futimens_ro.txt", b"handle-futimens-ro\n", 0o644),
        ("futimens_rw.txt", b"handle-futimens-rw\n", 0o644),
    ];

    let base_secs = 1_700_500_000i64;
    for &(name, data, _mode) in files {
        let p = lower_main.join(name);
        fs::write(&p, data).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o644)).unwrap();
    }

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_main).unwrap();
    let main_id = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &main_id)
            .unwrap();
        for &(name, _, _) in files {
            let p = lower_main.join(name);
            let f = fs::OpenOptions::new().write(true).open(&p).unwrap();
            let t = std::time::UNIX_EPOCH + Duration::from_secs(base_secs as u64);
            let ft = fs::FileTimes::new().set_accessed(t).set_modified(t);
            f.set_times(ft).unwrap();
        }
        fs::set_permissions(
            lower_main.join("chmod_mode200.bin"),
            fs::Permissions::from_mode(0o200),
        )
        .unwrap();
        journal
            .commit(vec![make_event(
                OpKind::Chmod,
                "main",
                "chmod_mode200.bin",
                None,
                file_state(b"0123456789", 0o644),
                file_state(b"0123456789", 0o200),
            )])
            .unwrap();
    }

    fork_branch(
        &state,
        &lower_main,
        &main_id,
        &ForkOptions {
            new_branch: "child".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let lower_child = branch_work_dir(&state, &lower_main, &BranchId::new("child"));

    // Also create a hardlinked file inside `target/` (PathRoute::Bypassed) and a non-intercepted pair
    // to verify Break-Link CoW on bypassed and raw passthrough setattr paths too.
    fs::write(lower_main.join("target/bypass.bin"), b"bypass-shared-bytes").unwrap();
    fs::set_permissions(
        lower_main.join("target/bypass.bin"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    fs::create_dir_all(lower_child.join("target")).unwrap();
    fs::hard_link(
        lower_main.join("target/bypass.bin"),
        lower_child.join("target/bypass.bin"),
    )
    .unwrap();

    // Confirm every tracked file initially shares Unix `ino` (`nlink == 2`) while CAS has `nlink == 1`.
    for &(name, data, _) in files {
        let m_meta = fs::symlink_metadata(lower_main.join(name)).unwrap();
        let c_meta = fs::symlink_metadata(lower_child.join(name)).unwrap();
        let cas_meta = fs::symlink_metadata(cas.object_path(&ContentHash::of(data))).unwrap();
        assert_eq!(m_meta.ino(), c_meta.ino(), "expected hardlink on {name}");
        assert_eq!(m_meta.nlink(), 2);
        assert_ne!(m_meta.ino(), cas_meta.ino());
        assert_eq!(cas_meta.nlink(), 1);
    }

    // Boot intercepted ViewSessionCore runtimes on both `main` and `child` simultaneously.
    let (j_main, _) = Journal::open_for_branch(&state, &main_id).unwrap();
    let rt_main = SharedInterceptRuntime::new(
        lower_main.clone(),
        j_main,
        CasStore::open(&state, CasConfig::default()).unwrap(),
        InterceptConfig {
            state_dir: state.clone(),
            branch_id: main_id.clone(),
            coalesce_window: Duration::ZERO,
        },
        Arc::new(FixedProbe),
    )
    .unwrap();
    let mut core_main = ViewSessionCore::with_shared_runtime(Arc::clone(&rt_main), "main-v");

    let child_id = BranchId::new("child");
    let (j_child, _) = Journal::open_for_branch(&state, &child_id).unwrap();
    let rt_child = SharedInterceptRuntime::new(
        lower_child.clone(),
        j_child,
        CasStore::open(&state, CasConfig::default()).unwrap(),
        InterceptConfig {
            state_dir: state.clone(),
            branch_id: child_id.clone(),
            coalesce_window: Duration::ZERO,
        },
        Arc::new(FixedProbe),
    )
    .unwrap();
    let mut core_child = ViewSessionCore::with_shared_runtime(Arc::clone(&rt_child), "child-v");

    let uid = fs::symlink_metadata(&lower_main).unwrap().uid();

    // (a) Child path-based `chmod` (`0o644 -> 0o755`): breaks link, parent stays `0o644` & `mtime == base_secs`.
    let orig_ino = fs::symlink_metadata(lower_main.join("chmod_child.txt"))
        .unwrap()
        .ino();
    let child_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("chmod_child.txt"))
        .unwrap();
    assert_eq!(child_attr.nlink, 2);
    let updated_attr = core_child
        .setattr_op(
            2001,
            uid,
            child_attr.ino,
            SetattrSpec {
                mode: Some(0o755),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated_attr.perm, 0o755);
    assert_eq!(updated_attr.nlink, 1);

    let m_meta = fs::symlink_metadata(lower_main.join("chmod_child.txt")).unwrap();
    let c_meta = fs::symlink_metadata(lower_child.join("chmod_child.txt")).unwrap();
    assert_eq!(m_meta.ino(), orig_ino);
    assert_ne!(m_meta.ino(), c_meta.ino());
    assert_eq!(m_meta.nlink(), 1);
    assert_eq!(c_meta.nlink(), 1);
    assert_eq!(m_meta.permissions().mode() & 0o7777, 0o644);
    assert_eq!(c_meta.permissions().mode() & 0o7777, 0o755);
    assert_eq!(m_meta.mtime(), base_secs);
    assert_eq!(c_meta.mtime(), base_secs);

    // (b) Vice-versa: parent path-based `chmod` (`0o644 -> 0o600`) leaves child `0o644` untouched!
    let parent_attr = core_main
        .lookup_op(ROOT_INODE_ID, OsStr::new("chmod_parent.txt"))
        .unwrap();
    core_main
        .setattr_op(
            1001,
            uid,
            parent_attr.ino,
            SetattrSpec {
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    let m_meta = fs::symlink_metadata(lower_main.join("chmod_parent.txt")).unwrap();
    let c_meta = fs::symlink_metadata(lower_child.join("chmod_parent.txt")).unwrap();
    assert_ne!(m_meta.ino(), c_meta.ino());
    assert_eq!(m_meta.nlink(), 1);
    assert_eq!(c_meta.nlink(), 1);
    assert_eq!(m_meta.permissions().mode() & 0o7777, 0o600);
    assert_eq!(c_meta.permissions().mode() & 0o7777, 0o644);

    // (c) Unreadable `0o200` hardlinked file `chmod` (`0o200 -> 0o644`) uses CAS fallback cleanly!
    let mode200_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("chmod_mode200.bin"))
        .unwrap();
    core_child
        .setattr_op(
            2001,
            uid,
            mode200_attr.ino,
            SetattrSpec {
                mode: Some(0o644),
                ..Default::default()
            },
        )
        .unwrap();
    let m_meta = fs::symlink_metadata(lower_main.join("chmod_mode200.bin")).unwrap();
    let c_meta = fs::symlink_metadata(lower_child.join("chmod_mode200.bin")).unwrap();
    assert_ne!(m_meta.ino(), c_meta.ino());
    assert_eq!(m_meta.nlink(), 1);
    assert_eq!(c_meta.nlink(), 1);
    assert_eq!(m_meta.permissions().mode() & 0o7777, 0o200);
    assert_eq!(c_meta.permissions().mode() & 0o7777, 0o644);
    assert_eq!(
        fs::read(lower_child.join("chmod_mode200.bin")).unwrap(),
        b"0123456789"
    );

    // (d) Child path-based `utimens`: breaks link, parent keeps `base_secs`.
    let new_mtime = 1_750_000_999i64;
    let ut_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("utimens_child.txt"))
        .unwrap();
    core_child
        .setattr_op(
            2001,
            uid,
            ut_attr.ino,
            SetattrSpec {
                mtime: PendingFileTime::Exact {
                    secs: new_mtime,
                    nsecs: 123_000_000,
                },
                ..Default::default()
            },
        )
        .unwrap();
    let m_meta = fs::symlink_metadata(lower_main.join("utimens_child.txt")).unwrap();
    let c_meta = fs::symlink_metadata(lower_child.join("utimens_child.txt")).unwrap();
    assert_ne!(m_meta.ino(), c_meta.ino());
    assert_eq!(m_meta.nlink(), 1);
    assert_eq!(c_meta.nlink(), 1);
    assert_eq!(m_meta.mtime(), base_secs);
    assert_eq!(m_meta.atime(), base_secs); // O_NOATIME kept parent's atime untouched!
    assert_eq!(c_meta.mtime(), new_mtime);
    assert_eq!(c_meta.atime(), base_secs); // omitted atime preserved across break-link!

    // (e) Child path-based `truncate` (`size: Some(4)`): breaks link, parent keeps all 16 bytes.
    let tr_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("truncate_child.txt"))
        .unwrap();
    core_child
        .setattr_op(
            2001,
            uid,
            tr_attr.ino,
            SetattrSpec {
                size: Some(4),
                ..Default::default()
            },
        )
        .unwrap();
    let m_meta = fs::symlink_metadata(lower_main.join("truncate_child.txt")).unwrap();
    let c_meta = fs::symlink_metadata(lower_child.join("truncate_child.txt")).unwrap();
    assert_ne!(m_meta.ino(), c_meta.ino());
    assert_eq!(m_meta.nlink(), 1);
    assert_eq!(c_meta.nlink(), 1);
    assert_eq!(
        fs::read(lower_main.join("truncate_child.txt")).unwrap(),
        b"0123456789abcdef"
    );
    assert_eq!(
        fs::read(lower_child.join("truncate_child.txt")).unwrap(),
        b"0123"
    );

    // (f) Child content overwrite (`open_existing` -> `write_handle` -> `release_handle`): breaks link.
    let wr_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("write_child.txt"))
        .unwrap();
    let (fh_w, _) = core_child
        .open_existing(2001, uid, wr_attr.ino, open_flags::O_RDWR)
        .unwrap();
    core_child
        .write_handle(2001, fh_w, 0, b"mutated-in-child\n")
        .unwrap();
    core_child.flush_handle(2001, uid, fh_w).unwrap();
    core_child.release_handle(2001, uid, fh_w).unwrap();
    let m_meta = fs::symlink_metadata(lower_main.join("write_child.txt")).unwrap();
    let c_meta = fs::symlink_metadata(lower_child.join("write_child.txt")).unwrap();
    assert_ne!(m_meta.ino(), c_meta.ino());
    assert_eq!(m_meta.nlink(), 1);
    assert_eq!(c_meta.nlink(), 1);
    assert_eq!(
        fs::read(lower_main.join("write_child.txt")).unwrap(),
        b"original-content\n"
    );
    assert_eq!(
        fs::read(lower_child.join("write_child.txt")).unwrap(),
        b"mutated-in-child\n"
    );

    // (g) Handle-based `fchmod` & `futimens` (`fh: Some(fd)`) on `TrackedReadOnly` & unstaged `SharedWritable`!
    let ro_chmod_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("fchmod_ro.txt"))
        .unwrap();
    let (fh_ro1, _) = core_child
        .open_existing(2001, uid, ro_chmod_attr.ino, open_flags::O_RDONLY)
        .unwrap();
    let attr_after_fchmod = core_child
        .setattr_op(
            2001,
            uid,
            ro_chmod_attr.ino,
            SetattrSpec {
                mode: Some(0o700),
                fh: Some(fh_ro1),
                ..Default::default()
            },
        )
        .unwrap();
    core_child.release_handle(2001, uid, fh_ro1).unwrap();
    assert_eq!(attr_after_fchmod.perm, 0o700);
    assert_eq!(attr_after_fchmod.nlink, 1);
    assert_eq!(
        fs::symlink_metadata(lower_main.join("fchmod_ro.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o644
    );
    assert_eq!(
        fs::symlink_metadata(lower_child.join("fchmod_ro.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o700
    );

    let ro_ut_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("futimens_ro.txt"))
        .unwrap();
    let (fh_ro2, _) = core_child
        .open_existing(2001, uid, ro_ut_attr.ino, open_flags::O_RDONLY)
        .unwrap();
    let attr_after_ro_ut = core_child
        .setattr_op(
            2001,
            uid,
            ro_ut_attr.ino,
            SetattrSpec {
                mtime: PendingFileTime::Exact {
                    secs: new_mtime,
                    nsecs: 0,
                },
                fh: Some(fh_ro2),
                ..Default::default()
            },
        )
        .unwrap();
    core_child.release_handle(2001, uid, fh_ro2).unwrap();
    assert_eq!(attr_after_ro_ut.nlink, 1);
    assert_eq!(
        fs::symlink_metadata(lower_main.join("futimens_ro.txt"))
            .unwrap()
            .mtime(),
        base_secs
    );
    assert_eq!(
        fs::symlink_metadata(lower_child.join("futimens_ro.txt"))
            .unwrap()
            .mtime(),
        new_mtime
    );

    let rw_ut_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("futimens_rw.txt"))
        .unwrap();
    let (fh_rw, _) = core_child
        .open_existing(2001, uid, rw_ut_attr.ino, open_flags::O_RDWR)
        .unwrap();
    let attr_after_rw_ut = core_child
        .setattr_op(
            2001,
            uid,
            rw_ut_attr.ino,
            SetattrSpec {
                mtime: PendingFileTime::Exact {
                    secs: new_mtime,
                    nsecs: 0,
                },
                fh: Some(fh_rw),
                ..Default::default()
            },
        )
        .unwrap();
    core_child.release_handle(2001, uid, fh_rw).unwrap();
    assert_eq!(attr_after_rw_ut.nlink, 1);
    assert_eq!(
        fs::symlink_metadata(lower_main.join("futimens_rw.txt"))
            .unwrap()
            .mtime(),
        base_secs
    );
    assert_eq!(
        fs::symlink_metadata(lower_child.join("futimens_rw.txt"))
            .unwrap()
            .mtime(),
        new_mtime
    );

    // (h) Bypassed in-place `truncate` (`target/bypass.bin`) breaks hardlink without mutating `main`.
    let target_dir_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("target"))
        .unwrap();
    let bypass_attr = core_child
        .lookup_op(target_dir_attr.ino, OsStr::new("bypass.bin"))
        .unwrap();
    core_child
        .setattr_op(
            2001,
            uid,
            bypass_attr.ino,
            SetattrSpec {
                size: Some(6),
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        fs::read(lower_main.join("target/bypass.bin")).unwrap(),
        b"bypass-shared-bytes"
    );
    assert_eq!(
        fs::symlink_metadata(lower_main.join("target/bypass.bin"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o644
    );
    assert_eq!(
        fs::read(lower_child.join("target/bypass.bin")).unwrap(),
        b"bypass"
    );
    assert_eq!(
        fs::symlink_metadata(lower_child.join("target/bypass.bin"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o600
    );

    // Restore permissions on `chmod_mode200.bin` in `lower_main` so tempdir cleanup succeeds cleanly.
    fs::set_permissions(
        lower_main.join("chmod_mode200.bin"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();
}

#[test]
fn fork_branch_rejects_same_size_dirty_hardlink_and_uses_snapshot_ignore_rules() {
    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    #[cfg(unix)]
    let tmp = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    #[cfg(not(unix))]
    let tmp = tempdir().unwrap();
    let lower_main = tmp.path().join("lower_main");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower_main).unwrap();

    let limit_v100 = b"# \xe6\x97\xa5\xe5\xbf\x97\xe8\xaf\xbb\xe5\x8f\x96\xe9\x85\x8d\xe7\xbd\xae\nbatch_limit = 100\ntimeout_sec = 5\n";
    let limit_v200 = b"# \xe6\x97\xa5\xe5\xbf\x97\xe8\xaf\xbb\xe5\x8f\x96\xe9\x85\x8d\xe7\xbd\xae\nbatch_limit = 200\ntimeout_sec = 5\n";
    assert_eq!(limit_v100.len(), limit_v200.len());

    fs::write(lower_main.join("limit.conf"), limit_v100).unwrap();
    fs::write(lower_main.join("foo.gen"), b"tracked-in-cp\n").unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_main).unwrap();
    let main_id = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &main_id)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main_id,
            &CheckpointOptions {
                name: "cp-init".into(),
                note: None,
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
                in_flight_handles: Vec::new(),
            },
        )
        .unwrap();
    }

    // Simulate a 200ms deferred window / unsolidified same-size edit on `lower_main/limit.conf`
    // (`meta.db` still records `limit_v100`), plus a later `.epochfsignore` rule `*.gen` on `main`.
    fs::write(lower_main.join("limit.conf"), limit_v200).unwrap();
    fs::write(lower_main.join(".epochfsignore"), "*.gen\n").unwrap();

    fork_branch(
        &state,
        &lower_main,
        &main_id,
        &ForkOptions {
            new_branch: "b-clean".into(),
            source_rev: "cp-init".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    let fork_dir = branch_work_dir(&state, &lower_main, &BranchId::new("b-clean"));
    assert_eq!(
        fs::read(fork_dir.join("limit.conf")).unwrap(),
        limit_v100,
        "fork_branch must verify BLAKE3 content hash before keeping hardlinked file"
    );
    #[cfg(unix)]
    assert_eq!(
        fs::symlink_metadata(fork_dir.join("limit.conf"))
            .unwrap()
            .nlink(),
        1
    );
    assert_eq!(
        fs::read(fork_dir.join("foo.gen")).unwrap(),
        b"tracked-in-cp\n",
        "fork_branch must materialize tracked entries using target snapshot's .epochfsignore"
    );
}

#[cfg(unix)]
#[test]
fn fork_break_link_cow_succeeds_inside_readonly_parent_dir() {
    use std::ffi::OsStr;
    use std::sync::Arc;
    use std::time::Duration;

    use epochfs_core::intercept::{
        InterceptConfig, SetattrSpec, SharedInterceptRuntime, ViewSessionCore,
    };
    use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
    use epochfs_core::runtime::ROOT_INODE_ID;
    use epochfs_core::staging::PendingFileTime;

    struct FixedProbe;
    impl AttributionProbe for FixedProbe {
        fn resolve(
            &self,
            view_id: &str,
            pid: u32,
            _uid: u32,
        ) -> epochfs_core::model::Result<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(format!("sess-{view_id}")),
                tool: ToolContext {
                    tool_name: "ro-cow".into(),
                    pid,
                    ppid: 1,
                    exe_basename: "ro-cow".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let lower_main = tmp.path().join("lower_main");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower_main.join("ro_dir")).unwrap();
    fs::write(lower_main.join("ro_dir/chmod_me.txt"), b"readonly-parent-1").unwrap();
    fs::write(lower_main.join("ro_dir/trunc_me.txt"), b"0123456789").unwrap();
    fs::set_permissions(lower_main.join("ro_dir"), fs::Permissions::from_mode(0o555)).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_main).unwrap();
    let main_id = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &main_id)
            .unwrap();
    }

    fork_branch(
        &state,
        &lower_main,
        &main_id,
        &ForkOptions {
            new_branch: "ro-child".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    let child_id = BranchId::new("ro-child");
    let lower_child = branch_work_dir(&state, &lower_main, &child_id);
    assert_eq!(
        fs::symlink_metadata(lower_child.join("ro_dir"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o555
    );
    assert_eq!(
        fs::symlink_metadata(lower_child.join("ro_dir/chmod_me.txt"))
            .unwrap()
            .nlink(),
        2
    );

    let (j_child, _) = Journal::open_for_branch(&state, &child_id).unwrap();
    let rt_child = SharedInterceptRuntime::new(
        lower_child.clone(),
        j_child,
        CasStore::open(&state, CasConfig::default()).unwrap(),
        InterceptConfig {
            state_dir: state.clone(),
            branch_id: child_id,
            coalesce_window: Duration::ZERO,
        },
        Arc::new(FixedProbe),
    )
    .unwrap();
    let mut core_child = ViewSessionCore::with_shared_runtime(Arc::clone(&rt_child), "ro-v");
    let uid = fs::symlink_metadata(&lower_main).unwrap().uid();

    let ro_dir_attr = core_child
        .lookup_op(ROOT_INODE_ID, OsStr::new("ro_dir"))
        .unwrap();
    let chmod_attr = core_child
        .lookup_op(ro_dir_attr.ino, OsStr::new("chmod_me.txt"))
        .unwrap();
    core_child
        .setattr_op(
            2001,
            uid,
            chmod_attr.ino,
            SetattrSpec {
                mode: Some(0o600),
                mtime: PendingFileTime::Exact {
                    secs: 1_760_000_000,
                    nsecs: 0,
                },
                ..Default::default()
            },
        )
        .expect("chmod/utimens inside 0o555 dir must break hardlink without EACCES");

    let trunc_attr = core_child
        .lookup_op(ro_dir_attr.ino, OsStr::new("trunc_me.txt"))
        .unwrap();
    core_child
        .setattr_op(
            2001,
            uid,
            trunc_attr.ino,
            SetattrSpec {
                size: Some(4),
                ..Default::default()
            },
        )
        .expect("truncate inside 0o555 dir must break hardlink without EACCES");

    assert_eq!(
        fs::symlink_metadata(lower_child.join("ro_dir"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o555
    );
    assert_eq!(
        fs::symlink_metadata(lower_main.join("ro_dir/chmod_me.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o644
    );
    assert_eq!(
        fs::read(lower_main.join("ro_dir/trunc_me.txt")).unwrap(),
        b"0123456789"
    );
    assert_eq!(
        fs::read(lower_child.join("ro_dir/trunc_me.txt")).unwrap(),
        b"0123"
    );

    rt_child.shutdown();
    fs::set_permissions(lower_main.join("ro_dir"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(
        lower_child.join("ro_dir"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
}

#[test]
fn e01_partial_restore_ancestor_conflict_and_controls_preserve_disk_and_db() {
    use epochfs_core::wal_meta::{FsckMode, RecoveryOptions, recover_branch};

    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("d")).unwrap();
    fs::write(lower.join("d/f"), b"clean-f\n").unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
    }
    create_checkpoint(
        &state,
        &main,
        &CheckpointOptions {
            name: "clean".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Replace dir `d` with a regular file `d`, and create `x.txt`.
    fs::remove_dir_all(lower.join("d")).unwrap();
    fs::write(lower.join("d"), b"d-as-file\n").unwrap();
    fs::write(lower.join("x.txt"), b"x-created\n").unwrap();
    let h_d_file = cas.put_bytes(b"d-as-file\n").unwrap().hash;
    let h_x = cas.put_bytes(b"x-created\n").unwrap().hash;
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .commit(vec![
                make_event(
                    OpKind::Unlink,
                    "main",
                    "d/f",
                    None,
                    file_state(b"clean-f\n", 0o644),
                    FileState::default(),
                ),
                make_event(
                    OpKind::Rmdir,
                    "main",
                    "d",
                    None,
                    dir_state(0o755),
                    FileState::default(),
                ),
                make_event(
                    OpKind::Create,
                    "main",
                    "d",
                    None,
                    FileState::default(),
                    file_state(b"d-as-file\n", 0o644),
                ),
                make_event(
                    OpKind::Create,
                    "main",
                    "x.txt",
                    None,
                    FileState::default(),
                    file_state(b"x-created\n", 0o644),
                ),
            ])
            .unwrap();
        let _ = (h_d_file, h_x);
    }

    let wal_len_before = fs::metadata(state.join("wal/wal.log")).unwrap().len();

    // Failure case: `--paths d/f,x.txt` (both without and with `--force`) must abort preflight
    // with ZERO disk deletions (`x.txt` kept, `d` remains a regular file) and ZERO WAL writes.
    for force in [false, true] {
        let err = restore_workspace(
            &state,
            &lower,
            &main,
            &RestoreOptions {
                rev: "clean".into(),
                paths: vec![RelPath::new("d/f").unwrap(), RelPath::new("x.txt").unwrap()],
                force,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(err, EpochError::Conflict(_)),
            "expected Conflict error, got {err:?}"
        );
        assert_eq!(
            fs::metadata(state.join("wal/wal.log")).unwrap().len(),
            wal_len_before,
            "preflight failure must not write WAL frames (force={force})"
        );
        assert_eq!(fs::read(lower.join("x.txt")).unwrap(), b"x-created\n");
        assert!(fs::symlink_metadata(lower.join("d")).unwrap().is_file());
        assert_eq!(fs::read(lower.join("d")).unwrap(), b"d-as-file\n");

        let (mut journal, open_rep) = Journal::open(&state).unwrap();
        let fsck = recover_branch(
            &mut journal,
            &open_rep,
            &state,
            &lower,
            &main,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(fsck.ok, "fsck errors: {:?}", fsck.errors);
        assert!(
            fsck.warnings.is_empty(),
            "fsck warnings: {:?}",
            fsck.warnings
        );
        assert_eq!(fsck.lower_sync.drifted_paths, 0);
    }

    // Control 1: `--paths d/f` alone fails cleanly with 0 drift.
    let err_single = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "clean".into(),
            paths: vec![RelPath::new("d/f").unwrap()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(matches!(err_single, EpochError::Conflict(_)));
    assert_eq!(fs::read(lower.join("x.txt")).unwrap(), b"x-created\n");
    assert!(fs::symlink_metadata(lower.join("d")).unwrap().is_file());

    // Control 2: `--paths d,x.txt` succeeds cleanly, restoring `d/f` and deleting `x.txt` with 0 drift.
    restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "clean".into(),
            paths: vec![RelPath::new("d").unwrap(), RelPath::new("x.txt").unwrap()],
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fs::symlink_metadata(lower.join("d")).unwrap().is_dir());
    assert_eq!(fs::read(lower.join("d/f")).unwrap(), b"clean-f\n");
    assert!(!lower.join("x.txt").exists());
    let (mut journal, open_rep) = Journal::open(&state).unwrap();
    let fsck_ok = recover_branch(
        &mut journal,
        &open_rep,
        &state,
        &lower,
        &main,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fsck_ok.ok);
    assert!(fsck_ok.warnings.is_empty());
    assert_eq!(fsck_ok.lower_sync.drifted_paths, 0);
}

#[cfg(unix)]
#[test]
fn e03_same_content_restore_breaks_shared_hardlink_and_preserves_parent_mode() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    fs::write(lower.join("script.sh"), b"#!/bin/sh\necho hi\n").unwrap();
    fs::write(lower.join("solo.sh"), b"#!/bin/sh\necho solo\n").unwrap();
    set_mode(&lower.join("script.sh"), 0o644);
    set_mode(&lower.join("solo.sh"), 0o644);

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp0644".into(),
                ..Default::default()
            },
        )
        .unwrap();

        set_mode(&lower.join("script.sh"), 0o755);
        set_mode(&lower.join("solo.sh"), 0o755);
        journal
            .commit(vec![
                make_event(
                    OpKind::Chmod,
                    "main",
                    "script.sh",
                    None,
                    file_state(b"#!/bin/sh\necho hi\n", 0o644),
                    file_state(b"#!/bin/sh\necho hi\n", 0o755),
                ),
                make_event(
                    OpKind::Chmod,
                    "main",
                    "solo.sh",
                    None,
                    file_state(b"#!/bin/sh\necho solo\n", 0o644),
                    file_state(b"#!/bin/sh\necho solo\n", 0o755),
                ),
            ])
            .unwrap();
    }

    // Fork child from @head: script.sh and solo.sh start hardlinked (`nlink == 2`, `0o755`).
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "child".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let child_id = BranchId::new("child");
    let child_dir = branch_work_dir(&state, &lower, &child_id);

    // Break hardlink on `solo.sh` beforehand to serve as the `nlink == 1` control.
    assert!(epochfs_core::version::branch_work_dir(&state, &lower, &child_id) == child_dir);
    let solo_child = child_dir.join("solo.sh");
    // Overwrite solo.sh with same bytes via rename to give it a private `nlink == 1` inode.
    {
        let tmp_solo = child_dir.join(".tmp_solo");
        fs::write(&tmp_solo, b"#!/bin/sh\necho solo\n").unwrap();
        set_mode(&tmp_solo, 0o755);
        fs::rename(&tmp_solo, &solo_child).unwrap();
    }

    let parent_script_meta_before = fs::symlink_metadata(lower.join("script.sh")).unwrap();
    let child_script_meta_before = fs::symlink_metadata(child_dir.join("script.sh")).unwrap();
    assert_eq!(
        parent_script_meta_before.ino(),
        child_script_meta_before.ino()
    );
    assert_eq!(parent_script_meta_before.nlink(), 2);

    let solo_meta_before = fs::symlink_metadata(&solo_child).unwrap();
    assert_eq!(solo_meta_before.nlink(), 1);

    // Restore child to `cp0644` (same content, mode 0o755 -> 0o644).
    restore_workspace(
        &state,
        &child_dir,
        &child_id,
        &RestoreOptions {
            rev: "cp0644".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Parent (`main`) disk and DB MUST stay `0o755` on its original inode!
    let parent_script_meta_after = fs::symlink_metadata(lower.join("script.sh")).unwrap();
    let child_script_meta_after = fs::symlink_metadata(child_dir.join("script.sh")).unwrap();
    assert_eq!(
        parent_script_meta_after.ino(),
        parent_script_meta_before.ino()
    );
    assert_ne!(
        parent_script_meta_after.ino(),
        child_script_meta_after.ino(),
        "restoring mode on shared hardlink must CoW-break inode"
    );
    assert_eq!(parent_script_meta_after.nlink(), 1);
    assert_eq!(child_script_meta_after.nlink(), 1);
    assert_eq!(parent_script_meta_after.permissions().mode() & 0o777, 0o755);
    assert_eq!(child_script_meta_after.permissions().mode() & 0o777, 0o644);

    // `nlink == 1` control (`solo.sh`) updates mode to `0o644` in place on the same inode.
    let solo_meta_after = fs::symlink_metadata(&solo_child).unwrap();
    assert_eq!(solo_meta_after.ino(), solo_meta_before.ino());
    assert_eq!(solo_meta_after.nlink(), 1);
    assert_eq!(solo_meta_after.permissions().mode() & 0o777, 0o644);

    let ro = MetaDb::open_read_only(state.join("meta.db")).unwrap();
    assert_eq!(
        ro.get_tree_entry(&main, &RelPath::new("script.sh").unwrap())
            .unwrap()
            .unwrap()
            .mode
            & 0o777,
        0o755
    );
    assert_eq!(
        ro.get_tree_entry(&child_id, &RelPath::new("script.sh").unwrap())
            .unwrap()
            .unwrap()
            .mode
            & 0o777,
        0o644
    );
}

#[test]
fn w1_restore_and_fork_roundtrip_0444_0644_same_and_different_content() {
    use epochfs_core::wal_meta::{FsckMode, RecoveryOptions, recover_branch};

    let _no_fork = SUBPROCESS_SPAWN_LOCK.read().unwrap();
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    let v1 = b"ro-v1-bytes\n";
    let v2 = b"rw-v2-bytes\n";
    fs::write(lower.join("ro_same.txt"), v1).unwrap();
    fs::write(lower.join("rw_diff.txt"), v1).unwrap();
    set_mode(&lower.join("ro_same.txt"), 0o444);
    set_mode(&lower.join("rw_diff.txt"), 0o444);

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp-ro".into(),
                ..Default::default()
            },
        )
        .unwrap();

        set_mode(&lower.join("ro_same.txt"), 0o644);
        set_mode(&lower.join("rw_diff.txt"), 0o644);
        fs::write(lower.join("rw_diff.txt"), v2).unwrap();
        cas.put_bytes(v2).unwrap();
        journal
            .commit(vec![
                make_event(
                    OpKind::Chmod,
                    "main",
                    "ro_same.txt",
                    None,
                    file_state(v1, 0o444),
                    file_state(v1, 0o644),
                ),
                make_event(
                    OpKind::Write,
                    "main",
                    "rw_diff.txt",
                    None,
                    file_state(v1, 0o444),
                    file_state(v2, 0o644),
                ),
            ])
            .unwrap();
    }

    // Fork from @head (`0o644`) and from `@cp:cp-ro` (`0o444`), verify disk modes & DB.
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "child-rw".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "child-ro".into(),
            source_rev: "@cp:cp-ro".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    let child_rw = BranchId::new("child-rw");
    let child_rw_dir = branch_work_dir(&state, &lower, &child_rw);
    let child_ro = BranchId::new("child-ro");
    let child_ro_dir = branch_work_dir(&state, &lower, &child_ro);

    assert!(
        fs::symlink_metadata(child_ro_dir.join("ro_same.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert!(
        fs::symlink_metadata(child_ro_dir.join("rw_diff.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert!(
        !fs::symlink_metadata(child_rw_dir.join("ro_same.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );

    // Restore `child-rw` (`0o644` -> `0o444` across both same-content and diff-content).
    restore_workspace(
        &state,
        &child_rw_dir,
        &child_rw,
        &RestoreOptions {
            rev: "@cp:cp-ro".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        fs::symlink_metadata(child_rw_dir.join("ro_same.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert!(
        fs::symlink_metadata(child_rw_dir.join("rw_diff.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert_eq!(fs::read(child_rw_dir.join("rw_diff.txt")).unwrap(), v1);
    // Parent `main` stays `0o644` and `v2`.
    assert!(
        !fs::symlink_metadata(lower.join("ro_same.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert_eq!(fs::read(lower.join("rw_diff.txt")).unwrap(), v2);

    // Restore `child-ro` (`0o444` -> `0o644` across both same-content and diff-content).
    restore_workspace(
        &state,
        &child_ro_dir,
        &child_ro,
        &RestoreOptions {
            rev: "main@head".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        !fs::symlink_metadata(child_ro_dir.join("ro_same.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert!(
        !fs::symlink_metadata(child_ro_dir.join("rw_diff.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert_eq!(fs::read(child_ro_dir.join("rw_diff.txt")).unwrap(), v2);

    let (mut journal, open_rep) = Journal::open(&state).unwrap();
    let fsck = recover_branch(
        &mut journal,
        &open_rep,
        &state,
        &child_rw_dir,
        &child_rw,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fsck.ok, "errors: {:?}", fsck.errors);
    assert_eq!(fsck.lower_sync.drifted_paths, 0);
}

#[test]
fn e01_partial_restore_untracked_non_dir_ancestor_in_target_fails_with_zero_drift() {
    use epochfs_core::wal_meta::{FsckMode, RecoveryOptions, recover_branch};

    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("d")).unwrap();
    let v1_f = b"dir-f-v1\n";
    let v1_x = b"x-v1\n";
    let v2_x = b"x-v2\n";
    fs::write(lower.join("d/f"), v1_f).unwrap();
    fs::write(lower.join("x.txt"), v1_x).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp1".into(),
                ..Default::default()
            },
        )
        .unwrap();

        // Remove `d/f` and `d` completely from both disk and `tree_entries`, and update `x.txt`.
        fs::remove_dir_all(lower.join("d")).unwrap();
        fs::write(lower.join("x.txt"), v2_x).unwrap();
        cas.put_bytes(v2_x).unwrap();
        journal
            .commit(vec![
                make_event(
                    OpKind::Unlink,
                    "main",
                    "d/f",
                    None,
                    file_state(v1_f, 0o644),
                    FileState::default(),
                ),
                make_event(
                    OpKind::Rmdir,
                    "main",
                    "d",
                    None,
                    dir_state(0o755),
                    FileState::default(),
                ),
                make_event(
                    OpKind::Write,
                    "main",
                    "x.txt",
                    None,
                    file_state(v1_x, 0o644),
                    file_state(v2_x, 0o644),
                ),
            ])
            .unwrap();
    }

    // Place an untracked regular file at `lower/d` (absent from `tree_entries`).
    let untracked = b"untracked-regular-d\n";
    fs::write(lower.join("d"), untracked).unwrap();
    let head_before = {
        let (journal, _) = Journal::open(&state).unwrap();
        journal.db().max_seq().unwrap().unwrap()
    };

    let err = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "@cp:cp1".into(),
            paths: vec![RelPath::new("d/f").unwrap(), RelPath::new("x.txt").unwrap()],
            force: false,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(matches!(err, EpochError::Conflict(_)), "got {err:?}");
    assert_eq!(fs::read(lower.join("d")).unwrap(), untracked);
    assert_eq!(fs::read(lower.join("x.txt")).unwrap(), v2_x);

    #[cfg(unix)]
    {
        fs::remove_file(lower.join("d")).unwrap();
        symlink("x.txt", lower.join("d")).unwrap();
        let err_sym = restore_workspace(
            &state,
            &lower,
            &main,
            &RestoreOptions {
                rev: "@cp:cp1".into(),
                paths: vec![RelPath::new("d/f").unwrap(), RelPath::new("x.txt").unwrap()],
                force: false,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(err_sym, EpochError::Conflict(_)),
            "got {err_sym:?}"
        );
        assert!(
            fs::symlink_metadata(lower.join("d"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read(lower.join("x.txt")).unwrap(), v2_x);
    }

    // Clean up untracked external `lower/d` and verify zero DB/WAL mutation and zero fsck drift.
    fs::remove_file(lower.join("d")).unwrap();
    let (mut journal, open_rep) = Journal::open(&state).unwrap();
    assert_eq!(journal.db().max_seq().unwrap().unwrap(), head_before);
    let fsck = recover_branch(
        &mut journal,
        &open_rep,
        &state,
        &lower,
        &main,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fsck.ok, "errors: {:?}", fsck.errors);
    assert_eq!(fsck.lower_sync.drifted_paths, 0);
}

#[cfg(unix)]
#[test]
fn e03_restore_hardlinked_0000_and_0200_files_preserves_parent_mode() {
    use epochfs_core::wal_meta::{FsckMode, RecoveryOptions, recover_branch};

    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    let same_000 = b"same-content-000\n";
    let diff_v0 = b"diff-content-v0\n";
    let diff_v1 = b"diff-content-v1\n";
    let same_200 = b"same-content-200\n";

    fs::write(lower.join("f000_same.txt"), same_000).unwrap();
    fs::write(lower.join("f000_diff.txt"), diff_v0).unwrap();
    fs::write(lower.join("f200_same.txt"), same_200).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp-rw".into(),
                ..Default::default()
            },
        )
        .unwrap();

        fs::write(lower.join("f000_diff.txt"), diff_v1).unwrap();
        cas.put_bytes(diff_v1).unwrap();
        set_mode(&lower.join("f000_same.txt"), 0o000);
        set_mode(&lower.join("f000_diff.txt"), 0o000);
        set_mode(&lower.join("f200_same.txt"), 0o200);
        journal
            .commit(vec![
                make_event(
                    OpKind::Chmod,
                    "main",
                    "f000_same.txt",
                    None,
                    file_state(same_000, 0o644),
                    file_state(same_000, 0o000),
                ),
                make_event(
                    OpKind::Write,
                    "main",
                    "f000_diff.txt",
                    None,
                    file_state(diff_v0, 0o644),
                    file_state(diff_v1, 0o644),
                ),
                make_event(
                    OpKind::Chmod,
                    "main",
                    "f000_diff.txt",
                    None,
                    file_state(diff_v1, 0o644),
                    file_state(diff_v1, 0o000),
                ),
                make_event(
                    OpKind::Chmod,
                    "main",
                    "f200_same.txt",
                    None,
                    file_state(same_200, 0o644),
                    file_state(same_200, 0o200),
                ),
            ])
            .unwrap();
    }

    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "child".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let child = BranchId::new("child");
    let child_dir = branch_work_dir(&state, &lower, &child);

    // Confirm all three files are genuinely hardlinked (`nlink == 2`) prior to restore.
    for (name, expected_mode) in [
        ("f000_same.txt", 0o000),
        ("f000_diff.txt", 0o000),
        ("f200_same.txt", 0o200),
    ] {
        let pm = fs::symlink_metadata(lower.join(name)).unwrap();
        let cm = fs::symlink_metadata(child_dir.join(name)).unwrap();
        assert_eq!(pm.nlink(), 2, "{name}");
        assert_eq!((pm.dev(), pm.ino()), (cm.dev(), cm.ino()), "{name}");
        assert_eq!(pm.mode() & 0o7777, expected_mode, "{name}");
    }

    restore_workspace(
        &state,
        &child_dir,
        &child,
        &RestoreOptions {
            rev: "@cp:cp-rw".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Parent branch disk modes MUST remain untouched (`0o000`, `0o000`, `0o200`).
    assert_eq!(
        fs::symlink_metadata(lower.join("f000_same.txt"))
            .unwrap()
            .mode()
            & 0o7777,
        0o000
    );
    assert_eq!(
        fs::symlink_metadata(lower.join("f000_diff.txt"))
            .unwrap()
            .mode()
            & 0o7777,
        0o000
    );
    assert_eq!(
        fs::symlink_metadata(lower.join("f200_same.txt"))
            .unwrap()
            .mode()
            & 0o7777,
        0o200
    );

    for name in ["f000_same.txt", "f000_diff.txt", "f200_same.txt"] {
        let pm = fs::symlink_metadata(lower.join(name)).unwrap();
        let cm = fs::symlink_metadata(child_dir.join(name)).unwrap();
        assert_eq!(pm.nlink(), 1, "{name}");
        assert_eq!(cm.nlink(), 1, "{name}");
        assert_ne!(pm.ino(), cm.ino(), "{name}");
        assert_eq!(cm.mode() & 0o7777, 0o644, "{name}");
    }
    assert_eq!(fs::read(child_dir.join("f000_same.txt")).unwrap(), same_000);
    assert_eq!(fs::read(child_dir.join("f000_diff.txt")).unwrap(), diff_v0);
    assert_eq!(fs::read(child_dir.join("f200_same.txt")).unwrap(), same_200);

    let (mut journal, open_rep) = Journal::open(&state).unwrap();
    let main_entries: std::collections::BTreeMap<_, _> = journal
        .db()
        .list_tree_entries(&main)
        .unwrap()
        .into_iter()
        .map(|e| (e.rel_path.as_str().to_owned(), e))
        .collect();
    assert_eq!(main_entries["f000_same.txt"].mode & 0o7777, 0o000);
    assert_eq!(main_entries["f000_diff.txt"].mode & 0o7777, 0o000);
    assert_eq!(main_entries["f200_same.txt"].mode & 0o7777, 0o200);
    assert_eq!(
        main_entries["f000_diff.txt"].content_hash,
        Some(ContentHash::of(diff_v1))
    );

    let fsck = recover_branch(
        &mut journal,
        &open_rep,
        &state,
        &child_dir,
        &child,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(fsck.ok, "branch {} errors: {:?}", child, fsck.errors);
    assert_eq!(fsck.lower_sync.drifted_paths, 0);
}
