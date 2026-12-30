//! tests for reference-counted CAS GC (`epochfs gc`), physical history purge
//! (`epochfs purge`), `OpKind::Purge`, and `cas_tombstones` integration with `fsck`/`restore`/`diff`.

use std::fs::{self, File};
use std::path::Path;
use std::time::{Duration, SystemTime};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{
    ActorId, BranchId, ConflictEventMeta, ConflictMode, ConflictStatus, ContentHash, EpochError,
    EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind, RelPath, SessionId,
    ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::readset::{ClaimKind, RegisterClaim, register_claim};
use epochfs_core::security_gc::gc::{GcOptions, run_gc};
use epochfs_core::security_gc::purge::{PurgeOptions, run_purge};
use epochfs_core::version::{
    CheckpointOptions, ForkOptions, HistoryFilterExt, RestoreOptions,
    create_checkpoint_with_journal, diff_revisions, fork_branch, restore_workspace,
};
use epochfs_core::wal_meta::{
    FsckMode, Journal, LostFoundItem, LostFoundManifest, MetaDb, RecoveryOptions, TombstoneReason,
    recover_branch,
};
use epochfs_core::workspace::write_workspace_json;
use tempfile::tempdir;

fn test_tool(name: &str) -> ToolContext {
    ToolContext {
        tool_name: name.to_string(),
        pid: 4242,
        ppid: 1,
        exe_basename: name.to_string(),
    }
}

fn file_state(hash: ContentHash, size: u64) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::File),
        size,
        mode: 0o644,
        content_hash: Some(hash),
    }
}

fn make_event(
    op: OpKind,
    branch: &str,
    rel_path: &str,
    before_state: FileState,
    after_state: FileState,
    audit_reason: Option<&str>,
) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("user:test"),
        session_id: SessionId::new("sess-1"),
        tool: test_tool("test-runner"),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: BranchId::new(branch),
        rel_path: RelPath::parse_or_root(rel_path).unwrap(),
        dst_path: None,
        inode_id: InodeId(100),
        before_state,
        after_state,
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: audit_reason.map(str::to_string),
            ..EventMeta::default()
        },
    }
}

fn set_mtime_past(path: &Path, ago: Duration) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let orig_mode = fs::metadata(path).unwrap().permissions().mode() & 0o7777;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        let file = File::options().write(true).open(path).unwrap();
        file.set_modified(SystemTime::now() - ago).unwrap();
        drop(file);
        fs::set_permissions(path, fs::Permissions::from_mode(orig_mode)).unwrap();
    }
    #[cfg(not(unix))]
    {
        let meta = fs::metadata(path).unwrap();
        let was_ro = meta.permissions().readonly();
        if was_ro {
            let mut perms = meta.permissions();
            perms.set_readonly(false);
            fs::set_permissions(path, perms).unwrap();
        }
        let file = File::options().write(true).open(path).unwrap();
        file.set_modified(SystemTime::now() - ago).unwrap();
        drop(file);
        if was_ro {
            let mut perms = fs::metadata(path).unwrap().permissions();
            perms.set_readonly(true);
            fs::set_permissions(path, perms).unwrap();
        }
    }
}

fn scan_bytes_recursive(path: &Path, needle: &[u8], hits: &mut Vec<String>) {
    let meta = fs::symlink_metadata(path).unwrap();
    if meta.is_file() {
        let data = fs::read(path).unwrap();
        if data.windows(needle.len()).any(|w| w == needle) {
            hits.push(path.display().to_string());
        }
        return;
    }
    if meta.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            scan_bytes_recursive(&entry.path(), needle, hits);
        }
    }
}

fn commit_create(
    journal: &mut Journal,
    cas: &CasStore,
    lower: &Path,
    branch: &str,
    rel: &str,
    content: &[u8],
) -> ContentHash {
    let abs = lower.join(rel);
    if let Some(parent) = abs.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&abs, content).unwrap();
    let out = cas.put_bytes(content).unwrap();
    let ev = make_event(
        OpKind::Create,
        branch,
        rel,
        FileState::default(),
        file_state(out.hash, out.size),
        None,
    );
    journal.commit(vec![ev]).unwrap();
    out.hash
}

#[allow(clippy::too_many_arguments)]
fn commit_write(
    journal: &mut Journal,
    cas: &CasStore,
    lower: &Path,
    branch: &str,
    rel: &str,
    old_hash: ContentHash,
    old_size: u64,
    new_content: &[u8],
    reason: Option<&str>,
) -> ContentHash {
    let abs = lower.join(rel);
    fs::write(&abs, new_content).unwrap();
    let out = cas.put_bytes(new_content).unwrap();
    let ev = make_event(
        OpKind::Write,
        branch,
        rel,
        file_state(old_hash, old_size),
        file_state(out.hash, out.size),
        reason,
    );
    journal.commit(vec![ev]).unwrap();
    out.hash
}

fn commit_unlink(
    journal: &mut Journal,
    lower: &Path,
    branch: &str,
    rel: &str,
    old_hash: ContentHash,
    old_size: u64,
) {
    let abs = lower.join(rel);
    if abs.exists() {
        fs::remove_file(&abs).unwrap();
    }
    let ev = make_event(
        OpKind::Unlink,
        branch,
        rel,
        file_state(old_hash, old_size),
        FileState::default(),
        None,
    );
    journal.commit(vec![ev]).unwrap();
}

#[test]
fn gc_never_deletes_live_objects_across_all_branches_and_tables() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "gc-live", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");

    let h_tree;
    let h_cp_only;
    let h_keep_window;
    let h_readset_only;
    let h_claim_dep;
    let h_conflict;

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();

        // 1. Live tree object.
        h_tree = commit_create(&mut journal, &cas, &lower, "main", "live.txt", b"live-tree");

        // 2. Checkpoint-only object: create, checkpoint, overwrite, then keep-events won't cover it.
        h_cp_only = commit_create(&mut journal, &cas, &lower, "main", "cp.txt", b"cp-v1");
        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp1".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let h_cp_v2 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "cp.txt",
            h_cp_only,
            5,
            b"cp-v2",
            None,
        );
        let _ = h_cp_v2;

        // 3. Claim-dep bound object: create, read into readsets, register claim, then unlink.
        h_claim_dep = commit_create(
            &mut journal,
            &cas,
            &lower,
            "main",
            "claimed.txt",
            b"claim-dep-v1",
        );
        journal
            .db()
            .upsert_readset_entry(
                &SessionId::new("s-claim"),
                &main,
                &RelPath::new("claimed.txt").unwrap(),
                &h_claim_dep,
                1,
                100,
            )
            .unwrap();
        drop(journal);

        let mut claim_db = MetaDb::open(state.join("meta.db")).unwrap();
        register_claim(
            &mut claim_db,
            RegisterClaim {
                branch_id: main.clone(),
                session_id: SessionId::new("s-claim"),
                actor_id: Some(ActorId::new("agent:test")),
                kind: ClaimKind::Summary,
                summary: "read claimed".into(),
                paths: Some(vec![RelPath::new("claimed.txt").unwrap()]),
            },
        )
        .unwrap();
        drop(claim_db);

        let (mut journal, _) = Journal::open(&state).unwrap();
        commit_unlink(&mut journal, &lower, "main", "claimed.txt", h_claim_dep, 12);

        // 4. ReadSet-only object (unreferenced by tree/checkpoints/events).
        h_readset_only = cas.put_bytes(b"readset-staging-buffer").unwrap().hash;
        journal
            .db()
            .upsert_readset_entry(
                &SessionId::new("s-other"),
                &main,
                &RelPath::new("unsealed.txt").unwrap(),
                &h_readset_only,
                99,
                200,
            )
            .unwrap();

        // 5. Conflict-only object.
        h_conflict = cas.put_bytes(b"conflict-base-v0").unwrap().hash;
        let mut conflict_ev = make_event(
            OpKind::Write,
            "main",
            "cfl.txt",
            file_state(h_tree, 9),
            file_state(h_tree, 9),
            None,
        );
        conflict_ev.meta.conflict_status = ConflictStatus::WriteWriteConflict {
            base: Some(h_conflict),
            prev: Some(h_tree),
            curr: Some(h_tree),
        };
        conflict_ev.meta.conflict = Some(ConflictEventMeta {
            conflict_id: Some("cfl-demo".into()),
            mode: ConflictMode::Sidecar,
            base_hash: Some(h_conflict),
            prev_hash: Some(h_tree),
            curr_hash: Some(h_tree),
            base_size: Some(16),
            prev_size: Some(9),
            curr_size: Some(9),
            ..Default::default()
        });
        journal.commit(vec![conflict_ev]).unwrap();

        // 6. Event within keep window.
        h_keep_window = commit_create(
            &mut journal,
            &cas,
            &lower,
            "main",
            "recent.txt",
            b"recent-window-bytes",
        );
    }

    // 7. Fork branch `feat` and add a live file on `feat` that does NOT exist on `main`.
    fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "feat".into(),
            source_rev: "@cp:cp1".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let h_feat_live;
    {
        let feat = BranchId::new("feat");
        let feat_dir = state.join("forks").join("feat");
        let (mut journal, _) = Journal::open_for_branch(&state, &feat).unwrap();
        h_feat_live = commit_create(
            &mut journal,
            &cas,
            &feat_dir,
            "feat",
            "feat_only.txt",
            b"feature-branch-secret",
        );
    }

    // Add an orphan object older than grace to verify GC actually ran.
    let h_orphan = cas.put_bytes(b"stray-orphan").unwrap().hash;
    set_mtime_past(&cas.object_path(&h_orphan), Duration::from_secs(600));

    let rep = run_gc(
        &state,
        &GcOptions {
            branch: Some(main),
            dry_run: false,
            grace_secs: 0,
            keep_events: Some(2),
        },
    )
    .unwrap();

    assert!(cas.contains(&h_tree));
    assert!(cas.contains(&h_cp_only));
    assert!(cas.contains(&h_keep_window));
    assert!(cas.contains(&h_readset_only));
    assert!(cas.contains(&h_claim_dep));
    assert!(cas.contains(&h_conflict));
    assert!(cas.contains(&h_feat_live));
    assert!(!cas.contains(&h_orphan));
    assert!(rep.deleted_objects >= 1);
}

#[test]
fn gc_deletes_orphan_and_stale_tmp_respecting_grace_and_dry_run() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "gc-grace", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        commit_create(&mut journal, &cas, &lower, "main", "keep.txt", b"keep-me");
    }

    let old_orphan = cas.put_bytes(b"orphan-old").unwrap().hash;
    let recent_orphan = cas.put_bytes(b"orphan-recent").unwrap().hash;
    set_mtime_past(&cas.object_path(&old_orphan), Duration::from_secs(600));

    let stale_part = cas.tmp_dir().join("123-stale.part");
    let fresh_part = cas.tmp_dir().join("456-fresh.part");
    let stale_cas_tmp = cas.cas_dir().join("stale.tmp");
    fs::write(&stale_part, b"stale part").unwrap();
    fs::write(&fresh_part, b"fresh part").unwrap();
    fs::write(&stale_cas_tmp, b"stale tmp").unwrap();
    set_mtime_past(&stale_part, Duration::from_secs(600));
    set_mtime_past(&stale_cas_tmp, Duration::from_secs(600));

    // Dry-run leaves everything untouched while reporting collectable counts.
    let dry = run_gc(
        &state,
        &GcOptions {
            branch: None,
            dry_run: true,
            grace_secs: 300,
            keep_events: None,
        },
    )
    .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.objects_scanned, 3);
    assert_eq!(dry.live_objects, 1);
    assert_eq!(dry.deleted_objects, 1);
    assert_eq!(dry.deleted_bytes, 10);
    assert_eq!(dry.skipped_recent, 1);
    assert_eq!(dry.tombstoned, 0);
    assert!(cas.contains(&old_orphan));
    assert!(stale_part.exists());
    assert!(stale_cas_tmp.exists());

    // Live run deletes only objects and tmp files older than grace_secs.
    let real = run_gc(
        &state,
        &GcOptions {
            branch: None,
            dry_run: false,
            grace_secs: 300,
            keep_events: None,
        },
    )
    .unwrap();
    assert!(!real.dry_run);
    assert_eq!(real.objects_scanned, 3);
    assert_eq!(real.live_objects, 1);
    assert_eq!(real.deleted_objects, 1);
    assert_eq!(real.deleted_bytes, 10);
    assert_eq!(real.skipped_recent, 1);
    assert!(!cas.contains(&old_orphan));
    assert!(cas.contains(&recent_orphan));
    assert!(!stale_part.exists());
    assert!(!stale_cas_tmp.exists());
    assert!(fresh_part.exists());
}

#[test]
fn gc_keep_events_prunes_old_event_only_objects_and_fsck_clean() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "gc-keep", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");

    let h1;
    let h2;
    let h3;
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        h1 = commit_create(&mut journal, &cas, &lower, "main", "f.txt", b"version-one");
        h2 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "f.txt",
            h1,
            11,
            b"version-two",
            None,
        );
        h3 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "f.txt",
            h2,
            11,
            b"version-three",
            None,
        );
        let _h4 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "f.txt",
            h3,
            13,
            b"version-four",
            None,
        );
    }

    let rep = run_gc(
        &state,
        &GcOptions {
            branch: None,
            dry_run: false,
            grace_secs: 0,
            keep_events: Some(1),
        },
    )
    .unwrap();
    assert!(!cas.contains(&h1));
    assert!(!cas.contains(&h2));
    assert!(cas.contains(&h3));
    assert_eq!(rep.deleted_objects, 2);
    assert_eq!(rep.tombstoned, 2);

    let (mut journal, open_report) = Journal::open(&state).unwrap();
    assert_eq!(
        journal.db().get_tombstone(&h1).unwrap().unwrap().reason,
        TombstoneReason::Gc
    );
    assert_eq!(
        journal.db().get_tombstone(&h2).unwrap().unwrap().reason,
        TombstoneReason::Gc
    );

    let router = PathRouter::load(&lower).unwrap();
    let fsck = recover_branch(
        &mut journal,
        &open_report,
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
    assert_eq!(fsck.dangling_refs, 0);
    assert_eq!(fsck.tombstoned_refs, 2);
}

#[test]
fn gc_and_purge_refuse_while_workspace_locked() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "locked-ws", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");
    let (_held_journal, _) = Journal::open(&state).unwrap();

    let gc_err = run_gc(
        &state,
        &GcOptions {
            branch: None,
            dry_run: false,
            grace_secs: 0,
            keep_events: None,
        },
    )
    .unwrap_err();
    assert!(matches!(gc_err, EpochError::Conflict(_)), "{gc_err:?}");

    let purge_err = run_purge(
        &state,
        &lower,
        &PurgeOptions {
            path: RelPath::new("absent.txt").unwrap(),
            dry_run: false,
            actor_id: None,
            session_id: None,
            tool: None,
        },
    )
    .unwrap_err();
    assert!(
        matches!(purge_err, EpochError::Conflict(_)),
        "{purge_err:?}"
    );
    drop(_held_journal);
    let _ = cas;
    let _ = main;
}

#[test]
fn purge_refuses_when_file_exists_in_tree_or_lower_dir() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "purge-exists", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");
    let h1;
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        h1 = commit_create(&mut journal, &cas, &lower, "main", "secret.txt", b"s1");
    }

    // 1. Exists in live tree_entries and lower_dir -> refused.
    let err = run_purge(
        &state,
        &lower,
        &PurgeOptions {
            path: RelPath::new("secret.txt").unwrap(),
            dry_run: false,
            actor_id: None,
            session_id: None,
            tool: None,
        },
    )
    .unwrap_err();
    assert!(matches!(err, EpochError::Conflict(_)), "{err:?}");
    assert!(err.to_string().contains("delete the file first"), "{err}");

    // 2. Unlinked in tree_entries, but still present on disk in lower_dir -> refused.
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        commit_unlink(&mut journal, &lower, "main", "secret.txt", h1, 2);
    }
    fs::write(lower.join("secret.txt"), b"recreated untracked").unwrap();
    let err2 = run_purge(
        &state,
        &lower,
        &PurgeOptions {
            path: RelPath::new("secret.txt").unwrap(),
            dry_run: false,
            actor_id: None,
            session_id: None,
            tool: None,
        },
    )
    .unwrap_err();
    assert!(matches!(err2, EpochError::Conflict(_)), "{err2:?}");
}

#[test]
fn purge_preserves_shared_objects_kept_by_other_paths() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "purge-shared", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");
    let shared_payload = b"SHARED_PAYLOAD_BYTES";
    let unique_payload = b"UNIQUE_SECRET_ONLY_FOR_A";
    let h_shared;
    let h_unique;
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        h_shared = commit_create(
            &mut journal,
            &cas,
            &lower,
            "main",
            "public.txt",
            shared_payload,
        );
        let h_a1 = commit_create(
            &mut journal,
            &cas,
            &lower,
            "main",
            "secret.txt",
            shared_payload,
        );
        assert_eq!(h_a1, h_shared);
        h_unique = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "secret.txt",
            h_a1,
            shared_payload.len() as u64,
            unique_payload,
            None,
        );
        commit_unlink(
            &mut journal,
            &lower,
            "main",
            "secret.txt",
            h_unique,
            unique_payload.len() as u64,
        );
    }

    let rep = run_purge(
        &state,
        &lower,
        &PurgeOptions {
            path: RelPath::new("secret.txt").unwrap(),
            dry_run: false,
            actor_id: None,
            session_id: None,
            tool: None,
        },
    )
    .unwrap();

    assert_eq!(rep.shared_objects_kept, 1);
    assert_eq!(rep.purged_objects, vec![h_unique]);
    assert!(cas.contains(&h_shared));
    assert!(!cas.contains(&h_unique));

    let (mut journal, open_report) = Journal::open(&state).unwrap();
    assert!(!journal.db().is_tombstoned(&h_shared).unwrap());
    assert!(journal.db().is_tombstoned(&h_unique).unwrap());
    let router = PathRouter::load(&lower).unwrap();
    let fsck = recover_branch(
        &mut journal,
        &open_report,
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
    assert_eq!(fsck.dangling_refs, 0);
    assert_eq!(fsck.tombstoned_refs, 1);
}

#[test]
fn purge_secret_wipes_entire_state_dir_and_integrates_with_fsck_restore_diff_history() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "purge-e2e", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");

    let secret_v1 = b"first edit SECRET_TOKEN_TEST_12345 alpha";
    let secret_v2 = b"second edit SECRET_TOKEN_TEST_12345 beta";
    let h_readme;
    let h_s1;
    let h_s2;

    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();

        h_readme = commit_create(
            &mut journal,
            &cas,
            &lower,
            "main",
            "readme.md",
            b"# hello\n",
        );
        h_s1 = commit_create(
            &mut journal,
            &cas,
            &lower,
            "main",
            "creds/secret.txt",
            secret_v1,
        );
        h_s2 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "creds/secret.txt",
            h_s1,
            secret_v1.len() as u64,
            secret_v2,
            Some("sensitive_audit_note_for_scrub_check"),
        );

        create_checkpoint_with_journal(
            &mut journal,
            &main,
            &CheckpointOptions {
                name: "cp-secret".into(),
                ..Default::default()
            },
        )
        .unwrap();

        commit_unlink(
            &mut journal,
            &lower,
            "main",
            "creds/secret.txt",
            h_s2,
            secret_v2.len() as u64,
        );
        commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "readme.md",
            h_readme,
            8,
            b"# modified after cp\n",
            None,
        );
    }

    // Plant lost+found quarantine copy and staging leftover containing the secret.
    let lf_dir = state.join("lost+found").join("rec-1");
    fs::create_dir_all(lf_dir.join("lower").join("creds")).unwrap();
    fs::write(lf_dir.join("lower").join("creds/secret.txt"), secret_v2).unwrap();
    let manifest = LostFoundManifest {
        recovery_id: "rec-1".into(),
        branch: "main".into(),
        created_ns: 1_700_000_000,
        items: vec![LostFoundItem {
            kind: "lower_dirty".into(),
            original_path: "creds/secret.txt".into(),
            branch: "main".into(),
            size: secret_v2.len() as u64,
            blake3: h_s2,
            reason: "unclean_shutdown".into(),
            tx_id: Some(2),
        }],
    };
    fs::write(
        lf_dir.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let staging_dir = state.join("staging").join("main");
    fs::create_dir_all(&staging_dir).unwrap();
    fs::write(staging_dir.join("42.stage"), secret_v1).unwrap();

    // Dry-run does not mutate anything.
    let dry = run_purge(
        &state,
        &lower,
        &PurgeOptions {
            path: RelPath::new("creds/secret.txt").unwrap(),
            dry_run: true,
            actor_id: None,
            session_id: None,
            tool: None,
        },
    )
    .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.purged_objects.len(), 2);
    assert_eq!(dry.checkpoints_affected, vec!["cp-secret".to_string()]);
    assert_eq!(dry.lost_found_removed, 1);
    assert_eq!(dry.purge_event_seq, None);
    assert!(cas.contains(&h_s1));
    assert!(cas.contains(&h_s2));

    // Real purge wipes everything physically.
    let rep = run_purge(
        &state,
        &lower,
        &PurgeOptions {
            path: RelPath::new("creds/secret.txt").unwrap(),
            dry_run: false,
            actor_id: None,
            session_id: None,
            tool: None,
        },
    )
    .unwrap();
    assert!(!rep.dry_run);
    assert_eq!(rep.purged_objects.len(), 2);
    assert_eq!(rep.shared_objects_kept, 0);
    assert_eq!(rep.events_scrubbed, 3);
    assert_eq!(rep.lost_found_removed, 1);
    assert_eq!(rep.checkpoints_affected, vec!["cp-secret".to_string()]);
    assert!(rep.purge_event_seq.is_some());
    assert!(!cas.contains(&h_s1));
    assert!(!cas.contains(&h_s2));
    assert!(cas.contains(&h_readme));
    assert!(!staging_dir.join("42.stage").exists());

    // Raw-byte scan of ENTIRE state_dir must find zero occurrences of the secret,
    // and meta.db must have scrubbed the pre-purge audit_reason.
    let mut secret_hits = Vec::new();
    scan_bytes_recursive(&state, b"SECRET_TOKEN_TEST_12345", &mut secret_hits);
    assert!(
        secret_hits.is_empty(),
        "secret bytes found in state_dir after purge: {secret_hits:?}"
    );
    let mut meta_note_hits = Vec::new();
    scan_bytes_recursive(
        &state.join("meta.db"),
        b"sensitive_audit_note_for_scrub_check",
        &mut meta_note_hits,
    );
    assert!(
        meta_note_hits.is_empty(),
        "scrubbed audit_reason still present in meta.db: {meta_note_hits:?}"
    );

    // fsck passes with 0 dangling refs and tombstoned_refs > 0.
    {
        let (mut journal, open_report) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let fsck = recover_branch(
            &mut journal,
            &open_report,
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
        assert_eq!(fsck.dangling_refs, 0);
        assert!(fsck.tombstoned_refs >= 2);
        assert!(fsck.damaged_checkpoints.is_empty());

        // OpKind::Purge is visible in history.
        let purge_events = journal
            .db()
            .query_history_ext(&HistoryFilterExt {
                op: Some(OpKind::Purge),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(purge_events.len(), 1);
        assert_eq!(purge_events[0].rel_path.as_str(), "creds/secret.txt");
        assert!(purge_events[0].after_state.content_hash.is_none());

        // Scrubbed events have audit_reason == "[PURGED]".
        let scrubbed_events = journal
            .db()
            .query_history_ext(&HistoryFilterExt {
                path: Some(RelPath::new("creds/secret.txt").unwrap()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        for ev in scrubbed_events {
            if ev.op != OpKind::Purge {
                assert_eq!(ev.meta.audit_reason.as_deref(), Some("[PURGED]"));
            }
        }
    }

    // diff involving cp-secret succeeds and shows [purged] marker instead of failing.
    let diff = diff_revisions(&state, &lower, &main, "@cp:cp-secret", "@head", &[]).unwrap();
    assert!(
        diff.unified_text.contains("[purged]"),
        "expected [purged] marker in diff:\n{}",
        diff.unified_text
    );

    // Modify readme.md on disk and restore cp-secret: succeeds, restores readme.md, skips purged path.
    fs::write(lower.join("readme.md"), b"changed").unwrap();
    let restore = restore_workspace(
        &state,
        &lower,
        &main,
        &RestoreOptions {
            rev: "@cp:cp-secret".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(restore.restored_files, 1);
    assert_eq!(fs::read(lower.join("readme.md")).unwrap(), b"# hello\n");
    assert!(!lower.join("creds/secret.txt").exists());
}

#[test]
fn e04_keep_events_uses_actual_branch_event_count_across_interleaved_branches() {
    let run_scenario = |interleave_side: bool, keep_events: u64| {
        let tmp = tempdir().unwrap();
        let lower = tmp.path().join("lower");
        let state = tmp.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        write_workspace_json(&state, "gc-e04", &lower).unwrap();

        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let main = BranchId::new("main");
        let side = BranchId::new("side");

        let h_a;
        let h_b;
        let h_c;
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &main)
                .unwrap();
        }

        // Fork `side` before `f.txt` is created on `main` so `side` does NOT hold `h_a` in tree_entries.
        fork_branch(
            &state,
            &lower,
            &main,
            &ForkOptions {
                new_branch: "side".into(),
                source_rev: "@head".into(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();

        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            h_a = commit_create(&mut journal, &cas, &lower, "main", "f.txt", b"payload-A");
            h_b = commit_write(
                &mut journal,
                &cas,
                &lower,
                "main",
                "f.txt",
                h_a,
                9,
                b"payload-B",
                None,
            );
        }

        let h_side = if interleave_side {
            let side_dir = state.join("forks").join("side");
            let (mut journal, _) = Journal::open_for_branch(&state, &side).unwrap();
            Some(commit_create(
                &mut journal,
                &cas,
                &side_dir,
                "side",
                "side.txt",
                b"side-interleaved-write",
            ))
        } else {
            None
        };

        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            h_c = commit_write(
                &mut journal,
                &cas,
                &lower,
                "main",
                "f.txt",
                h_b,
                9,
                b"payload-C",
                None,
            );
        }

        let rep = run_gc(
            &state,
            &GcOptions {
                branch: Some(main.clone()),
                dry_run: false,
                grace_secs: 0,
                keep_events: Some(keep_events),
            },
        )
        .unwrap();

        (tmp, cas, h_a, h_b, h_c, h_side, rep)
    };

    // Paired test: `main` last 2 writes are A->B and B->C (`keep_events=2`).
    // Both without and with an interleaved write on `side`, `h_a` (before_state of A->B) MUST stay alive!
    for interleave in [false, true] {
        let (_tmp, cas, h_a, h_b, h_c, h_side, rep) = run_scenario(interleave, 2);
        assert!(
            cas.contains(&h_a),
            "interleave={interleave}: h_a must be protected by last 2 events on main"
        );
        assert!(cas.contains(&h_b));
        assert!(cas.contains(&h_c));
        if let Some(hs) = h_side {
            assert!(cas.contains(&hs));
        }
        assert_eq!(rep.deleted_objects, 0, "interleave={interleave}");
    }

    // `keep_events=1` on interleaved `main`: protects B->C (`h_b`, `h_c`), collects `h_a`.
    {
        let (_tmp, cas, h_a, h_b, h_c, h_side, rep) = run_scenario(true, 1);
        assert!(!cas.contains(&h_a));
        assert!(cas.contains(&h_b));
        assert!(cas.contains(&h_c));
        assert!(cas.contains(&h_side.unwrap()));
        assert_eq!(rep.deleted_objects, 1);
        assert_eq!(rep.tombstoned, 1);
    }

    // `keep_events=0` on `main`: protects only active tree_entries (`h_c` and `h_side`), collects `h_a` and `h_b`.
    {
        let (_tmp, cas, h_a, h_b, h_c, h_side, rep) = run_scenario(true, 0);
        assert!(!cas.contains(&h_a));
        assert!(!cas.contains(&h_b));
        assert!(cas.contains(&h_c));
        assert!(cas.contains(&h_side.unwrap()));
        assert_eq!(rep.deleted_objects, 2);
        assert_eq!(rep.tombstoned, 2);
    }

    // `keep_events=100` (`N > history_len`): protects everything.
    {
        let (_tmp, cas, h_a, h_b, h_c, h_side, rep) = run_scenario(true, 100);
        assert!(cas.contains(&h_a));
        assert!(cas.contains(&h_b));
        assert!(cas.contains(&h_c));
        assert!(cas.contains(&h_side.unwrap()));
        assert_eq!(rep.deleted_objects, 0);
    }
}

#[test]
fn e05_fork_from_gc_reclaimed_revision_fails_cleanly_with_zero_drift() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    write_workspace_json(&state, "fork-e05", &lower).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let main = BranchId::new("main");
    let h1;
    let h2;
    let seq1;
    let seq2;
    {
        let (mut journal, _) = Journal::open(&state).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        h1 = commit_create(&mut journal, &cas, &lower, "main", "f.txt", b"content-A");
        seq1 = journal.db().max_seq_for_branch(&main).unwrap().unwrap();
        h2 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "f.txt",
            h1,
            9,
            b"content-B",
            None,
        );
        seq2 = journal.db().max_seq_for_branch(&main).unwrap().unwrap();
        let _h3 = commit_write(
            &mut journal,
            &cas,
            &lower,
            "main",
            "f.txt",
            h2,
            9,
            b"content-C",
            None,
        );
    }

    // Reclaim older history with keep_events=1 -> seq1 (`content-A`) is GC'd while seq2 (`content-B`) remains alive.
    let rep = run_gc(
        &state,
        &GcOptions {
            branch: None,
            dry_run: false,
            grace_secs: 0,
            keep_events: Some(1),
        },
    )
    .unwrap();
    assert!(!cas.contains(&h1));
    assert!(cas.contains(&h2));
    assert_eq!(rep.deleted_objects, 1);

    let event_count_before = MetaDb::open_read_only(state.join("meta.db"))
        .unwrap()
        .event_count()
        .unwrap();

    // 1. Forking from GC'd @seq:1 MUST fail with an explicit error and leave 0 residual dirs/DB rows/drift.
    let err = fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "fork-gc".into(),
            source_rev: format!("@seq:{seq1}"),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("f.txt") || err.to_string().contains("CAS"),
        "expected descriptive missing-blob error, got: {err}"
    );
    assert!(
        !state.join("forks").exists(),
        "forks dir must not be created on failed preflight"
    );
    let ro = MetaDb::open_read_only(state.join("meta.db")).unwrap();
    assert!(ro.get_branch(&BranchId::new("fork-gc")).unwrap().is_none());
    assert_eq!(ro.event_count().unwrap(), event_count_before);
    drop(ro);

    // 2. Forking from alive @seq:2 MUST succeed and read `content-B`.
    let alive_rec = fork_branch(
        &state,
        &lower,
        &main,
        &ForkOptions {
            new_branch: "fork-alive".into(),
            source_rev: format!("@seq:{seq2}"),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    assert_eq!(alive_rec.branch_id.as_str(), "fork-alive");
    let alive_dir = state.join("forks").join("fork-alive");
    assert_eq!(fs::read(alive_dir.join("f.txt")).unwrap(), b"content-B");

    // 3. Offline fsck on both `main` and `fork-alive` reports 0 warnings and 0 drifted_paths.
    let router = PathRouter::load(&lower).unwrap();
    for (b, work) in [(main, lower), (BranchId::new("fork-alive"), alive_dir)] {
        let (mut journal, open_rep) = Journal::open(&state).unwrap();
        let fsck = recover_branch(
            &mut journal,
            &open_rep,
            &state,
            &work,
            &b,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(fsck.ok, "branch {b} errors: {:?}", fsck.errors);
        assert!(
            fsck.warnings.is_empty(),
            "branch {b} warnings: {:?}",
            fsck.warnings
        );
        assert_eq!(fsck.lower_sync.drifted_paths, 0, "branch {b} drift");
    }
}
