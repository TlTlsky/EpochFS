//! Unit tests for intercepted VFS operations.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use crate::cas::CasStore;
use crate::coalesce::{DraftEvent, PathRoute};
use crate::intercept::backing::{
    VfsEntryKind, capture_state_from_path, errno, open_flags, open_with_raw_flags,
};
use crate::intercept::handles::{
    HandleKind, OpenHandle, SetattrSpec, TrackedOpenMode, ViewSessionCore,
};
use crate::intercept::{InterceptConfig, SharedInterceptRuntime};
use crate::model::{
    ActorId, BranchId, ConflictMode, ContentHash, EventMeta, EvidenceSource, FileKind, FileState,
    InodeId, OpKind, RelPath, Result as CoreResult, SessionId, ToolContext, TrustLevel,
};
use crate::platform::{AttributedIdentity, AttributionProbe};
use crate::runtime::ROOT_INODE_ID;
use crate::staging::{PendingFileTime, apply_file_times};
use crate::wal_meta::Journal;

use super::*;

struct DummyProbe;

impl AttributionProbe for DummyProbe {
    fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        Ok(AttributedIdentity {
            actor_id: ActorId::new("user:local"),
            session_id: SessionId::new("local"),
            tool: ToolContext {
                tool_name: "test".into(),
                pid,
                ppid: 1,
                exe_basename: "test".into(),
            },
            trust_level: TrustLevel::L1,
            evidence: EvidenceSource::UntrackedUid,
        })
    }
}

#[test]
fn readdir_does_not_insert_inodes_and_balances_pin_counts() {
    let dir = tempfile::TempDir::new().unwrap();
    fs::write(dir.path().join("a.txt"), b"a").unwrap();
    fs::write(dir.path().join("b.txt"), b"b").unwrap();
    fs::write(dir.path().join(".epochfs-promote.123.1"), b"tmp").unwrap();

    let core = ViewSessionCore::new(dir.path().to_path_buf());
    let entries = core.read_dir_entries(ROOT_INODE_ID).unwrap();
    assert_eq!(entries.len(), 4);
    assert!(!entries.iter().any(|e| e.name == ".epochfs-promote.123.1"));
    assert_eq!(core.inodes.get_ino(Path::new("a.txt")), None);
    assert_eq!(core.inodes.get_ino(Path::new("b.txt")), None);

    let ino_a = core.inodes.get_or_alloc(PathBuf::from("a.txt"));
    core.bump_nlookup(ino_a);
    assert_eq!(core.inodes.pin_count(ino_a), 1);

    let fh_a = core.alloc_fh();
    let file_a =
        open_with_raw_flags(&dir.path().join("a.txt"), open_flags::O_RDONLY, None, 0).unwrap();
    core.insert_handle(
        fh_a,
        OpenHandle {
            ino: ino_a,
            kind: HandleKind::Passthrough {
                file: file_a,
                dirty: false,
            },
        },
    );
    assert_eq!(core.inodes.pin_count(ino_a), 2);

    core.release_nlookup(ino_a, 1);
    assert_eq!(core.inodes.pin_count(ino_a), 1);
    assert_eq!(core.inodes.get_ino(Path::new("a.txt")), Some(ino_a));

    core.inodes.remove_path(Path::new("a.txt"));
    assert_eq!(core.inodes.get_ino(Path::new("a.txt")), None);
    assert_eq!(core.inodes.get_live_rel(ino_a), None);
    assert_eq!(core.inodes.get_rel(ino_a), Some(PathBuf::from("a.txt")));

    core.remove_handle(fh_a);
    assert_eq!(core.inodes.pin_count(ino_a), 0);
    assert_eq!(core.inodes.get_rel(ino_a), None);
}

#[test]
fn getattr_falls_back_to_open_handle_when_unlinked_and_prefers_tracked_writable() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(50),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

    let file_path = lower_dir.join("ephemeral.txt");
    fs::write(&file_path, b"hello").unwrap();
    let ino = core.inodes.get_or_alloc(PathBuf::from("ephemeral.txt"));

    let ro_fh = core.alloc_fh();
    let ro_file = open_with_raw_flags(&file_path, open_flags::O_RDONLY, None, 0).unwrap();
    let ro_state = capture_state_from_path(&file_path, None).unwrap();
    let ro_ident = core
        .intercept
        .as_ref()
        .unwrap()
        .resolve_caller(std::process::id(), 1000);
    core.insert_handle(
        ro_fh,
        OpenHandle {
            ino,
            kind: HandleKind::TrackedReadOnly {
                file: ro_file,
                rel_path: RelPath::new("ephemeral.txt").unwrap(),
                committed_state: ro_state,
                open_identity: ro_ident,
                active_cross_writers: Vec::new(),
                recorded_read_gen: AtomicU64::new(0),
                inline_bytes: None,
            },
        },
    );

    let before = capture_state_from_path(&file_path, None).unwrap();
    let open_id = core
        .intercept
        .as_ref()
        .unwrap()
        .resolve_caller(std::process::id(), 1000);
    let (wr_fh, _) = core
        .open_tracked_writable(
            ino,
            &file_path,
            open_flags::O_RDWR,
            TrackedOpenMode::Existing,
            before,
            std::process::id(),
            open_id,
        )
        .unwrap();

    fs::remove_file(&file_path).unwrap();
    core.inodes.remove_path(Path::new("ephemeral.txt"));
    core.mark_unlinked_handles(ino);

    assert_eq!(core.find_open_handle_id(ino), Some(wr_fh));
    assert_eq!(core.stat_ino_or_fh(ino, None).unwrap().size, 5);
}

#[test]
fn stat_handle_reflects_staged_pending_times_and_engine_poison_blocks_writes() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(50),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

    let file_path = lower_dir.join("timed.txt");
    fs::write(&file_path, b"v1").unwrap();
    let ino = core.inodes.get_or_alloc(PathBuf::from("timed.txt"));
    let before = capture_state_from_path(&file_path, None).unwrap();
    let open_id = core
        .intercept
        .as_ref()
        .unwrap()
        .resolve_caller(std::process::id(), 1000);
    let (fh, _) = core
        .open_tracked_writable(
            ino,
            &file_path,
            open_flags::O_RDWR,
            TrackedOpenMode::Existing,
            before,
            std::process::id(),
            open_id,
        )
        .unwrap();

    let pft = PendingFileTime::Exact {
        secs: 1_700_000_999,
        nsecs: 0,
    };
    {
        core.handles
            .with_handle_mut(fh, |h| {
                if let HandleKind::TrackedWritable(tw) = &mut h.kind {
                    let mut st = shared
                        .staging
                        .materialize_from_file(fh, tw.lower_file.as_ref().unwrap(), false)
                        .unwrap();
                    st.write_at(0, b"v2").unwrap();
                    tw.mark_dirty();
                    tw.pending_mtime = pft;
                    apply_file_times(st.file(), PendingFileTime::Omit, tw.pending_mtime).unwrap();
                    tw.staged = Some(st);
                }
            })
            .unwrap();
    }

    let attr = core.stat_ino_or_fh(ino, Some(fh)).unwrap();
    assert_eq!(attr.mtime, UNIX_EPOCH + Duration::from_secs(1_700_000_999));

    // Poison engine with oversized payload and assert EIO
    let mut oversized = DraftEvent {
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("user:local"),
        session_id: SessionId::new("local"),
        tool: ToolContext {
            tool_name: "test".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "test".into(),
        },
        trust_level: TrustLevel::L1,
        evidence: EvidenceSource::UntrackedUid,
        op: OpKind::Write,
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new("huge.txt").unwrap(),
        dst_path: None,
        inode_id: InodeId(2),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            ..EventMeta::default()
        },
    }
    .into_workspace_event();
    oversized.meta.audit_reason = Some("x".repeat(crate::wal_meta::MAX_PAYLOAD_LEN + 64));
    assert_eq!(shared.commit_events_errno(vec![oversized]), Err(errno::EIO));
    assert!(shared.engine.has_error());
    assert_eq!(shared.commit_events_errno(Vec::new()), Err(errno::EIO));
}

#[test]
fn on_external_access_skips_probe_without_pending_write() {
    #[derive(Default)]
    struct CountingProbe {
        calls: AtomicUsize,
    }

    impl AttributionProbe for CountingProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new(format!("s-{pid}")),
                tool: ToolContext {
                    tool_name: "rustc".into(),
                    pid,
                    ppid: 1,
                    exe_basename: "rustc".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::CgroupScope,
            })
        }
    }

    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("hot.rs"), b"fn main() {}\n").unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let counting_probe = Arc::new(CountingProbe::default());
    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::clone(&counting_probe) as Arc<dyn AttributionProbe>,
    )
    .unwrap();

    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ctx = core.intercept.as_ref().unwrap();
    let rel_path = RelPath::new("hot.rs").unwrap();

    ctx.on_external_access(&rel_path, 1001, 1000).unwrap();
    assert_eq!(counting_probe.calls.load(Ordering::Relaxed), 0);

    shared
        .submit_write_errno(DraftEvent {
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("s-1001"),
            tool: ToolContext {
                tool_name: "rustc".into(),
                pid: 1001,
                ppid: 1,
                exe_basename: "rustc".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::CgroupScope,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: rel_path.clone(),
            dst_path: None,
            inode_id: InodeId(2),
            before_state: FileState::default(),
            after_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: 13,
                mode: 0o644,
                content_hash: Some(ContentHash::of(b"fn main() {}\n")),
            },
            meta: EventMeta {
                coalesced_count: 1,
                ..EventMeta::default()
            },
        })
        .unwrap();
    ctx.on_external_access(&rel_path, 1002, 1000).unwrap();
    assert_eq!(counting_probe.calls.load(Ordering::Relaxed), 1);
    assert!(
        !shared
            .engine
            .has_pending_write(&BranchId::new("main"), &rel_path)
    );
}

#[cfg(unix)]
#[test]
fn symlink_op_persists_target_bytes_in_cas() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(50),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

    let target = Path::new("src/real.rs");
    let attr = core
        .symlink_op(
            std::process::id(),
            1000,
            ROOT_INODE_ID,
            OsStr::new("link.rs"),
            target,
        )
        .unwrap();
    assert_eq!(attr.kind, VfsEntryKind::Symlink);

    let expected_hash = ContentHash::of(b"src/real.rs");
    assert!(shared.cas.contains(&expected_hash));
    assert_eq!(shared.cas.get(&expected_hash).unwrap(), b"src/real.rs");

    // Also verify `capture_state_from_path` with `Some(&cas)` stores symlink bytes.
    let link2 = lower_dir.join("link2.rs");
    std::os::unix::fs::symlink("other/target.txt", &link2).unwrap();
    let st2 = capture_state_from_path(&link2, Some(&shared.cas)).unwrap();
    let hash2 = ContentHash::of(b"other/target.txt");
    assert_eq!(st2.kind, Some(FileKind::Symlink));
    assert_eq!(st2.content_hash, Some(hash2));
    assert_eq!(shared.cas.get(&hash2).unwrap(), b"other/target.txt");
}

#[test]
fn active_handle_registry_tracks_across_views_and_cleans_up_on_remove_and_destroy() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(lower_dir.join("target")).unwrap();
    fs::write(lower_dir.join("a.txt"), b"alpha").unwrap();
    fs::write(lower_dir.join("b.txt"), b"beta").unwrap();
    fs::write(lower_dir.join("target/out.o"), b"obj").unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();

    let view1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v1");
    let view2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v2");

    let ino_a = view1.inodes.get_or_alloc(PathBuf::from("a.txt"));
    let ino_b = view2.inodes.get_or_alloc(PathBuf::from("b.txt"));
    let ino_bypass = view1.inodes.get_or_alloc(PathBuf::from("target/out.o"));

    // Read-only and bypassed handles must NOT appear in `ActiveHandleRegistry`.
    let (fh_ro, _) = view1
        .open_existing(101, 1000, ino_a, open_flags::O_RDONLY)
        .unwrap();
    let (fh_bypass, _) = view1
        .open_existing(101, 1000, ino_bypass, open_flags::O_RDWR)
        .unwrap();
    assert!(shared.active_handles().is_empty());
    assert!(shared.snapshot_in_flight_handles().is_empty());

    // TrackedWritable handles across two views are registered and track dirty toggles.
    let (fh_a, _) = view1
        .open_existing(201, 1000, ino_a, open_flags::O_RDWR)
        .unwrap();
    let (_fh_b, _) = view2
        .open_existing(202, 1000, ino_b, open_flags::O_RDWR)
        .unwrap();
    assert_eq!(shared.active_handles().len(), 2);

    let snap1 = shared.snapshot_in_flight_handles();
    assert_eq!(snap1.len(), 2);
    assert_eq!(snap1[0].rel_path.as_str(), "a.txt");
    assert_eq!(snap1[0].pid, 201);
    assert!(!snap1[0].dirty);
    assert_eq!(snap1[1].rel_path.as_str(), "b.txt");
    assert_eq!(snap1[1].pid, 202);
    assert!(!snap1[1].dirty);

    view1.write_handle(201, fh_a, 0, b"ALPHA!").unwrap();
    let snap2 = shared.snapshot_in_flight_handles();
    assert!(snap2[0].dirty);
    assert!(!snap2[1].dirty);

    view1.seal_handle_caller(201, 1000, fh_a, false).unwrap();
    let snap3 = shared.snapshot_in_flight_handles();
    assert!(!snap3[0].dirty);

    // `remove_handle` unregisters `fh_a`; `release_all_view_pins` (via `destroy`) unregisters `fh_b`.
    view1.remove_handle(fh_ro);
    view1.remove_handle(fh_bypass);
    view1.remove_handle(fh_a);
    assert_eq!(shared.active_handles().len(), 1);
    assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

    view2.destroy();
    assert!(shared.active_handles().is_empty());
    assert!(shared.snapshot_in_flight_handles().is_empty());
}

#[test]
fn detached_handle_returns_estale_and_releases_cleanly_without_promoting() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    let doc_abs = lower_dir.join("doc.txt");
    fs::write(&doc_abs, b"original").unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

    let ino = core.inodes.get_or_alloc(PathBuf::from("doc.txt"));
    let (fh, _) = core
        .open_existing(301, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    core.write_handle(301, fh, 0, b"stale-draft").unwrap();

    let stage_path = shared.staging().staging_dir().join(format!("{fh}.stage"));
    assert!(stage_path.exists());

    // Without `force`, restore check rejects with Conflict and leaves handle attached.
    let err = shared
        .check_or_detach_handles_for_restore(&[], false)
        .unwrap_err();
    assert!(matches!(err, crate::model::EpochError::Conflict(_)));
    assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

    // Non-overlapping path does not detach `doc.txt`.
    assert_eq!(
        shared
            .check_or_detach_handles_for_restore(&[RelPath::new("other.txt").unwrap()], true)
            .unwrap(),
        0
    );
    assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

    // Overlapping restore with `force = true` detaches the handle.
    assert_eq!(
        shared
            .check_or_detach_handles_for_restore(&[RelPath::new("doc.txt").unwrap()], true)
            .unwrap(),
        1
    );
    assert!(shared.snapshot_in_flight_handles().is_empty());

    // Subsequent read, write, flush, fsync, seal, and handle setattr all return ESTALE.
    assert_eq!(core.read_handle(fh, 0, 16), Err(errno::ESTALE));
    assert_eq!(core.write_handle(301, fh, 0, b"more"), Err(errno::ESTALE));
    assert_eq!(core.flush_handle(301, 1000, fh), Err(errno::ESTALE));
    assert_eq!(core.fsync_handle(301, 1000, fh, false), Err(errno::ESTALE));
    assert_eq!(
        core.seal_handle_caller(301, 1000, fh, false),
        Err(errno::ESTALE)
    );
    assert_eq!(
        core.setattr_op(
            301,
            1000,
            ino,
            SetattrSpec {
                mode: Some(0o600),
                fh: Some(fh),
                ..Default::default()
            },
        ),
        Err(errno::ESTALE)
    );

    // Simulate restore rewriting `lower_dir/doc.txt`.
    fs::write(&doc_abs, b"restored-v2").unwrap();

    // Path-based setattr on restored file succeeds while detached handle awaits release.
    let path_attr = core
        .setattr_op(
            301,
            1000,
            ino,
            SetattrSpec {
                mode: Some(0o640),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(path_attr.size, 11);

    // `release_handle` cleans up staged file and handle without promoting stale bytes or failing.
    core.release_handle(301, 1000, fh).unwrap();
    assert!(!stage_path.exists());
    assert!(!core.handles.contains_key(&fh));
    assert!(shared.active_handles().is_empty());
    assert_eq!(fs::read(&doc_abs).unwrap(), b"restored-v2");

    // Confirm no stale Write event with "stale-draft" was committed.
    shared.flush_coalescer().unwrap();
    let events = shared
        .engine
        .with_journal_mut(false, |j| {
            j.db()
                .query_history(&crate::version::HistoryFilter::default())
        })
        .unwrap();
    assert!(
        events
            .iter()
            .all(|ev| ev.after_state.content_hash != Some(ContentHash::of(b"stale-draft")))
    );
}

#[test]
fn restore_barrier_helpers_reload_router_and_prune_inodes() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("gone.txt"), b"x").unwrap();
    fs::write(lower_dir.join("keep.txt"), b"y").unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(50),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();

    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ino_gone = core.inodes.get_or_alloc(PathBuf::from("gone.txt"));
    let ino_keep = core.inodes.get_or_alloc(PathBuf::from("keep.txt"));

    assert_eq!(
        shared.route(&RelPath::new("scratch.tmp").unwrap()),
        PathRoute::Tracked
    );
    {
        let _write_guard = shared.write_restore_barrier();
        fs::write(lower_dir.join(".epochfsignore"), b"*.tmp\n").unwrap();
        shared.reload_router();
        shared.remove_inodes_for_paths(&[RelPath::new("gone.txt").unwrap()]);
    }
    assert!(matches!(
        shared.route(&RelPath::new("scratch.tmp").unwrap()),
        PathRoute::Bypassed { .. }
    ));
    assert_eq!(core.inodes.get_ino(Path::new("gone.txt")), None);
    assert_eq!(core.inodes.get_rel(ino_gone), None);
    assert_eq!(core.inodes.get_ino(Path::new("keep.txt")), Some(ino_keep));

    // Verify `write_restore_barrier` blocks concurrent mutating VFS op until dropped.
    let write_guard = shared.write_restore_barrier();
    let shared_clone = Arc::clone(&shared);
    let completed = Arc::new(AtomicBool::new(false));
    let completed_clone = Arc::clone(&completed);
    let handle = std::thread::spawn(move || {
        let v2 = ViewSessionCore::with_shared_runtime(shared_clone, "v2");
        v2.mkdir_op(401, 1000, ROOT_INODE_ID, OsStr::new("sub"), 0o755, 0)
            .unwrap();
        completed_clone.store(true, Ordering::Release);
    });
    std::thread::sleep(Duration::from_millis(40));
    assert!(!completed.load(Ordering::Acquire));
    drop(write_guard);
    handle.join().unwrap();
    assert!(completed.load(Ordering::Acquire));
}

#[test]
fn create_checkpoint_live_and_restore_live_handle_conflict_detach_estale_and_inode_invalidation() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let pid = std::process::id();

    // Create and seal `app.txt` = b"v1\n".
    let (attr_app, fh_init, _) = core
        .create_file(
            pid,
            1000,
            ROOT_INODE_ID,
            OsStr::new("app.txt"),
            0o644,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
        )
        .unwrap();
    core.write_handle(pid, fh_init, 0, b"v1\n").unwrap();
    core.release_handle(pid, 1000, fh_init).unwrap();

    let cp1 = shared
        .create_checkpoint_live(
            "cp-v1",
            Some("baseline".into()),
            Some((ActorId::new("user:local"), SessionId::new("s1"))),
        )
        .unwrap();
    assert!(cp1.in_flight_handles.is_empty());
    assert_eq!(cp1.note.as_deref(), Some("baseline"));

    // Create and seal `extra.txt` (kept pinned via `nlookup` to verify inode invalidation).
    let (attr_extra, fh_extra, _) = core
        .create_file(
            pid,
            1000,
            ROOT_INODE_ID,
            OsStr::new("extra.txt"),
            0o644,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
        )
        .unwrap();
    core.write_handle(pid, fh_extra, 0, b"extra\n").unwrap();
    core.release_handle(pid, 1000, fh_extra).unwrap();
    let ino_extra = attr_extra.ino;
    assert_eq!(core.inodes.get_ino(Path::new("extra.txt")), Some(ino_extra));
    assert!(core.inodes.is_live(ino_extra));

    // Re-open `app.txt` writable and leave dirty bytes in staging without sealing.
    let (fh_app, _) = core
        .open_existing(pid, 1000, attr_app.ino, open_flags::O_RDWR)
        .unwrap();
    core.write_handle(pid, fh_app, 0, b"dirty-in-flight")
        .unwrap();

    let cp2 = shared
        .create_checkpoint_live("cp-in-flight", None, None)
        .unwrap();
    assert_eq!(cp2.in_flight_handles.len(), 1);
    assert_eq!(cp2.in_flight_handles[0].rel_path.as_str(), "app.txt");
    assert!(cp2.in_flight_handles[0].dirty);
    assert_eq!(cp2.in_flight_handles[0].pid, pid);
    assert_eq!(
        cp2.in_flight_handles[0].actor_id,
        ActorId::new("user:local")
    );
    assert_eq!(cp2.in_flight_handles[0].session_id, SessionId::new("local"));

    // Without `force`, `restore_live` rejects with `Conflict` listing pid/actor/session/path and mutates nothing.
    let err = shared
        .restore_live(crate::version::RestoreOptions {
            rev: "cp-v1".into(),
            force: false,
            ..Default::default()
        })
        .unwrap_err();
    match err {
        crate::model::EpochError::Conflict(msg) => {
            assert!(msg.contains("app.txt"), "unexpected conflict: {msg}");
            assert!(msg.contains(&pid.to_string()), "unexpected conflict: {msg}");
            assert!(msg.contains("user:local"), "unexpected conflict: {msg}");
            assert!(msg.contains("local"), "unexpected conflict: {msg}");
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
    assert!(lower_dir.join("extra.txt").exists());
    assert_eq!(fs::read(lower_dir.join("app.txt")).unwrap(), b"v1\n");
    assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

    // With `force = true`, `restore_live` detaches overlapping handles, deletes `extra.txt`,
    // clears `extra.txt` from `inodes`, and restores `app.txt`.
    let report = shared
        .restore_live(crate::version::RestoreOptions {
            rev: "cp-v1".into(),
            force: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(report.detached_handles, 1);
    assert_eq!(report.deleted_files, 1);
    assert!(!lower_dir.join("extra.txt").exists());
    assert_eq!(fs::read(lower_dir.join("app.txt")).unwrap(), b"v1\n");
    assert_eq!(core.inodes.get_ino(Path::new("extra.txt")), None);
    assert!(!core.inodes.is_live(ino_extra));
    assert!(shared.snapshot_in_flight_handles().is_empty());

    // Subsequent operations on detached handle return ESTALE.
    assert_eq!(core.read_handle(fh_app, 0, 16), Err(errno::ESTALE));
    assert_eq!(
        core.write_handle(pid, fh_app, 0, b"more"),
        Err(errno::ESTALE)
    );
    assert_eq!(core.flush_handle(pid, 1000, fh_app), Err(errno::ESTALE));
    assert_eq!(
        core.fsync_handle(pid, 1000, fh_app, false),
        Err(errno::ESTALE)
    );
    assert_eq!(
        core.setattr_op(
            pid,
            1000,
            attr_app.ino,
            SetattrSpec {
                mode: Some(0o600),
                fh: Some(fh_app),
                ..Default::default()
            },
        ),
        Err(errno::ESTALE)
    );

    // Releasing the detached handle discards staging without overwriting restored `app.txt`.
    core.release_handle(pid, 1000, fh_app).unwrap();
    assert_eq!(fs::read(lower_dir.join("app.txt")).unwrap(), b"v1\n");
}

#[test]
fn read_handle_returns_estale_when_detached() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("clean.txt"), b"clean-bytes").unwrap();
    fs::write(lower_dir.join("staged.txt"), b"initial").unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(DummyProbe),
    )
    .unwrap();
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

    let ino_clean = core.inodes.get_or_alloc(PathBuf::from("clean.txt"));
    let ino_staged = core.inodes.get_or_alloc(PathBuf::from("staged.txt"));

    // 1. Unstaged TrackedWritable handle (`staged: None, lower_file: Some(...)`)
    let (fh_clean, _) = core
        .open_existing(501, 1000, ino_clean, open_flags::O_RDWR)
        .unwrap();
    assert_eq!(core.read_handle(fh_clean, 0, 32).unwrap(), b"clean-bytes");

    // 2. Staged TrackedWritable handle (`staged: Some(...)`)
    let (fh_staged, _) = core
        .open_existing(501, 1000, ino_staged, open_flags::O_RDWR)
        .unwrap();
    core.write_handle(501, fh_staged, 0, b"staged-v2").unwrap();
    assert_eq!(core.read_handle(fh_staged, 0, 32).unwrap(), b"staged-v2");

    // Detach both handles and verify `read_handle` returns `ESTALE` for both.
    assert_eq!(
        shared
            .check_or_detach_handles_for_restore(&[], true)
            .unwrap(),
        2
    );
    assert_eq!(core.read_handle(fh_clean, 0, 32), Err(errno::ESTALE));
    assert_eq!(core.read_handle(fh_staged, 0, 32), Err(errno::ESTALE));

    core.release_handle(501, 1000, fh_clean).unwrap();
    core.release_handle(501, 1000, fh_staged).unwrap();
}

/// Resolves every view to its own `agent:<view>` actor / `<view>` session (per-session mounts).
struct PerViewProbe;

impl AttributionProbe for PerViewProbe {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        Ok(AttributedIdentity {
            actor_id: ActorId::new(format!("agent:{view_id}")),
            session_id: SessionId::new(view_id),
            tool: ToolContext {
                tool_name: "test".into(),
                pid,
                ppid: 1,
                exe_basename: "test".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
        })
    }
}

fn shared_runtime_with_files(
    dir: &Path,
    files: &[(&str, &[u8])],
    probe: Arc<dyn AttributionProbe>,
) -> (PathBuf, Arc<SharedInterceptRuntime>) {
    let state_dir = dir.join("state");
    let lower_dir = dir.join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    for (rel, bytes) in files {
        fs::write(lower_dir.join(rel), bytes).unwrap();
    }
    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(200),
        },
        probe,
    )
    .unwrap();
    (lower_dir, shared)
}

fn conflict_count(shared: &SharedInterceptRuntime) -> usize {
    shared.flush_coalescer().unwrap();
    shared
        .engine
        .with_journal_mut(false, |j| {
            j.db()
                .list_conflicts(None, crate::model::ConflictStatusFilter::All, None)
        })
        .unwrap()
        .len()
}

#[test]
fn immediate_and_deferred_seals_hash_actual_staged_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let (lower, shared) = shared_runtime_with_files(
        dir.path(),
        &[("sync", b"old"), ("deferred", b"old")],
        Arc::new(PerViewProbe),
    );
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
    for (name, immediate) in [("sync", true), ("deferred", false)] {
        let ino = view.inodes.get_or_alloc(PathBuf::from(name));
        let (fh, _) = view
            .open_existing(10, 1000, ino, open_flags::O_RDWR | open_flags::O_TRUNC)
            .unwrap();
        let mut expected = vec![if immediate { 1 } else { 2 }; 1024 * 1024 + 13];
        for (i, chunk) in expected.chunks(65_536).enumerate() {
            view.write_handle(10, fh, (i * 65_536) as i64, chunk)
                .unwrap();
        }
        // Neither the sequential write stream nor the tracked length proves the digest.
        view.write_handle(10, fh, 65_534, b"patch").unwrap();
        expected[65_534..65_539].copy_from_slice(b"patch");
        view.handles
            .with_handle_mut(fh, |handle| {
                let HandleKind::TrackedWritable(tw) = &handle.kind else {
                    panic!("expected tracked stage");
                };
                let file = tw.staged.as_ref().unwrap().file();
                assert_eq!(
                    crate::staging::file_write_at(file, b"hidden", 7).unwrap(),
                    6
                );
            })
            .unwrap();
        expected[7..13].copy_from_slice(b"hidden");
        if immediate {
            view.fsync_handle(10, 1000, fh, false).unwrap();
        }
        view.release_handle(10, 1000, fh).unwrap();
        shared.flush_coalescer().unwrap();
        let hash = ContentHash::of(&expected);
        let rel = RelPath::new(name).unwrap();
        assert_eq!(
            shared
                .engine
                .lookup_tree_hash(&shared.branch_id, &rel, expected.len() as u64),
            Some(hash)
        );
        assert_eq!(fs::read(lower.join(name)).unwrap(), expected);
        assert_eq!(shared.cas.get(&hash).unwrap(), expected);
    }
}

#[test]
fn same_size_replacement_of_pending_snapshot_cannot_mislabel_cas_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let lower = dir.path().join("lower");
    fs::create_dir(&lower).unwrap();
    fs::write(lower.join("tracked.bin"), b"old").unwrap();
    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_secs(60),
        },
        Arc::new(PerViewProbe),
    )
    .unwrap();
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
    let ino = view.inodes.get_or_alloc(PathBuf::from("tracked.bin"));
    let (fh, _) = view
        .open_existing(10, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    let data = vec![7u8; 100_000];
    view.write_handle(10, fh, 0, &data).unwrap();
    view.release_handle(10, 1000, fh).unwrap();
    let pending = fs::read_dir(shared.staging.deferred_dir())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(fs::read(&pending).unwrap(), data);
    fs::remove_file(&pending).unwrap();
    fs::write(&pending, vec![8u8; data.len()]).unwrap();
    assert!(shared.flush_coalescer().is_err());
    assert!(shared.engine.has_error());
    assert!(!shared.cas.contains(&ContentHash::of(&data)));
    assert_eq!(fs::read(lower.join("tracked.bin")).unwrap(), data);
}

#[test]
fn same_session_independent_handles_keep_fsynced_disjoint_writes_and_truncate() {
    let dir = tempfile::TempDir::new().unwrap();
    let (lower_dir, shared) = shared_runtime_with_files(
        dir.path(),
        &[
            ("closed.txt", b"00000000"),
            ("held.txt", b"00000000"),
            ("trunc.txt", b"00000000"),
            ("dup.txt", b"00000000"),
        ],
        Arc::new(DummyProbe),
    );
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let rdwr = open_flags::O_RDWR;

    // #9: `a` writes + fsyncs + closes, then the independently opened `b` writes.
    let ino = core.inodes.get_or_alloc(PathBuf::from("closed.txt"));
    let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    core.write_handle(401, a, 0, b"AAAA").unwrap();
    core.fsync_handle(401, 1000, a, false).unwrap();
    assert_eq!(fs::read(lower_dir.join("closed.txt")).unwrap(), b"AAAA0000");
    assert_eq!(core.read_handle(b, 0, 16).unwrap(), b"AAAA0000");
    core.flush_handle(401, 1000, a).unwrap();
    core.release_handle(401, 1000, a).unwrap();
    core.write_handle(401, b, 4, b"BBBB").unwrap();
    core.fsync_handle(401, 1000, b, false).unwrap();
    core.flush_handle(401, 1000, b).unwrap();
    core.release_handle(401, 1000, b).unwrap();
    assert_eq!(fs::read(lower_dir.join("closed.txt")).unwrap(), b"AAAABBBB");

    // Same, but `a` stays open until `b` has synced (and unsynced interleaving afterwards).
    let ino = core.inodes.get_or_alloc(PathBuf::from("held.txt"));
    let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    core.write_handle(401, a, 0, b"AAAA").unwrap();
    core.fsync_handle(401, 1000, a, false).unwrap();
    core.write_handle(401, b, 4, b"BBBB").unwrap();
    core.fsync_handle(401, 1000, b, false).unwrap();
    assert_eq!(fs::read(lower_dir.join("held.txt")).unwrap(), b"AAAABBBB");
    core.write_handle(401, a, 0, b"C").unwrap();
    core.write_handle(401, b, 7, b"D").unwrap();
    core.release_handle(401, 1000, a).unwrap();
    core.release_handle(401, 1000, b).unwrap();
    assert_eq!(fs::read(lower_dir.join("held.txt")).unwrap(), b"CAAABBBD");

    // `a` truncates to 3 bytes and syncs; `b` then rewrites a single byte.
    let ino = core.inodes.get_or_alloc(PathBuf::from("trunc.txt"));
    let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    core.setattr_op(
        401,
        1000,
        ino,
        SetattrSpec {
            size: Some(3),
            fh: Some(a),
            ..Default::default()
        },
    )
    .unwrap();
    core.fsync_handle(401, 1000, a, false).unwrap();
    core.release_handle(401, 1000, a).unwrap();
    core.write_handle(401, b, 1, b"X").unwrap();
    core.fsync_handle(401, 1000, b, false).unwrap();
    core.release_handle(401, 1000, b).unwrap();
    assert_eq!(fs::read(lower_dir.join("trunc.txt")).unwrap(), b"0X0");

    // Control: a reopened handle after `a` closed.
    let ino = core.inodes.get_or_alloc(PathBuf::from("dup.txt"));
    let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    core.write_handle(401, a, 0, b"AAAA").unwrap();
    core.fsync_handle(401, 1000, a, false).unwrap();
    core.release_handle(401, 1000, a).unwrap();
    let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
    core.write_handle(401, b, 4, b"BBBB").unwrap();
    core.release_handle(401, 1000, b).unwrap();
    assert_eq!(fs::read(lower_dir.join("dup.txt")).unwrap(), b"AAAABBBB");

    assert_eq!(conflict_count(&shared), 0);
}

#[test]
fn same_session_o_append_handles_keep_write_order_despite_reverse_close() {
    let dir = tempfile::TempDir::new().unwrap();
    let (lower_dir, shared) = shared_runtime_with_files(
        dir.path(),
        &[("two.log", b"seed\n"), ("three.log", b"seed\n")],
        Arc::new(DummyProbe),
    );
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let flags = open_flags::O_WRONLY | open_flags::O_APPEND;

    // #5: write via fd1 then fd2, close fd2 first.
    let ino = core.inodes.get_or_alloc(PathBuf::from("two.log"));
    let (fd1, _) = core.open_existing(402, 1000, ino, flags).unwrap();
    let (fd2, _) = core.open_existing(402, 1000, ino, flags).unwrap();
    core.write_handle(402, fd1, 0, b"one\n").unwrap();
    core.write_handle(402, fd2, 0, b"two\n").unwrap();
    core.flush_handle(402, 1000, fd2).unwrap();
    core.release_handle(402, 1000, fd2).unwrap();
    core.flush_handle(402, 1000, fd1).unwrap();
    core.release_handle(402, 1000, fd1).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("two.log")).unwrap(),
        b"seed\none\ntwo\n"
    );

    // A further fd1 append after fd2's write, same reverse close order.
    let ino = core.inodes.get_or_alloc(PathBuf::from("three.log"));
    let (fd1, _) = core.open_existing(402, 1000, ino, flags).unwrap();
    let (fd2, _) = core.open_existing(402, 1000, ino, flags).unwrap();
    core.write_handle(402, fd1, 0, b"one\n").unwrap();
    core.write_handle(402, fd2, 0, b"two\n").unwrap();
    core.write_handle(402, fd1, 0, b"three\n").unwrap();
    core.release_handle(402, 1000, fd2).unwrap();
    core.release_handle(402, 1000, fd1).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("three.log")).unwrap(),
        b"seed\none\ntwo\nthree\n"
    );

    assert_eq!(conflict_count(&shared), 0);
}

#[cfg(unix)]
#[test]
fn content_only_handle_keeps_cross_session_chmod() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::TempDir::new().unwrap();
    let (lower_dir, shared) = shared_runtime_with_files(
        dir.path(),
        &[("sample.txt", b"00000000"), ("own.txt", b"00000000")],
        Arc::new(PerViewProbe),
    );
    for name in ["sample.txt", "own.txt"] {
        fs::set_permissions(lower_dir.join(name), fs::Permissions::from_mode(0o644)).unwrap();
    }
    let view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "view-a");
    let view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "view-b");
    let mode_of = |name: &str| {
        fs::metadata(lower_dir.join(name))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777
    };

    // #10: B chmods 0600 while A holds an O_RDWR handle that only writes content.
    let ino_a = view_a.inodes.get_or_alloc(PathBuf::from("sample.txt"));
    let (fh, _) = view_a
        .open_existing(501, 1000, ino_a, open_flags::O_RDWR)
        .unwrap();
    let ino_b = view_b.inodes.get_or_alloc(PathBuf::from("sample.txt"));
    let attr = view_b
        .setattr_op(
            502,
            1000,
            ino_b,
            SetattrSpec {
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr.perm & 0o7777, 0o600);
    view_a.write_handle(501, fh, 1, b"XX").unwrap();
    view_a.fsync_handle(501, 1000, fh, false).unwrap();
    view_a.release_handle(501, 1000, fh).unwrap();
    assert_eq!(fs::read(lower_dir.join("sample.txt")).unwrap(), b"0XX00000");
    assert_eq!(mode_of("sample.txt"), 0o600);
    assert_eq!(
        view_a.getattr_op(501, ino_a, None).unwrap().perm & 0o7777,
        0o600
    );

    // A handle that changed the mode itself still wins over the older baseline.
    let ino_own = view_a.inodes.get_or_alloc(PathBuf::from("own.txt"));
    let (fh, _) = view_a
        .open_existing(501, 1000, ino_own, open_flags::O_RDWR)
        .unwrap();
    view_a
        .setattr_op(
            501,
            1000,
            ino_own,
            SetattrSpec {
                mode: Some(0o640),
                fh: Some(fh),
                ..Default::default()
            },
        )
        .unwrap();
    view_a.write_handle(501, fh, 0, b"Y").unwrap();
    view_a.release_handle(501, 1000, fh).unwrap();
    assert_eq!(mode_of("own.txt"), 0o640);

    assert_eq!(conflict_count(&shared), 0);
}

/// Resolves named views (`"a"`, `"b"`, `"c"`) to one shared `(agent:writer, writer)` session.
struct SharedWriterViewsProbe;

impl AttributionProbe for SharedWriterViewsProbe {
    fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        Ok(AttributedIdentity {
            actor_id: ActorId::new("agent:writer"),
            session_id: SessionId::new("writer"),
            tool: ToolContext {
                tool_name: "python3".into(),
                pid,
                ppid: 1,
                exe_basename: "python3".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
        })
    }
}

#[test]
fn o_trunc_supersedes_same_session_dirty_siblings_and_preserves_cross_session_conflicts() {
    let dir = tempfile::TempDir::new().unwrap();
    let (lower_dir, shared) = shared_runtime_with_files(
        dir.path(),
        &[
            ("fsync_only.txt", b"00000000"),
            ("write_after.txt", b"00000000"),
            ("write_before_close.txt", b"00000000"),
            ("fsync_before_close.txt", b"00000000"),
            ("from_empty.txt", b""),
        ],
        Arc::new(DummyProbe),
    );
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let rdwr = open_flags::O_RDWR;
    let wr_trunc = open_flags::O_WRONLY | open_flags::O_TRUNC;

    // #13 Case 1: `a` stages `AAAA`, `b` opens `O_TRUNC` and closes, `a` only `fsync`s + closes.
    let ino = core.inodes.get_or_alloc(PathBuf::from("fsync_only.txt"));
    let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
    core.write_handle(601, a, 0, b"AAAA").unwrap();
    let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
    assert_eq!(core.read_handle(a, 0, 16).unwrap(), b"");
    assert_eq!(core.stat_ino_or_fh(ino, Some(a)).unwrap().size, 0);
    core.flush_handle(601, 1000, b).unwrap();
    core.release_handle(601, 1000, b).unwrap();
    assert_eq!(fs::read(lower_dir.join("fsync_only.txt")).unwrap(), b"");
    core.fsync_handle(601, 1000, a, false).unwrap();
    core.flush_handle(601, 1000, a).unwrap();
    core.release_handle(601, 1000, a).unwrap();
    assert_eq!(fs::read(lower_dir.join("fsync_only.txt")).unwrap(), b"");

    // #13 Case 2: after `close(b)`, `pwrite(a, b"X", 1)` zero-extends from 0-byte baseline -> `\0X`.
    let ino = core.inodes.get_or_alloc(PathBuf::from("write_after.txt"));
    let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
    core.write_handle(601, a, 0, b"AAAA").unwrap();
    let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
    core.flush_handle(601, 1000, b).unwrap();
    core.release_handle(601, 1000, b).unwrap();
    assert_eq!(fs::read(lower_dir.join("write_after.txt")).unwrap(), b"");
    core.write_handle(601, a, 1, b"X").unwrap();
    core.fsync_handle(601, 1000, a, false).unwrap();
    core.flush_handle(601, 1000, a).unwrap();
    core.release_handle(601, 1000, a).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("write_after.txt")).unwrap(),
        b"\x00X"
    );

    // `pwrite(a, b"X", 1)` issued BEFORE `close(b)` still lands on top of `b`'s truncation.
    let ino = core
        .inodes
        .get_or_alloc(PathBuf::from("write_before_close.txt"));
    let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
    core.write_handle(601, a, 0, b"AAAA").unwrap();
    let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
    core.write_handle(601, a, 1, b"X").unwrap();
    core.flush_handle(601, 1000, b).unwrap();
    core.release_handle(601, 1000, b).unwrap();
    core.fsync_handle(601, 1000, a, false).unwrap();
    core.release_handle(601, 1000, a).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("write_before_close.txt")).unwrap(),
        b"\x00X"
    );

    // `fsync(a)` issued BEFORE `close(b)` seals `b`'s truncation and does not resurrect `AAAA`.
    let ino = core
        .inodes
        .get_or_alloc(PathBuf::from("fsync_before_close.txt"));
    let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
    core.write_handle(601, a, 0, b"AAAA").unwrap();
    let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
    core.fsync_handle(601, 1000, a, false).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("fsync_before_close.txt")).unwrap(),
        b""
    );
    core.release_handle(601, 1000, a).unwrap();
    core.release_handle(601, 1000, b).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("fsync_before_close.txt")).unwrap(),
        b""
    );

    // Starting from an already-empty file (`prev_baseline == after_state == b""`).
    let ino = core.inodes.get_or_alloc(PathBuf::from("from_empty.txt"));
    let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
    core.write_handle(601, a, 0, b"AAAA").unwrap();
    let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
    core.release_handle(601, 1000, b).unwrap();
    core.fsync_handle(601, 1000, a, false).unwrap();
    core.release_handle(601, 1000, a).unwrap();
    assert_eq!(fs::read(lower_dir.join("from_empty.txt")).unwrap(), b"");

    assert_eq!(conflict_count(&shared), 0);

    // Cross-session control (`Sidecar` and `Reject`): another session's `O_TRUNC` must NOT
    // silently discard `view_s1`'s dirty staged bytes.
    let dir_cs = tempfile::TempDir::new().unwrap();
    let (lower_cs, shared_cs) = shared_runtime_with_files(
        dir_cs.path(),
        &[("sidecar.txt", b"00000000"), ("reject.txt", b"00000000")],
        Arc::new(PerViewProbe),
    );
    let v_s1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s1");
    let v_s2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s2");

    // Sidecar mode: s2 truncates to `""`, then s1 flushes `AAAA0000` -> conflict + empty sidecar.
    let ino_sc = v_s1.inodes.get_or_alloc(PathBuf::from("sidecar.txt"));
    let (a_sc, _) = v_s1.open_existing(701, 1000, ino_sc, rdwr).unwrap();
    v_s1.write_handle(701, a_sc, 0, b"AAAA").unwrap();
    let (b_sc, _) = v_s2.open_existing(702, 1000, ino_sc, wr_trunc).unwrap();
    v_s2.release_handle(702, 1000, b_sc).unwrap();
    assert_eq!(fs::read(lower_cs.join("sidecar.txt")).unwrap(), b"");
    v_s1.fsync_handle(701, 1000, a_sc, false).unwrap();
    v_s1.release_handle(701, 1000, a_sc).unwrap();
    assert_eq!(fs::read(lower_cs.join("sidecar.txt")).unwrap(), b"AAAA0000");
    assert_eq!(conflict_count(&shared_cs), 1);

    // Reject mode: s2 truncates to `""`, then s1's fsync/flush returns EAGAIN without clobbering.
    shared_cs.set_conflict_mode(ConflictMode::Reject);
    let ino_rj = v_s1.inodes.get_or_alloc(PathBuf::from("reject.txt"));
    let (a_rj, _) = v_s1.open_existing(701, 1000, ino_rj, rdwr).unwrap();
    v_s1.write_handle(701, a_rj, 0, b"AAAA").unwrap();
    let (b_rj, _) = v_s2.open_existing(702, 1000, ino_rj, wr_trunc).unwrap();
    v_s2.release_handle(702, 1000, b_rj).unwrap();
    assert_eq!(fs::read(lower_cs.join("reject.txt")).unwrap(), b"");
    assert_eq!(v_s1.fsync_handle(701, 1000, a_rj, false), Err(EAGAIN_ERRNO));
    assert_eq!(v_s1.flush_handle(701, 1000, a_rj), Err(EAGAIN_ERRNO));
    v_s1.release_handle(701, 1000, a_rj).unwrap();
    assert_eq!(fs::read(lower_cs.join("reject.txt")).unwrap(), b"");
}

#[test]
fn multiview_same_session_coordinates_pwrite_o_append_o_trunc_rename_and_isolates_branches() {
    let dir = tempfile::TempDir::new().unwrap();
    let (lower_dir, shared) = shared_runtime_with_files(
        dir.path(),
        &[
            ("pwrite.txt", b"00000000"),
            ("append.log", b"seed\n"),
            ("mv_trunc1.txt", b"00000000"),
            ("mv_trunc2.txt", b"00000000"),
            ("before_mv.txt", b"00000000"),
            ("victim.txt", b"00000000"),
            ("replacement.txt", b"RRRRRRRR"),
            ("branch_iso.txt", b"00000000"),
        ],
        Arc::new(SharedWriterViewsProbe),
    );
    let view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "a");
    let view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "b");
    let rdwr = open_flags::O_RDWR;
    let wr_trunc = open_flags::O_WRONLY | open_flags::O_TRUNC;

    // #14 Case 1: two views (`a` and `b`) of same session pre-open `pwrite.txt` (`O_RDWR`).
    let ino = view_a.inodes.get_or_alloc(PathBuf::from("pwrite.txt"));
    let (a, _) = view_a.open_existing(801, 1000, ino, rdwr).unwrap();
    let (b, _) = view_b.open_existing(801, 1000, ino, rdwr).unwrap();
    view_a.write_handle(801, a, 0, b"AAAA").unwrap();
    view_a.fsync_handle(801, 1000, a, false).unwrap();
    assert_eq!(view_b.read_handle(b, 0, 16).unwrap(), b"AAAA0000");
    view_b.write_handle(801, b, 4, b"BBBB").unwrap();
    view_b.fsync_handle(801, 1000, b, false).unwrap();
    assert_eq!(view_a.read_handle(a, 0, 16).unwrap(), b"AAAABBBB");
    view_b.flush_handle(801, 1000, b).unwrap();
    view_b.release_handle(801, 1000, b).unwrap();
    view_a.flush_handle(801, 1000, a).unwrap();
    view_a.release_handle(801, 1000, a).unwrap();
    assert_eq!(fs::read(lower_dir.join("pwrite.txt")).unwrap(), b"AAAABBBB");

    // #14 Case 2: two views `O_RDWR | O_APPEND`, write `one`, `two`, `three`, close `b` then `a`.
    let ino_app = view_a.inodes.get_or_alloc(PathBuf::from("append.log"));
    let app_flags = open_flags::O_RDWR | open_flags::O_APPEND;
    let (a, _) = view_a.open_existing(801, 1000, ino_app, app_flags).unwrap();
    let (b, _) = view_b.open_existing(801, 1000, ino_app, app_flags).unwrap();
    view_a.write_handle(801, a, 0, b"one\n").unwrap();
    view_b.write_handle(801, b, 0, b"two\n").unwrap();
    view_a.write_handle(801, a, 0, b"three\n").unwrap();
    view_b.flush_handle(801, 1000, b).unwrap();
    view_b.release_handle(801, 1000, b).unwrap();
    view_a.fsync_handle(801, 1000, a, false).unwrap();
    view_a.flush_handle(801, 1000, a).unwrap();
    view_a.release_handle(801, 1000, a).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("append.log")).unwrap(),
        b"seed\none\ntwo\nthree\n"
    );

    // #13 across two views (`a` dirty in view `a`, `O_TRUNC` opened in view `b`).
    let ino_t1 = view_a.inodes.get_or_alloc(PathBuf::from("mv_trunc1.txt"));
    let (a, _) = view_a.open_existing(801, 1000, ino_t1, rdwr).unwrap();
    view_a.write_handle(801, a, 0, b"AAAA").unwrap();
    let (b, _) = view_b.open_existing(801, 1000, ino_t1, wr_trunc).unwrap();
    view_b.release_handle(801, 1000, b).unwrap();
    view_a.fsync_handle(801, 1000, a, false).unwrap();
    view_a.release_handle(801, 1000, a).unwrap();
    assert_eq!(fs::read(lower_dir.join("mv_trunc1.txt")).unwrap(), b"");

    let ino_t2 = view_a.inodes.get_or_alloc(PathBuf::from("mv_trunc2.txt"));
    let (a, _) = view_a.open_existing(801, 1000, ino_t2, rdwr).unwrap();
    view_a.write_handle(801, a, 0, b"AAAA").unwrap();
    let (b, _) = view_b.open_existing(801, 1000, ino_t2, wr_trunc).unwrap();
    view_b.release_handle(801, 1000, b).unwrap();
    view_a.write_handle(801, a, 1, b"X").unwrap();
    view_a.fsync_handle(801, 1000, a, false).unwrap();
    view_a.release_handle(801, 1000, a).unwrap();
    assert_eq!(fs::read(lower_dir.join("mv_trunc2.txt")).unwrap(), b"\x00X");

    // Live rename between `a`'s dirty write and `b`'s open/write in view `b`: same underlying inode.
    let ino_mv = view_a.inodes.get_or_alloc(PathBuf::from("before_mv.txt"));
    let (a, _) = view_a.open_existing(801, 1000, ino_mv, rdwr).unwrap();
    view_a.write_handle(801, a, 0, b"AAAA").unwrap();
    view_a
        .rename_op(
            801,
            1000,
            ROOT_INODE_ID,
            OsStr::new("before_mv.txt"),
            ROOT_INODE_ID,
            OsStr::new("after_mv.txt"),
            0,
        )
        .unwrap();
    let attr_after = view_b
        .lookup_op(ROOT_INODE_ID, OsStr::new("after_mv.txt"))
        .unwrap();
    assert_eq!(attr_after.ino, ino_mv);
    let (b, _) = view_b
        .open_existing(801, 1000, attr_after.ino, rdwr)
        .unwrap();
    view_b.write_handle(801, b, 4, b"BBBB").unwrap();
    view_b.release_handle(801, 1000, b).unwrap();
    view_a.release_handle(801, 1000, a).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("after_mv.txt")).unwrap(),
        b"AAAABBBB"
    );

    // Rename-overwrite detaches old inode (`victim.txt`), so new `"victim.txt"` handle in view `b`
    // never cross-seals or collides with orphaned `a` in view `a`.
    let ino_victim = view_a.inodes.get_or_alloc(PathBuf::from("victim.txt"));
    let _ino_rep = view_a.inodes.get_or_alloc(PathBuf::from("replacement.txt"));
    let (a_orph, _) = view_a.open_existing(801, 1000, ino_victim, rdwr).unwrap();
    view_a
        .rename_op(
            801,
            1000,
            ROOT_INODE_ID,
            OsStr::new("replacement.txt"),
            ROOT_INODE_ID,
            OsStr::new("victim.txt"),
            0,
        )
        .unwrap();
    let attr_new = view_b
        .lookup_op(ROOT_INODE_ID, OsStr::new("victim.txt"))
        .unwrap();
    assert_ne!(attr_new.ino, ino_victim);
    let (b_new, _) = view_b.open_existing(801, 1000, attr_new.ino, rdwr).unwrap();
    view_a.write_handle(801, a_orph, 0, b"ORPH").unwrap();
    view_b.write_handle(801, b_new, 0, b"NEW!").unwrap();
    view_b.release_handle(801, 1000, b_new).unwrap();
    view_a.release_handle(801, 1000, a_orph).unwrap();
    assert_eq!(fs::read(lower_dir.join("victim.txt")).unwrap(), b"NEW!RRRR");

    // Multi-branch isolation: a second branch runtime with identical `(agent:writer, writer)`
    // and relative path `"branch_iso.txt"` never seals, refreshes, or truncates `main`'s handles.
    let feat_dir = dir.path().join("feat_env");
    let state_feat = feat_dir.join("state");
    let lower_feat = feat_dir.join("lower");
    fs::create_dir_all(&lower_feat).unwrap();
    fs::write(lower_feat.join("branch_iso.txt"), b"FFFFFFFF").unwrap();
    let (journal_feat, _) = Journal::open_for_branch(&state_feat, &BranchId::new("feat")).unwrap();
    let cas_feat = CasStore::open(&state_feat, Default::default()).unwrap();
    let shared_feat = SharedInterceptRuntime::new(
        lower_feat.clone(),
        journal_feat,
        cas_feat,
        InterceptConfig {
            state_dir: state_feat,
            branch_id: BranchId::new("feat"),
            coalesce_window: Duration::from_millis(50),
        },
        Arc::new(SharedWriterViewsProbe),
    )
    .unwrap();
    let view_feat = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_feat), "a");

    let ino_main_iso = view_a.inodes.get_or_alloc(PathBuf::from("branch_iso.txt"));
    let ino_feat_iso = view_feat
        .inodes
        .get_or_alloc(PathBuf::from("branch_iso.txt"));
    let (fh_main, _) = view_a.open_existing(801, 1000, ino_main_iso, rdwr).unwrap();
    view_a.write_handle(801, fh_main, 0, b"MMMM").unwrap();
    let (fh_feat, _) = view_feat
        .open_existing(801, 1000, ino_feat_iso, wr_trunc)
        .unwrap();
    view_feat.release_handle(801, 1000, fh_feat).unwrap();
    assert_eq!(fs::read(lower_feat.join("branch_iso.txt")).unwrap(), b"");
    view_a.fsync_handle(801, 1000, fh_main, false).unwrap();
    view_a.release_handle(801, 1000, fh_main).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("branch_iso.txt")).unwrap(),
        b"MMMM0000"
    );

    assert_eq!(conflict_count(&shared), 0);
    assert_eq!(conflict_count(&shared_feat), 0);
}

#[test]
fn multiview_same_session_simultaneous_disjoint_pwrite_preserves_both_blocks() {
    use std::sync::Barrier;
    use std::time::Instant;

    let init_8k = vec![b'0'; 8192];
    let block_a = vec![b'A'; 4096];
    let block_b = vec![b'B'; 4096];
    let mut expected_8k = Vec::with_capacity(8192);
    expected_8k.extend_from_slice(&block_a);
    expected_8k.extend_from_slice(&block_b);

    for (mode, window) in [
        (ConflictMode::Reject, Duration::ZERO),
        (ConflictMode::Reject, Duration::from_millis(200)),
        (ConflictMode::Sidecar, Duration::ZERO),
        (ConflictMode::Sidecar, Duration::from_millis(200)),
    ] {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let file_count = 32usize;
        for i in 0..file_count {
            fs::write(lower_dir.join(format!("block-{i}")), &init_8k).unwrap();
        }
        fs::write(lower_dir.join("append_race.log"), b"seed\n").unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: window,
            },
            Arc::new(SharedWriterViewsProbe),
        )
        .unwrap();
        shared.set_conflict_mode(mode);

        let view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "a");
        let view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "b");
        let rdwr = open_flags::O_RDWR;

        for i in 0..file_count {
            let name = format!("block-{i}");
            let ino = view_a.inodes.get_or_alloc(PathBuf::from(&name));
            let (fh_a, _) = view_a.open_existing(901, 1000, ino, rdwr).unwrap();
            let (fh_b, _) = view_b.open_existing(902, 1000, ino, rdwr).unwrap();

            let use_monotonic_deadline = i >= file_count / 2;
            let gate = Barrier::new(2);
            let deadline = Instant::now() + Duration::from_micros(400);

            std::thread::scope(|s| {
                let h_a = s.spawn(|| {
                    if use_monotonic_deadline {
                        gate.wait();
                        while Instant::now() < deadline {
                            std::hint::spin_loop();
                        }
                    } else {
                        gate.wait();
                    }
                    view_a.write_handle(901, fh_a, 0, &block_a)
                });
                let h_b = s.spawn(|| {
                    if use_monotonic_deadline {
                        gate.wait();
                        while Instant::now() < deadline {
                            std::hint::spin_loop();
                        }
                    } else {
                        gate.wait();
                    }
                    view_b.write_handle(902, fh_b, 4096, &block_b)
                });
                assert_eq!(h_a.join().unwrap(), Ok(4096));
                assert_eq!(h_b.join().unwrap(), Ok(4096));
            });

            if i % 2 == 0 {
                view_a.fsync_handle(901, 1000, fh_a, false).unwrap();
                view_b.fsync_handle(902, 1000, fh_b, false).unwrap();
            } else {
                view_b.fsync_handle(902, 1000, fh_b, false).unwrap();
                view_a.fsync_handle(901, 1000, fh_a, false).unwrap();
            }

            assert_eq!(view_a.read_handle(fh_a, 0, 8192).unwrap(), expected_8k);
            assert_eq!(view_b.read_handle(fh_b, 0, 8192).unwrap(), expected_8k);

            view_b.flush_handle(902, 1000, fh_b).unwrap();
            view_b.release_handle(902, 1000, fh_b).unwrap();
            view_a.flush_handle(901, 1000, fh_a).unwrap();
            view_a.release_handle(901, 1000, fh_a).unwrap();

            assert_eq!(
                fs::read(lower_dir.join(&name)).unwrap(),
                expected_8k,
                "failed at {mode:?} window={window:?} file={name}"
            );
        }

        // Simultaneous cross-view same-session O_APPEND must also preserve both appends.
        let ino_app = view_a.inodes.get_or_alloc(PathBuf::from("append_race.log"));
        let app_flags = open_flags::O_RDWR | open_flags::O_APPEND;
        let (fh_a, _) = view_a.open_existing(901, 1000, ino_app, app_flags).unwrap();
        let (fh_b, _) = view_b.open_existing(902, 1000, ino_app, app_flags).unwrap();
        let gate = Barrier::new(2);
        std::thread::scope(|s| {
            let h_a = s.spawn(|| {
                gate.wait();
                view_a.write_handle(901, fh_a, 0, b"alpha\n")
            });
            let h_b = s.spawn(|| {
                gate.wait();
                view_b.write_handle(902, fh_b, 0, b"beta\n")
            });
            assert_eq!(h_a.join().unwrap(), Ok(6));
            assert_eq!(h_b.join().unwrap(), Ok(5));
        });
        view_b.release_handle(902, 1000, fh_b).unwrap();
        view_a.release_handle(901, 1000, fh_a).unwrap();
        let app_res = fs::read(lower_dir.join("append_race.log")).unwrap();
        assert!(
            app_res == b"seed\nalpha\nbeta\n" || app_res == b"seed\nbeta\nalpha\n",
            "unexpected O_APPEND output: {:?}",
            String::from_utf8_lossy(&app_res)
        );

        assert_eq!(conflict_count(&shared), 0);
        assert_eq!(shared.session_inode_locks.active_keys_count(), 0);
        assert_eq!(shared.concurrency.active_lock_keys_count(), 0);
    }

    // Cross-session control: simultaneous pwrite across two different sessions still triggers
    // genuine write-write conflict handling (`Sidecar` and `Reject`).
    let dir_cs = tempfile::TempDir::new().unwrap();
    let (lower_cs, shared_cs) = shared_runtime_with_files(
        dir_cs.path(),
        &[("cs_sidecar.bin", &init_8k), ("cs_reject.bin", &init_8k)],
        Arc::new(PerViewProbe),
    );
    let s1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s1");
    let s2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s2");
    let ino_sc = s1.inodes.get_or_alloc(PathBuf::from("cs_sidecar.bin"));
    let (fh_1, _) = s1
        .open_existing(911, 1000, ino_sc, open_flags::O_RDWR)
        .unwrap();
    let (fh_2, _) = s2
        .open_existing(912, 1000, ino_sc, open_flags::O_RDWR)
        .unwrap();
    let gate = Barrier::new(2);
    std::thread::scope(|s| {
        let h1 = s.spawn(|| {
            gate.wait();
            s1.write_handle(911, fh_1, 0, &block_a)
        });
        let h2 = s.spawn(|| {
            gate.wait();
            s2.write_handle(912, fh_2, 4096, &block_b)
        });
        assert_eq!(h1.join().unwrap(), Ok(4096));
        assert_eq!(h2.join().unwrap(), Ok(4096));
    });
    s1.fsync_handle(911, 1000, fh_1, false).unwrap();
    s2.fsync_handle(912, 1000, fh_2, false).unwrap();
    s1.release_handle(911, 1000, fh_1).unwrap();
    s2.release_handle(912, 1000, fh_2).unwrap();
    assert_eq!(conflict_count(&shared_cs), 1);

    shared_cs.set_conflict_mode(ConflictMode::Reject);
    let ino_rj = s1.inodes.get_or_alloc(PathBuf::from("cs_reject.bin"));
    let (fh_1, _) = s1
        .open_existing(911, 1000, ino_rj, open_flags::O_RDWR)
        .unwrap();
    let (fh_2, _) = s2
        .open_existing(912, 1000, ino_rj, open_flags::O_RDWR)
        .unwrap();
    let gate = Barrier::new(2);
    std::thread::scope(|s| {
        let h1 = s.spawn(|| {
            gate.wait();
            s1.write_handle(911, fh_1, 0, &block_a)
        });
        let h2 = s.spawn(|| {
            gate.wait();
            s2.write_handle(912, fh_2, 4096, &block_b)
        });
        assert_eq!(h1.join().unwrap(), Ok(4096));
        assert_eq!(h2.join().unwrap(), Ok(4096));
    });
    s1.fsync_handle(911, 1000, fh_1, false).unwrap();
    assert_eq!(s2.fsync_handle(912, 1000, fh_2, false), Err(EAGAIN_ERRNO));
    s1.release_handle(911, 1000, fh_1).unwrap();
    s2.release_handle(912, 1000, fh_2).unwrap();
    let mut expected_s1_winner = vec![b'A'; 4096];
    expected_s1_winner.extend_from_slice(&vec![b'0'; 4096]);
    assert_eq!(
        fs::read(lower_cs.join("cs_reject.bin")).unwrap(),
        expected_s1_winner
    );
    assert_eq!(shared_cs.session_inode_locks.active_keys_count(), 0);
}

#[test]
fn tracked_rdonly_open_prebinds_readset_and_keeps_cache_only_without_active_writers() {
    let dir = tempfile::TempDir::new().unwrap();
    let (_lower, shared) =
        shared_runtime_with_files(dir.path(), &[("a.txt", b"v1\n")], Arc::new(PerViewProbe));
    let reader = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "r");
    let writer = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "w");
    let r_ino = reader
        .lookup_op(ROOT_INODE_ID, OsStr::new("a.txt"))
        .unwrap()
        .ino;
    let w_ino = writer
        .lookup_op(ROOT_INODE_ID, OsStr::new("a.txt"))
        .unwrap()
        .ino;

    // A clean O_RDONLY open binds the ReadSet before any FUSE_READ and may use the page cache.
    let (fh1, flags1) = reader
        .open_existing(11, 1000, r_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(flags1, open_flags::VFS_FOPEN_KEEP_CACHE);
    assert_eq!(shared.engine.pending_readset_len(), 1);
    reader.release_handle(11, 1000, fh1).unwrap();

    // An unsealed cross-session writer forces FOPEN_DIRECT_IO and emits the concurrent
    // `OpKind::Read` event at open time (warm page-cache hits never reach `read_handle`).
    let (wfh, wflags) = writer
        .open_existing(21, 1000, w_ino, open_flags::O_WRONLY)
        .unwrap();
    assert_eq!(wflags, open_flags::VFS_FOPEN_DIRECT_IO);
    let (fh2, flags2) = reader
        .open_existing(12, 1000, r_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(flags2, open_flags::VFS_FOPEN_DIRECT_IO);
    shared.flush_coalescer().unwrap();
    let reads = shared
        .engine
        .with_journal_mut(false, |j| {
            j.db()
                .query_history(&crate::version::HistoryFilter::default())
        })
        .unwrap()
        .into_iter()
        .filter(|e| e.op == OpKind::Read)
        .count();
    assert_eq!(
        reads, 1,
        "concurrent-writer Read event must be emitted at open"
    );
    assert_eq!(reader.read_handle(fh2, 0, 16).unwrap(), b"v1\n");
    reader.release_handle(12, 1000, fh2).unwrap();
    writer.release_handle(21, 1000, wfh).unwrap();
}

#[test]
fn bypassed_and_git_object_rdonly_opens_keep_cache_while_writers_stay_direct_io() {
    let dir = tempfile::TempDir::new().unwrap();
    let (lower, shared) = shared_runtime_with_files(dir.path(), &[], Arc::new(PerViewProbe));
    fs::create_dir_all(lower.join("target")).unwrap();
    fs::create_dir_all(lower.join(".git/objects/ab")).unwrap();
    fs::write(lower.join("target/app.o"), b"elf").unwrap();
    fs::write(lower.join(".git/objects/ab/cdef"), b"blob").unwrap();
    fs::write(lower.join("t.txt"), b"tracked").unwrap();
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
    let target = view.lookup_op(ROOT_INODE_ID, OsStr::new("target")).unwrap();
    let obj_ino = view.lookup_op(target.ino, OsStr::new("app.o")).unwrap().ino;
    let (fh, flags) = view
        .open_existing(1, 1000, obj_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(flags, open_flags::VFS_FOPEN_KEEP_CACHE);
    view.release_handle(1, 1000, fh).unwrap();

    let git = view.lookup_op(ROOT_INODE_ID, OsStr::new(".git")).unwrap();
    let objs = view.lookup_op(git.ino, OsStr::new("objects")).unwrap();
    let ab = view.lookup_op(objs.ino, OsStr::new("ab")).unwrap();
    let blob = view.lookup_op(ab.ino, OsStr::new("cdef")).unwrap();
    let (fh, flags) = view
        .open_existing(1, 1000, blob.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(flags, open_flags::VFS_FOPEN_KEEP_CACHE);
    view.release_handle(1, 1000, fh).unwrap();

    let t = view.lookup_op(ROOT_INODE_ID, OsStr::new("t.txt")).unwrap();
    let (fh, flags) = view
        .open_existing(1, 1000, t.ino, open_flags::O_WRONLY)
        .unwrap();
    assert_eq!(flags, open_flags::VFS_FOPEN_DIRECT_IO);
    view.release_handle(1, 1000, fh).unwrap();
}

#[test]
fn readdirplus_op_bumps_nlookup_only_for_accepted_real_entries() {
    let dir = tempfile::TempDir::new().unwrap();
    for name in ["a.txt", "b.txt", "c.txt"] {
        fs::write(dir.path().join(name), name.as_bytes()).unwrap();
    }
    let core = ViewSessionCore::new(dir.path().to_path_buf());
    let fh = core.opendir_op(ROOT_INODE_ID).unwrap();

    let mut accepted: Vec<(OsString, u64)> = Vec::new();
    let mut next = 0;
    core.readdirplus_op(ROOT_INODE_ID, fh, 0, |off, name, attr| {
        if accepted.len() == 4 {
            return true; // buffer full: this entry must not be linked
        }
        assert_eq!(
            attr.kind == VfsEntryKind::Directory,
            name == "." || name == ".."
        );
        accepted.push((name.to_os_string(), attr.ino));
        next = off;
        false
    })
    .unwrap();
    assert_eq!(accepted.len(), 4);
    assert!(
        core.nlookup_count(ROOT_INODE_ID) == 0,
        "'.'/'..' must not bump nlookup"
    );
    let real: Vec<u64> = accepted
        .iter()
        .filter(|(n, _)| n != "." && n != "..")
        .map(|(_, ino)| *ino)
        .collect();
    assert_eq!(real.len(), 2);
    for ino in &real {
        assert_eq!(core.nlookup_count(*ino), 1);
    }
    assert_eq!(
        core.nlookup_snapshot().len(),
        2,
        "rejected entry must not bump nlookup"
    );

    let mut rest = Vec::new();
    core.readdirplus_op(ROOT_INODE_ID, fh, next, |_, name, attr| {
        rest.push((name.to_os_string(), attr.ino));
        false
    })
    .unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(core.nlookup_snapshot().len(), 3);
    assert!(core.nlookup_snapshot().values().all(|&n| n == 1));
    for (_, ino) in accepted
        .iter()
        .chain(&rest)
        .filter(|(n, _)| n != "." && n != "..")
    {
        core.forget_op(*ino, 1);
    }
    assert!(
        core.nlookup_snapshot().is_empty(),
        "FORGET must balance readdirplus lookups"
    );
    core.releasedir_op(fh);
}

#[test]
fn read_handle_into_reuses_caller_buffer_without_reallocation() {
    let dir = tempfile::TempDir::new().unwrap();
    let payload: Vec<u8> = (0..300_000u32).map(|i| (i % 253) as u8).collect();
    fs::write(dir.path().join("blob.bin"), &payload).unwrap();
    let core = ViewSessionCore::new(dir.path().to_path_buf());
    let ino = core
        .lookup_op(ROOT_INODE_ID, OsStr::new("blob.bin"))
        .unwrap()
        .ino;
    let (fh, _) = core
        .open_existing(1, 1000, ino, open_flags::O_RDONLY)
        .unwrap();
    let mut buf = Vec::new();
    let n = core.read_handle_into(fh, 0, 131_072, &mut buf).unwrap();
    assert_eq!(&buf[..n], &payload[..131_072]);
    let ptr = buf.as_ptr();
    let n = core
        .read_handle_into(fh, 131_072, 131_072, &mut buf)
        .unwrap();
    assert_eq!(&buf[..n], &payload[131_072..262_144]);
    assert_eq!(
        buf.as_ptr(),
        ptr,
        "steady-state reads must reuse the same allocation"
    );
    let n = core
        .read_handle_into(fh, 262_144, 131_072, &mut buf)
        .unwrap();
    assert_eq!(&buf[..n], &payload[262_144..]);
    assert_eq!(
        core.read_handle_into(fh, 400_000, 4096, &mut buf).unwrap(),
        0
    );
    core.release_handle(1, 1000, fh).unwrap();
}

#[cfg(unix)]
#[test]
fn tracked_hash_cache_reuses_verified_hash_and_detects_replaced_or_rewritten_files() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::TempDir::new().unwrap();
    let v1 = vec![b'1'; 64 * 1024];
    let (lower, shared) =
        shared_runtime_with_files(dir.path(), &[("big.bin", &v1)], Arc::new(PerViewProbe));
    let abs = lower.join("big.bin");
    let rel = RelPath::new("big.bin").unwrap();
    let s1 = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
    assert_eq!(s1.content_hash, Some(ContentHash::of(&v1)));
    let hits = shared.tracked_hash_cache.hits();
    let s1b = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
    assert_eq!(s1b, s1);
    assert_eq!(
        shared.tracked_hash_cache.hits(),
        hits + 1,
        "unchanged file must hit"
    );

    // Same-size replacement via rename with the original mtime restored.
    let old = fs::metadata(&abs).unwrap();
    let v2 = vec![b'2'; 64 * 1024];
    let tmp = lower.join("big.tmp");
    fs::write(&tmp, &v2).unwrap();
    let mtime = filetime_from(old.mtime(), old.mtime_nsec());
    fs::File::options()
        .write(true)
        .open(&tmp)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    fs::rename(&tmp, &abs).unwrap();
    let s2 = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
    assert_eq!(s2.content_hash, Some(ContentHash::of(&v2)));

    // Same-size in-place rewrite with mtime restored (ctime still advances).
    let v3 = vec![b'3'; 64 * 1024];
    let before = fs::metadata(&abs).unwrap();
    fs::write(&abs, &v3).unwrap();
    fs::File::options()
        .write(true)
        .open(&abs)
        .unwrap()
        .set_modified(filetime_from(before.mtime(), before.mtime_nsec()))
        .unwrap();
    let s3 = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
    assert_eq!(s3.content_hash, Some(ContentHash::of(&v3)));
}

#[cfg(unix)]
fn filetime_from(secs: i64, nsec: i64) -> std::time::SystemTime {
    UNIX_EPOCH + Duration::new(secs as u64, nsec as u32)
}

#[test]
fn cache_tier_classifies_volatile_stable_and_normal_paths() {
    use super::super::backing::CacheTier;

    let dir = tempfile::TempDir::new().unwrap();
    let (lower, shared) = shared_runtime_with_files(dir.path(), &[], Arc::new(PerViewProbe));
    for rel in [
        "src/main.rs",
        ".git/HEAD",
        ".git/index",
        ".git/packed-refs",
        ".git/FETCH_HEAD",
        ".git/refs/heads/main",
        ".git/objects/ab/cdef",
        ".git/objects/pack/p.pack",
        ".git/objects/info/packs.lock",
        "notes.lock",
        ".epochfsignore",
        "target/debug/app",
    ] {
        let p = lower.join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, b"x").unwrap();
    }
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
    let tier = |rel: &str| view.cache_tier(view.inodes.get_or_alloc(PathBuf::from(rel)));
    assert_eq!(tier("src/main.rs"), CacheTier::Normal);
    assert_eq!(tier("src"), CacheTier::Normal);
    for volatile in [
        ".git",
        ".git/HEAD",
        ".git/index",
        ".git/packed-refs",
        ".git/FETCH_HEAD",
        ".git/refs/heads/main",
        ".git/refs",
        ".git/objects/info/packs.lock",
        "notes.lock",
        ".epochfsignore",
    ] {
        assert_eq!(tier(volatile), CacheTier::Volatile, "{volatile}");
    }
    for stable in [
        ".git/objects/ab/cdef",
        ".git/objects/pack/p.pack",
        "target/debug/app",
    ] {
        assert_eq!(tier(stable), CacheTier::Stable, "{stable}");
    }
    assert_eq!(
        view.cache_tier(9_999_999),
        CacheTier::Volatile,
        "unknown inode"
    );
}

#[test]
fn oversized_streaming_blob_uses_direct_io_while_normal_file_keeps_cache() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(lower_dir.join("small.bin"), vec![b's'; 512]).unwrap();
    fs::write(lower_dir.join("large.bin"), vec![b'l'; 2048]).unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, crate::cas::CasConfig::new(1024)).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir,
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::ZERO,
        },
        Arc::new(PerViewProbe),
    )
    .unwrap();
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
    let s_ino = view
        .lookup_op(ROOT_INODE_ID, OsStr::new("small.bin"))
        .unwrap()
        .ino;
    let l_ino = view
        .lookup_op(ROOT_INODE_ID, OsStr::new("large.bin"))
        .unwrap()
        .ino;
    let (s_fh, s_flags) = view
        .open_existing(1, 1000, s_ino, open_flags::O_RDONLY)
        .unwrap();
    let (l_fh, l_flags) = view
        .open_existing(1, 1000, l_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(s_flags, open_flags::VFS_FOPEN_KEEP_CACHE);
    assert_eq!(l_flags, open_flags::VFS_FOPEN_DIRECT_IO);
    assert_eq!(shared.engine.pending_readset_len(), 2);
    view.release_handle(1, 1000, s_fh).unwrap();
    view.release_handle(1, 1000, l_fh).unwrap();
}

#[test]
fn unlink_within_coalesce_window_batches_flushed_write_and_passes_fsck() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    let branch = BranchId::new("main");

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(PerViewProbe),
    )
    .unwrap();
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");

    let (attr, fh, _) = view
        .create_file(
            10,
            1000,
            ROOT_INODE_ID,
            OsStr::new("short_lived.txt"),
            0o644,
            0,
            open_flags::O_WRONLY | open_flags::O_CREAT | open_flags::O_TRUNC,
        )
        .unwrap();
    view.write_handle(10, fh, 0, b"v0").unwrap();
    view.release_handle(10, 1000, fh).unwrap();

    for payload in [b"v1-overwrite".as_slice(), b"v2-final".as_slice()] {
        let (wfh, _) = view
            .open_existing(
                10,
                1000,
                attr.ino,
                open_flags::O_WRONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        view.write_handle(10, wfh, 0, payload).unwrap();
        view.release_handle(10, 1000, wfh).unwrap();
    }

    let rel = RelPath::new("short_lived.txt").unwrap();
    // Write is still buffered in the 10s coalescer window before unlink.
    assert!(shared.engine.has_pending_write(&branch, &rel));

    view.remove_entry_op(
        10,
        1000,
        ROOT_INODE_ID,
        OsStr::new("short_lived.txt"),
        false,
    )
    .unwrap();
    assert!(!lower_dir.join("short_lived.txt").exists());
    // Within the 10s coalesce window, both Create(v2-final) and Unlink stay buffered
    // without forcing a synchronous per-unlink WAL fsync, and flush cleanly on shutdown.
    assert!(shared.engine.has_pending_write(&branch, &rel));
    assert_eq!(shared.engine.peek_pending_write_state(&branch, &rel), None);

    shared.shutdown();
    drop(view);
    drop(shared);

    let report =
        crate::wal_meta::check_offline_read_only(&state_dir, &lower_dir, &branch, true).unwrap();
    assert!(report.ok, "fsck failed: {report:?}");

    let (reopened, _) = Journal::open(&state_dir).unwrap();
    let events = reopened.db().events_after(0, 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].op, OpKind::Create);
    assert_eq!(events[1].op, OpKind::Unlink);
    assert_ne!(events[0].tx_id, events[1].tx_id);
    assert_eq!(
        events[0].after_state.content_hash,
        events[1].before_state.content_hash
    );
    let reopen_cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
    let hash = events[0].after_state.content_hash.unwrap();
    assert_eq!(reopen_cas.get(&hash).unwrap(), b"v2-final");
}

#[cfg(unix)]
#[test]
fn unreadable_0200_same_size_overwrite_then_unlink_within_window_preserves_event_chain() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    let branch = BranchId::new("main");

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::from_secs(10),
        },
        Arc::new(PerViewProbe),
    )
    .unwrap();
    let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");

    // 1. Create and durability-flush v1 ("aaaaaaaa", mode 0o200) into tree_entries.
    let (attr, fh, _) = view
        .create_file(
            10,
            1000,
            ROOT_INODE_ID,
            OsStr::new("wo.bin"),
            0o200,
            0,
            open_flags::O_WRONLY | open_flags::O_CREAT | open_flags::O_TRUNC,
        )
        .unwrap();
    view.write_handle(10, fh, 0, b"aaaaaaaa").unwrap();
    view.fsync_handle(10, 1000, fh, false).unwrap();
    view.release_handle(10, 1000, fh).unwrap();

    // 2. Overwrite with same-length v2 ("bbbbbbbb") inside the 10s coalesce window, then unlink.
    let (wfh, _) = view
        .open_existing(
            10,
            1000,
            attr.ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    view.write_handle(10, wfh, 0, b"bbbbbbbb").unwrap();
    view.release_handle(10, 1000, wfh).unwrap();

    view.remove_entry_op(10, 1000, ROOT_INODE_ID, OsStr::new("wo.bin"), false)
        .unwrap();

    shared.shutdown();
    drop(view);
    drop(shared);

    let report =
        crate::wal_meta::check_offline_read_only(&state_dir, &lower_dir, &branch, true).unwrap();
    assert!(report.ok, "fsck failed: {report:?}");

    let (reopened, _) = Journal::open(&state_dir).unwrap();
    let events = reopened.db().events_after(0, 10).unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].op, OpKind::Create);
    assert_eq!(events[1].op, OpKind::Write);
    assert_eq!(events[2].op, OpKind::Unlink);
    assert_eq!(
        events[1].after_state.content_hash,
        Some(ContentHash::of(b"bbbbbbbb"))
    );
    assert_eq!(
        events[2].before_state.content_hash,
        Some(ContentHash::of(b"bbbbbbbb")),
        "Unlink before_state on 0o200 file must capture pending v2 hash, not stale v1"
    );
}

#[test]
fn handles_left_open_when_the_session_ends_are_saved() {
    let dir = tempfile::TempDir::new().unwrap();
    let (lower, shared) = shared_runtime_with_files(
        dir.path(),
        &[("a.txt", b"old"), ("b.txt", b"keep")],
        Arc::new(DummyProbe),
    );
    let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v1");
    let open = |name: &str| {
        let ino = core.inodes.get_or_alloc(PathBuf::from(name));
        core.open_existing(301, 1000, ino, open_flags::O_RDWR)
            .unwrap()
            .0
    };
    let written = open("a.txt");
    open("b.txt");
    core.write_handle(301, written, 0, b"new").unwrap();
    core.release_remaining_handles();
    assert_eq!(fs::read(lower.join("a.txt")).unwrap(), b"new");
    assert_eq!(fs::read(lower.join("b.txt")).unwrap(), b"keep");
    assert!(shared.active_handles().is_empty());
}
