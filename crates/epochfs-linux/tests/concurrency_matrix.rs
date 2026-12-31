//! E5.1 Real-FUSE 5-Scenario Concurrency Matrix:
//! 1. `CONC-1`: Concurrent multi-chunk read/write with zero torn reads, exact ReadSet BLAKE3,
//!    and `OpKind::Read` `concurrent_active_writer` attribution.
//! 2. `CONC-2`: Write-write conflict in `Sidecar` mode (with live `ResolveConflict` + `.git/**`
//!    sidecar exclusion) and `Reject` mode (`EAGAIN`).
//! 3. `CONC-3`: Rename/unlink concurrency (orphan write after unlink + `PathTombstone` +
//!    `ReincarnatedAfterUnlink`, open-handle `rename` + `ENOENT` + `InodeMovedTo`, and multi-thread stress).
//! 4. `CONC-4`: Live `CheckpointCreate` + `Restore` (`force: false` / `force: true` -> `ESTALE`)
//!    under continuous background writes.
//! 5. `CONC-5`: Parallel `fork_branch` + simultaneous mounted branches (`main`, `branch-a`, `branch-b`)
//!    with isolated staging, independent histories/trees, and CAS blob deduplication.

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::io::{AsRawFd, IntoRawFd};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::concurrency::is_conflict_sidecar_name;
use epochfs_core::model::{
    ActorId, BranchId, ConflictKeepStrategy, ConflictMode, ConflictStatus, ConflictStatusFilter,
    ContentHash, OpKind, RelPath, SessionId, TrustLevel,
};
use epochfs_core::version::{ForkOptions, HistoryFilterExt, fork_branch};
use epochfs_core::wal_meta::{Journal, MetaDb};
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    DaemonRequest, DaemonResponse, build_multiview_probe, daemon_socket_for_branch,
    parse_epochfs_mountinfo, run_mount_multiview_with_cache, send_branch_daemon_request,
    send_daemon_request, unmount,
};
use tempfile::TempDir;

/// Serializes FUSE mounts inside this test binary so `/proc/self/mountinfo` assertions
/// observe only the active test's mountpoints.
static TEST_SERIAL_LOCK: Mutex<()> = Mutex::new(());

fn fuse_available() -> bool {
    let fuse_ok = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_ok();
    let fusermount_ok = Command::new("fusermount3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    fuse_ok && fusermount_ok
}

fn is_fuse_mounted(mountpoint: &Path) -> bool {
    let Ok(raw) = fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    parse_epochfs_mountinfo(&raw, None)
        .into_iter()
        .any(|(_, mp)| Path::new(&mp) == mountpoint)
}

fn current_tid() -> u32 {
    // SAFETY: `SYS_gettid` takes no arguments and always succeeds on Linux.
    unsafe { libc::syscall(libc::SYS_gettid) as u32 }
}

fn wait_until<F>(timeout: Duration, desc: &str, mut cond: F)
where
    F: FnMut() -> bool,
{
    let start = Instant::now();
    while !cond() {
        assert!(
            start.elapsed() < timeout,
            "timed out after {timeout:?} waiting for {desc}"
        );
        thread::sleep(Duration::from_millis(15));
    }
}

struct MountedBranchDaemon {
    mnt: PathBuf,
    state_dir: PathBuf,
    branch: String,
    thread: Option<JoinHandle<epochfs_core::model::Result<()>>>,
}

impl MountedBranchDaemon {
    fn start(
        lower: &Path,
        mnt: &Path,
        state_dir: &Path,
        ws_id: &str,
        branch: &str,
        coalesce_window: Duration,
        conflict_mode: ConflictMode,
    ) -> Self {
        let parent = mnt.parent().expect("mountpoint parent");
        let runtime_dir = parent.join(format!("rt_{branch}"));
        let ready_file = parent.join(format!("ready_{branch}"));
        fs::create_dir_all(&runtime_dir).unwrap();
        fs::create_dir_all(mnt).unwrap();
        let canon_mnt = fs::canonicalize(mnt).unwrap();
        let canon_state = fs::canonicalize(state_dir).unwrap();
        let branch_id = BranchId::new(branch);
        let (journal, _) = Journal::open_for_branch(&canon_state, &branch_id)
            .unwrap_or_else(|e| panic!("Journal::open_for_branch({branch}) failed: {e}"));
        let cas = CasStore::open(&canon_state, CasConfig::default()).unwrap();
        let (probe, callbacks) =
            build_multiview_probe(&canon_mnt, Some(runtime_dir), None).unwrap();

        let lower_bg = lower.to_path_buf();
        let mnt_bg = canon_mnt.clone();
        let state_bg = canon_state.clone();
        let ready_bg = ready_file.clone();
        let ws_bg = ws_id.to_string();
        let handle = thread::spawn(move || {
            run_mount_multiview_with_cache(
                &lower_bg,
                &mnt_bg,
                &ws_bg,
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id,
                    coalesce_window,
                },
                probe,
                callbacks,
                conflict_mode,
                true,
                Duration::from_millis(
                    std::env::var("EPOCHFS_TEST_ATTR_TTL_MS")
                        .map(|v| v.parse().expect("invalid test TTL"))
                        .unwrap_or(0),
                ),
            )
        });

        let start = Instant::now();
        while !ready_file.exists() {
            if handle.is_finished() {
                let res = handle.join().expect("daemon thread panicked");
                panic!("daemon for branch '{branch}' exited before ready_file: {res:?}");
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "timed out waiting for ready_file at {}",
                ready_file.display()
            );
            thread::sleep(Duration::from_millis(15));
        }

        Self {
            mnt: canon_mnt,
            state_dir: canon_state,
            branch: branch.to_string(),
            thread: Some(handle),
        }
    }

    fn create_view(&self, mountpoint: &Path, view_id: &str, actor: &str, session: &str) -> PathBuf {
        let resp = send_branch_daemon_request(
            &self.state_dir,
            &self.branch,
            &DaemonRequest::CreateView {
                view_id: Some(view_id.to_string()),
                mountpoint: mountpoint.to_path_buf(),
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
            },
        )
        .expect("send CreateView");
        match resp {
            DaemonResponse::ViewCreated { view } => {
                assert_eq!(view.view_id, view_id);
                assert_eq!(view.actor_id.as_str(), actor);
                assert_eq!(view.session_id.as_str(), session);
                assert_eq!(view.trust_level, TrustLevel::L3);
                view.mountpoint
            }
            other => panic!("expected ViewCreated for {view_id}, got {other:?}"),
        }
    }

    fn flush(&self) {
        assert_eq!(
            send_branch_daemon_request(&self.state_dir, &self.branch, &DaemonRequest::Flush)
                .expect("send Flush"),
            DaemonResponse::Flushed
        );
    }

    fn shutdown(&mut self) {
        if let Some(handle) = self.thread.take() {
            unmount(&self.mnt).expect("unmount primary view");
            handle
                .join()
                .expect("daemon thread panicked")
                .expect("run_mount_multiview_with_conflict_mode returned error");
        }
    }
}

impl Drop for MountedBranchDaemon {
    fn drop(&mut self) {
        if let Some(handle) = self.thread.take() {
            let _ = unmount(&self.mnt);
            let _ = handle.join();
        }
    }
}

fn setup_seeded_main_env(
    ws_id: &str,
    coalesce_window: Duration,
    conflict_mode: ConflictMode,
    seed_files: &[(&str, &[u8])],
) -> (TempDir, PathBuf, PathBuf, MountedBranchDaemon) {
    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir on ext4");
    let lower = root.path().join("lower");
    let mnt_main = root.path().join("mnt_main");
    let state_dir = root.path().join("state");
    fs::create_dir_all(&lower).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    for (rel, bytes) in seed_files {
        let p = lower.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&p, bytes).unwrap();
    }

    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &BranchId::new("main"))
            .unwrap();
    }

    let daemon = MountedBranchDaemon::start(
        &lower,
        &mnt_main,
        &state_dir,
        ws_id,
        "main",
        coalesce_window,
        conflict_mode,
    );
    let canon_lower = fs::canonicalize(&lower).unwrap();
    let canon_state = daemon.state_dir.clone();
    (root, canon_lower, canon_state, daemon)
}

#[test]
fn conc1_concurrent_read_write_no_torn_reads_and_readset_matches() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc1 E5.1 test: FUSE unavailable");
        return;
    }

    let v1_bytes = b"VERSION-1-CLEAN-PAYLOAD\n".repeat(1024); // 24 KiB
    let v2_chunk = b"VERSION-2-FINAL-STREAMED\n";
    let v2_bytes = v2_chunk.repeat(1200); // 30 KiB
    let h_v1 = ContentHash::of(&v1_bytes);
    let h_v2 = ContentHash::of(&v2_bytes);

    let (root, _lower, state_dir, mut daemon) = setup_seeded_main_env(
        "e51-conc1",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
        &[("shared.txt", &v1_bytes)],
    );
    let mnt_s1 = daemon.create_view(
        &root.path().join("mnt_s1"),
        "agy-s1",
        "agent:antigravity",
        "agy-s1",
    );
    let mnt_s2 = daemon.create_view(
        &root.path().join("mnt_s2"),
        "agy-s2",
        "agent:antigravity",
        "agy-s2",
    );

    let writer_started_dirty = Arc::new(Barrier::new(2));
    let reader_sampled_during_write = Arc::new(Barrier::new(2));
    let writer_closed = Arc::new(AtomicBool::new(false));

    let s1_path = mnt_s1.join("shared.txt");
    let v2_for_writer = v2_bytes.clone();
    let b_dirty = Arc::clone(&writer_started_dirty);
    let b_sampled = Arc::clone(&reader_sampled_during_write);
    let closed_flag = Arc::clone(&writer_closed);

    let writer_handle = thread::spawn(move || {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&s1_path)
            .expect("agy-s1 open shared.txt writable");

        // Stream first half in multiple chunks so handle is open & dirty.
        let half = v2_for_writer.len() / 2;
        for chunk in v2_for_writer[..half].chunks(4096) {
            f.write_all(chunk).unwrap();
            thread::sleep(Duration::from_millis(5));
        }
        b_dirty.wait();

        // Stream second half while reader continues polling, then pause before closing.
        for chunk in v2_for_writer[half..].chunks(4096) {
            f.write_all(chunk).unwrap();
            thread::sleep(Duration::from_millis(5));
        }
        b_sampled.wait();
        thread::sleep(Duration::from_millis(30));

        // Seal handle on close.
        drop(f);
        closed_flag.store(true, Ordering::Release);
    });

    // Wait until writer has written dirty chunks into its isolated staging file.
    writer_started_dirty.wait();

    let mut reads_before_close = 0usize;
    let mut reads_after_close = 0usize;
    let s2_path = mnt_s2.join("shared.txt");

    // Repeatedly read while writer is streaming chunks and pausing before close.
    for i in 0..8 {
        let data = fs::read(&s2_path).expect("agy-s2 concurrent read");
        assert!(
            data == v1_bytes,
            "torn or premature read at iter {i} before writer close: len={}",
            data.len()
        );
        reads_before_close += 1;
        thread::sleep(Duration::from_millis(5));
    }

    reader_sampled_during_write.wait();

    // Continue reading across the close transition; every read must equal exact v1 or exact v2.
    let transition_start = Instant::now();
    loop {
        let data = fs::read(&s2_path).expect("agy-s2 transition read");
        if data == v2_bytes {
            reads_after_close += 1;
            if writer_closed.load(Ordering::Acquire) && reads_after_close >= 4 {
                break;
            }
        } else {
            assert!(
                data == v1_bytes,
                "torn read detected during close transition: len={}",
                data.len()
            );
            reads_before_close += 1;
        }
        assert!(
            transition_start.elapsed() < Duration::from_secs(5),
            "timed out waiting for sealed v2 visibility"
        );
        thread::sleep(Duration::from_millis(10));
    }

    writer_handle.join().unwrap();
    daemon.flush();

    assert!(reads_before_close >= 8);
    assert!(reads_after_close >= 4);
    assert_eq!(fs::read(&s2_path).unwrap(), v2_bytes);

    // Verify ReadSet entries and `OpKind::Read` concurrent_active_writer metadata.
    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let rs_s2 = db
        .list_readset(
            Some(&SessionId::new("agy-s2")),
            Some(&BranchId::new("main")),
        )
        .unwrap();
    let shared_rs: Vec<_> = rs_s2
        .into_iter()
        .filter(|e| e.rel_path.as_str() == "shared.txt")
        .collect();
    let rs_hashes: BTreeSet<ContentHash> = shared_rs.iter().map(|e| e.content_hash).collect();
    assert_eq!(
        rs_hashes,
        BTreeSet::from([h_v1, h_v2]),
        "ReadSet for agy-s2 must match exact v1 and v2 BLAKE3 hashes"
    );

    let read_events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            session: Some("agy-s2".into()),
            path: Some(RelPath::new("shared.txt").unwrap()),
            op: Some(OpKind::Read),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    assert!(
        !read_events.is_empty(),
        "expected OpKind::Read event while agy-s1 held active writer handle"
    );
    let concurrent_read = read_events
        .iter()
        .find(|e| e.after_state.content_hash == Some(h_v1))
        .expect("expected OpKind::Read recording v1 during active write");
    let conc_meta = concurrent_read
        .meta
        .concurrency
        .as_ref()
        .expect("concurrency metadata on OpKind::Read");
    assert!(conc_meta.concurrent_active_writer);
    assert!(
        conc_meta
            .active_writers
            .iter()
            .any(|w| w.session_id == SessionId::new("agy-s1")
                && w.actor_id == ActorId::new("agent:antigravity")
                && w.rel_path.as_str() == "shared.txt"
                && w.dirty),
        "expected active_writers pointing to agy-s1, got {:?}",
        conc_meta.active_writers
    );

    let mnt_main = daemon.mnt.clone();
    daemon.shutdown();
    assert!(!is_fuse_mounted(&mnt_main));
    assert!(!is_fuse_mounted(&mnt_s1));
    assert!(!is_fuse_mounted(&mnt_s2));
}

#[test]
fn conc2_write_write_conflict_sidecar_and_reject_modes() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc2 E5.1 test: FUSE unavailable");
        return;
    }

    // --- Part A: Default Sidecar mode + live ResolveConflict(Prev) + .git/** exclusion ---
    let base_bytes = b"// base-v0\n";
    let s1_bytes = b"// agy-s1-v1\n";
    let s2_bytes = b"// agy-s2-v2\n";
    let h0 = ContentHash::of(base_bytes);
    let h1 = ContentHash::of(s1_bytes);
    let h2 = ContentHash::of(s2_bytes);

    let (root, lower, state_dir, mut daemon) = setup_seeded_main_env(
        "e51-conc2-sidecar",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
        &[
            ("shared.rs", base_bytes),
            (".git/HEAD", b"ref: refs/heads/main\n"),
        ],
    );
    let mnt_s1 = daemon.create_view(
        &root.path().join("mnt_s1"),
        "agy-s1",
        "agent:antigravity",
        "agy-s1",
    );
    let mnt_s2 = daemon.create_view(
        &root.path().join("mnt_s2"),
        "agy-s2",
        "agent:antigravity",
        "agy-s2",
    );

    // Both sessions concurrently open `shared.rs` at H0 before either seals.
    let mut f_s1 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_s1.join("shared.rs"))
        .unwrap();
    let mut f_s2 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_s2.join("shared.rs"))
        .unwrap();

    f_s1.write_all(s1_bytes).unwrap();
    drop(f_s1); // agy-s1 seals H1 first

    f_s2.write_all(s2_bytes).unwrap();
    drop(f_s2); // agy-s2 seals H2 second -> adopts H2 and materializes H1 sidecar
    daemon.flush();

    assert_eq!(fs::read(daemon.mnt.join("shared.rs")).unwrap(), s2_bytes);

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let open_conflicts = db
        .list_conflicts(
            Some(&BranchId::new("main")),
            ConflictStatusFilter::Open,
            None,
        )
        .unwrap();
    assert_eq!(open_conflicts.len(), 1);
    let cfl = &open_conflicts[0];
    assert_eq!(cfl.status, "Open");
    assert_eq!(cfl.rel_path.as_str(), "shared.rs");
    assert_eq!(cfl.base_hash, Some(h0));
    assert_eq!(cfl.prev_hash, Some(h1));
    assert_eq!(cfl.curr_hash, Some(h2));
    assert_eq!(cfl.prev_session, Some(SessionId::new("agy-s1")));
    assert_eq!(cfl.curr_session, SessionId::new("agy-s2"));

    let sidecar_rel = cfl.sidecar_path.clone().expect("sidecar path recorded");
    assert!(
        sidecar_rel
            .as_str()
            .starts_with("shared.rs.epochfs-conflict.agy-s1.")
    );
    assert!(is_conflict_sidecar_name(sidecar_rel.as_str()));
    assert_eq!(
        fs::read(lower.join(sidecar_rel.as_str())).unwrap(),
        s1_bytes
    );
    assert_eq!(
        fs::read(daemon.mnt.join(sidecar_rel.as_str())).unwrap(),
        s1_bytes
    );

    let cfl_events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            since_seq: Some(cfl.event_seq),
            until_seq: Some(cfl.event_seq),
            limit: 1,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(cfl_events.len(), 1);
    assert_eq!(
        cfl_events[0].meta.conflict_status,
        ConflictStatus::WriteWriteConflict {
            base: Some(h0),
            prev: Some(h1),
            curr: Some(h2),
        }
    );

    // Active writable handle blocks non-force ResolveConflict; `force: true` detaches it with ESTALE.
    let mut active_wr = OpenOptions::new()
        .write(true)
        .open(mnt_s1.join("shared.rs"))
        .unwrap();
    active_wr.write_all(b"// active-before-resolve\n").unwrap();

    let refused_resp = send_daemon_request(
        &state_dir,
        &DaemonRequest::ResolveConflict {
            conflict: cfl.conflict_id.clone(),
            strategy: ConflictKeepStrategy::Prev,
            force: false,
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-resolve")),
        },
    )
    .unwrap();
    assert!(
        matches!(refused_resp, DaemonResponse::Error { .. }),
        "expected Error for non-force ResolveConflict with active handle, got {refused_resp:?}"
    );
    assert_eq!(fs::read(daemon.mnt.join("shared.rs")).unwrap(), s2_bytes);
    assert!(lower.join(sidecar_rel.as_str()).exists());

    // Live ResolveConflict(Prev, force: true) restores H1, removes sidecar, detaches active handle, marks Resolved, and logs audit event.
    let resolve_resp = send_daemon_request(
        &state_dir,
        &DaemonRequest::ResolveConflict {
            conflict: cfl.conflict_id.clone(),
            strategy: ConflictKeepStrategy::Prev,
            force: true,
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-resolve")),
        },
    )
    .unwrap();
    let report = match resolve_resp {
        DaemonResponse::ConflictResolved { report } => report,
        other => panic!("expected ConflictResolved, got {other:?}"),
    };
    assert_eq!(report.conflict_id, cfl.conflict_id);
    assert_eq!(report.strategy, ConflictKeepStrategy::Prev);
    assert_eq!(report.kept_hash, Some(h1));
    assert_eq!(report.removed_sidecar, Some(sidecar_rel.clone()));
    assert_eq!(report.detached_handles, 1);
    let post_resolve_err = active_wr
        .write_all(b"// after-force-resolve\n")
        .unwrap_err();
    assert_eq!(post_resolve_err.raw_os_error(), Some(libc::ESTALE));
    drop(active_wr);
    daemon.flush();
    assert_eq!(fs::read(daemon.mnt.join("shared.rs")).unwrap(), s1_bytes);
    assert!(!lower.join(sidecar_rel.as_str()).exists());
    assert!(!daemon.mnt.join(sidecar_rel.as_str()).exists());

    assert!(
        db.list_conflicts(
            Some(&BranchId::new("main")),
            ConflictStatusFilter::Open,
            None,
        )
        .unwrap()
        .is_empty()
    );
    let resolved = db
        .list_conflicts(
            Some(&BranchId::new("main")),
            ConflictStatusFilter::Resolved,
            None,
        )
        .unwrap();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].resolved_seq, Some(report.audit_seq));
    assert_eq!(
        resolved[0].resolved_strategy,
        Some(ConflictKeepStrategy::Prev)
    );

    let audit_evs = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            op: Some(OpKind::Restore),
            since_seq: Some(report.audit_seq),
            until_seq: Some(report.audit_seq),
            limit: 1,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(audit_evs.len(), 1);
    let res_meta = audit_evs[0]
        .meta
        .conflict_resolution
        .as_ref()
        .expect("ConflictResolutionMeta");
    assert_eq!(res_meta.conflict_id, cfl.conflict_id);
    assert_eq!(res_meta.strategy, ConflictKeepStrategy::Prev);
    assert_eq!(res_meta.kept_hash, Some(h1));
    assert_eq!(res_meta.removed_sidecar, Some(sidecar_rel));

    // `.git/**` concurrent writes must never generate `.epochfs-conflict.*` sidecars or conflict rows.
    let mut g_s1 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_s1.join(".git/HEAD"))
        .unwrap();
    let mut g_s2 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_s2.join(".git/HEAD"))
        .unwrap();
    g_s1.write_all(b"ref: refs/heads/s1\n").unwrap();
    drop(g_s1);
    g_s2.write_all(b"ref: refs/heads/s2\n").unwrap();
    drop(g_s2);
    daemon.flush();

    for entry in fs::read_dir(lower.join(".git")).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !is_conflict_sidecar_name(&name),
            ".git/** must never generate conflict sidecars, found {name}"
        );
    }
    assert_eq!(
        db.list_conflicts(
            Some(&BranchId::new("main")),
            ConflictStatusFilter::All,
            Some(&RelPath::new(".git/HEAD").unwrap()),
        )
        .unwrap()
        .len(),
        0
    );

    let mnt_main_a = daemon.mnt.clone();
    daemon.shutdown();
    assert!(!is_fuse_mounted(&mnt_main_a));
    assert!(!is_fuse_mounted(&mnt_s1));
    assert!(!is_fuse_mounted(&mnt_s2));
    assert!(fs::symlink_metadata(daemon_socket_for_branch(&state_dir, "main")).is_err());

    // --- Part B: ConflictMode::Reject -> EAGAIN on flush/close while winner H1 remains ---
    let rej_h0 = b"// reject-h0\n";
    let rej_h1 = b"// reject-winner-h1\n";
    let rej_h2 = b"// reject-loser-h2\n";
    let (root_r, _lower_r, state_r, mut daemon_r) = setup_seeded_main_env(
        "e51-conc2-reject",
        Duration::from_millis(50),
        ConflictMode::Reject,
        &[("reject.rs", rej_h0), ("reject_fsync.rs", rej_h0)],
    );
    let mnt_r1 = daemon_r.create_view(
        &root_r.path().join("mnt_r1"),
        "agy-s1",
        "agent:antigravity",
        "agy-s1",
    );
    let mnt_r2 = daemon_r.create_view(
        &root_r.path().join("mnt_r2"),
        "agy-s2",
        "agent:antigravity",
        "agy-s2",
    );

    // Case B1: direct close() fails with EAGAIN.
    let mut r1 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_r1.join("reject.rs"))
        .unwrap();
    let mut r2 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_r2.join("reject.rs"))
        .unwrap();
    r1.write_all(rej_h1).unwrap();
    drop(r1);

    r2.write_all(rej_h2).unwrap();
    let raw_fd = r2.into_raw_fd();
    // SAFETY: `raw_fd` was just extracted via `into_raw_fd`; `close(2)` invokes FUSE `flush`
    // and consumes `raw_fd` even when returning `-EAGAIN`.
    let rc = unsafe { libc::close(raw_fd) };
    let close_err = io::Error::last_os_error();
    assert_eq!(rc, -1, "conflicting close in Reject mode must fail");
    assert_eq!(
        close_err.raw_os_error(),
        Some(libc::EAGAIN),
        "conflicting close must fail with EAGAIN, got {close_err:?}"
    );
    assert_eq!(fs::read(daemon_r.mnt.join("reject.rs")).unwrap(), rej_h1);

    // Case B2: sync_all() (fsync) + close() also fail with EAGAIN without overwriting winner.
    let mut r3 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_r1.join("reject_fsync.rs"))
        .unwrap();
    let mut r4 = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_r2.join("reject_fsync.rs"))
        .unwrap();
    r3.write_all(rej_h1).unwrap();
    drop(r3);

    r4.write_all(rej_h2).unwrap();
    let fsync_err = r4.sync_all().unwrap_err();
    assert_eq!(fsync_err.raw_os_error(), Some(libc::EAGAIN));
    let raw_fd2 = r4.into_raw_fd();
    // SAFETY: `raw_fd2` was just extracted via `into_raw_fd`.
    let rc2 = unsafe { libc::close(raw_fd2) };
    let close_err2 = io::Error::last_os_error();
    assert_eq!(rc2, -1);
    assert_eq!(close_err2.raw_os_error(), Some(libc::EAGAIN));
    assert_eq!(
        fs::read(daemon_r.mnt.join("reject_fsync.rs")).unwrap(),
        rej_h1
    );

    daemon_r.flush();
    let db_r = MetaDb::open_read_only(state_r.join("meta.db")).unwrap();
    assert!(
        db_r.list_conflicts(
            Some(&BranchId::new("main")),
            ConflictStatusFilter::All,
            None,
        )
        .unwrap()
        .is_empty()
    );

    let mnt_main_r = daemon_r.mnt.clone();
    daemon_r.shutdown();
    assert!(!is_fuse_mounted(&mnt_main_r));
    assert!(!is_fuse_mounted(&mnt_r1));
    assert!(!is_fuse_mounted(&mnt_r2));
}

#[test]
fn conc3_rename_unlink_concurrency_orphan_tombstone_reincarnation_and_move() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc3 E5.1 test: FUSE unavailable");
        return;
    }

    let seed_slots: Vec<(String, Vec<u8>)> = (0..6)
        .map(|i| {
            (
                format!("slot_{i}.rs"),
                format!("// slot-{i}\n").into_bytes(),
            )
        })
        .collect();
    let mut seeds: Vec<(&str, &[u8])> =
        vec![("a.rs", b"// initial-a\n"), ("p1.rs", b"// initial-p1\n")];
    for (name, bytes) in &seed_slots {
        seeds.push((name.as_str(), bytes.as_slice()));
    }

    let (root, lower, state_dir, mut daemon) = setup_seeded_main_env(
        "e51-conc3",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
        &seeds,
    );
    let mnt_s1 = daemon.create_view(
        &root.path().join("mnt_s1"),
        "agy-s1",
        "agent:antigravity",
        "agy-s1",
    );
    let mnt_s2 = daemon.create_view(
        &root.path().join("mnt_s2"),
        "agy-s2",
        "agent:antigravity",
        "agy-s2",
    );

    // --- (a) Open writable -> unlink -> write after unlink -> close -> CAS orphan + PathTombstone -> O_CREAT ReincarnatedAfterUnlink ---
    let mut f_orphan = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_s2.join("a.rs"))
        .unwrap();

    fs::remove_file(mnt_s1.join("a.rs")).unwrap();
    assert!(!daemon.mnt.join("a.rs").exists());

    let orphan_payload = b"// orphan-write-after-unlink\n";
    let orphan_hash = ContentHash::of(orphan_payload);
    f_orphan.write_all(orphan_payload).unwrap();
    drop(f_orphan); // close triggers flush + release (async in kernel FUSE)

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    wait_until(
        Duration::from_secs(3),
        "OrphanedWriteAfterUnlink event committed after FUSE release",
        || {
            daemon.flush();
            db.query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                path: Some(RelPath::new("a.rs").unwrap()),
                op: Some(OpKind::Write),
                limit: 10,
                ..Default::default()
            })
            .unwrap()
            .iter()
            .any(|e| {
                e.meta
                    .concurrency
                    .as_ref()
                    .is_some_and(|c| c.orphaned_write_after_unlink)
            })
        },
    );

    // `a.rs` stays deleted on disk and in `tree_entries`, while CAS stores orphaned payload.
    assert!(!lower.join("a.rs").exists());
    assert!(!daemon.mnt.join("a.rs").exists());
    assert!(
        db.get_tree_entry(&BranchId::new("main"), &RelPath::new("a.rs").unwrap())
            .unwrap()
            .is_none()
    );
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert!(cas.contains(&orphan_hash));
    assert_eq!(cas.get(&orphan_hash).unwrap(), orphan_payload);

    let a_events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            path: Some(RelPath::new("a.rs").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    let unlink_ev = a_events
        .iter()
        .find(|e| e.op == OpKind::Unlink)
        .expect("Unlink event for a.rs");
    assert_eq!(
        unlink_ev.meta.audit_reason.as_deref(),
        Some("PathTombstone")
    );
    assert!(
        unlink_ev
            .meta
            .concurrency
            .as_ref()
            .is_some_and(|c| c.path_tombstone)
    );
    let old_ino = unlink_ev.inode_id;

    let orphan_ev = a_events
        .iter()
        .find(|e| {
            e.op == OpKind::Write
                && e.meta
                    .concurrency
                    .as_ref()
                    .is_some_and(|c| c.orphaned_write_after_unlink)
        })
        .expect("OrphanedWriteAfterUnlink event");
    assert_eq!(
        orphan_ev.meta.audit_reason.as_deref(),
        Some("OrphanedWriteAfterUnlink:PathTombstone")
    );
    assert!(!orphan_ev.after_state.exists);
    assert_eq!(orphan_ev.after_state.content_hash, Some(orphan_hash));
    assert!(
        orphan_ev
            .meta
            .concurrency
            .as_ref()
            .is_some_and(|c| c.path_tombstone && c.orphaned_write_after_unlink)
    );

    // Subsequent `O_CREAT` on `a.rs` gets a fresh `InodeId` and records `ReincarnatedAfterUnlink`.
    {
        let mut f_new = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(mnt_s1.join("a.rs"))
            .unwrap();
        f_new.write_all(b"// reincarnated-a\n").unwrap();
    }
    daemon.flush();

    let a_events_after = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            path: Some(RelPath::new("a.rs").unwrap()),
            op: Some(OpKind::Create),
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    let reincarnated_ev = a_events_after
        .iter()
        .find(|e| {
            e.meta
                .concurrency
                .as_ref()
                .is_some_and(|c| c.reincarnated_after_unlink)
        })
        .expect("Create event with ReincarnatedAfterUnlink");
    assert_ne!(reincarnated_ev.inode_id, old_ino);
    assert_eq!(
        reincarnated_ev.meta.audit_reason.as_deref(),
        Some("ReincarnatedAfterUnlink")
    );

    // --- (b) Open writable -> rename p1.rs -> p2.rs -> open p1 fails ENOENT -> write+close seals to p2.rs ---
    let mut f_move = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(mnt_s2.join("p1.rs"))
        .unwrap();

    fs::rename(mnt_s1.join("p1.rs"), mnt_s1.join("p2.rs")).unwrap();

    let open_p1_err = OpenOptions::new()
        .read(true)
        .open(mnt_s1.join("p1.rs"))
        .unwrap_err();
    assert_eq!(open_p1_err.raw_os_error(), Some(libc::ENOENT));
    let open_p1_s2_err = OpenOptions::new()
        .read(true)
        .open(mnt_s2.join("p1.rs"))
        .unwrap_err();
    assert_eq!(open_p1_s2_err.raw_os_error(), Some(libc::ENOENT));

    let moved_payload = b"// written-after-rename-to-p2\n";
    f_move.write_all(moved_payload).unwrap();
    drop(f_move);
    daemon.flush();

    assert!(!daemon.mnt.join("p1.rs").exists());
    assert_eq!(fs::read(daemon.mnt.join("p2.rs")).unwrap(), moved_payload);

    let p2_writes = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            path: Some(RelPath::new("p2.rs").unwrap()),
            op: Some(OpKind::Write),
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(p2_writes.len(), 1);
    let moved_ev = &p2_writes[0];
    assert!(
        moved_ev
            .meta
            .audit_reason
            .as_deref()
            .is_some_and(|r| r.contains("InodeMovedTo(p2.rs)")),
        "expected InodeMovedTo(p2.rs) in audit_reason: {:?}",
        moved_ev.meta.audit_reason
    );
    let moved_conc = moved_ev
        .meta
        .concurrency
        .as_ref()
        .expect("concurrency metadata on moved write");
    assert_eq!(
        moved_conc.moved_from_path.as_ref().map(RelPath::as_str),
        Some("p1.rs")
    );
    assert_eq!(
        moved_conc.moved_to_path.as_ref().map(RelPath::as_str),
        Some("p2.rs")
    );

    // --- (c) Multi-thread stress across views doing cyclic rename/unlink/write -> zero panics, zero deadlocks ---
    let views = [daemon.mnt.clone(), mnt_s1.clone(), mnt_s2.clone()];
    let barrier = Arc::new(Barrier::new(6));
    let mut workers = Vec::new();
    for tid in 0..6usize {
        let mnt = views[tid % views.len()].clone();
        let b = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            b.wait();
            for step in 0..40usize {
                let src = mnt.join(format!("slot_{}.rs", (tid + step) % 6));
                let dst = mnt.join(format!("slot_{}.rs", (tid + step + 1) % 6));
                match step % 3 {
                    0 => {
                        let _ = fs::rename(&src, &dst);
                    }
                    1 => {
                        if let Ok(mut f) = OpenOptions::new()
                            .write(true)
                            .create(true)
                            .truncate(true)
                            .open(&src)
                        {
                            let _ = f.write_all(format!("t{tid}-s{step}\n").as_bytes());
                        }
                    }
                    _ => {
                        let _ = fs::remove_file(&src);
                    }
                }
            }
        }));
    }
    for w in workers {
        w.join().expect("stress worker must not panic");
    }
    daemon.flush();

    let mnt_main = daemon.mnt.clone();
    daemon.shutdown();
    assert!(!is_fuse_mounted(&mnt_main));
    assert!(!is_fuse_mounted(&mnt_s1));
    assert!(!is_fuse_mounted(&mnt_s2));
}

#[test]
fn conc3_concurrent_child_create_during_parent_dir_rename() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::FromRawFd;

    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc3 parent-rename E5.1 test: FUSE unavailable");
        return;
    }

    let (root, lower, state_dir, mut daemon) = setup_seeded_main_env(
        "e51-conc3-parent-rename",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
        &[],
    );
    let mnt_s1 = daemon.create_view(
        &root.path().join("mnt_s1"),
        "agy-s1",
        "agent:antigravity",
        "agy-s1",
    );
    let mnt_s2 = daemon.create_view(
        &root.path().join("mnt_s2"),
        "agy-s2",
        "agent:antigravity",
        "agy-s2",
    );

    fs::create_dir(mnt_s1.join("dir_a")).unwrap();
    daemon.flush();

    let c_dir_a = CString::new(mnt_s1.join("dir_a").as_os_str().as_bytes()).unwrap();
    // SAFETY: `c_dir_a` is a valid NUL-terminated path pointing to an existing directory.
    let dir_fd = unsafe { libc::open(c_dir_a.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY) };
    assert!(
        dir_fd >= 0,
        "open dir_a failed: {}",
        io::Error::last_os_error()
    );

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);
    let file_count = 20usize;

    let creator = thread::spawn(move || {
        b1.wait();
        for i in 0..file_count {
            let name = CString::new(format!("child_{i}.txt")).unwrap();
            // SAFETY: `dir_fd` is an open directory descriptor and `name` is NUL-terminated.
            let fd = unsafe {
                libc::openat(
                    dir_fd,
                    name.as_ptr(),
                    libc::O_CREAT | libc::O_RDWR | libc::O_EXCL,
                    0o644,
                )
            };
            assert!(
                fd >= 0,
                "openat child_{i}.txt failed: {}",
                io::Error::last_os_error()
            );
            // SAFETY: `fd` is a freshly opened valid file descriptor.
            let mut file = unsafe { fs::File::from_raw_fd(fd) };
            file.write_all(format!("child-{i}\n").as_bytes()).unwrap();
            drop(file);
        }
        // SAFETY: `dir_fd` is still open and owned by this thread.
        unsafe { libc::close(dir_fd) };
    });

    let mnt_s2_ren = mnt_s2.clone();
    let renamer = thread::spawn(move || {
        b2.wait();
        for step in 0..24usize {
            let (src, dst) = if step % 2 == 0 {
                ("dir_a", "dir_b")
            } else {
                ("dir_b", "dir_a")
            };
            fs::rename(mnt_s2_ren.join(src), mnt_s2_ren.join(dst))
                .unwrap_or_else(|e| panic!("FUSE rename {src}->{dst} failed at step {step}: {e}"));
            thread::sleep(Duration::from_millis(2));
        }
    });

    creator.join().unwrap();
    renamer.join().unwrap();
    daemon.flush();

    let final_dir = if lower.join("dir_a").exists() {
        assert!(!lower.join("dir_b").exists());
        "dir_a"
    } else {
        assert!(lower.join("dir_b").exists());
        "dir_b"
    };
    for i in 0..file_count {
        let p = lower.join(final_dir).join(format!("child_{i}.txt"));
        assert_eq!(
            fs::read(&p).unwrap_or_else(|e| panic!("missing child_{i}.txt under {final_dir}: {e}")),
            format!("child-{i}\n").as_bytes()
        );
    }

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let mut events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            limit: 500,
            ..Default::default()
        })
        .unwrap();
    events.sort_by_key(|e| e.seq);
    let mut live_dirs = BTreeSet::new();
    for ev in &events {
        let rel_str = ev.rel_path.as_str();
        match ev.op {
            OpKind::Mkdir => {
                live_dirs.insert(rel_str.to_string());
            }
            OpKind::Rename => {
                let dst = ev.dst_path.as_ref().unwrap().as_str().to_string();
                assert!(
                    live_dirs.remove(rel_str),
                    "rename source {rel_str} missing from live_dirs at seq {}",
                    ev.seq
                );
                live_dirs.insert(dst);
            }
            OpKind::Create | OpKind::Write => {
                let (parent, _) = rel_str.rsplit_once('/').expect("child path has parent");
                assert!(
                    live_dirs.contains(parent),
                    "phantom {:?} {} at seq {} when live_dirs={live_dirs:?}",
                    ev.op,
                    rel_str,
                    ev.seq
                );
            }
            _ => {}
        }
    }

    let mnt_main = daemon.mnt.clone();
    daemon.shutdown();
    assert!(!is_fuse_mounted(&mnt_main));
    assert!(!is_fuse_mounted(&mnt_s1));
    assert!(!is_fuse_mounted(&mnt_s2));
}

#[test]
fn conc4_live_checkpoint_and_restore_under_continuous_background_writes() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc4 E5.1 test: FUSE unavailable");
        return;
    }

    let stable_v0 = b"// stable-v0\n";
    let live_v0 = b"// live-v0\n";
    let (root, _lower, state_dir, mut daemon) = setup_seeded_main_env(
        "e51-conc4",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
        &[("stable.rs", stable_v0), ("live.rs", live_v0)],
    );
    let mnt_s1 = daemon.create_view(
        &root.path().join("mnt_s1"),
        "agy-s1",
        "agent:antigravity",
        "agy-s1",
    );

    // 1. Create baseline checkpoint `cp-base`.
    match send_daemon_request(
        &state_dir,
        &DaemonRequest::CheckpointCreate {
            name: "cp-base".into(),
            note: Some("clean baseline".into()),
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-cp")),
        },
    )
    .unwrap()
    {
        DaemonResponse::CheckpointCreated { checkpoint } => {
            assert!(checkpoint.in_flight_handles.is_empty());
        }
        other => panic!("expected CheckpointCreated for cp-base, got {other:?}"),
    }

    // Mutate committed tree (`stable.rs` + `extra.rs`) so Restore has real changes to revert.
    fs::write(mnt_s1.join("stable.rs"), b"// stable-mutated\n").unwrap();
    fs::write(mnt_s1.join("extra.rs"), b"// extra-file\n").unwrap();
    daemon.flush();

    // 2. Continuous background writer holding & writing an active handle on `live.rs`.
    let stop_writes = Arc::new(AtomicBool::new(false));
    let dirty_ready = Arc::new(Barrier::new(2));
    let detach_trigger = Arc::new(Barrier::new(2));
    let detached_verified = Arc::new(AtomicBool::new(false));

    let bg_path = mnt_s1.join("live.rs");
    let stop_bg = Arc::clone(&stop_writes);
    let ready_bg = Arc::clone(&dirty_ready);
    let trigger_bg = Arc::clone(&detach_trigger);
    let verified_bg = Arc::clone(&detached_verified);

    let bg_writer = thread::spawn(move || {
        let tid = current_tid();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .truncate(true)
            .open(&bg_path)
            .expect("bg open live.rs writable");

        // Write initial chunk so handle is dirty and actively streaming.
        f.write_all(b"// bg-chunk-0\n").unwrap();
        ready_bg.wait();

        let mut seq = 1usize;
        while !stop_bg.load(Ordering::Acquire) {
            let line = format!("// bg-chunk-{seq}\n");
            if let Err(err) = f.write_all(line.as_bytes()) {
                assert_eq!(err.raw_os_error(), Some(libc::ESTALE));
                break;
            }
            seq += 1;
            thread::sleep(Duration::from_millis(10));
        }

        // Wait until forced restore has run, then verify that write, uncached read, fsync, and close fail.
        trigger_bg.wait();

        let write_err = f.write(b"// after-restore\n").unwrap_err();
        assert_eq!(
            write_err.raw_os_error(),
            Some(libc::ESTALE),
            "subsequent write on detached handle must return ESTALE, got {write_err:?}"
        );

        // Seek back to 0 and drop kernel page-cache pages for `f` (opened O_RDWR) so `read()`
        // does not hit EOF or cached pages in VFS and has to reach FUSE `read`.
        f.seek(SeekFrom::Start(0)).unwrap();
        // SAFETY: `f.as_raw_fd()` is a valid open file descriptor.
        let _ = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        let mut buf = [0u8; 32];
        let read_err = f.read(&mut buf).unwrap_err();
        // Since Linux 6.19 `fuse_read_folio` drops the errno of a failed page read and the page
        // cache reports every such failure as EIO.
        assert!(
            matches!(read_err.raw_os_error(), Some(libc::ESTALE | libc::EIO)),
            "subsequent read on detached handle must be refused, got {read_err:?}"
        );

        // A direct read passes our errno through on every kernel, so it must be exactly ESTALE.
        // SAFETY: `f.as_raw_fd()` is a valid open file descriptor.
        let rc = unsafe {
            let flags = libc::fcntl(f.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(f.as_raw_fd(), libc::F_SETFL, flags | libc::O_DIRECT)
        };
        assert_eq!(rc, 0, "O_DIRECT: {}", io::Error::last_os_error());
        let direct_err = f.read(&mut buf).unwrap_err();
        assert_eq!(
            direct_err.raw_os_error(),
            Some(libc::ESTALE),
            "direct read on detached handle must return ESTALE, got {direct_err:?}"
        );
        assert_eq!(buf, [0u8; 32], "a refused read must not hand out any bytes");

        let sync_err = f.sync_all().unwrap_err();
        assert_eq!(sync_err.raw_os_error(), Some(libc::ESTALE));

        let raw_fd = f.into_raw_fd();
        // SAFETY: `raw_fd` was just extracted via `into_raw_fd`.
        let close_rc = unsafe { libc::close(raw_fd) };
        let close_err = io::Error::last_os_error();
        assert_eq!(close_rc, -1);
        assert_eq!(close_err.raw_os_error(), Some(libc::ESTALE));

        verified_bg.store(true, Ordering::Release);
        tid
    });

    dirty_ready.wait();

    // 3. Issue live `CheckpointCreate` while background writer streams chunks.
    let cp_live = match send_daemon_request(
        &state_dir,
        &DaemonRequest::CheckpointCreate {
            name: "cp-live".into(),
            note: Some("under active writes".into()),
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap()
    {
        DaemonResponse::CheckpointCreated { checkpoint } => checkpoint,
        other => panic!("expected CheckpointCreated for cp-live, got {other:?}"),
    };

    assert_eq!(cp_live.in_flight_handles.len(), 1);
    let inflight = &cp_live.in_flight_handles[0];
    assert_eq!(inflight.rel_path.as_str(), "live.rs");
    assert!(inflight.dirty);
    assert_eq!(inflight.actor_id, ActorId::new("agent:antigravity"));
    assert_eq!(inflight.session_id, SessionId::new("agy-s1"));
    let writer_tid = inflight.pid;

    // Verify checkpoint tree root consistency and CAS integrity.
    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let cp_entries = db
        .reconstruct_tree_at_seq(&BranchId::new("main"), cp_live.seq)
        .unwrap();
    for entry in &cp_entries {
        if let Some(hash) = entry.content_hash {
            assert!(
                cas.verify(&hash).unwrap(),
                "CAS integrity check failed for {} ({hash})",
                entry.rel_path
            );
        }
    }
    let cp_live_entry = cp_entries
        .iter()
        .find(|e| e.rel_path.as_str() == "live.rs")
        .unwrap();
    assert_eq!(
        cp_live_entry.content_hash,
        Some(ContentHash::of(live_v0)),
        "checkpoint must record committed live_v0, never partial uncommitted in-flight bytes"
    );

    // 4. Live `Restore` with `force: false` refuses with blocking handle info (`pid`/`actor`/`session`/`path`) and zero tree mutation.
    let refused = send_daemon_request(
        &state_dir,
        &DaemonRequest::Restore {
            rev: "cp-base".into(),
            paths: Vec::new(),
            force: false,
            is_rollback: false,
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap();
    match refused {
        DaemonResponse::Error { message } => {
            assert!(
                message.contains("live.rs")
                    && message.contains(&writer_tid.to_string())
                    && message.contains("agent:antigravity")
                    && message.contains("agy-s1"),
                "blocking restore message missing handle details: {message}"
            );
        }
        other => panic!("expected Error for force=false restore, got {other:?}"),
    }
    assert_eq!(
        fs::read(daemon.mnt.join("stable.rs")).unwrap(),
        b"// stable-mutated\n"
    );
    assert!(daemon.mnt.join("extra.rs").exists());

    // 5. Stop background write loop (still holding open handle), then `Restore` with `force: true`.
    stop_writes.store(true, Ordering::Release);
    let forced = send_daemon_request(
        &state_dir,
        &DaemonRequest::Restore {
            rev: "cp-base".into(),
            paths: Vec::new(),
            force: true,
            is_rollback: false,
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap();
    let audit_seq = match forced {
        DaemonResponse::Restored { report } => {
            assert_eq!(report.detached_handles, 1);
            assert_eq!(report.deleted_files, 1);
            report.audit_seq
        }
        other => panic!("expected Restored for force=true, got {other:?}"),
    };

    detach_trigger.wait();
    let joined_tid = bg_writer.join().unwrap();
    assert_eq!(joined_tid, writer_tid);
    assert!(detached_verified.load(Ordering::Acquire));

    assert_eq!(fs::read(daemon.mnt.join("stable.rs")).unwrap(), stable_v0);
    assert_eq!(fs::read(daemon.mnt.join("live.rs")).unwrap(), live_v0);
    assert!(!daemon.mnt.join("extra.rs").exists());

    let restore_evs = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            op: Some(OpKind::Restore),
            since_seq: Some(audit_seq),
            until_seq: Some(audit_seq),
            limit: 1,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(restore_evs.len(), 1);
    assert_eq!(restore_evs[0].actor_id, ActorId::new("system:epochfs"));
    assert_eq!(
        restore_evs[0].meta.restore.as_ref().unwrap().target_rev,
        "cp-base"
    );

    let mnt_main = daemon.mnt.clone();
    daemon.shutdown();
    assert!(!is_fuse_mounted(&mnt_main));
    assert!(!is_fuse_mounted(&mnt_s1));
}

fn find_branch_stage_dir(state_dir: &Path, branch: &str) -> PathBuf {
    let dir = state_dir.join("staging").join(branch);
    assert!(
        dir.is_dir(),
        "expected branch staging dir at {}",
        dir.display()
    );
    assert!(
        !state_dir
            .join("staging")
            .join("forks")
            .join(branch)
            .exists(),
        "unexpected double-nested staging dir under staging/forks/{branch}"
    );
    dir
}

fn collect_stage_files(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Vec::new();
    };
    rd.flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "stage"))
        .collect()
}

fn count_cas_objects(state_dir: &Path) -> usize {
    let cas_dir = state_dir.join("cas");
    let Ok(shards) = fs::read_dir(&cas_dir) else {
        return 0;
    };
    let mut count = 0usize;
    for shard in shards.flatten() {
        if shard.file_name() == "tmp" {
            continue;
        }
        let p = shard.path();
        if p.is_dir()
            && let Ok(entries) = fs::read_dir(p)
        {
            count += entries.flatten().filter(|e| e.path().is_file()).count();
        }
    }
    count
}

#[test]
fn conc5_parallel_fork_and_simultaneous_branch_mounts_isolated() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc5 E5.1 test: FUSE unavailable");
        return;
    }

    let seed_shared = b"// cp-init-shared\n";
    let (root, lower_main, state_dir, mut daemon_main) = setup_seeded_main_env(
        "e51-conc5-main",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
        &[("shared.rs", seed_shared)],
    );

    // 1. Create `cp-init` on live `main`.
    let cp_init = match send_branch_daemon_request(
        &state_dir,
        "main",
        &DaemonRequest::CheckpointCreate {
            name: "cp-init".into(),
            note: Some("parallel fork base".into()),
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap()
    {
        DaemonResponse::CheckpointCreated { checkpoint } => checkpoint,
        other => panic!("expected CheckpointCreated for cp-init, got {other:?}"),
    };

    // 2. Spawn two threads calling `fork_branch` concurrently (`branch-a`, `branch-b`).
    let fork_barrier = Arc::new(Barrier::new(2));
    let mut fork_threads = Vec::new();
    for branch in ["branch-a", "branch-b"] {
        let fb = Arc::clone(&fork_barrier);
        let sd = state_dir.clone();
        let lm = lower_main.clone();
        let br = branch.to_string();
        fork_threads.push(thread::spawn(move || {
            fb.wait();
            fork_branch(
                &sd,
                &lm,
                &BranchId::new("main"),
                &ForkOptions {
                    new_branch: br,
                    source_rev: "cp-init".into(),
                    actor_id: None,
                    session_id: None,
                    tool: None,
                    trust_level: None,
                    evidence: None,
                },
            )
            .expect("concurrent fork_branch")
        }));
    }
    for t in fork_threads {
        t.join().unwrap();
    }

    // 3. Mount `branch-a` and `branch-b` simultaneously alongside `main`.
    let lower_a = state_dir.join("forks/branch-a");
    let lower_b = state_dir.join("forks/branch-b");
    let mut daemon_a = MountedBranchDaemon::start(
        &lower_a,
        &root.path().join("mnt_branch_a"),
        &state_dir,
        "e51-conc5-a",
        "branch-a",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
    );
    let mut daemon_b = MountedBranchDaemon::start(
        &lower_b,
        &root.path().join("mnt_branch_b"),
        &state_dir,
        "e51-conc5-b",
        "branch-b",
        Duration::from_millis(50),
        ConflictMode::Sidecar,
    );

    // 4. Concurrently stream writes to `shared.rs` in all 3 branches while handles overlap.
    let open_barrier = Arc::new(Barrier::new(4));
    let seal_barrier = Arc::new(Barrier::new(4));

    let branch_specs = [
        (
            "main",
            daemon_main.mnt.clone(),
            b"// staged-main-1\n".to_vec(),
            b"// staged-main-2\n".to_vec(),
        ),
        (
            "branch-a",
            daemon_a.mnt.clone(),
            b"// staged-a-1\n".to_vec(),
            b"// staged-a-2\n".to_vec(),
        ),
        (
            "branch-b",
            daemon_b.mnt.clone(),
            b"// staged-b-1\n".to_vec(),
            b"// staged-b-2\n".to_vec(),
        ),
    ];

    let mut writers = Vec::new();
    for (br, mnt, p1, p2) in &branch_specs {
        let ob = Arc::clone(&open_barrier);
        let sb = Arc::clone(&seal_barrier);
        let target = mnt.join("shared.rs");
        let p1 = p1.clone();
        let p2 = p2.clone();
        let br_name = (*br).to_string();
        writers.push(thread::spawn(move || {
            let mut f = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&target)
                .unwrap_or_else(|e| panic!("open shared.rs on {br_name}: {e}"));
            f.write_all(&p1).unwrap();
            ob.wait();
            sb.wait();
            f.write_all(&p2).unwrap();
            drop(f);
        }));
    }

    // While all 3 write handles are simultaneously open and dirty, verify branch staging dirs are isolated.
    open_barrier.wait();
    let stage_main = find_branch_stage_dir(&state_dir, "main");
    let stage_a = find_branch_stage_dir(&state_dir, "branch-a");
    let stage_b = find_branch_stage_dir(&state_dir, "branch-b");
    assert_ne!(stage_main, stage_a);
    assert_ne!(stage_main, stage_b);
    assert_ne!(stage_a, stage_b);

    let main_stages = collect_stage_files(&stage_main);
    let a_stages = collect_stage_files(&stage_a);
    let b_stages = collect_stage_files(&stage_b);
    assert_eq!(main_stages.len(), 1);
    assert_eq!(a_stages.len(), 1);
    assert_eq!(b_stages.len(), 1);
    assert_eq!(fs::read(&main_stages[0]).unwrap(), b"// staged-main-1\n");
    assert_eq!(fs::read(&a_stages[0]).unwrap(), b"// staged-a-1\n");
    assert_eq!(fs::read(&b_stages[0]).unwrap(), b"// staged-b-1\n");

    seal_barrier.wait();
    for w in writers {
        w.join().unwrap();
    }

    daemon_main.flush();
    daemon_a.flush();
    daemon_b.flush();

    // Verify independent branch contents on mounted views.
    let expected_main: Vec<u8> = [b"// staged-main-1\n".as_slice(), b"// staged-main-2\n"].concat();
    let expected_a: Vec<u8> = [b"// staged-a-1\n".as_slice(), b"// staged-a-2\n"].concat();
    let expected_b: Vec<u8> = [b"// staged-b-1\n".as_slice(), b"// staged-b-2\n"].concat();
    assert_eq!(
        fs::read(daemon_main.mnt.join("shared.rs")).unwrap(),
        expected_main
    );
    assert_eq!(
        fs::read(daemon_a.mnt.join("shared.rs")).unwrap(),
        expected_a
    );
    assert_eq!(
        fs::read(daemon_b.mnt.join("shared.rs")).unwrap(),
        expected_b
    );

    // 5. Verify CAS deduplicates identical blobs written across all 3 branches.
    let cas_before = count_cas_objects(&state_dir);
    let identical_blob = b"// identical-cross-branch-dedup-blob-v1\n".repeat(64);
    let dedup_hash = ContentHash::of(&identical_blob);
    fs::write(daemon_main.mnt.join("dedup.rs"), &identical_blob).unwrap();
    fs::write(daemon_a.mnt.join("dedup.rs"), &identical_blob).unwrap();
    fs::write(daemon_b.mnt.join("dedup.rs"), &identical_blob).unwrap();
    daemon_main.flush();
    daemon_a.flush();
    daemon_b.flush();
    let cas_after = count_cas_objects(&state_dir);
    // Only 1 new object (plus possibly empty "" if not yet present, at most 2) for 3 branch writes.
    assert!(
        cas_after - cas_before <= 2 && cas_after > cas_before,
        "expected CAS deduplication across 3 branches (before={cas_before}, after={cas_after})"
    );

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert!(cas.verify(&dedup_hash).unwrap());

    // Verify independent `tree_entries` and history per branch, plus fork ancestry to `cp-init`.
    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    for (branch, expected_shared) in [
        ("main", &expected_main),
        ("branch-a", &expected_a),
        ("branch-b", &expected_b),
    ] {
        let b_id = BranchId::new(branch);
        let shared_entry = db
            .get_tree_entry(&b_id, &RelPath::new("shared.rs").unwrap())
            .unwrap()
            .expect("shared.rs tree entry");
        assert_eq!(
            shared_entry.content_hash,
            Some(ContentHash::of(expected_shared))
        );

        let dedup_entry = db
            .get_tree_entry(&b_id, &RelPath::new("dedup.rs").unwrap())
            .unwrap()
            .expect("dedup.rs tree entry");
        assert_eq!(dedup_entry.content_hash, Some(dedup_hash));

        let hist = db
            .query_history_ext(&HistoryFilterExt {
                branch: Some(branch.to_string()),
                path: Some(RelPath::new("shared.rs").unwrap()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert!(!hist.is_empty());
        assert!(hist.iter().all(|e| e.branch_id == b_id));
    }

    for branch in ["branch-a", "branch-b"] {
        let fork_evs = db
            .query_history_ext(&HistoryFilterExt {
                branch: Some(branch.to_string()),
                op: Some(OpKind::Fork),
                limit: 5,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(fork_evs.len(), 1);
        let fm = fork_evs[0].meta.fork.as_ref().expect("ForkEventMeta");
        assert_eq!(fm.parent_branch, BranchId::new("main"));
        assert_eq!(fm.parent_seq, cp_init.seq);
    }

    // 6. Clean teardown leaves zero residual FUSE mounts or branch sockets.
    let mnt_m = daemon_main.mnt.clone();
    let mnt_a = daemon_a.mnt.clone();
    let mnt_b = daemon_b.mnt.clone();
    daemon_a.shutdown();
    daemon_b.shutdown();
    daemon_main.shutdown();

    for mp in [&mnt_m, &mnt_a, &mnt_b] {
        assert!(!is_fuse_mounted(mp));
    }
    for branch in ["main", "branch-a", "branch-b"] {
        assert!(fs::symlink_metadata(daemon_socket_for_branch(&state_dir, branch)).is_err());
    }
}

#[test]
fn conc6_cross_session_chmod_survives_content_only_handle_close() {
    use std::os::unix::fs::{FileExt, PermissionsExt};

    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc6 test: FUSE unavailable");
        return;
    }

    for (mode, window) in [
        (ConflictMode::Sidecar, Duration::from_millis(200)),
        (ConflictMode::Reject, Duration::ZERO),
    ] {
        let (root, lower, state_dir, mut daemon) = setup_seeded_main_env(
            &format!("conc6-{mode:?}"),
            window,
            mode,
            &[("sample.txt", b"00000000")],
        );
        fs::set_permissions(lower.join("sample.txt"), fs::Permissions::from_mode(0o644)).unwrap();
        let mnt_a = daemon.create_view(
            &root.path().join("mnt_a"),
            "agy-a",
            "agent:antigravity",
            "agy-a",
        );
        let mnt_b = daemon.create_view(
            &root.path().join("mnt_b"),
            "agy-b",
            "agent:antigravity",
            "agy-b",
        );
        let mode_of = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o7777;

        // #10: A holds an O_RDWR fd, B chmods 0600, then A only writes content.
        let fd_a = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_a.join("sample.txt"))
            .unwrap();
        fs::set_permissions(mnt_b.join("sample.txt"), fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(mode_of(&mnt_b.join("sample.txt")), 0o600);
        fd_a.write_all_at(b"XX", 1).unwrap();
        fd_a.sync_all().unwrap();
        drop(fd_a);
        daemon.flush();

        for p in [
            lower.join("sample.txt"),
            mnt_a.join("sample.txt"),
            mnt_b.join("sample.txt"),
        ] {
            assert_eq!(
                fs::read(&p).unwrap(),
                b"0XX00000",
                "{mode:?} {}",
                p.display()
            );
            assert_eq!(mode_of(&p), 0o600, "{mode:?} {}", p.display());
        }
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let conflicts = db
            .list_conflicts(None, ConflictStatusFilter::All, None)
            .unwrap();
        assert!(conflicts.is_empty(), "{mode:?}: {conflicts:?}");
        let entry = db
            .get_tree_entry(&BranchId::new("main"), &RelPath::new("sample.txt").unwrap())
            .unwrap()
            .expect("sample.txt tree entry");
        assert_eq!(entry.content_hash, Some(ContentHash::of(b"0XX00000")));
        assert_eq!(entry.mode & 0o7777, 0o600);
        drop(db);

        daemon.shutdown();
    }
}

#[test]
fn conc7_o_trunc_supersedes_same_session_dirty_sibling_fsync_and_pwrite_across_matrix() {
    use epochfs_core::wal_meta::check_offline_read_only;
    use std::os::unix::fs::{FileExt, OpenOptionsExt};

    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc7 #13 test: FUSE unavailable");
        return;
    }

    for (mode, window) in [
        (ConflictMode::Sidecar, Duration::ZERO),
        (ConflictMode::Sidecar, Duration::from_millis(200)),
        (ConflictMode::Reject, Duration::ZERO),
        (ConflictMode::Reject, Duration::from_millis(200)),
    ] {
        let mut seed_storage: Vec<(String, Vec<u8>)> = Vec::new();
        for idx in 0..5 {
            seed_storage.push((format!("sv_fsync_{idx}.txt"), b"00000000".to_vec()));
            seed_storage.push((format!("sv_pwrite_{idx}.txt"), b"00000000".to_vec()));
            seed_storage.push((format!("mv_fsync_{idx}.txt"), b"00000000".to_vec()));
            seed_storage.push((format!("mv_pwrite_{idx}.txt"), b"00000000".to_vec()));
        }
        let seeds: Vec<(&str, &[u8])> = seed_storage
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();

        let tag = format!("conc7-{mode:?}-{}", window.as_millis());
        let (root, lower, state_dir, mut daemon) =
            setup_seeded_main_env(&tag, window, mode, &seeds);
        let mnt_a = daemon.create_view(&root.path().join("a"), "a", "agent:writer", "writer");
        let mnt_b = daemon.create_view(&root.path().join("b"), "b", "agent:writer", "writer");

        let open_rdwr = |p: &Path| OpenOptions::new().read(true).write(true).open(p).unwrap();
        let open_wr_trunc = |p: &Path| {
            OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_TRUNC)
                .open(p)
                .unwrap()
        };

        for idx in 0..5 {
            // 1. Single-view #13 Case 1: `a` stages `AAAA`, `b` opens `O_WRONLY | O_TRUNC` + closes,
            //    `a` only executes `fsync` + `close` -> must remain `b""`.
            let sv_f = format!("sv_fsync_{idx}.txt");
            let a = open_rdwr(&mnt_a.join(&sv_f));
            assert_eq!(a.write_at(b"AAAA", 0).unwrap(), 4);
            let b = open_wr_trunc(&mnt_a.join(&sv_f));
            drop(b);
            assert_eq!(fs::read(mnt_a.join(&sv_f)).unwrap(), b"");
            a.sync_all().unwrap();
            drop(a);
            assert_eq!(fs::read(mnt_a.join(&sv_f)).unwrap(), b"", "{tag} {sv_f}");

            // 2. Single-view #13 Case 2: after `close(b)`, `pwrite(a, b"X", 1)` + `fsync(a)` + `close(a)`
            //    -> must yield two bytes `00 58` (`b"\x00X"`), never `AXAA0000`.
            let sv_w = format!("sv_pwrite_{idx}.txt");
            let a = open_rdwr(&mnt_a.join(&sv_w));
            assert_eq!(a.write_at(b"AAAA", 0).unwrap(), 4);
            let b = open_wr_trunc(&mnt_a.join(&sv_w));
            drop(b);
            assert_eq!(fs::read(mnt_a.join(&sv_w)).unwrap(), b"");
            assert_eq!(a.write_at(b"X", 1).unwrap(), 1);
            a.sync_all().unwrap();
            drop(a);
            assert_eq!(
                fs::read(mnt_a.join(&sv_w)).unwrap(),
                b"\x00X",
                "{tag} {sv_w}"
            );

            // 3. Multi-view same-session (`a` on view `a`, `b` with `O_TRUNC` on view `b`).
            let mv_f = format!("mv_fsync_{idx}.txt");
            let a = open_rdwr(&mnt_a.join(&mv_f));
            assert_eq!(a.write_at(b"AAAA", 0).unwrap(), 4);
            let b = open_wr_trunc(&mnt_b.join(&mv_f));
            drop(b);
            assert_eq!(fs::read(mnt_a.join(&mv_f)).unwrap(), b"");
            assert_eq!(fs::read(mnt_b.join(&mv_f)).unwrap(), b"");
            a.sync_all().unwrap();
            drop(a);

            let mv_w = format!("mv_pwrite_{idx}.txt");
            let a = open_rdwr(&mnt_a.join(&mv_w));
            assert_eq!(a.write_at(b"AAAA", 0).unwrap(), 4);
            let b = open_wr_trunc(&mnt_b.join(&mv_w));
            drop(b);
            assert_eq!(a.write_at(b"X", 1).unwrap(), 1);
            a.sync_all().unwrap();
            drop(a);

            for (name, expected) in [
                (&sv_f, &b""[..]),
                (&sv_w, &b"\x00X"[..]),
                (&mv_f, &b""[..]),
                (&mv_w, &b"\x00X"[..]),
            ] {
                for base in [&mnt_a, &mnt_b, &daemon.mnt, &lower] {
                    assert_eq!(
                        fs::read(base.join(name)).unwrap(),
                        expected,
                        "{tag} {name} in {}",
                        base.display()
                    );
                }
            }
        }

        let mnt_main = daemon.mnt.clone();
        daemon.shutdown();
        assert!(!is_fuse_mounted(&mnt_main));
        assert!(!is_fuse_mounted(&mnt_a));
        assert!(!is_fuse_mounted(&mnt_b));

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let conflicts = db
            .list_conflicts(None, ConflictStatusFilter::All, None)
            .unwrap();
        assert!(conflicts.is_empty(), "{tag}: {conflicts:?}");
        for idx in 0..5 {
            for (name, expected) in [
                (format!("sv_fsync_{idx}.txt"), &b""[..]),
                (format!("sv_pwrite_{idx}.txt"), &b"\x00X"[..]),
                (format!("mv_fsync_{idx}.txt"), &b""[..]),
                (format!("mv_pwrite_{idx}.txt"), &b"\x00X"[..]),
            ] {
                let rel = RelPath::new(&name).unwrap();
                assert_eq!(
                    db.get_tree_entry(&BranchId::new("main"), &rel)
                        .unwrap()
                        .expect("tree entry")
                        .content_hash,
                    Some(ContentHash::of(expected)),
                    "{tag} {name}"
                );
            }
        }
        drop(db);

        let fsck =
            check_offline_read_only(&state_dir, &lower, &BranchId::new("main"), true).unwrap();
        assert!(fsck.ok, "{tag} fsck failed: {fsck:?}");
        assert!(fsck.errors.is_empty(), "{tag} fsck errors: {fsck:?}");
        assert_eq!(fsck.dangling_refs, 0, "{tag}");
        assert_eq!(fsck.cas.hash_mismatches, 0, "{tag}");
        assert_eq!(fsck.lower_sync.drifted_paths, 0, "{tag}");
    }

    // Cross-session control on real FUSE: another session's `O_TRUNC` must still conflict
    // (`Sidecar` records 1 conflict + empty sidecar; `Reject` returns `EAGAIN` and preserves `b""`).
    for mode in [ConflictMode::Sidecar, ConflictMode::Reject] {
        let tag = format!("conc7-cross-{mode:?}");
        let (root, lower, state_dir, mut daemon) = setup_seeded_main_env(
            &tag,
            Duration::from_millis(50),
            mode,
            &[("cross.txt", b"00000000")],
        );
        let mnt_s1 = daemon.create_view(&root.path().join("s1"), "s1", "agent:s1", "s1");
        let mnt_s2 = daemon.create_view(&root.path().join("s2"), "s2", "agent:s2", "s2");

        let a = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_s1.join("cross.txt"))
            .unwrap();
        assert_eq!(a.write_at(b"AAAA", 0).unwrap(), 4);
        let b = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_TRUNC)
            .open(mnt_s2.join("cross.txt"))
            .unwrap();
        drop(b);
        assert_eq!(fs::read(mnt_s2.join("cross.txt")).unwrap(), b"");

        match mode {
            ConflictMode::Sidecar => {
                a.sync_all().unwrap();
                drop(a);
                assert_eq!(fs::read(lower.join("cross.txt")).unwrap(), b"AAAA0000");
                daemon.shutdown();
                let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
                let conflicts = db
                    .list_conflicts(None, ConflictStatusFilter::Open, None)
                    .unwrap();
                assert_eq!(conflicts.len(), 1);
                assert_eq!(conflicts[0].prev_hash, Some(ContentHash::of(b"")));
                let sc = conflicts[0].sidecar_path.as_ref().expect("sidecar");
                assert_eq!(fs::read(lower.join(sc.as_str())).unwrap(), b"");
            }
            ConflictMode::Reject => {
                assert_eq!(a.sync_all().unwrap_err().raw_os_error(), Some(libc::EAGAIN));
                let raw_fd = a.into_raw_fd();
                // SAFETY: `raw_fd` was extracted via `into_raw_fd`.
                let rc = unsafe { libc::close(raw_fd) };
                assert_eq!(rc, -1);
                assert_eq!(
                    io::Error::last_os_error().raw_os_error(),
                    Some(libc::EAGAIN)
                );
                assert_eq!(fs::read(lower.join("cross.txt")).unwrap(), b"");
                daemon.shutdown();
                let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
                assert!(
                    db.list_conflicts(None, ConflictStatusFilter::All, None)
                        .unwrap()
                        .is_empty()
                );
            }
        }
        let fsck =
            check_offline_read_only(&state_dir, &lower, &BranchId::new("main"), true).unwrap();
        assert!(fsck.ok && fsck.errors.is_empty(), "{tag}: {fsck:?}");
    }
}

#[test]
fn conc8_multiview_same_session_disjoint_pwrite_and_o_append_preserve_writes_and_order() {
    use epochfs_core::wal_meta::check_offline_read_only;
    use std::os::unix::fs::FileExt;

    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc8 #14 test: FUSE unavailable");
        return;
    }

    for (mode, window) in [
        (ConflictMode::Sidecar, Duration::ZERO),
        (ConflictMode::Sidecar, Duration::from_millis(200)),
        (ConflictMode::Reject, Duration::ZERO),
        (ConflictMode::Reject, Duration::from_millis(200)),
    ] {
        let mut seed_storage: Vec<(String, Vec<u8>)> = Vec::new();
        for idx in 0..5 {
            seed_storage.push((format!("pwrite_{idx}.txt"), b"00000000".to_vec()));
            seed_storage.push((format!("append_{idx}.txt"), b"seed\n".to_vec()));
        }
        seed_storage.push(("mv_src.txt".to_string(), b"00000000".to_vec()));
        let seeds: Vec<(&str, &[u8])> = seed_storage
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();

        let tag = format!("conc8-{mode:?}-{}", window.as_millis());
        let (root, lower, state_dir, mut daemon) =
            setup_seeded_main_env(&tag, window, mode, &seeds);
        let mnt_a = daemon.create_view(&root.path().join("a"), "a", "agent:writer", "writer");
        let mnt_b = daemon.create_view(&root.path().join("b"), "b", "agent:writer", "writer");

        for idx in 0..5 {
            // 1. #14 Case 1: two L3 views (`a` and `b`) of same session pre-open `pwrite_{idx}.txt`,
            //    `a` writes `AAAA` at 0 + `fsync`, then `b` writes `BBBB` at 4 + `fsync` -> `AAAABBBB`.
            let pw_name = format!("pwrite_{idx}.txt");
            let x = mnt_a.join(&pw_name);
            let y = mnt_b.join(&pw_name);
            let a = OpenOptions::new().read(true).write(true).open(&x).unwrap();
            let b = OpenOptions::new().read(true).write(true).open(&y).unwrap();
            assert_eq!(a.write_at(b"AAAA", 0).unwrap(), 4);
            a.sync_all().unwrap();
            assert_eq!(fs::read(&y).unwrap(), b"AAAA0000", "{tag} {pw_name}");
            assert_eq!(b.write_at(b"BBBB", 4).unwrap(), 4);
            b.sync_all().unwrap();
            drop(b);
            drop(a);

            // 2. #14 Case 2: two L3 views open `O_RDWR | O_APPEND`, write `one\n` via `a`,
            //    `two\n` via `b`, `three\n` via `a`, close `b` first then `fsync` + close `a`.
            let ap_name = format!("append_{idx}.txt");
            let mut fa = OpenOptions::new()
                .read(true)
                .append(true)
                .open(mnt_a.join(&ap_name))
                .unwrap();
            let mut fb = OpenOptions::new()
                .read(true)
                .append(true)
                .open(mnt_b.join(&ap_name))
                .unwrap();
            fa.write_all(b"one\n").unwrap();
            fb.write_all(b"two\n").unwrap();
            fa.write_all(b"three\n").unwrap();
            drop(fb);
            fa.sync_all().unwrap();
            drop(fa);

            for (name, expected) in [
                (&pw_name, &b"AAAABBBB"[..]),
                (&ap_name, &b"seed\none\ntwo\nthree\n"[..]),
            ] {
                for base in [&mnt_a, &mnt_b, &daemon.mnt, &lower] {
                    assert_eq!(
                        fs::read(base.join(name)).unwrap(),
                        expected,
                        "{tag} {name} in {}",
                        base.display()
                    );
                }
            }
        }

        // 3. Cross-view rename mid-stream: `a` stages `AAAA` before rename, `b` opens renamed path
        //    in view `b` and writes `BBBB` at offset 4 -> seals `a` first and yields `AAAABBBB`.
        let a_mv = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_a.join("mv_src.txt"))
            .unwrap();
        assert_eq!(a_mv.write_at(b"AAAA", 0).unwrap(), 4);
        fs::rename(mnt_a.join("mv_src.txt"), mnt_a.join("mv_dst.txt")).unwrap();
        let b_mv = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_b.join("mv_dst.txt"))
            .unwrap();
        assert_eq!(b_mv.write_at(b"BBBB", 4).unwrap(), 4);
        b_mv.sync_all().unwrap();
        drop(b_mv);
        drop(a_mv);
        for base in [&mnt_a, &mnt_b, &daemon.mnt, &lower] {
            assert_eq!(
                fs::read(base.join("mv_dst.txt")).unwrap(),
                b"AAAABBBB",
                "{tag}"
            );
        }

        let mnt_main = daemon.mnt.clone();
        daemon.shutdown();
        assert!(!is_fuse_mounted(&mnt_main));
        assert!(!is_fuse_mounted(&mnt_a));
        assert!(!is_fuse_mounted(&mnt_b));

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let conflicts = db
            .list_conflicts(None, ConflictStatusFilter::All, None)
            .unwrap();
        assert!(conflicts.is_empty(), "{tag}: {conflicts:?}");
        for idx in 0..5 {
            let pw_rel = RelPath::new(&format!("pwrite_{idx}.txt")).unwrap();
            let ap_rel = RelPath::new(&format!("append_{idx}.txt")).unwrap();
            assert_eq!(
                db.get_tree_entry(&BranchId::new("main"), &pw_rel)
                    .unwrap()
                    .expect("pwrite tree entry")
                    .content_hash,
                Some(ContentHash::of(b"AAAABBBB")),
                "{tag} {pw_rel}"
            );
            assert_eq!(
                db.get_tree_entry(&BranchId::new("main"), &ap_rel)
                    .unwrap()
                    .expect("append tree entry")
                    .content_hash,
                Some(ContentHash::of(b"seed\none\ntwo\nthree\n")),
                "{tag} {ap_rel}"
            );
        }
        drop(db);

        let fsck =
            check_offline_read_only(&state_dir, &lower, &BranchId::new("main"), true).unwrap();
        assert!(fsck.ok, "{tag} fsck failed: {fsck:?}");
        assert!(fsck.errors.is_empty(), "{tag} fsck errors: {fsck:?}");
        assert_eq!(fsck.dangling_refs, 0, "{tag}");
        assert_eq!(fsck.cas.hash_mismatches, 0, "{tag}");
        assert_eq!(fsck.lower_sync.drifted_paths, 0, "{tag}");
    }
}

fn monotonic_clock_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `CLOCK_MONOTONIC` is always valid on Linux and `ts` points to stack storage.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    assert_eq!(rc, 0, "clock_gettime(CLOCK_MONOTONIC) failed");
    (ts.tv_sec as u64) * 1_000_000_000 + (ts.tv_nsec as u64)
}

fn conc9_child_worker_loop() {
    use std::io::{BufRead, BufReader};
    use std::os::unix::fs::FileExt;

    let blocks = [vec![b'A'; 4096], vec![b'B'; 4096]];
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    let mut current: Option<(usize, fs::File)> = None;

    for line in BufReader::new(stdin.lock()).lines() {
        let line = line.expect("worker stdin read");
        if line == "QUIT" {
            break;
        } else if let Some(rest) = line.strip_prefix("OPEN ") {
            let (side_str, path_str) = rest.split_once(' ').expect("OPEN <side> <path>");
            let side: usize = side_str.parse().expect("side index");
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path_str)
                .unwrap_or_else(|e| panic!("worker open {path_str} failed: {e}"));
            current = Some((side, file));
            writeln!(stdout, "WORKER OPENED").unwrap();
            stdout.flush().unwrap();
        } else if line == "WRITE_NOW" {
            let (side, file) = current.as_ref().expect("open file for WRITE_NOW");
            let n = file
                .write_at(&blocks[*side], (4096 * *side) as u64)
                .expect("worker write_at");
            assert_eq!(n, 4096);
            writeln!(stdout, "WORKER WRITTEN").unwrap();
            stdout.flush().unwrap();
        } else if let Some(ns_str) = line.strip_prefix("WRITE_AT ") {
            let target_ns: u64 = ns_str.parse().expect("target_ns");
            let (side, file) = current.as_ref().expect("open file for WRITE_AT");
            while monotonic_clock_ns() < target_ns {
                std::hint::spin_loop();
            }
            let n = file
                .write_at(&blocks[*side], (4096 * *side) as u64)
                .expect("worker timed write_at");
            assert_eq!(n, 4096);
            writeln!(stdout, "WORKER WRITTEN").unwrap();
            stdout.flush().unwrap();
        } else if line == "FSYNC" {
            let (_, file) = current.as_ref().expect("open file for FSYNC");
            file.sync_all().expect("worker fsync");
            writeln!(stdout, "WORKER FSYNCED").unwrap();
            stdout.flush().unwrap();
        } else if line == "CLOSE" {
            drop(current.take());
            writeln!(stdout, "WORKER CLOSED").unwrap();
            stdout.flush().unwrap();
        } else {
            panic!("unknown conc9 worker command: {line}");
        }
    }
}

struct Conc9WorkerProc {
    child: std::process::Child,
    stdin: std::process::ChildStdin,
    stdout: io::BufReader<std::process::ChildStdout>,
}

impl Conc9WorkerProc {
    fn spawn() -> Self {
        let mut child = Command::new(std::env::current_exe().expect("current_exe"))
            .arg("--exact")
            .arg("conc9_multiview_same_session_simultaneous_disjoint_pwrite_preserves_all_blocks")
            .arg("--nocapture")
            .env("EPOCHFS_CONC9_WORKER", "1")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawn conc9 worker process");
        let stdin = child.stdin.take().expect("worker stdin");
        let stdout = io::BufReader::new(child.stdout.take().expect("worker stdout"));
        Self {
            child,
            stdin,
            stdout,
        }
    }

    fn send(&mut self, cmd: &str) {
        writeln!(self.stdin, "{cmd}").expect("write worker cmd");
        self.stdin.flush().expect("flush worker cmd");
    }

    fn expect_reply(&mut self, expected: &str) {
        use std::io::BufRead;
        let mut line = String::new();
        loop {
            line.clear();
            let n = self.stdout.read_line(&mut line).expect("read worker reply");
            assert!(n > 0, "conc9 worker EOF while waiting for {expected}");
            if let Some(payload) = line.trim_end().strip_prefix("WORKER ") {
                assert_eq!(payload, expected, "unexpected worker reply");
                return;
            }
        }
    }

    fn quit(mut self) {
        let _ = writeln!(self.stdin, "QUIT");
        let _ = self.stdin.flush();
        drop(self.stdin);
        let status = self.child.wait().expect("wait conc9 worker");
        assert!(status.success(), "conc9 worker exited with {status}");
    }
}

#[test]
fn conc9_multiview_same_session_simultaneous_disjoint_pwrite_preserves_all_blocks() {
    use epochfs_core::wal_meta::check_offline_read_only;
    use std::os::unix::fs::FileExt;

    if std::env::var_os("EPOCHFS_CONC9_WORKER").is_some() {
        conc9_child_worker_loop();
        return;
    }

    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping conc9 #16 test: FUSE unavailable");
        return;
    }

    let init_8k = vec![b'0'; 8192];
    let block_a = vec![b'A'; 4096];
    let block_b = vec![b'B'; 4096];
    let mut expected_8k = Vec::with_capacity(8192);
    expected_8k.extend_from_slice(&block_a);
    expected_8k.extend_from_slice(&block_b);
    let expected_hash = ContentHash::of(&expected_8k);

    let mut worker0 = Conc9WorkerProc::spawn();
    let mut worker1 = Conc9WorkerProc::spawn();

    for (mode, window) in [
        (ConflictMode::Reject, Duration::ZERO),
        (ConflictMode::Reject, Duration::from_millis(200)),
        (ConflictMode::Sidecar, Duration::ZERO),
        (ConflictMode::Sidecar, Duration::from_millis(200)),
    ] {
        let mt_count = 16usize;
        let mp_barrier_count = 16usize;
        let mp_timed_count = 24usize;
        let sv_timed_count = 4usize;

        let mut all_names = Vec::new();
        for i in 0..mt_count {
            all_names.push(format!("mt-block-{i}"));
        }
        for i in 0..mp_barrier_count {
            all_names.push(format!("mp-bar-{i}"));
        }
        for i in 0..mp_timed_count {
            all_names.push(format!("mp-clk-{i}"));
        }
        for i in 0..sv_timed_count {
            all_names.push(format!("sv-clk-{i}"));
        }
        let seeds: Vec<(&str, &[u8])> = all_names
            .iter()
            .map(|name| (name.as_str(), init_8k.as_slice()))
            .collect();

        let tag = format!("conc9-{mode:?}-{}", window.as_millis());
        let (root, lower, state_dir, mut daemon) =
            setup_seeded_main_env(&tag, window, mode, &seeds);
        let mnt_a = daemon.create_view(&root.path().join("a"), "a", "agent:writer", "writer");
        let mnt_b = daemon.create_view(&root.path().join("b"), "b", "agent:writer", "writer");

        // 1. Multi-thread dual-view simultaneous disjoint 4 KiB pwrite (Barrier + monotonic clock,
        //    both (a, b) and (b, a) fsync orders).
        for i in 0..mt_count {
            let name = format!("mt-block-{i}");
            let path_a = mnt_a.join(&name);
            let path_b = mnt_b.join(&name);
            let fd_a = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path_a)
                .unwrap();
            let fd_b = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path_b)
                .unwrap();
            let use_clock = i >= mt_count / 2;
            let gate = Barrier::new(2);
            let target_ns = monotonic_clock_ns() + 600_000;

            thread::scope(|s| {
                let ha = s.spawn(|| {
                    gate.wait();
                    if use_clock {
                        while monotonic_clock_ns() < target_ns {
                            std::hint::spin_loop();
                        }
                    }
                    fd_a.write_at(&block_a, 0).unwrap()
                });
                let hb = s.spawn(|| {
                    gate.wait();
                    if use_clock {
                        while monotonic_clock_ns() < target_ns {
                            std::hint::spin_loop();
                        }
                    }
                    fd_b.write_at(&block_b, 4096).unwrap()
                });
                assert_eq!(ha.join().unwrap(), 4096);
                assert_eq!(hb.join().unwrap(), 4096);
            });

            if i % 2 == 0 {
                fd_a.sync_all().unwrap();
                fd_b.sync_all().unwrap();
            } else {
                fd_b.sync_all().unwrap();
                fd_a.sync_all().unwrap();
            }
            drop(fd_b);
            drop(fd_a);

            let data_a = fs::read(&path_a).unwrap();
            assert_eq!(data_a, fs::read(&path_b).unwrap(), "{tag} {name}");
            assert_eq!(data_a, expected_8k, "{tag} {name}");
        }

        // 2. Multi-process dual-view simultaneous disjoint 4 KiB pwrite:
        //    - process-barrier immediate launch (`mp-bar-*`)
        //    - synchronized `CLOCK_MONOTONIC + 1_000_000 ns` launch (`mp-clk-*`)
        //    - single-view synchronized `CLOCK_MONOTONIC` control (`sv-clk-*`)
        let mut proc_cases: Vec<(String, PathBuf, PathBuf, bool)> = Vec::new();
        for i in 0..mp_barrier_count {
            let name = format!("mp-bar-{i}");
            proc_cases.push((name.clone(), mnt_a.join(&name), mnt_b.join(&name), false));
        }
        for i in 0..mp_timed_count {
            let name = format!("mp-clk-{i}");
            proc_cases.push((name.clone(), mnt_a.join(&name), mnt_b.join(&name), true));
        }
        for i in 0..sv_timed_count {
            let name = format!("sv-clk-{i}");
            proc_cases.push((name.clone(), mnt_a.join(&name), mnt_a.join(&name), true));
        }

        for (idx, (name, p0, p1, timed)) in proc_cases.iter().enumerate() {
            worker0.send(&format!("OPEN 0 {}", p0.display()));
            worker1.send(&format!("OPEN 1 {}", p1.display()));
            worker0.expect_reply("OPENED");
            worker1.expect_reply("OPENED");

            if *timed {
                let target_ns = monotonic_clock_ns() + 1_000_000;
                let cmd = format!("WRITE_AT {target_ns}");
                worker0.send(&cmd);
                worker1.send(&cmd);
            } else {
                worker0.send("WRITE_NOW");
                worker1.send("WRITE_NOW");
            }
            worker0.expect_reply("WRITTEN");
            worker1.expect_reply("WRITTEN");

            if idx % 2 == 0 {
                worker0.send("FSYNC");
                worker0.expect_reply("FSYNCED");
                worker1.send("FSYNC");
                worker1.expect_reply("FSYNCED");
            } else {
                worker1.send("FSYNC");
                worker1.expect_reply("FSYNCED");
                worker0.send("FSYNC");
                worker0.expect_reply("FSYNCED");
            }

            worker1.send("CLOSE");
            worker0.send("CLOSE");
            worker1.expect_reply("CLOSED");
            worker0.expect_reply("CLOSED");

            let data_a = fs::read(mnt_a.join(name)).unwrap();
            let data_b = fs::read(mnt_b.join(name)).unwrap();
            assert_eq!(data_a, data_b, "{tag} {name} view mismatch");
            assert_eq!(data_a, expected_8k, "{tag} {name} lost 4 KiB block");
        }

        let mnt_main = daemon.mnt.clone();
        daemon.shutdown();
        assert!(!is_fuse_mounted(&mnt_main));
        assert!(!is_fuse_mounted(&mnt_a));
        assert!(!is_fuse_mounted(&mnt_b));

        // Verify lower files post-unmount, zero conflict rows, tree_entries hashes, and fsck.
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let conflicts = db
            .list_conflicts(None, ConflictStatusFilter::All, None)
            .unwrap();
        assert!(conflicts.is_empty(), "{tag}: {conflicts:?}");
        for name in &all_names {
            assert_eq!(
                fs::read(lower.join(name)).unwrap(),
                expected_8k,
                "{tag} post-unmount lower {name}"
            );
            let rel = RelPath::new(name).unwrap();
            assert_eq!(
                db.get_tree_entry(&BranchId::new("main"), &rel)
                    .unwrap()
                    .expect("tree entry")
                    .content_hash,
                Some(expected_hash),
                "{tag} tree_entries {name}"
            );
        }
        drop(db);

        let fsck =
            check_offline_read_only(&state_dir, &lower, &BranchId::new("main"), true).unwrap();
        assert!(fsck.ok, "{tag} fsck failed: {fsck:?}");
        assert!(fsck.errors.is_empty(), "{tag} fsck errors: {fsck:?}");
        assert_eq!(fsck.dangling_refs, 0, "{tag}");
        assert_eq!(fsck.cas.hash_mismatches, 0, "{tag}");
        assert_eq!(fsck.lower_sync.drifted_paths, 0, "{tag}");
    }

    worker0.quit();
    worker1.quit();
}
