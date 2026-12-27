//! E2E FUSE tests: live checkpoint/restore (`in_flight_handles`, `force: false` conflict,
//! `force: true` detach + `ESTALE` + `.git`/`target` skip + symlink restore) and simultaneous
//! multi-branch mounting (`main` + `branch-a` + `branch-b` sharing one `state_dir`).

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::io::IntoRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{ActorId, BranchId, EpochError, OpKind, RelPath, SessionId, TrustLevel};
use epochfs_core::platform::VfsSessionHost;
use epochfs_core::version::{ForkOptions, HistoryFilterExt, fork_branch};
use epochfs_core::wal_meta::{Journal, MetaDb};
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    DaemonRequest, DaemonResponse, LinuxVfsHost, build_multiview_probe, daemon_socket_for_branch,
    discover_mounted_branch_for_mountpoint, parse_epochfs_mountinfo, query_daemon_views,
    run_mount_multiview, send_branch_daemon_request, send_daemon_request, unmount,
};
use tempfile::TempDir;

/// Serialize FUSE mounts inside this test binary so `/proc/self/mountinfo` assertions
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

struct MountedBranchDaemon {
    mnt: PathBuf,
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
    ) -> Self {
        let parent = mnt.parent().expect("mountpoint parent");
        let runtime_dir = parent.join(format!("rt_{branch}"));
        let ready_file = parent.join(format!("ready_{branch}"));
        fs::create_dir_all(&runtime_dir).unwrap();
        fs::create_dir_all(mnt).unwrap();
        let canon_mnt = fs::canonicalize(mnt).unwrap();
        let branch_id = BranchId::new(branch);
        let (journal, _) = Journal::open_for_branch(state_dir, &branch_id)
            .unwrap_or_else(|e| panic!("Journal::open_for_branch({branch}) failed: {e}"));
        let cas = CasStore::open(state_dir, CasConfig::default()).unwrap();
        let (probe, callbacks) =
            build_multiview_probe(&canon_mnt, Some(runtime_dir), None).unwrap();

        let lower_bg = lower.to_path_buf();
        let mnt_bg = canon_mnt.clone();
        let state_bg = state_dir.to_path_buf();
        let ready_bg = ready_file.clone();
        let ws_bg = ws_id.to_string();
        let handle = thread::spawn(move || {
            run_mount_multiview(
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
            thread: Some(handle),
        }
    }

    fn shutdown(&mut self) {
        if let Some(handle) = self.thread.take() {
            unmount(&self.mnt).expect("unmount branch primary view");
            handle
                .join()
                .expect("daemon thread panicked")
                .expect("run_mount_multiview returned error");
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

#[test]
fn live_checkpoint_in_flight_handles_and_restore_force_detach_estale() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping live checkpoint/restore E2E test: FUSE unavailable");
        return;
    }

    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir on native ext4");
    let lower = root.path().join("lower");
    let mnt_main = root.path().join("mnt_main");
    let mnt_agent = root.path().join("mnt_agent");
    let state_dir = root.path().join("state");

    fs::create_dir_all(lower.join(".git")).unwrap();
    fs::create_dir_all(lower.join("target/debug")).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    fs::write(lower.join("app.txt"), b"v1-clean\n").unwrap();
    symlink("app.txt", lower.join("link.lnk")).unwrap();
    fs::write(lower.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(lower.join("target/debug/build.bin"), b"bypass-v1").unwrap();

    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &BranchId::new("main"))
            .unwrap();
    }

    let mut main_daemon = MountedBranchDaemon::start(
        &lower,
        &mnt_main,
        &state_dir,
        "restore-ws",
        "main",
        Duration::from_secs(10),
    );
    let canon_main = main_daemon.mnt.clone();
    let canon_state = fs::canonicalize(&state_dir).unwrap();

    // Create an isolated L3 secondary view for agent attribution.
    let resp_view = send_daemon_request(
        &canon_state,
        &DaemonRequest::CreateView {
            view_id: Some("agent-cp".into()),
            mountpoint: mnt_agent.clone(),
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-cp-1"),
        },
    )
    .unwrap();
    let canon_agent = match resp_view {
        DaemonResponse::ViewCreated { view } => view.mountpoint,
        other => panic!("expected ViewCreated, got {other:?}"),
    };

    // 1) Create baseline checkpoint `cp-base`.
    let cp_base = send_daemon_request(
        &canon_state,
        &DaemonRequest::CheckpointCreate {
            name: "cp-base".into(),
            note: Some("clean baseline".into()),
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-1")),
        },
    )
    .unwrap();
    match cp_base {
        DaemonResponse::CheckpointCreated { checkpoint } => {
            assert_eq!(checkpoint.name, "cp-base");
            assert_eq!(checkpoint.note.as_deref(), Some("clean baseline"));
            assert!(checkpoint.in_flight_handles.is_empty());
        }
        other => panic!("expected CheckpointCreated for cp-base, got {other:?}"),
    }

    // 2) Mutate tracked files, symlinks, `.git/**`, and `target/**` through FUSE mounts.
    fs::write(canon_agent.join("extra.txt"), b"extra-created\n").unwrap();
    fs::remove_file(canon_main.join("link.lnk")).unwrap();
    symlink("extra.txt", canon_main.join("link.lnk")).unwrap();
    fs::write(canon_main.join(".git/HEAD"), b"ref: refs/heads/feat-git\n").unwrap();
    fs::write(canon_main.join("target/debug/build.bin"), b"bypass-v2").unwrap();
    fs::write(canon_main.join("target/new_artifact.o"), b"new-obj").unwrap();

    assert_eq!(
        send_daemon_request(&canon_state, &DaemonRequest::Flush).unwrap(),
        DaemonResponse::Flushed
    );

    // 3) Open `app.txt` writable through the agent view and write dirty staged bytes without closing.
    let mut open_writable = OpenOptions::new()
        .read(true)
        .write(true)
        .open(canon_agent.join("app.txt"))
        .unwrap();
    open_writable.write_all(b"in-flight-dirty\n").unwrap();

    // SAFETY: `SYS_gettid` takes no arguments and returns the caller's Linux TID (matching FUSE `req.pid()`).
    let caller_tid = unsafe { libc::syscall(libc::SYS_gettid) as u32 };

    // Live `checkpoint create` captures the active open writable `in_flight_handles`.
    let cp_inflight = send_daemon_request(
        &canon_state,
        &DaemonRequest::CheckpointCreate {
            name: "cp-inflight".into(),
            note: None,
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap();
    match cp_inflight {
        DaemonResponse::CheckpointCreated { checkpoint } => {
            assert_eq!(checkpoint.in_flight_handles.len(), 1);
            let h = &checkpoint.in_flight_handles[0];
            assert_eq!(h.rel_path.as_str(), "app.txt");
            assert!(h.dirty);
            assert_eq!(h.pid, caller_tid);
            assert_eq!(h.actor_id, ActorId::new("agent:antigravity"));
            assert_eq!(h.session_id, SessionId::new("agy-cp-1"));
        }
        other => panic!("expected CheckpointCreated for cp-inflight, got {other:?}"),
    }

    // 4) Live `restore` with `force: false` is blocked cleanly by the open writable handle (zero mutations).
    let blocked_resp = send_daemon_request(
        &canon_state,
        &DaemonRequest::Restore {
            rev: "cp-base".into(),
            paths: Vec::new(),
            force: false,
            is_rollback: false,
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-1")),
        },
    )
    .unwrap();
    match blocked_resp {
        DaemonResponse::Error { message } => {
            assert!(
                message.contains("conflict") && message.contains("app.txt"),
                "unexpected conflict error message: {message}"
            );
        }
        other => panic!("expected Error response for non-forced restore, got {other:?}"),
    }
    assert!(
        canon_main.join("extra.txt").exists(),
        "blocked restore must not delete extra.txt"
    );
    assert_eq!(
        fs::read_link(canon_main.join("link.lnk")).unwrap(),
        PathBuf::from("extra.txt"),
        "blocked restore must not revert link.lnk"
    );
    assert_eq!(fs::read(lower.join("app.txt")).unwrap(), b"v1-clean\n");

    // 5) Live `restore` with `force: true` succeeds, restores files & symlinks, skips `.git/**` & `target/**`,
    // writes `OpKind::Restore`, and detaches the open FD so write/fsync/flush fail with ESTALE!
    let forced_resp = send_daemon_request(
        &canon_state,
        &DaemonRequest::Restore {
            rev: "cp-base".into(),
            paths: Vec::new(),
            force: true,
            is_rollback: false,
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-restore")),
        },
    )
    .unwrap();
    let audit_seq = match forced_resp {
        DaemonResponse::Restored { report } => {
            assert_eq!(report.detached_handles, 1);
            assert_eq!(report.deleted_files, 1);
            assert!(report.skipped_git);
            assert!(report.skipped_bypass);
            report.audit_seq
        }
        other => panic!("expected Restored response, got {other:?}"),
    };

    assert_eq!(fs::read(canon_main.join("app.txt")).unwrap(), b"v1-clean\n");
    assert!(!canon_main.join("extra.txt").exists());
    assert_eq!(
        fs::read_link(canon_main.join("link.lnk")).unwrap(),
        PathBuf::from("app.txt")
    );
    // `.git/**` and `target/**` must remain untouched.
    assert_eq!(
        fs::read(canon_main.join(".git/HEAD")).unwrap(),
        b"ref: refs/heads/feat-git\n"
    );
    assert_eq!(
        fs::read(canon_main.join("target/debug/build.bin")).unwrap(),
        b"bypass-v2"
    );
    assert_eq!(
        fs::read(canon_main.join("target/new_artifact.o")).unwrap(),
        b"new-obj"
    );

    // Subsequent write / fsync / flush on the detached FD must fail with ESTALE.
    let err_write = open_writable.write(b"more-after-restore").unwrap_err();
    assert_eq!(
        err_write.raw_os_error(),
        Some(libc::ESTALE),
        "write on detached FD must fail with ESTALE, got {err_write:?}"
    );
    let err_fsync = open_writable.sync_all().unwrap_err();
    assert_eq!(
        err_fsync.raw_os_error(),
        Some(libc::ESTALE),
        "fsync on detached FD must fail with ESTALE, got {err_fsync:?}"
    );
    let raw_fd = open_writable.into_raw_fd();
    // SAFETY: `raw_fd` was just extracted via `into_raw_fd`; `close(2)` invokes FUSE `flush`
    // and consumes `raw_fd` in the kernel fd table even when returning `-ESTALE`.
    let close_rc = unsafe { libc::close(raw_fd) };
    let close_err = io::Error::last_os_error();
    assert_eq!(close_rc, -1, "close/flush on detached FD must fail");
    assert_eq!(
        close_err.raw_os_error(),
        Some(libc::ESTALE),
        "close/flush on detached FD must fail with ESTALE, got {close_err:?}"
    );
    assert_eq!(fs::read(canon_main.join("app.txt")).unwrap(), b"v1-clean\n");

    // Verify `OpKind::Restore` audit event persisted in `meta.db`.
    let db = MetaDb::open_read_only(canon_state.join("meta.db")).unwrap();
    let restore_events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            op: Some(OpKind::Restore),
            since_seq: Some(audit_seq),
            until_seq: Some(audit_seq),
            limit: 5,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(restore_events.len(), 1);
    let rm = restore_events[0].meta.restore.as_ref().unwrap();
    assert_eq!(rm.target_rev, "cp-base");
    assert_eq!(rm.deleted_files, 1);

    // Clean unmount leaves zero `/proc/self/mountinfo` residue and removes `daemon.sock`.
    main_daemon.shutdown();
    assert!(!is_fuse_mounted(&canon_main));
    assert!(!is_fuse_mounted(&canon_agent));
    assert!(fs::symlink_metadata(daemon_socket_for_branch(&canon_state, "main")).is_err());
}

#[test]
fn simultaneous_main_and_two_forked_branches_mount_discovery_locking_and_isolation() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping simultaneous multi-branch E2E test: FUSE unavailable");
        return;
    }

    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir on native ext4");
    let lower_main = root.path().join("lower_main");
    let mnt_main = root.path().join("mnt_main");
    let mnt_a = root.path().join("mnt_branch_a");
    let mnt_a_sec = root.path().join("mnt_branch_a_sec");
    let mnt_b = root.path().join("mnt_branch_b");
    let state_dir = root.path().join("state");

    fs::create_dir_all(&lower_main).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    fs::write(lower_main.join("shared.txt"), b"baseline\n").unwrap();

    {
        let (mut journal, _) =
            Journal::open_for_branch(&state_dir, &BranchId::new("main")).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_main).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &BranchId::new("main"))
            .unwrap();
    }

    // 1) Mount `main` first.
    let mut daemon_main = MountedBranchDaemon::start(
        &lower_main,
        &mnt_main,
        &state_dir,
        "multi-main",
        "main",
        Duration::from_millis(50),
    );
    let canon_state = fs::canonicalize(&state_dir).unwrap();

    // Mounting `main` a second time must be blocked by `Journal::open_for_branch`.
    let dup_main = Journal::open_for_branch(&canon_state, &BranchId::new("main"));
    assert!(
        matches!(dup_main, Err(EpochError::Conflict(_))),
        "Journal::open_for_branch must block mounting 'main' twice"
    );

    // Checkpoint on live `main` and fork `branch-a` and `branch-b` while `main` stays mounted.
    assert!(matches!(
        send_branch_daemon_request(
            &canon_state,
            "main",
            &DaemonRequest::CheckpointCreate {
                name: "cp-fork-point".into(),
                note: None,
                actor_id: None,
                session_id: None,
            },
        )
        .unwrap(),
        DaemonResponse::CheckpointCreated { .. }
    ));

    fn fork_opts(new_branch: impl Into<String>, source_rev: impl Into<String>) -> ForkOptions {
        ForkOptions {
            new_branch: new_branch.into(),
            source_rev: source_rev.into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        }
    }

    fork_branch(
        &canon_state,
        &lower_main,
        &BranchId::new("main"),
        &fork_opts("branch-a", "cp-fork-point"),
    )
    .unwrap();
    fork_branch(
        &canon_state,
        &lower_main,
        &BranchId::new("main"),
        &fork_opts("branch-b", "cp-fork-point"),
    )
    .unwrap();

    // 2) Simultaneously mount `branch-a` and `branch-b` sharing the exact same `state_dir`!
    let lower_a = canon_state.join("forks/branch-a");
    let lower_b = canon_state.join("forks/branch-b");
    let mut daemon_a = MountedBranchDaemon::start(
        &lower_a,
        &mnt_a,
        &canon_state,
        "multi-a",
        "branch-a",
        Duration::from_millis(50),
    );
    let mut daemon_b = MountedBranchDaemon::start(
        &lower_b,
        &mnt_b,
        &canon_state,
        "multi-b",
        "branch-b",
        Duration::from_millis(50),
    );

    // Duplicate open on `branch-a` must be blocked while `branch-a` is mounted.
    assert!(matches!(
        Journal::open_for_branch(&canon_state, &BranchId::new("branch-a")),
        Err(EpochError::Conflict(_))
    ));

    // Attach a secondary view on `branch-a` via `LinuxVfsHost::for_branch`, and verify
    // `CreateView` still forbids placing a mountpoint inside `state_dir`.
    let host_a = LinuxVfsHost::for_branch(&canon_state, "branch-a").unwrap();
    assert!(
        host_a
            .mount(&epochfs_core::platform::ViewMountSpec {
                view_id: "bad-inside-state".into(),
                lower_dir: lower_a.clone(),
                mount_point: canon_state.join("illegal_mnt"),
                default_actor: ActorId::new("agent:antigravity"),
                default_session: SessionId::new("s-bad"),
            })
            .is_err()
    );
    host_a
        .mount(&epochfs_core::platform::ViewMountSpec {
            view_id: "branch-a-agent".into(),
            lower_dir: lower_a,
            mount_point: mnt_a_sec.clone(),
            default_actor: ActorId::new("agent:antigravity"),
            default_session: SessionId::new("agy-branch-a"),
        })
        .unwrap();
    let canon_a_sec = fs::canonicalize(&mnt_a_sec).unwrap();

    // Verify `query_daemon_views` returns all 4 views across `main`, `branch-a`, and `branch-b`.
    let all_views = query_daemon_views(&canon_state).expect("active multi-branch views");
    assert_eq!(all_views.len(), 4, "expected 4 views, got {all_views:?}");
    let view_mountpoints: Vec<PathBuf> = all_views.iter().map(|v| v.mountpoint.clone()).collect();
    assert!(view_mountpoints.contains(&daemon_main.mnt));
    assert!(view_mountpoints.contains(&daemon_a.mnt));
    assert!(view_mountpoints.contains(&canon_a_sec));
    assert!(view_mountpoints.contains(&daemon_b.mnt));

    // Verify `discover_mounted_branch_for_mountpoint` distinguishes each mountpoint's branch.
    assert_eq!(
        discover_mounted_branch_for_mountpoint(&canon_state, &daemon_main.mnt).as_deref(),
        Some("main")
    );
    assert_eq!(
        discover_mounted_branch_for_mountpoint(&canon_state, &daemon_a.mnt).as_deref(),
        Some("branch-a")
    );
    assert_eq!(
        discover_mounted_branch_for_mountpoint(&canon_state, &canon_a_sec).as_deref(),
        Some("branch-a")
    );
    assert_eq!(
        discover_mounted_branch_for_mountpoint(&canon_state, &daemon_b.mnt).as_deref(),
        Some("branch-b")
    );
    assert_eq!(
        discover_mounted_branch_for_mountpoint(&canon_state, &root.path().join("unmounted")),
        None
    );

    // 3) Concurrent writes across `main`, `branch-a`, and `branch-b` stay isolated and serialize on `wal/commit.lock`.
    let mnt_main_w = daemon_main.mnt.clone();
    let mnt_a_w = canon_a_sec.clone();
    let mnt_b_w = daemon_b.mnt.clone();
    let t_main = thread::spawn(move || {
        for i in 0..5 {
            fs::write(mnt_main_w.join(format!("main_{i}.txt")), format!("m-{i}")).unwrap();
        }
        fs::write(mnt_main_w.join("shared.txt"), b"from-main\n").unwrap();
    });
    let t_a = thread::spawn(move || {
        for i in 0..5 {
            fs::write(mnt_a_w.join(format!("a_{i}.txt")), format!("a-{i}")).unwrap();
        }
        fs::write(mnt_a_w.join("shared.txt"), b"from-branch-a\n").unwrap();
    });
    let t_b = thread::spawn(move || {
        for i in 0..5 {
            fs::write(mnt_b_w.join(format!("b_{i}.txt")), format!("b-{i}")).unwrap();
        }
        fs::write(mnt_b_w.join("shared.txt"), b"from-branch-b\n").unwrap();
    });
    t_main.join().unwrap();
    t_a.join().unwrap();
    t_b.join().unwrap();

    for branch in ["main", "branch-a", "branch-b"] {
        assert_eq!(
            send_branch_daemon_request(&canon_state, branch, &DaemonRequest::Flush).unwrap(),
            DaemonResponse::Flushed
        );
    }

    // Verify filesystem isolation between branches.
    assert_eq!(
        fs::read(daemon_main.mnt.join("shared.txt")).unwrap(),
        b"from-main\n"
    );
    assert_eq!(
        fs::read(daemon_a.mnt.join("shared.txt")).unwrap(),
        b"from-branch-a\n"
    );
    assert_eq!(
        fs::read(daemon_b.mnt.join("shared.txt")).unwrap(),
        b"from-branch-b\n"
    );
    assert!(!daemon_main.mnt.join("a_0.txt").exists());
    assert!(!daemon_a.mnt.join("b_0.txt").exists());
    assert!(!daemon_b.mnt.join("main_0.txt").exists());

    // Verify WAL/SQLite recorded isolated branch events cleanly with L3 attribution on branch-a's secondary view.
    {
        let db = MetaDb::open_read_only(canon_state.join("meta.db")).unwrap();
        let main_evs = db
            .query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                path: Some(RelPath::new("main_4.txt").unwrap()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert!(!main_evs.is_empty());
        assert!(
            main_evs
                .iter()
                .all(|e| e.branch_id == BranchId::new("main"))
        );

        let a_evs = db
            .query_history_ext(&HistoryFilterExt {
                branch: Some("branch-a".into()),
                path: Some(RelPath::new("a_4.txt").unwrap()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert!(!a_evs.is_empty());
        assert!(a_evs.iter().all(|e| {
            e.branch_id == BranchId::new("branch-a")
                && e.trust_level == TrustLevel::L3
                && e.session_id == SessionId::new("agy-branch-a")
        }));

        let b_evs = db
            .query_history_ext(&HistoryFilterExt {
                branch: Some("branch-b".into()),
                path: Some(RelPath::new("b_4.txt").unwrap()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert!(!b_evs.is_empty());
        assert!(
            b_evs
                .iter()
                .all(|e| e.branch_id == BranchId::new("branch-b"))
        );
    }

    // 4) Clean unmount leaves zero `/proc/self/mountinfo` residue and removes all branch sockets.
    let mnt_main_p = daemon_main.mnt.clone();
    let mnt_a_p = daemon_a.mnt.clone();
    let mnt_b_p = daemon_b.mnt.clone();

    daemon_a.shutdown();
    daemon_b.shutdown();
    daemon_main.shutdown();

    for mp in [&mnt_main_p, &mnt_a_p, &canon_a_sec, &mnt_b_p] {
        assert!(
            !is_fuse_mounted(mp),
            "mountpoint '{}' must not remain in /proc/self/mountinfo",
            mp.display()
        );
    }
    for branch in ["main", "branch-a", "branch-b"] {
        assert!(
            fs::symlink_metadata(daemon_socket_for_branch(&canon_state, branch)).is_err(),
            "socket for branch '{branch}' must be removed on clean shutdown"
        );
    }
    assert!(query_daemon_views(&canon_state).is_none());
}

#[test]
fn long_branch_128_chars_socket_and_stale_socket_skip_work_end_to_end() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping 128-char branch E2E test: FUSE unavailable");
        return;
    }

    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir on native ext4");
    let lower_main = root.path().join("lower_main");
    let state_dir = root.path().join("state");
    let mnt_long = root.path().join("mnt_long");
    fs::create_dir_all(&lower_main).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    fs::write(lower_main.join("item.txt"), b"long-branch-seed").unwrap();

    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_main).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &BranchId::new("main"))
            .unwrap();
    }

    let long_branch = "b".repeat(128);
    fork_branch(
        &state_dir,
        &lower_main,
        &BranchId::new("main"),
        &ForkOptions {
            new_branch: long_branch.clone(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    // Leave stale non-listening sockets on both `main` and `<state_dir>/sockets/stale-dead.sock`.
    fs::write(daemon_socket_for_branch(&state_dir, "main"), b"stale").unwrap();
    let sockets_dir = state_dir.join("sockets");
    fs::create_dir_all(&sockets_dir).unwrap();
    fs::write(daemon_socket_for_branch(&state_dir, "stale-dead"), b"stale").unwrap();

    let lower_long = state_dir.join("forks").join(&long_branch);
    let mut daemon_long = MountedBranchDaemon::start(
        &lower_long,
        &mnt_long,
        &state_dir,
        "long-branch",
        &long_branch,
        Duration::from_millis(50),
    );
    let canon_state = fs::canonicalize(&state_dir).unwrap();

    // Verify socket lives under `<state_dir>/sockets/<branch>.sock` (0700/0600), exceeds SUN_LEN
    // (108 bytes), is absent from the mounted fork workspace root, and Ping/ListViews succeed.
    assert!(
        !daemon_long.mnt.join("daemon.sock").exists(),
        "forked workspace root must not contain daemon.sock"
    );
    assert!(
        !lower_long.join("daemon.sock").exists(),
        "forked lower_dir must not contain daemon.sock"
    );
    let sockets_meta = fs::symlink_metadata(canon_state.join("sockets")).unwrap();
    assert_eq!(sockets_meta.permissions().mode() & 0o777, 0o700);

    let sock_path = daemon_socket_for_branch(&canon_state, &long_branch);
    assert!(sock_path.as_os_str().len() > 108);
    let sock_meta = fs::symlink_metadata(&sock_path).unwrap();
    assert_eq!(sock_meta.permissions().mode() & 0o777, 0o600);

    match send_branch_daemon_request(&canon_state, &long_branch, &DaemonRequest::Ping).unwrap() {
        DaemonResponse::Pong { branch, .. } => assert_eq!(branch, long_branch),
        other => panic!("expected Pong, got {other:?}"),
    }

    let views = query_daemon_views(&canon_state).expect("live long-branch daemon reachable");
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].mountpoint, daemon_long.mnt);
    assert_eq!(
        discover_mounted_branch_for_mountpoint(&canon_state, &daemon_long.mnt).as_deref(),
        Some(long_branch.as_str())
    );

    let mnt_p = daemon_long.mnt.clone();
    daemon_long.shutdown();
    assert!(!is_fuse_mounted(&mnt_p));
    assert!(fs::symlink_metadata(&sock_path).is_err());
}

#[test]
fn live_restore_on_mounted_forked_branch_preserves_control_socket_and_skips_git_target() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping mounted-fork live restore E2E test: FUSE unavailable");
        return;
    }

    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir on native ext4");
    let lower_main = root.path().join("lower_main");
    let state_dir = root.path().join("state");
    let mnt_fork = root.path().join("mnt_fork");
    fs::create_dir_all(lower_main.join(".git")).unwrap();
    fs::create_dir_all(lower_main.join("target/debug")).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    fs::write(lower_main.join("app.txt"), b"fork-v1\n").unwrap();
    symlink("app.txt", lower_main.join("link.lnk")).unwrap();
    fs::write(lower_main.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(lower_main.join("target/debug/out.bin"), b"bypass-init").unwrap();

    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_main).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &BranchId::new("main"))
            .unwrap();
    }

    let fork_name = "branch-restore";
    fork_branch(
        &state_dir,
        &lower_main,
        &BranchId::new("main"),
        &ForkOptions {
            new_branch: fork_name.to_string(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    let fork_lower = state_dir.join("forks").join(fork_name);
    // `fork_branch` skips `.git` and `target` during materialization; seed local `.git` and `target`
    // in the forked workspace before mounting so we can verify `Restore` skips them on the fork too.
    fs::create_dir_all(fork_lower.join(".git")).unwrap();
    fs::create_dir_all(fork_lower.join("target/debug")).unwrap();
    fs::write(fork_lower.join(".git/HEAD"), b"ref: refs/heads/fork-git\n").unwrap();
    fs::write(fork_lower.join("target/debug/out.bin"), b"fork-bypass-v1").unwrap();

    let mut fork_daemon = MountedBranchDaemon::start(
        &fork_lower,
        &mnt_fork,
        &state_dir,
        "fork-restore",
        fork_name,
        Duration::from_millis(50),
    );
    let canon_state = fs::canonicalize(&state_dir).unwrap();
    let fork_sock = daemon_socket_for_branch(&canon_state, fork_name);
    assert_eq!(fork_sock, canon_state.join("sockets/branch-restore.sock"));
    assert!(fs::symlink_metadata(&fork_sock).is_ok());

    // `daemon.sock` must NOT appear inside the mounted forked workspace root or its lower dir.
    assert!(!fork_daemon.mnt.join("daemon.sock").exists());
    assert!(!fork_lower.join("daemon.sock").exists());

    // Create checkpoint on the live mounted fork.
    assert!(matches!(
        send_branch_daemon_request(
            &canon_state,
            fork_name,
            &DaemonRequest::CheckpointCreate {
                name: "cp-fork-base".into(),
                note: Some("fork baseline".into()),
                actor_id: Some(ActorId::new("user:local")),
                session_id: Some(SessionId::new("human-fork")),
            },
        )
        .unwrap(),
        DaemonResponse::CheckpointCreated { .. }
    ));

    // Mutate tracked files, symlinks, `.git/**`, and `target/**` through the mounted fork.
    fs::write(fork_daemon.mnt.join("app.txt"), b"fork-mutated\n").unwrap();
    fs::write(fork_daemon.mnt.join("extra.txt"), b"fork-extra\n").unwrap();
    fs::remove_file(fork_daemon.mnt.join("link.lnk")).unwrap();
    symlink("extra.txt", fork_daemon.mnt.join("link.lnk")).unwrap();
    fs::write(
        fork_daemon.mnt.join(".git/HEAD"),
        b"ref: refs/heads/fork-git-updated\n",
    )
    .unwrap();
    fs::write(
        fork_daemon.mnt.join("target/debug/out.bin"),
        b"fork-bypass-v2",
    )
    .unwrap();

    assert_eq!(
        send_branch_daemon_request(&canon_state, fork_name, &DaemonRequest::Flush).unwrap(),
        DaemonResponse::Flushed
    );

    // Execute live Restore on the mounted forked branch.
    let restore_resp = send_branch_daemon_request(
        &canon_state,
        fork_name,
        &DaemonRequest::Restore {
            rev: "cp-fork-base".into(),
            paths: Vec::new(),
            force: false,
            is_rollback: false,
            actor_id: Some(ActorId::new("user:local")),
            session_id: Some(SessionId::new("human-fork-restore")),
        },
    )
    .unwrap();
    match restore_resp {
        DaemonResponse::Restored { report } => {
            assert_eq!(report.branch_id, BranchId::new(fork_name));
            assert_eq!(report.restored_files, 2);
            assert_eq!(report.deleted_files, 1);
            assert!(report.skipped_git);
            assert!(report.skipped_bypass);
        }
        other => panic!("expected Restored response on forked branch, got {other:?}"),
    }

    // Verify files & symlinks restored cleanly while `.git/**` and `target/**` were skipped.
    assert_eq!(
        fs::read(fork_daemon.mnt.join("app.txt")).unwrap(),
        b"fork-v1\n"
    );
    assert!(!fork_daemon.mnt.join("extra.txt").exists());
    assert_eq!(
        fs::read_link(fork_daemon.mnt.join("link.lnk")).unwrap(),
        PathBuf::from("app.txt")
    );
    assert_eq!(
        fs::read(fork_daemon.mnt.join(".git/HEAD")).unwrap(),
        b"ref: refs/heads/fork-git-updated\n"
    );
    assert_eq!(
        fs::read(fork_daemon.mnt.join("target/debug/out.bin")).unwrap(),
        b"fork-bypass-v2"
    );

    // Verify fork control socket stayed alive across Restore: Ping & CheckpointCreate still succeed!
    assert!(fs::symlink_metadata(&fork_sock).is_ok());
    match send_branch_daemon_request(&canon_state, fork_name, &DaemonRequest::Ping).unwrap() {
        DaemonResponse::Pong { branch, .. } => assert_eq!(branch, fork_name),
        other => panic!("expected Pong after fork restore, got {other:?}"),
    }
    assert!(matches!(
        send_branch_daemon_request(
            &canon_state,
            fork_name,
            &DaemonRequest::CheckpointCreate {
                name: "cp-after-restore".into(),
                note: None,
                actor_id: None,
                session_id: None,
            },
        )
        .unwrap(),
        DaemonResponse::CheckpointCreated { .. }
    ));

    let mnt_p = fork_daemon.mnt.clone();
    fork_daemon.shutdown();
    assert!(!is_fuse_mounted(&mnt_p));
    assert!(fs::symlink_metadata(&fork_sock).is_err());
}

#[test]
fn live_fuse_hardlink_cow_fork_isolates_chmod_utimens_truncate_and_writes() {
    use std::os::unix::fs::MetadataExt;

    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping live FUSE hardlink CoW test: FUSE unavailable");
        return;
    }

    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir on native ext4");
    let lower_main = root.path().join("lower_main");
    let mnt_main = root.path().join("mnt_main");
    let mnt_fork = root.path().join("mnt_fork");
    let state_dir = root.path().join("state");

    fs::create_dir_all(&lower_main).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    let base_time = std::time::UNIX_EPOCH + Duration::from_secs(1_700_600_000);
    for (name, bytes) in [
        ("perm.txt", &b"perm-shared\n"[..]),
        ("time.txt", &b"time-shared\n"[..]),
        ("trunc.txt", &b"0123456789\n"[..]),
        ("edit.txt", &b"edit-shared\n"[..]),
    ] {
        let p = lower_main.join(name);
        fs::write(&p, bytes).unwrap();
        let f = OpenOptions::new().write(true).open(&p).unwrap();
        f.set_times(
            fs::FileTimes::new()
                .set_accessed(base_time)
                .set_modified(base_time),
        )
        .unwrap();
        drop(f);
        fs::set_permissions(&p, fs::Permissions::from_mode(0o644)).unwrap();
    }

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let router = PathRouter::load(&lower_main).unwrap();
        journal
            .ensure_baseline_seeded(&lower_main, &cas, &router, &BranchId::new("main"))
            .unwrap();
    }

    fork_branch(
        &state_dir,
        &lower_main,
        &BranchId::new("main"),
        &ForkOptions {
            new_branch: "cow-fork".into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let lower_fork = state_dir.join("forks/cow-fork");

    // Verify initial CoW hardlinks between `lower_main` and `lower_fork` (`nlink == 2`),
    // and strictly private `cas/` objects (`nlink == 1`, distinct `ino`).
    for (name, bytes) in [
        ("perm.txt", &b"perm-shared\n"[..]),
        ("time.txt", &b"time-shared\n"[..]),
        ("trunc.txt", &b"0123456789\n"[..]),
        ("edit.txt", &b"edit-shared\n"[..]),
    ] {
        let m_meta = fs::symlink_metadata(lower_main.join(name)).unwrap();
        let f_meta = fs::symlink_metadata(lower_fork.join(name)).unwrap();
        let c_meta =
            fs::symlink_metadata(cas.object_path(&epochfs_core::model::ContentHash::of(bytes)))
                .unwrap();
        assert_eq!(m_meta.ino(), f_meta.ino());
        assert_eq!(m_meta.nlink(), 2);
        assert_ne!(m_meta.ino(), c_meta.ino());
        assert_eq!(c_meta.nlink(), 1);
    }

    let mut daemon_main = MountedBranchDaemon::start(
        &lower_main,
        &mnt_main,
        &state_dir,
        "cow-main",
        "main",
        Duration::from_millis(20),
    );
    let canon_state = fs::canonicalize(&state_dir).unwrap();
    let mut daemon_fork = MountedBranchDaemon::start(
        &lower_fork,
        &mnt_fork,
        &canon_state,
        "cow-fork-ws",
        "cow-fork",
        Duration::from_millis(20),
    );

    // Mutate `perm.txt` (chmod), `time.txt` (utimens), `trunc.txt` (truncate), and `edit.txt` (overwrite)
    // through the live mounted `cow-fork` FUSE filesystem!
    fs::set_permissions(
        daemon_fork.mnt.join("perm.txt"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    let new_time = std::time::UNIX_EPOCH + Duration::from_secs(1_760_000_000);
    {
        let f_ro = fs::File::open(daemon_fork.mnt.join("time.txt")).unwrap();
        f_ro.set_times(fs::FileTimes::new().set_modified(new_time))
            .unwrap();
    }

    {
        // Trigger path-based FUSE `setattr(size = 4)` via `libc::truncate`.
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c_trunc =
            CString::new(daemon_fork.mnt.join("trunc.txt").as_os_str().as_bytes()).unwrap();
        let rc = unsafe { libc::truncate(c_trunc.as_ptr(), 4) };
        assert_eq!(rc, 0, "truncate failed: {:?}", io::Error::last_os_error());
    }

    fs::write(daemon_fork.mnt.join("edit.txt"), b"edited-in-fork\n").unwrap();

    for branch in ["main", "cow-fork"] {
        assert_eq!(
            send_branch_daemon_request(&canon_state, branch, &DaemonRequest::Flush).unwrap(),
            DaemonResponse::Flushed
        );
    }

    // Verify all 4 files broke their hardlinks (`ino` diverged, `nlink == 1` on both lower dirs)
    // and ZERO permission, timestamp, or content mutations leaked to `main`!
    for name in ["perm.txt", "time.txt", "trunc.txt", "edit.txt"] {
        let m_meta = fs::symlink_metadata(lower_main.join(name)).unwrap();
        let f_meta = fs::symlink_metadata(lower_fork.join(name)).unwrap();
        assert_ne!(m_meta.ino(), f_meta.ino(), "expected broken link on {name}");
        assert_eq!(m_meta.nlink(), 1);
        assert_eq!(f_meta.nlink(), 1);
    }

    assert_eq!(
        fs::metadata(daemon_main.mnt.join("perm.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o644
    );
    assert_eq!(
        fs::metadata(daemon_fork.mnt.join("perm.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o755
    );

    assert_eq!(
        fs::metadata(daemon_main.mnt.join("time.txt"))
            .unwrap()
            .modified()
            .unwrap(),
        base_time
    );
    assert_eq!(
        fs::metadata(daemon_fork.mnt.join("time.txt"))
            .unwrap()
            .modified()
            .unwrap(),
        new_time
    );

    assert_eq!(
        fs::read(daemon_main.mnt.join("trunc.txt")).unwrap(),
        b"0123456789\n"
    );
    assert_eq!(
        fs::read(daemon_fork.mnt.join("trunc.txt")).unwrap(),
        b"0123"
    );

    assert_eq!(
        fs::read(daemon_main.mnt.join("edit.txt")).unwrap(),
        b"edit-shared\n"
    );
    assert_eq!(
        fs::read(daemon_fork.mnt.join("edit.txt")).unwrap(),
        b"edited-in-fork\n"
    );

    daemon_fork.shutdown();
    daemon_main.shutdown();
}
