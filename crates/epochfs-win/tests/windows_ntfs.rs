#![cfg(windows)]

use std::collections::HashSet;
use std::fs::{self, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use epochfs_core::cas::CasStore;
use epochfs_core::coalesce::PathRouter;
use epochfs_core::git_bridge::{
    GitHeadTracker, GitOp, read_git_head_state, resolve_git_dirs,
    virtualized_worktree_dot_git_bytes,
};
use epochfs_core::intercept::{InterceptConfig, SharedInterceptRuntime};
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EventMeta, EvidenceSource, FileKind, FileState, InodeId,
    OpKind, RelPath, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::platform::{AttributionProbe, LaunchSpec, LauncherRuntime};
use epochfs_core::runtime::{ViewKind, ViewRegistration};
use epochfs_core::version::{ForkOptions, HistoryFilter, collect_workspace_stats, fork_branch};
use epochfs_core::wal_meta::{
    FSCK_WATERMARK_FILE, FsckMode, Journal, MetaDb, RecoveryOptions, RestoreIntent,
    check_offline_read_only_with_options, read_fsck_watermark, recover_branch,
};

use epochfs_win::attribution::{
    ProcessInspector, Win32ProcessInspector, WinAttributionProbe, WinJobRegistry,
};
use epochfs_win::dispatcher::{
    CreateDisposition, WinCallerContext, WinFsDispatcher, WinLockTable, access_mask,
    create_options, ntstatus, share_mode,
};
use epochfs_win::launcher::WinJobLauncher;
use epochfs_win::path::WinPathOptions;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join("epochfs-win")
            .join(format!("test-{tag}-{}-{nanos}-{seq}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

fn clear_readonly_recursive(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.permissions().readonly() {
        let mut perms = meta.permissions();
        perms.set_readonly(false);
        let _ = fs::set_permissions(path, perms);
    }
    if meta.is_dir()
        && !meta.file_type().is_symlink()
        && let Ok(entries) = fs::read_dir(path)
    {
        for entry in entries.flatten() {
            clear_readonly_recursive(&entry.path());
        }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        clear_readonly_recursive(&self.path);
        let _ = fs::remove_dir_all(&self.path);
        if let Some(parent) = self.path.parent()
            && parent
                .file_name()
                .is_some_and(|n| n.eq_ignore_ascii_case("epochfs-win"))
        {
            let _ = fs::remove_dir(parent);
        }
    }
}

#[test]
fn windows_job_object_launch_env_and_attribution() {
    let guard = TempDirGuard::new("job");
    let dir = guard.path().to_path_buf();
    let marker = dir.join("env_check.txt");

    let jobs = Arc::new(WinJobRegistry::new());
    let inspector = Arc::new(Win32ProcessInspector);
    let probe = WinAttributionProbe::new(inspector, Arc::clone(&jobs));
    probe.register_view(ViewRegistration {
        view_id: "primary".into(),
        mount_point: PathBuf::from(r"W:\"),
        kind: ViewKind::PrimaryShared,
        default_actor: ActorId::new("user:local"),
        default_session: SessionId::new("local"),
    });

    let launcher = WinJobLauncher::new(Arc::clone(&jobs));
    let spec = LaunchSpec {
        actor_id: ActorId::new("agent:win-test"),
        session_id: SessionId::new("win-sess-42"),
        workdir: dir.clone(),
        command: vec![
            "cmd.exe".into(),
            "/c".into(),
            "echo %EPOCHFS_ACTOR%;%EPOCHFS_SESSION% > env_check.txt & ping -n 2 127.0.0.1 >nul"
                .into(),
        ],
    };

    let child = launcher.spawn_monitored(&spec).unwrap();
    let child_pid = child.pid();
    let ident = probe.resolve("primary", child_pid, 0).unwrap();
    assert_eq!(ident.actor_id.as_str(), "agent:win-test");
    assert_eq!(ident.session_id.as_str(), "win-sess-42");
    assert_eq!(ident.tool.tool_name, "cmd");
    assert_eq!(ident.trust_level, TrustLevel::L3);

    let code = child.wait().unwrap();
    assert_eq!(code, 0);

    let env_text = fs::read_to_string(&marker).unwrap();
    assert!(
        env_text.contains("agent:win-test;win-sess-42"),
        "unexpected env output: {env_text:?}"
    );

    // Also verify LauncherRuntime::spawn_session directly.
    let code2 = launcher
        .spawn_session(&LaunchSpec {
            actor_id: ActorId::new("agent:win-test"),
            session_id: SessionId::new("win-sess-43"),
            workdir: dir,
            command: vec!["cmd.exe".into(), "/c".into(), "exit".into(), "0".into()],
        })
        .unwrap();
    assert_eq!(code2, 0);
}

#[test]
fn windows_ntfs_case_insensitivity_sharing_and_delete_pending() {
    let guard = TempDirGuard::new("ntfs");
    let dir = guard.path();
    let lower_dir = dir.join("lower");
    let state_dir = dir.join("state");
    fs::create_dir_all(&lower_dir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch_id = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
        .unwrap();

    let jobs = Arc::new(WinJobRegistry::new());
    let inspector = Arc::new(Win32ProcessInspector);
    let probe = Arc::new(WinAttributionProbe::new(inspector, jobs));
    probe.register_view(ViewRegistration {
        view_id: "view-a".into(),
        mount_point: PathBuf::from(r"X:\"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:a"),
        default_session: SessionId::new("s-a"),
    });
    probe.register_view(ViewRegistration {
        view_id: "view-b".into(),
        mount_point: PathBuf::from(r"Y:\"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:b"),
        default_session: SessionId::new("s-b"),
    });

    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id,
            coalesce_window: Duration::ZERO,
        },
        probe,
    )
    .unwrap();

    let locks = Arc::new(WinLockTable::new());
    let mut disp_a = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "view-a",
        WinPathOptions {
            case_insensitive: true,
        },
        Arc::clone(&locks),
    );
    let mut disp_b = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "view-b",
        WinPathOptions {
            case_insensitive: true,
        },
        Arc::clone(&locks),
    );

    let caller = WinCallerContext::new(std::process::id());
    let sub = disp_a
        .create(
            caller,
            r"\Src",
            CreateDisposition::Create,
            create_options::FILE_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_DIRECTORY,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    disp_a.close(caller, sub.fh).unwrap();

    let created = disp_a
        .create(
            caller,
            r"\Src\CaseFile.txt",
            CreateDisposition::Create,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_READ,
        )
        .unwrap();
    disp_a
        .write(caller, created.fh, 0, b"ntfs-payload", false, false)
        .unwrap();

    // Sharing violation while view-a holds FILE_SHARE_READ only
    let share_err = disp_b
        .open(
            caller,
            r"\src\casefile.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_WRITE,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap_err();
    assert_eq!(share_err, ntstatus::STATUS_SHARING_VIOLATION);

    disp_a.cleanup(caller, created.fh, 0).unwrap();
    disp_a.close(caller, created.fh).unwrap();

    // Case-insensitive open on NTFS via view-b
    let opened_b = disp_b
        .open(
            caller,
            r"\SRC\CASEFILE.TXT",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::DELETE,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    assert_eq!(disp_b.read(opened_b.fh, 0, 64).unwrap(), b"ntfs-payload");

    // Delete-pending prevents new opens until last handle closes
    disp_b.set_delete(opened_b.fh, true).unwrap();
    assert_eq!(
        disp_a
            .open(
                caller,
                r"\src\casefile.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err(),
        ntstatus::STATUS_DELETE_PENDING
    );
    disp_b
        .cleanup(caller, opened_b.fh, create_options::FSP_CLEANUP_DELETE)
        .unwrap();
    disp_b.close(caller, opened_b.fh).unwrap();
    assert!(!lower_dir.join("Src").join("CaseFile.txt").exists());

    drop(disp_a);
    drop(disp_b);
    shared.shutdown();
    drop(shared);

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let events = db
        .query_history(&HistoryFilter {
            limit: 50,
            ..HistoryFilter::default()
        })
        .unwrap();
    let ops: HashSet<OpKind> = events.iter().map(|e| e.op).collect();
    assert!(ops.contains(&OpKind::Create));
    assert!(ops.contains(&OpKind::Write));
    assert!(ops.contains(&OpKind::Unlink));
}

#[test]
fn windows_job_object_large_output_no_pipe_deadlock() {
    let guard = TempDirGuard::new("large-out");
    let jobs = Arc::new(WinJobRegistry::new());
    let launcher = WinJobLauncher::new(jobs);

    // Emit >20 KiB to stdout (>4 KiB pipe capacity) to ensure Stdio::null() never deadlocks.
    let spec = LaunchSpec {
        actor_id: ActorId::new("agent:win-pipe"),
        session_id: SessionId::new("win-pipe-sess"),
        workdir: guard.path().to_path_buf(),
        command: vec![
            "cmd.exe".into(),
            "/c".into(),
            "for /L %i in (1,1,500) do @echo line-%i-0123456789abcdef0123456789abcdef".into(),
        ],
    };

    let child = launcher.spawn_monitored(&spec).unwrap();
    let code = child.wait().unwrap();
    assert_eq!(code, 0);
}

#[test]
fn windows_attribution_concurrent_resolve_and_exit() {
    let guard = TempDirGuard::new("concurrent-attr");
    let jobs = Arc::new(WinJobRegistry::new());
    let inspector = Arc::new(Win32ProcessInspector);
    let probe = Arc::new(WinAttributionProbe::new(inspector, Arc::clone(&jobs)));
    probe.register_view(ViewRegistration {
        view_id: "primary".into(),
        mount_point: PathBuf::from(r"W:\"),
        kind: ViewKind::PrimaryShared,
        default_actor: ActorId::new("user:local"),
        default_session: SessionId::new("local"),
    });

    let launcher = WinJobLauncher::new(Arc::clone(&jobs));
    let spec = LaunchSpec {
        actor_id: ActorId::new("agent:win-conc"),
        session_id: SessionId::new("win-conc-sess"),
        workdir: guard.path().to_path_buf(),
        command: vec![
            "cmd.exe".into(),
            "/c".into(),
            "ping -n 2 127.0.0.1 >nul".into(),
        ],
    };

    let child = launcher.spawn_monitored(&spec).unwrap();
    let child_pid = child.pid();

    let p1 = Arc::clone(&probe);
    let p2 = Arc::clone(&probe);
    let t1 = std::thread::spawn(move || p1.resolve("primary", child_pid, 0).unwrap());
    let t2 = std::thread::spawn(move || p2.resolve("primary", child_pid, 0).unwrap());

    let id1 = t1.join().unwrap();
    let id2 = t2.join().unwrap();
    assert_eq!(id1.actor_id.as_str(), "agent:win-conc");
    assert_eq!(id2.session_id.as_str(), "win-conc-sess");
    assert_eq!(id1.trust_level, TrustLevel::L3);

    let code = child.wait().unwrap();
    assert_eq!(code, 0);
}

#[test]
fn windows_ntfs_directory_rename_subtree_locks_and_readonly_cannot_delete() {
    let guard = TempDirGuard::new("dir-rename-ro");
    let dir = guard.path();
    let lower_dir = dir.join("lower");
    let state_dir = dir.join("state");
    fs::create_dir_all(&lower_dir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch_id = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
        .unwrap();

    let jobs = Arc::new(WinJobRegistry::new());
    let inspector = Arc::new(Win32ProcessInspector);
    let probe = Arc::new(WinAttributionProbe::new(inspector, jobs));
    probe.register_view(ViewRegistration {
        view_id: "view-a".into(),
        mount_point: PathBuf::from(r"X:\"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:a"),
        default_session: SessionId::new("s-a"),
    });
    probe.register_view(ViewRegistration {
        view_id: "view-b".into(),
        mount_point: PathBuf::from(r"Y:\"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:b"),
        default_session: SessionId::new("s-b"),
    });

    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir,
            branch_id,
            coalesce_window: Duration::ZERO,
        },
        probe,
    )
    .unwrap();

    let locks = Arc::new(WinLockTable::new());
    let opts = WinPathOptions {
        case_insensitive: true,
    };
    let mut disp_a = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "view-a",
        opts,
        Arc::clone(&locks),
    );
    let mut disp_b = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "view-b",
        opts,
        Arc::clone(&locks),
    );
    let caller = WinCallerContext::new(std::process::id());

    let dir_a = disp_a
        .create(
            caller,
            r"\DirA",
            CreateDisposition::Create,
            create_options::FILE_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_DIRECTORY,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    disp_a.close(caller, dir_a.fh).unwrap();

    // 1. Child opened without FILE_SHARE_DELETE prevents renaming parent directory \DirA.
    let no_share_del = disp_a
        .create(
            caller,
            r"\DirA\child.txt",
            CreateDisposition::Create,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_WRITE,
        )
        .unwrap();
    disp_a
        .write(caller, no_share_del.fh, 0, b"ntfs-child", false, false)
        .unwrap();
    assert_eq!(
        disp_b
            .rename(caller, r"\DirA", r"\DirB", false)
            .unwrap_err(),
        ntstatus::STATUS_SHARING_VIOLATION
    );
    disp_a.cleanup(caller, no_share_del.fh, 0).unwrap();
    disp_a.close(caller, no_share_del.fh).unwrap();

    // 2. Child opened WITH FILE_SHARE_DELETE (and WITHOUT FILE_SHARE_WRITE) allows \DirA -> \DirB,
    // migrates subtree locks, blocks conflicting write opens on \DirB\child.txt, and deletes
    // DirB/child.txt on set_delete(true) + close.
    let child_h = disp_a
        .open(
            caller,
            r"\DirA\child.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::DELETE,
            share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_DELETE,
        )
        .unwrap();
    disp_a.rename(caller, r"\DirA", r"\DirB", false).unwrap();
    assert_eq!(disp_a.read(child_h.fh, 0, 64).unwrap(), b"ntfs-child");

    assert_eq!(
        disp_b
            .open(
                caller,
                r"\DirB\child.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_WRITE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err(),
        ntstatus::STATUS_SHARING_VIOLATION
    );
    disp_a.set_delete(child_h.fh, true).unwrap();
    disp_a
        .cleanup(caller, child_h.fh, create_options::FSP_CLEANUP_DELETE)
        .unwrap();
    disp_a.close(caller, child_h.fh).unwrap();
    assert!(!lower_dir.join("DirB").join("child.txt").exists());

    // 3. Readonly file on NTFS rejects can_delete and set_delete(true) with STATUS_CANNOT_DELETE.
    let ro = disp_a
        .create(
            caller,
            r"\DirB\readonly.txt",
            CreateDisposition::Create,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE | access_mask::DELETE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    disp_a
        .write(caller, ro.fh, 0, b"readonly-ntfs", false, false)
        .unwrap();
    disp_a
        .set_basic_info(
            caller,
            ro.fh,
            Some(create_options::FILE_ATTRIBUTE_READONLY),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    assert!(
        fs::metadata(lower_dir.join("DirB").join("readonly.txt"))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert_eq!(
        disp_a.can_delete(caller, ro.fh).unwrap_err(),
        ntstatus::STATUS_CANNOT_DELETE
    );
    assert_eq!(
        disp_a.set_delete(ro.fh, true).unwrap_err(),
        ntstatus::STATUS_CANNOT_DELETE
    );

    disp_a
        .set_basic_info(
            caller,
            ro.fh,
            Some(create_options::FILE_ATTRIBUTE_NORMAL),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    disp_a.can_delete(caller, ro.fh).unwrap();
    disp_a.set_delete(ro.fh, true).unwrap();
    disp_a
        .cleanup(caller, ro.fh, create_options::FSP_CLEANUP_DELETE)
        .unwrap();
    disp_a.close(caller, ro.fh).unwrap();
    assert!(!lower_dir.join("DirB").join("readonly.txt").exists());

    // 4. Cross-view open child handle in view-b (even WITH FILE_SHARE_DELETE) rejects view-a
    // renaming \DirB -> \DirC with STATUS_SHARING_VIOLATION until view-b closes it.
    let cross_seed = disp_a
        .create(
            caller,
            r"\DirB\cross_child.txt",
            CreateDisposition::Create,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    disp_a
        .write(caller, cross_seed.fh, 0, b"cross-view-ntfs", false, false)
        .unwrap();
    disp_a.cleanup(caller, cross_seed.fh, 0).unwrap();
    disp_a.close(caller, cross_seed.fh).unwrap();

    let view_b_open = disp_b
        .open(
            caller,
            r"\DirB\cross_child.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    assert_eq!(
        disp_a
            .rename(caller, r"\DirB", r"\DirC", false)
            .unwrap_err(),
        ntstatus::STATUS_SHARING_VIOLATION
    );
    disp_b.cleanup(caller, view_b_open.fh, 0).unwrap();
    disp_b.close(caller, view_b_open.fh).unwrap();

    disp_a.rename(caller, r"\DirB", r"\DirC", false).unwrap();
    let view_b_reopen = disp_b
        .open(
            caller,
            r"\DirC\cross_child.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    assert_eq!(
        disp_b.read(view_b_reopen.fh, 0, 64).unwrap(),
        b"cross-view-ntfs"
    );
    disp_b.cleanup(caller, view_b_reopen.fh, 0).unwrap();
    disp_b.close(caller, view_b_reopen.fh).unwrap();

    // 5. Same-view open directory handle with FILE_SHARE_ALL permits renaming \DirC -> \DirD on NTFS.
    let dir_handle_a = disp_a
        .open(
            caller,
            r"\DirC",
            create_options::FILE_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::DELETE,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    disp_a.rename(caller, r"\DirC", r"\DirD", false).unwrap();
    let dir_entries = disp_a
        .read_directory(caller, dir_handle_a.fh, None)
        .unwrap();
    assert!(dir_entries.iter().any(|e| e.file_name == "cross_child.txt"));
    disp_a.cleanup(caller, dir_handle_a.fh, 0).unwrap();
    disp_a.close(caller, dir_handle_a.fh).unwrap();
    assert!(lower_dir.join("DirD").join("cross_child.txt").is_file());

    drop(disp_a);
    drop(disp_b);
    shared.shutdown();
}

#[test]
fn windows_job_object_grandchild_inherits_job_and_resolves_l3() {
    let guard = TempDirGuard::new("grandchild-job");
    let dir = guard.path().to_path_buf();

    let jobs = Arc::new(WinJobRegistry::new());
    let inspector = Arc::new(Win32ProcessInspector);
    let probe = WinAttributionProbe::new(Arc::clone(&inspector), Arc::clone(&jobs));
    probe.register_view(ViewRegistration {
        view_id: "primary".into(),
        mount_point: PathBuf::from(r"W:\"),
        kind: ViewKind::PrimaryShared,
        default_actor: ActorId::new("user:local"),
        default_session: SessionId::new("local"),
    });

    let launcher = WinJobLauncher::new(Arc::clone(&jobs));
    let spec = LaunchSpec {
        actor_id: ActorId::new("agent:win-grandchild"),
        session_id: SessionId::new("win-grandchild-sess"),
        workdir: dir,
        command: vec![
            "cmd.exe".into(),
            "/c".into(),
            "cmd.exe".into(),
            "/c".into(),
            "ping".into(),
            "-n".into(),
            "5".into(),
            "127.0.0.1".into(),
        ],
    };

    let child = launcher.spawn_monitored(&spec).unwrap();
    let root_pid = child.pid();
    let job_handle = child.job_handle();

    // Poll until the nested `cmd.exe` spawns its `ping.exe` grandchild inside the Job Object.
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut found_pair: Option<(u32, u32)> = None;
    while Instant::now() < deadline {
        let procs = inspector.snapshot_processes();
        let direct_children: HashSet<u32> = procs
            .iter()
            .filter(|p| p.ppid == root_pid && p.pid != root_pid)
            .map(|p| p.pid)
            .collect();
        if let Some(grandchild) = procs
            .iter()
            .find(|p| direct_children.contains(&p.ppid) && p.pid != root_pid)
        {
            found_pair = Some((grandchild.ppid, grandchild.pid));
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    let (inner_cmd_pid, grandchild_pid) =
        found_pair.expect("expected live nested cmd.exe + grandchild process inside Job Object");

    assert!(inspector.is_process_in_job(inner_cmd_pid, job_handle));
    assert!(inspector.is_process_in_job(grandchild_pid, job_handle));

    let ident = probe.resolve("primary", grandchild_pid, 0).unwrap();
    assert_eq!(ident.actor_id.as_str(), "agent:win-grandchild");
    assert_eq!(ident.session_id.as_str(), "win-grandchild-sess");
    assert_eq!(ident.trust_level, TrustLevel::L3);
    assert_eq!(ident.evidence, EvidenceSource::CgroupScope);
    assert_eq!(ident.tool.tool_name, "ping");

    let code = child.wait().unwrap();
    assert_eq!(code, 0);
}

fn make_ntfs_test_event(rel_path: &str, byte_tag: u8) -> WorkspaceEvent {
    let payload = [byte_tag; 8];
    let hash = ContentHash::of(&payload);
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("agent:win-lock"),
        session_id: SessionId::new("sess-lock"),
        tool: ToolContext {
            tool_name: "cargo".into(),
            pid: std::process::id(),
            ppid: 0,
            exe_basename: "cargo.exe".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::CgroupScope,
        op: OpKind::Create,
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new(rel_path).unwrap(),
        dst_path: None,
        inode_id: InodeId(100),
        before_state: FileState::default(),
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: payload.len() as u64,
            mode: 0o644,
            content_hash: Some(hash),
        },
        meta: EventMeta::default(),
    }
}

#[test]
fn windows_ntfs_concurrent_journal_commit_lock() {
    let guard = TempDirGuard::new("journal-lock");
    let state_dir = guard.path().join("state");

    // Seed initial WAL & meta.db on NTFS, and verify OS-level LockFileEx contention while commit lock is held.
    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let lock_file_path = state_dir.join("wal").join("commit.lock");
        assert!(lock_file_path.is_file());

        let intent = RestoreIntent {
            branch_id: BranchId::new("main"),
            target_rev: "HEAD".into(),
            target_seq: 0,
            paths: Vec::new(),
        };
        let lock_probe_path = lock_file_path.clone();
        journal
            .commit_restore_with_prepare(&intent, move |_db, _audit_seq| {
                let contender = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&lock_probe_path)
                    .unwrap();
                assert!(
                    contender.try_lock().is_err(),
                    "commit.lock must hold an active OS exclusive lock during Journal commit"
                );
                let mut ev = make_ntfs_test_event("restore_probe.txt", b'R');
                ev.op = OpKind::Restore;
                ev.after_state = FileState::default();
                Ok(ev)
            })
            .unwrap();
    }

    // Spawn 4 OS threads racing 10 commits each via independent Journal::open_shared_writer instances.
    let threads = 4usize;
    let commits_per_thread = 10usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let sd = state_dir.clone();
        let bar = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let (mut writer, _) = Journal::open_shared_writer(&sd).unwrap();
            bar.wait();
            let mut committed_seqs = Vec::with_capacity(commits_per_thread);
            for idx in 0..commits_per_thread {
                let rel = format!("conc/t{tid}_i{idx}.txt");
                let receipt = writer
                    .commit(vec![make_ntfs_test_event(&rel, (tid * 16 + idx) as u8)])
                    .unwrap();
                assert_eq!(receipt.seqs.len(), 1);
                committed_seqs.push(receipt.seqs[0]);
            }
            if writer.pending_txs() > 0 {
                let _ = writer.materialize_pending();
            }
            committed_seqs
        }));
    }

    let mut all_seqs = HashSet::new();
    for h in handles {
        for seq in h.join().unwrap() {
            assert!(all_seqs.insert(seq), "duplicate seq assigned: {seq}");
        }
    }
    let expected_total = 1 + (threads * commits_per_thread) as u64;
    assert_eq!(all_seqs.len(), threads * commits_per_thread);

    // Reopen to flush any cross-writer pending WAL frames and verify clean WAL + SQLite state.
    {
        let (_reopened, _) = Journal::open(&state_dir).unwrap();
    }
    let status = Journal::inspect(&state_dir).unwrap();
    assert_eq!(status.tail, "clean");
    assert!(status.incomplete_txs.is_empty());
    assert!(status.invalid_txs.is_empty());
    assert_eq!(status.unmaterialized_txs, 0);
    assert_eq!(status.committed_txs as u64, expected_total);
    assert_eq!(status.event_count, expected_total);
    assert_eq!(status.max_seq, Some(expected_total));
}

#[test]
fn windows_ntfs_cross_process_commit_lock_exclusion() {
    const CHILD_MODE_ENV: &str = "EPOCHFS_WIN_LOCK_CHILD_MODE";
    const CHILD_PATH_ENV: &str = "EPOCHFS_WIN_LOCK_CHILD_PATH";
    const CHILD_STATE_ENV: &str = "EPOCHFS_WIN_LOCK_CHILD_STATE_DIR";

    if let Ok(mode) = std::env::var(CHILD_MODE_ENV) {
        match mode.as_str() {
            "expect_locked" => {
                let lock_path = PathBuf::from(std::env::var_os(CHILD_PATH_ENV).unwrap());
                let contender = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&lock_path)
                    .unwrap();
                assert!(
                    matches!(contender.try_lock(), Err(TryLockError::WouldBlock)),
                    "child process expected TryLockError::WouldBlock while parent holds commit.lock"
                );
                return;
            }
            "commit_via_journal" => {
                let state_dir = PathBuf::from(std::env::var_os(CHILD_STATE_ENV).unwrap());
                let (mut child_journal, _) = Journal::open_shared_writer(&state_dir).unwrap();
                let receipt = child_journal
                    .commit(vec![make_ntfs_test_event("xproc/from_child.txt", b'C')])
                    .unwrap();
                assert_eq!(receipt.seqs, vec![2]);
                if child_journal.pending_txs() > 0 {
                    let _ = child_journal.materialize_pending();
                }
                return;
            }
            other => panic!("unknown {CHILD_MODE_ENV}={other}"),
        }
    }

    let guard = TempDirGuard::new("xproc-lock");
    let state_dir = guard.path().join("state");
    let lock_file_path = state_dir.join("wal").join("commit.lock");
    let test_exe = std::env::current_exe().unwrap();

    // 1. Verify a separate Windows child process observes TryLockError::WouldBlock while the
    // parent process holds `acquire_commit_lock` inside `Journal::commit_restore_with_prepare`.
    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        assert!(lock_file_path.is_file());
        let intent = RestoreIntent {
            branch_id: BranchId::new("main"),
            target_rev: "HEAD".into(),
            target_seq: 0,
            paths: Vec::new(),
        };
        let exe_for_cb = test_exe.clone();
        let lock_for_cb = lock_file_path.clone();
        journal
            .commit_restore_with_prepare(&intent, move |_db, _audit_seq| {
                let out = Command::new(&exe_for_cb)
                    .args([
                        "--exact",
                        "windows_ntfs_cross_process_commit_lock_exclusion",
                    ])
                    .env(CHILD_MODE_ENV, "expect_locked")
                    .env(CHILD_PATH_ENV, &lock_for_cb)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "child expect_locked probe failed: status={}, stderr={}",
                    out.status,
                    String::from_utf8_lossy(&out.stderr)
                );
                let mut ev = make_ntfs_test_event("xproc/parent_seed.txt", b'P');
                ev.op = OpKind::Restore;
                ev.after_state = FileState::default();
                Ok(ev)
            })
            .unwrap();
    }

    // 2. Hold `commit.lock` in the parent process, spawn a child process that opens & commits via
    // `Journal::open_shared_writer`, confirm the child blocks while locked, then release and
    // verify the child unblocks and durably commits seq=2.
    let parent_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_file_path)
        .unwrap();
    parent_lock.lock().unwrap();

    let t0 = Instant::now();
    let mut child = Command::new(&test_exe)
        .args([
            "--exact",
            "windows_ntfs_cross_process_commit_lock_exclusion",
        ])
        .env(CHILD_MODE_ENV, "commit_via_journal")
        .env(CHILD_STATE_ENV, &state_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    std::thread::sleep(Duration::from_millis(250));
    assert!(
        child.try_wait().unwrap().is_none(),
        "child process must remain blocked on LockFileEx while parent holds commit.lock"
    );

    drop(parent_lock);

    let exit = child.wait().unwrap();
    assert!(exit.success(), "child commit_via_journal failed: {exit}");
    assert!(t0.elapsed() >= Duration::from_millis(200));

    {
        let (_reopened, _) = Journal::open(&state_dir).unwrap();
    }
    let status = Journal::inspect(&state_dir).unwrap();
    assert_eq!(status.tail, "clean");
    assert_eq!(status.committed_txs, 2);
    assert_eq!(status.event_count, 2);
    assert_eq!(status.max_seq, Some(2));

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let events = db
        .query_history(&HistoryFilter {
            limit: 10,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.seq == 2 && e.rel_path.as_str() == "xproc/from_child.txt")
    );
}

#[test]
fn windows_ntfs_wave123_coalesce_readset_v2_fork_incremental_fsck_and_lock_metrics() {
    let guard = TempDirGuard::new("wave123");
    let dir = guard.path();
    let lower_dir = dir.join("lower");
    let state_dir = dir.join("state");
    fs::create_dir_all(&lower_dir).unwrap();

    let branch_main = BranchId::new("main");
    let cas = CasStore::open(&state_dir, Default::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_main)
        .unwrap();

    // 1. JournalLockMetrics records lock acquisitions on real NTFS commits.
    let lock_metrics = Arc::clone(journal.lock_metrics());

    let jobs = Arc::new(WinJobRegistry::new());
    let inspector = Arc::new(Win32ProcessInspector);
    let probe = Arc::new(WinAttributionProbe::new(inspector, jobs));
    probe.register_view(ViewRegistration {
        view_id: "writer-view".into(),
        mount_point: PathBuf::from(r"X:\"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:writer"),
        default_session: SessionId::new("sess-writer"),
    });
    probe.register_view(ViewRegistration {
        view_id: "reader-view".into(),
        mount_point: PathBuf::from(r"Y:\"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:reader"),
        default_session: SessionId::new("sess-reader"),
    });

    // 2. Non-zero coalesce_window: rapid burst of writes coalesces and flushes cleanly to CAS/WAL/SQLite.
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas.clone(),
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch_main.clone(),
            coalesce_window: Duration::from_millis(80),
        },
        probe,
    )
    .unwrap();

    let locks = Arc::new(WinLockTable::new());
    let opts = WinPathOptions {
        case_insensitive: true,
    };
    let mut writer_disp = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "writer-view",
        opts,
        Arc::clone(&locks),
    );
    let mut reader_disp = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "reader-view",
        opts,
        Arc::clone(&locks),
    );

    let caller = WinCallerContext::new(std::process::id());
    let src_dir = writer_disp
        .create(
            caller,
            r"\src",
            CreateDisposition::Create,
            create_options::FILE_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_DIRECTORY,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    writer_disp.close(caller, src_dir.fh).unwrap();

    for step in 1..=5u32 {
        let h = writer_disp
            .create(
                caller,
                r"\src\coalesce.txt",
                CreateDisposition::OverwriteIf,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        let body = format!("burst-v{step}\n");
        writer_disp
            .write(caller, h.fh, 0, body.as_bytes(), false, false)
            .unwrap();
        writer_disp.cleanup(caller, h.fh, 0).unwrap();
        writer_disp.close(caller, h.fh).unwrap();
    }

    // Flush coalesced deferred writes and confirm coalescing metrics + final bytes.
    shared.flush_coalescer().unwrap();
    assert_eq!(
        fs::read(lower_dir.join("src").join("coalesce.txt")).unwrap(),
        b"burst-v5\n"
    );
    assert!(cas.contains(&ContentHash::of(b"burst-v5\n")));

    let stats_main = collect_workspace_stats(&state_dir, &branch_main).unwrap();
    assert!(
        stats_main.raw_write_ops >= 5,
        "expected >=5 raw write ops, got {:?}",
        stats_main
    );
    assert!(
        stats_main.write_events < stats_main.raw_write_ops,
        "non-zero coalesce_window should fold burst writes (write_events={}, raw_write_ops={})",
        stats_main.write_events,
        stats_main.raw_write_ops
    );
    assert!(
        lock_metrics.snapshot().acquire_count > 0,
        "JournalLockMetrics must record commit.lock acquisitions on NTFS"
    );

    // 3. ReadSet v2 three-column attribution + `flush_pending_readsets_sync`.
    let read_h = reader_disp
        .open(
            caller,
            r"\src\coalesce.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap();
    assert_eq!(reader_disp.read(read_h.fh, 0, 64).unwrap(), b"burst-v5\n");
    reader_disp.cleanup(caller, read_h.fh, 0).unwrap();
    reader_disp.close(caller, read_h.fh).unwrap();

    shared.flush_pending_readsets_sync().unwrap();
    assert_eq!(shared.engine().pending_readset_len(), 0);
    {
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let entries = db
            .list_readset(Some(&SessionId::new("sess-reader")), Some(&branch_main))
            .unwrap();
        let rs = entries
            .iter()
            .find(|e| e.rel_path.as_str() == "src/coalesce.txt")
            .expect("expected ReadSet v2 entry for src/coalesce.txt");
        assert_eq!(rs.content_hash, ContentHash::of(b"burst-v5\n"));
        assert_eq!(rs.actor_id.as_str(), "agent:reader");
        assert!(!rs.last_tool_name.is_empty());
        assert_eq!(rs.trust_level, TrustLevel::L3);
    }

    drop(writer_disp);
    drop(reader_disp);
    shared.shutdown();
    drop(shared);

    // 4. Fork cross-branch isolation on Windows NTFS (direct + dispatcher edits on child do not pollute main).
    fork_branch(
        &state_dir,
        &lower_dir,
        &branch_main,
        &ForkOptions {
            new_branch: "feat-win".to_string(),
            source_rev: "@head".to_string(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();
    let fork_dir = state_dir.join("forks").join("feat-win");
    let fork_file = fork_dir.join("src").join("coalesce.txt");
    assert_eq!(fs::read(&fork_file).unwrap(), b"burst-v5\n");
    fs::write(&fork_file, b"child-branch-direct-edit\n").unwrap();
    assert_eq!(
        fs::read(lower_dir.join("src").join("coalesce.txt")).unwrap(),
        b"burst-v5\n",
        "child branch write must never pollute parent branch on NTFS"
    );

    // 5. Incremental `fsck --incremental` + `fsck_watermark.json` round-trip.
    {
        let (mut j, open_rep) = Journal::open(&state_dir).unwrap();
        let rep1 = recover_branch(
            &mut j,
            &open_rep,
            &state_dir,
            &lower_dir,
            &branch_main,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                incremental: true,
            },
        )
        .unwrap();
        assert!(rep1.ok, "first fsck repair failed: {:?}", rep1.errors);
        assert!(rep1.incremental_requested);
        assert!(state_dir.join(FSCK_WATERMARK_FILE).is_file());
        let wm = read_fsck_watermark(&state_dir, &branch_main)
            .expect("fsck_watermark.json must persist main branch watermark");
        assert!(wm.verified_seq > 0);
    }

    let rep2 = check_offline_read_only_with_options(
        &state_dir,
        &lower_dir,
        &branch_main,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: true,
        },
    )
    .unwrap();
    assert!(rep2.ok, "incremental check_only failed: {:?}", rep2.errors);
    assert!(rep2.incremental_requested);
    assert!(rep2.incremental_used);
}

#[test]
fn windows_ntfs_git_worktree_pointer_resolution_and_verbatim_stripping() {
    let guard = TempDirGuard::new("git-worktree");
    let dir = guard.path();
    let main_git = dir.join("main_repo").join(".git");
    let wt_git = main_git.join("worktrees").join("wt-ntfs");
    let wt_work = dir.join("trees").join("wt-ntfs");
    fs::create_dir_all(main_git.join("refs").join("heads")).unwrap();
    fs::create_dir_all(wt_git.join("logs")).unwrap();
    fs::create_dir_all(&wt_work).unwrap();

    let sha1 = "1111111111111111111111111111111111111111";
    let sha2 = "2222222222222222222222222222222222222222";
    fs::write(wt_git.join("commondir"), "../..\n").unwrap();
    fs::write(wt_git.join("HEAD"), "ref: refs/heads/win-wt\n").unwrap();
    fs::write(
        main_git.join("refs").join("heads").join("win-wt"),
        format!("{sha1}\n"),
    )
    .unwrap();
    fs::write(
        wt_work.join(".git"),
        "gitdir: ../../main_repo/.git/worktrees/wt-ntfs\r\n",
    )
    .unwrap();

    let resolved = resolve_git_dirs(&wt_work).expect("worktree .git must resolve on NTFS");
    assert_eq!(resolved.git_dir, fs::canonicalize(&wt_git).unwrap());
    assert_eq!(resolved.common_dir, fs::canonicalize(&main_git).unwrap());

    let virt = virtualized_worktree_dot_git_bytes(&wt_work)
        .expect("relative gitdir pointer should virtualize");
    let virt_text = String::from_utf8(virt).unwrap();
    assert!(virt_text.starts_with("gitdir: "));
    let virt_path = virt_text.trim_start_matches("gitdir: ").trim();
    assert!(
        !virt_path.starts_with(r"\\?\"),
        "virtualized gitdir must not contain Windows verbatim prefix: {virt_path}"
    );
    assert!(Path::new(virt_path).is_dir());

    let head = read_git_head_state(&wt_work).expect("HEAD must resolve via common_dir");
    assert_eq!(head.sha.as_deref(), Some(sha1));
    assert_eq!(head.branch.as_deref(), Some("win-wt"));

    let mut tracker = GitHeadTracker::new(&wt_work);
    fs::write(
        wt_git.join("logs").join("HEAD"),
        format!("{sha1} {sha2} Win User <w@e.com> 1700000000 +0000\tcommit: advance on ntfs\n"),
    )
    .unwrap();
    fs::write(
        main_git.join("refs").join("heads").join("win-wt"),
        format!("{sha2}\n"),
    )
    .unwrap();
    let tr = tracker
        .check_transition(false)
        .expect("GitHeadTracker must detect commit transition in NTFS worktree");
    assert_eq!(tr.op, GitOp::Commit);
    assert_eq!(tr.after.as_ref().and_then(|s| s.sha.as_deref()), Some(sha2));
}
