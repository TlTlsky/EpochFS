#![cfg(windows)]

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use epochfs_core::cas::CasStore;
use epochfs_core::coalesce::PathRouter;
use epochfs_core::intercept::{InterceptConfig, SharedInterceptRuntime};
use epochfs_core::model::{ActorId, BranchId, OpKind, SessionId, TrustLevel};
use epochfs_core::platform::{AttributionProbe, LaunchSpec, LauncherRuntime};
use epochfs_core::runtime::{ViewKind, ViewRegistration};
use epochfs_core::version::HistoryFilter;
use epochfs_core::wal_meta::{Journal, MetaDb};

use epochfs_win::attribution::{Win32ProcessInspector, WinAttributionProbe, WinJobRegistry};
use epochfs_win::dispatcher::{
    CreateDisposition, WinCallerContext, WinFsDispatcher, WinLockTable, access_mask,
    create_options, ntstatus, share_mode,
};
use epochfs_win::launcher::WinJobLauncher;
use epochfs_win::path::WinPathOptions;

fn unique_ntfs_temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "epochfs-win-test-{tag}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn windows_job_object_launch_env_and_attribution() {
    let dir = unique_ntfs_temp_dir("job");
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
            workdir: dir.clone(),
            command: vec!["cmd.exe".into(), "/c".into(), "exit".into(), "0".into()],
        })
        .unwrap();
    assert_eq!(code2, 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn windows_ntfs_case_insensitivity_sharing_and_delete_pending() {
    let dir = unique_ntfs_temp_dir("ntfs");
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

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn windows_job_object_large_output_no_pipe_deadlock() {
    let dir = unique_ntfs_temp_dir("large-out");
    let jobs = Arc::new(WinJobRegistry::new());
    let launcher = WinJobLauncher::new(jobs);

    // Emit >20 KiB to stdout (>4 KiB pipe capacity) to ensure Stdio::null() never deadlocks.
    let spec = LaunchSpec {
        actor_id: ActorId::new("agent:win-pipe"),
        session_id: SessionId::new("win-pipe-sess"),
        workdir: dir.clone(),
        command: vec![
            "cmd.exe".into(),
            "/c".into(),
            "for /L %i in (1,1,500) do @echo line-%i-0123456789abcdef0123456789abcdef".into(),
        ],
    };

    let child = launcher.spawn_monitored(&spec).unwrap();
    let code = child.wait().unwrap();
    assert_eq!(code, 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn windows_attribution_concurrent_resolve_and_exit() {
    let dir = unique_ntfs_temp_dir("concurrent-attr");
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
        workdir: dir.clone(),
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

    let _ = fs::remove_dir_all(&dir);
}
