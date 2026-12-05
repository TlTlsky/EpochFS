//! `epochfs-win` CLI binary providing `selftest --json` and `demo --root <dir> --out <json>`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use epochfs_core::cas::CasStore;
use epochfs_core::coalesce::PathRouter;
use epochfs_core::intercept::{InterceptConfig, SharedInterceptRuntime};
use epochfs_core::model::{ActorId, BranchId, EpochError, SessionId};
use epochfs_core::platform::{AttributionProbe, VfsSessionHost, ViewMountSpec};
#[cfg(windows)]
use epochfs_core::platform::{LaunchSpec, LauncherRuntime};
use epochfs_core::runtime::{ViewKind, ViewRegistration};
use epochfs_core::version::{HistoryFilter, RestoreOptions};
use epochfs_core::wal_meta::{Journal, MetaDb};
use serde::Serialize;

#[cfg(not(windows))]
use epochfs_win::attribution::FakeProcessEntry;
#[cfg(windows)]
use epochfs_win::attribution::Win32ProcessInspector;
use epochfs_win::attribution::{
    FakeProcessInspector, ProcessInspector, WinAttributionProbe, WinJobRegistry,
};
use epochfs_win::dispatcher::{
    CreateDisposition, WinCallerContext, WinFsDispatcher, WinLockTable, access_mask,
    create_options, ntstatus, share_mode,
};
use epochfs_win::host::WinFspSessionHost;
#[cfg(windows)]
use epochfs_win::launcher::WinJobLauncher;
use epochfs_win::path::{
    CaseCollisionTracker, WinPathError, WinPathOptions, normalize_win_rel_path, utf16_roundtrip,
};

#[derive(Debug, Parser)]
#[command(
    name = "epochfs-win",
    about = "EpochFS Windows adapter selftest and NTFS demo"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Run in-process self-tests verifying path semantics, WinFsp probe, and dispatcher.
    Selftest {
        #[arg(long)]
        json: bool,
    },
    /// Run end-to-end multi-view + Job Object + checkpoint/restore + locking demo under <dir>.
    Demo {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Debug, Serialize)]
struct SelfTestReport {
    ok: bool,
    platform: &'static str,
    winfsp_installed: bool,
    winfsp_mount_error: String,
    checks: Vec<CheckEntry>,
}

#[derive(Debug, Serialize)]
struct CheckEntry {
    name: String,
    passed: bool,
    detail: String,
}

#[derive(Debug, Serialize)]
struct DemoReport {
    ok: bool,
    platform: &'static str,
    root: String,
    winfsp_installed: bool,
    winfsp_mount_status: String,
    job_attribution: JobAttributionReport,
    checkpoint_restore: CheckpointRestoreReport,
    probes: ProbesReport,
    history: Vec<HistoryEntryReport>,
}

#[derive(Debug, Serialize)]
struct JobAttributionReport {
    launched_live_child: bool,
    child_pid: u32,
    exit_code: Option<i32>,
    actor: String,
    session: String,
    tool: String,
    exe_basename: String,
    trust_level: String,
    evidence: String,
}

#[derive(Debug, Serialize)]
struct CheckpointRestoreReport {
    checkpoint_name: String,
    checkpoint_seq: u64,
    restore_audit_seq: u64,
    restored_files: u64,
    content_before_restore: String,
    content_after_restore: String,
    matches_expected: bool,
}

#[derive(Debug, Serialize)]
struct ProbesReport {
    sharing_violation_status: i32,
    sharing_violation_matched: bool,
    delete_pending_status: i32,
    delete_pending_matched: bool,
    deleted_after_last_close: bool,
    case_insensitive_view_b_read_ok: bool,
}

#[derive(Debug, Serialize)]
struct HistoryEntryReport {
    seq: u64,
    op: String,
    rel_path: String,
    before_blake3: Option<String>,
    after_blake3: Option<String>,
    actor: String,
    session: String,
    tool: String,
    trust: String,
    evidence: String,
}

fn current_platform() -> &'static str {
    if cfg!(windows) { "windows" } else { "linux" }
}

fn run_selftest() -> Result<SelfTestReport> {
    let mut checks = Vec::new();
    let opts = WinPathOptions::default();

    // 1. Path normalization & rejection
    let norm = normalize_win_rel_path(r"\Src\hello.txt", false, opts)?;
    let rt = utf16_roundtrip(norm.rel_path.as_str())?;
    let bad_drive = normalize_win_rel_path(r"C:\secret.txt", false, opts).is_err();
    let bad_unc = normalize_win_rel_path(r"\\srv\share\a", false, opts).is_err();
    let bad_con = normalize_win_rel_path(r"\dir\CON.txt", false, opts).is_err();
    let bad_ads = normalize_win_rel_path(r"\a.txt:Zone.Identifier", false, opts).is_err();
    let mut tracker = CaseCollisionTracker::new(opts);
    tracker.register(&norm.rel_path)?;
    let upper = normalize_win_rel_path(r"\SRC\HELLO.TXT", false, opts)?;
    let collision = matches!(
        tracker.register(&upper.rel_path),
        Err(WinPathError::CaseCollision { .. })
    );
    let path_ok = rt == "Src/hello.txt" && bad_drive && bad_unc && bad_con && bad_ads && collision;
    checks.push(CheckEntry {
        name: "win_path_validation".into(),
        passed: path_ok,
        detail: format!("norm={}, case_collision={collision}", norm.rel_path),
    });

    // 2. WinFsp host probe
    let host = WinFspSessionHost::new();
    let mount_err = host
        .mount(&ViewMountSpec {
            view_id: "selftest".into(),
            lower_dir: PathBuf::from("."),
            mount_point: PathBuf::from("Z:"),
            default_actor: ActorId::new("agent:a"),
            default_session: SessionId::new("s-a"),
        })
        .unwrap_err();
    let winfsp_msg = mount_err.to_string();
    let host_ok = matches!(
        mount_err,
        EpochError::Io(ref e) if e.kind() == std::io::ErrorKind::Unsupported
    );
    checks.push(CheckEntry {
        name: "winfsp_host_probe".into(),
        passed: host_ok,
        detail: winfsp_msg.clone(),
    });

    // 3. Windows Job launch & Win32 process inspector on Windows; fake inspector on Linux
    #[cfg(windows)]
    {
        let inspector = Win32ProcessInspector;
        let self_pid = std::process::id();
        let self_info = inspector.inspect_process(self_pid);
        checks.push(CheckEntry {
            name: "win32_process_inspector".into(),
            passed: self_info.is_some(),
            detail: format!("pid={self_pid} info={self_info:?}"),
        });

        let workdir = std::env::temp_dir();
        let jobs = Arc::new(WinJobRegistry::new());
        let launcher = WinJobLauncher::new(jobs);
        let code = launcher.spawn_session(&LaunchSpec {
            actor_id: ActorId::new("agent:selftest"),
            session_id: SessionId::new("st-1"),
            workdir,
            command: vec!["cmd.exe".into(), "/c".into(), "exit".into(), "0".into()],
        })?;
        checks.push(CheckEntry {
            name: "win_job_launcher".into(),
            passed: code == 0,
            detail: format!("cmd.exe /c exit 0 -> code={code}"),
        });
    }
    #[cfg(not(windows))]
    {
        let inspector = Arc::new(FakeProcessInspector::new());
        inspector.insert(
            777,
            FakeProcessEntry {
                ppid: 1,
                image_path: Some(PathBuf::from(r"C:\Program Files\Git\cmd\git.exe")),
                exe_name: Some("git.exe".into()),
                job_handles: Default::default(),
            },
        );
        let probe = WinAttributionProbe::new(inspector, Arc::new(WinJobRegistry::new()));
        let id = probe.resolve("primary", 777, 0)?;
        checks.push(CheckEntry {
            name: "fake_win_attribution".into(),
            passed: id.tool.tool_name == "git",
            detail: format!("resolved tool={}", id.tool.tool_name),
        });
    }

    let ok = checks.iter().all(|c| c.passed);
    Ok(SelfTestReport {
        ok,
        platform: current_platform(),
        winfsp_installed: host.detected_dll().is_some(),
        winfsp_mount_error: winfsp_msg,
        checks,
    })
}

fn run_demo_inner<I: ProcessInspector + 'static>(
    root: &Path,
    inspector: Arc<I>,
    jobs: Arc<WinJobRegistry>,
    fake_job_hook: Option<&FakeProcessInspector>,
) -> Result<DemoReport> {
    if root.exists() {
        fs::remove_dir_all(root).with_context(|| format!("clean demo root {}", root.display()))?;
    }
    let lower_dir = root.join("lower");
    let state_dir = root.join("state");
    fs::create_dir_all(&lower_dir)?;

    let (mut journal, _) = Journal::open(&state_dir)?;
    let cas = CasStore::open(&state_dir, Default::default())?;
    let router = PathRouter::load(&lower_dir)?;
    let branch_id = BranchId::new("main");
    journal.ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)?;

    let probe = Arc::new(WinAttributionProbe::new(
        Arc::clone(&inspector),
        Arc::clone(&jobs),
    ));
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
    probe.register_view(ViewRegistration {
        view_id: "primary".into(),
        mount_point: PathBuf::from(r"W:\"),
        kind: ViewKind::PrimaryShared,
        default_actor: ActorId::new("user:local"),
        default_session: SessionId::new("local"),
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
        Arc::clone(&probe) as Arc<dyn AttributionProbe>,
    )?;

    let locks = Arc::new(WinLockTable::new());
    let path_opts = WinPathOptions {
        case_insensitive: true,
    };
    let mut disp_a = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "view-a",
        path_opts,
        Arc::clone(&locks),
    );
    let mut disp_b = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "view-b",
        path_opts,
        Arc::clone(&locks),
    );
    let mut disp_primary = WinFsDispatcher::with_shared_runtime(
        Arc::clone(&shared),
        "primary",
        path_opts,
        Arc::clone(&locks),
    );

    let caller_self = WinCallerContext::new(std::process::id());

    // 1. view-a creates \src\hello.txt
    let d_src = disp_a
        .create(
            caller_self,
            r"\src",
            CreateDisposition::Create,
            create_options::FILE_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_DIRECTORY,
            share_mode::FILE_SHARE_ALL,
        )
        .map_err(|s| anyhow::anyhow!("mkdir src failed: NTSTATUS {s:#x}"))?;
    disp_a
        .close(caller_self, d_src.fh)
        .map_err(|s| anyhow::anyhow!("close dir failed: NTSTATUS {s:#x}"))?;

    let f_a = disp_a
        .create(
            caller_self,
            r"\src\hello.txt",
            CreateDisposition::Create,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_ALL,
        )
        .map_err(|s| anyhow::anyhow!("create hello.txt failed: NTSTATUS {s:#x}"))?;
    disp_a
        .write(caller_self, f_a.fh, 0, b"v1 from view-a\n", false, false)
        .map_err(|s| anyhow::anyhow!("write view-a failed: NTSTATUS {s:#x}"))?;
    disp_a
        .cleanup(caller_self, f_a.fh, 0)
        .map_err(|s| anyhow::anyhow!("cleanup view-a failed: NTSTATUS {s:#x}"))?;
    disp_a
        .close(caller_self, f_a.fh)
        .map_err(|s| anyhow::anyhow!("close view-a failed: NTSTATUS {s:#x}"))?;

    // 2. view-b opens via uppercase path \SRC\HELLO.TXT (case-insensitive) and updates it
    let f_b = disp_b
        .open(
            caller_self,
            r"\SRC\HELLO.TXT",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            share_mode::FILE_SHARE_ALL,
        )
        .map_err(|s| anyhow::anyhow!("open view-b failed: NTSTATUS {s:#x}"))?;
    let read_from_b = disp_b
        .read(f_b.fh, 0, 128)
        .map_err(|s| anyhow::anyhow!("read view-b failed: NTSTATUS {s:#x}"))?;
    let case_insensitive_view_b_read_ok = read_from_b == b"v1 from view-a\n";
    disp_b
        .set_file_size(caller_self, f_b.fh, 0, false)
        .map_err(|s| anyhow::anyhow!("truncate view-b failed: NTSTATUS {s:#x}"))?;
    disp_b
        .write(caller_self, f_b.fh, 0, b"v2 from view-b\n", false, false)
        .map_err(|s| anyhow::anyhow!("write view-b failed: NTSTATUS {s:#x}"))?;
    disp_b
        .cleanup(caller_self, f_b.fh, 0)
        .map_err(|s| anyhow::anyhow!("cleanup view-b failed: NTSTATUS {s:#x}"))?;
    disp_b
        .close(caller_self, f_b.fh)
        .map_err(|s| anyhow::anyhow!("close view-b failed: NTSTATUS {s:#x}"))?;

    // 3. Job-launched cmd.exe /c child attribution
    let job_attribution = {
        #[cfg(windows)]
        {
            let _ = fake_job_hook;
            let launcher = WinJobLauncher::new(Arc::clone(&jobs));
            let spec = LaunchSpec {
                actor_id: ActorId::new("agent:win-job"),
                session_id: SessionId::new("job-run-1"),
                workdir: lower_dir.clone(),
                command: vec![
                    "cmd.exe".into(),
                    "/c".into(),
                    "ping -n 2 127.0.0.1 >nul".into(),
                ],
            };
            let child = launcher.spawn_monitored(&spec)?;
            let child_pid = child.pid();
            let resolved = probe.resolve("primary", child_pid, 0)?;

            let caller_job = WinCallerContext::new(child_pid);
            let jf = disp_primary
                .create(
                    caller_job,
                    r"\job_child.txt",
                    CreateDisposition::Create,
                    create_options::FILE_NON_DIRECTORY_FILE,
                    access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                    create_options::FILE_ATTRIBUTE_NORMAL,
                    share_mode::FILE_SHARE_ALL,
                )
                .map_err(|s| anyhow::anyhow!("job child create failed: NTSTATUS {s:#x}"))?;
            disp_primary
                .write(
                    caller_job,
                    jf.fh,
                    0,
                    b"written by Job-launched cmd.exe\n",
                    false,
                    false,
                )
                .map_err(|s| anyhow::anyhow!("job child write failed: NTSTATUS {s:#x}"))?;
            disp_primary
                .cleanup(caller_job, jf.fh, 0)
                .map_err(|s| anyhow::anyhow!("job child cleanup failed: NTSTATUS {s:#x}"))?;
            disp_primary
                .close(caller_job, jf.fh)
                .map_err(|s| anyhow::anyhow!("job child close failed: NTSTATUS {s:#x}"))?;

            let exit_code = child.wait()?;
            JobAttributionReport {
                launched_live_child: true,
                child_pid,
                exit_code: Some(exit_code),
                actor: resolved.actor_id.to_string(),
                session: resolved.session_id.to_string(),
                tool: resolved.tool.tool_name,
                exe_basename: resolved.tool.exe_basename,
                trust_level: format!("{:?}", resolved.trust_level),
                evidence: format!("{:?}", resolved.evidence),
            }
        }
        #[cfg(not(windows))]
        {
            let synthetic_pid = 42420u32;
            let synthetic_job = 0xCAFEusize;
            jobs.register(epochfs_win::attribution::WinJobRegistration {
                job_handle: synthetic_job,
                root_pid: synthetic_pid,
                actor_id: ActorId::new("agent:win-job"),
                session_id: SessionId::new("job-run-1"),
            });
            if let Some(fake) = fake_job_hook {
                fake.insert(
                    synthetic_pid,
                    FakeProcessEntry {
                        ppid: std::process::id(),
                        image_path: Some(PathBuf::from(r"C:\Windows\System32\cmd.exe")),
                        exe_name: Some("cmd.exe".into()),
                        job_handles: [synthetic_job].into_iter().collect(),
                    },
                );
            }
            let resolved = probe.resolve("primary", synthetic_pid, 0)?;
            let caller_job = WinCallerContext::new(synthetic_pid);
            let jf = disp_primary
                .create(
                    caller_job,
                    r"\job_child.txt",
                    CreateDisposition::Create,
                    create_options::FILE_NON_DIRECTORY_FILE,
                    access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                    create_options::FILE_ATTRIBUTE_NORMAL,
                    share_mode::FILE_SHARE_ALL,
                )
                .map_err(|s| anyhow::anyhow!("job create failed: NTSTATUS {s:#x}"))?;
            disp_primary
                .write(
                    caller_job,
                    jf.fh,
                    0,
                    b"written by synthetic job child\n",
                    false,
                    false,
                )
                .map_err(|s| anyhow::anyhow!("job write failed: NTSTATUS {s:#x}"))?;
            disp_primary
                .cleanup(caller_job, jf.fh, 0)
                .map_err(|s| anyhow::anyhow!("job cleanup failed: NTSTATUS {s:#x}"))?;
            disp_primary
                .close(caller_job, jf.fh)
                .map_err(|s| anyhow::anyhow!("job close failed: NTSTATUS {s:#x}"))?;
            jobs.unregister(synthetic_job);

            JobAttributionReport {
                launched_live_child: false,
                child_pid: synthetic_pid,
                exit_code: None,
                actor: resolved.actor_id.to_string(),
                session: resolved.session_id.to_string(),
                tool: resolved.tool.tool_name,
                exe_basename: resolved.tool.exe_basename,
                trust_level: format!("{:?}", resolved.trust_level),
                evidence: format!("{:?}", resolved.evidence),
            }
        }
    };

    // 4. Checkpoint + mutate + restore round-trip
    let cp = shared.create_checkpoint_live(
        "cp1",
        Some("day11-win-demo".into()),
        Some((ActorId::new("agent:a"), SessionId::new("s-a"))),
    )?;
    let f_mut = disp_a
        .create(
            caller_self,
            r"\src\hello.txt",
            CreateDisposition::Overwrite,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_ALL,
        )
        .map_err(|s| anyhow::anyhow!("overwrite failed: NTSTATUS {s:#x}"))?;
    disp_a
        .write(
            caller_self,
            f_mut.fh,
            0,
            b"mutated after cp1\n",
            false,
            false,
        )
        .map_err(|s| anyhow::anyhow!("mutate write failed: NTSTATUS {s:#x}"))?;
    disp_a
        .cleanup(caller_self, f_mut.fh, 0)
        .map_err(|s| anyhow::anyhow!("mutate cleanup failed: NTSTATUS {s:#x}"))?;
    disp_a
        .close(caller_self, f_mut.fh)
        .map_err(|s| anyhow::anyhow!("mutate close failed: NTSTATUS {s:#x}"))?;

    let content_before_restore = fs::read_to_string(lower_dir.join("src").join("hello.txt"))?;
    let restore_report = shared.restore_live(RestoreOptions {
        rev: "cp1".into(),
        paths: Vec::new(),
        force: false,
        is_rollback: false,
        actor_id: Some(ActorId::new("agent:a")),
        session_id: Some(SessionId::new("s-a")),
        tool: None,
        trust_level: None,
        evidence: None,
    })?;
    let content_after_restore = fs::read_to_string(lower_dir.join("src").join("hello.txt"))?;
    let checkpoint_restore = CheckpointRestoreReport {
        checkpoint_name: cp.name,
        checkpoint_seq: cp.seq,
        restore_audit_seq: restore_report.audit_seq,
        restored_files: restore_report.restored_files,
        content_before_restore,
        content_after_restore: content_after_restore.clone(),
        matches_expected: content_after_restore == "v2 from view-b\n",
    };

    // 5. Sharing-violation + delete-pending probe
    let h_share = disp_a
        .create(
            caller_self,
            r"\probe_lock.txt",
            CreateDisposition::Create,
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
            create_options::FILE_ATTRIBUTE_NORMAL,
            share_mode::FILE_SHARE_READ,
        )
        .map_err(|s| anyhow::anyhow!("create probe_lock failed: NTSTATUS {s:#x}"))?;
    let sharing_violation_status = disp_b
        .open(
            caller_self,
            r"\probe_lock.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_WRITE,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap_err();
    disp_a
        .close(caller_self, h_share.fh)
        .map_err(|s| anyhow::anyhow!("close h_share failed: NTSTATUS {s:#x}"))?;

    let h_del = disp_a
        .open(
            caller_self,
            r"\probe_lock.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ | access_mask::DELETE,
            share_mode::FILE_SHARE_ALL,
        )
        .map_err(|s| anyhow::anyhow!("reopen probe_lock failed: NTSTATUS {s:#x}"))?;
    disp_a
        .set_delete(h_del.fh, true)
        .map_err(|s| anyhow::anyhow!("set_delete failed: NTSTATUS {s:#x}"))?;
    let delete_pending_status = disp_b
        .open(
            caller_self,
            r"\probe_lock.txt",
            create_options::FILE_NON_DIRECTORY_FILE,
            access_mask::GENERIC_READ,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap_err();
    disp_a
        .cleanup(caller_self, h_del.fh, create_options::FSP_CLEANUP_DELETE)
        .map_err(|s| anyhow::anyhow!("cleanup delete failed: NTSTATUS {s:#x}"))?;
    disp_a
        .close(caller_self, h_del.fh)
        .map_err(|s| anyhow::anyhow!("close delete failed: NTSTATUS {s:#x}"))?;
    let deleted_after_last_close = !lower_dir.join("probe_lock.txt").exists();

    drop(disp_a);
    drop(disp_b);
    drop(disp_primary);
    shared.shutdown();

    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let events = db.query_history(&HistoryFilter {
        limit: 100,
        ..HistoryFilter::default()
    })?;
    let history: Vec<HistoryEntryReport> = events
        .into_iter()
        .map(|ev| HistoryEntryReport {
            seq: ev.seq,
            op: format!("{:?}", ev.op),
            rel_path: ev.rel_path.to_string(),
            before_blake3: ev.before_state.content_hash.map(|h| h.to_hex()),
            after_blake3: ev.after_state.content_hash.map(|h| h.to_hex()),
            actor: ev.actor_id.to_string(),
            session: ev.session_id.to_string(),
            tool: ev.tool.tool_name,
            trust: format!("{:?}", ev.trust_level),
            evidence: format!("{:?}", ev.evidence),
        })
        .collect();

    let host = WinFspSessionHost::new();
    let winfsp_installed = host.detected_dll().is_some();
    let winfsp_mount_status = match host.mount(&ViewMountSpec {
        view_id: "view-a".into(),
        lower_dir,
        mount_point: PathBuf::from("Z:"),
        default_actor: ActorId::new("agent:a"),
        default_session: SessionId::new("s-a"),
    }) {
        Ok(()) => "mounted".into(),
        Err(e) => e.to_string(),
    };

    let has_view_a = history
        .iter()
        .any(|h| h.actor == "agent:a" && h.session == "s-a" && h.trust == "L3");
    let has_view_b = history
        .iter()
        .any(|h| h.actor == "agent:b" && h.session == "s-b" && h.trust == "L3");
    let has_job_event = history
        .iter()
        .any(|h| h.actor == "agent:win-job" && h.session == "job-run-1" && h.trust == "L3");

    let probes = ProbesReport {
        sharing_violation_status,
        sharing_violation_matched: sharing_violation_status == ntstatus::STATUS_SHARING_VIOLATION,
        delete_pending_status,
        delete_pending_matched: delete_pending_status == ntstatus::STATUS_DELETE_PENDING,
        deleted_after_last_close,
        case_insensitive_view_b_read_ok,
    };

    let ok = has_view_a
        && has_view_b
        && has_job_event
        && checkpoint_restore.matches_expected
        && probes.sharing_violation_matched
        && probes.delete_pending_matched
        && probes.deleted_after_last_close
        && probes.case_insensitive_view_b_read_ok;

    Ok(DemoReport {
        ok,
        platform: current_platform(),
        root: root.display().to_string(),
        winfsp_installed,
        winfsp_mount_status,
        job_attribution,
        checkpoint_restore,
        probes,
        history,
    })
}

fn run_demo(root: &Path, out: &Path) -> Result<()> {
    let jobs = Arc::new(WinJobRegistry::new());
    #[cfg(windows)]
    let report = {
        let inspector = Arc::new(Win32ProcessInspector);
        run_demo_inner(root, inspector, jobs, None)?
    };
    #[cfg(not(windows))]
    let report = {
        let inspector = Arc::new(FakeProcessInspector::new());
        inspector.insert(
            std::process::id(),
            FakeProcessEntry {
                ppid: 1,
                image_path: Some(PathBuf::from("/usr/bin/epochfs-win")),
                exe_name: Some("epochfs-win".into()),
                job_handles: Default::default(),
            },
        );
        run_demo_inner(root, Arc::clone(&inspector), jobs, Some(&inspector))?
    };

    if let Some(parent) = out.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)?;
    fs::write(out, format!("{json}\n"))?;
    println!(
        "epochfs-win demo ok={} history_events={} out={}",
        report.ok,
        report.history.len(),
        out.display()
    );
    if !report.ok {
        anyhow::bail!("epochfs-win demo reported ok=false");
    }
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Selftest { json } => {
            let report = run_selftest()?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("selftest ok={} checks={}", report.ok, report.checks.len());
            }
            if !report.ok {
                anyhow::bail!("epochfs-win selftest failed");
            }
        }
        Cmd::Demo { root, out } => {
            run_demo(&root, &out)?;
        }
    }
    Ok(())
}
