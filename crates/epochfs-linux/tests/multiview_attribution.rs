//! End-to-end FUSE integration tests for multi-view
//! `SharedInterceptRuntime`, `daemon.sock` dynamic view lifecycle, and `L3`/`L2`/`L1` layered
//! caller attribution (`MountView`, `CgroupScope`, `ProcLineage`, `UntrackedUid`).

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EvidenceSource, OpKind, RelPath, SessionId, TrustLevel,
};
use epochfs_core::platform::LaunchSpec;
use epochfs_core::version::HistoryFilter;
use epochfs_core::wal_meta::{Journal, MetaDb};
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    DaemonRequest, DaemonResponse, build_multiview_probe, daemon_socket_path,
    parse_epochfs_mountinfo, query_daemon_views, run_mount_multiview_with_cache,
    send_daemon_request, unmount,
};
use epochfs_linux::proc_probe::{
    LaunchOptions, LinuxAttributionProbe, LinuxSessionLauncher, parse_proc_stat,
    systemd_user_usable,
};
use tempfile::TempDir;

/// Serializes multi-view FUSE + `LinuxSessionLauncher` tests inside this binary so
/// `PR_SET_CHILD_SUBREAPER` + `waitpid(-1, WNOHANG)` orphan reaping in `LinuxSessionLauncher`
/// cannot race with `std::process::Command` waits in sibling threads of the same process.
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

/// Checks whether `pid` has an Antigravity `language_server` process in its `/proc` PPID chain
/// (which is true when `cargo test` itself is executed inside Antigravity's agent runner).
fn process_has_antigravity_lineage(mut pid: u32) -> bool {
    let mut visited = HashSet::new();
    for _ in 0..64 {
        if pid <= 1 || !visited.insert(pid) {
            break;
        }
        let proc_dir = PathBuf::from(format!("/proc/{pid}"));
        let Ok(raw_stat) = fs::read_to_string(proc_dir.join("stat")) else {
            break;
        };
        let Some(stat) = parse_proc_stat(&raw_stat) else {
            break;
        };
        let exe_str = fs::read_link(proc_dir.join("exe"))
            .ok()
            .map(|p| p.to_string_lossy().into_owned());
        let exe_base = exe_str
            .as_deref()
            .and_then(|s| Path::new(s).file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if exe_base.starts_with("language_server")
            || stat.comm.starts_with("language_server")
            || exe_str
                .as_deref()
                .is_some_and(|p| p.contains(".antigravity-server"))
        {
            return true;
        }
        pid = stat.ppid;
    }
    false
}

struct MultiviewTestEnv {
    root: TempDir,
    lower: PathBuf,
    mnt_main: PathBuf,
    state_dir: PathBuf,
    runtime_dir: PathBuf,
    probe: Arc<LinuxAttributionProbe>,
    daemon_thread: Option<JoinHandle<epochfs_core::model::Result<()>>>,
}

impl MultiviewTestEnv {
    fn start(ws_id: &str, coalesce_window: Duration, seed_files: &[(&str, &[u8])]) -> Self {
        Self::start_with_ttl(ws_id, coalesce_window, seed_files, Duration::ZERO)
    }

    fn start_with_ttl(
        ws_id: &str,
        coalesce_window: Duration,
        seed_files: &[(&str, &[u8])],
        ttl: Duration,
    ) -> Self {
        let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("create tempdir on ext4");
        let lower = root.path().join("lower");
        let mnt_main = root.path().join("mnt_main");
        let state_dir = root.path().join("state");
        let runtime_dir = root.path().join("runtime");
        let ready_file = root.path().join("ready");

        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt_main).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&runtime_dir).unwrap();

        for (rel, bytes) in seed_files {
            let p = lower.join(rel);
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(&p, bytes).unwrap();
        }

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();

        let (probe, callbacks) =
            build_multiview_probe(&mnt_main, Some(runtime_dir.clone()), None).unwrap();

        let lower_bg = lower.clone();
        let mnt_bg = mnt_main.clone();
        let state_bg = state_dir.clone();
        let ready_bg = ready_file.clone();
        let ws_id_owned = ws_id.to_string();
        let probe_bg = Arc::clone(&probe);

        let handle = thread::spawn(move || {
            run_mount_multiview_with_cache(
                &lower_bg,
                &mnt_bg,
                &ws_id_owned,
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id: BranchId::new("main"),
                    coalesce_window,
                },
                probe_bg,
                callbacks,
                epochfs_core::model::ConflictMode::Sidecar,
                true,
                ttl,
            )
        });

        let start = Instant::now();
        while !ready_file.exists() {
            if handle.is_finished() {
                let res = handle.join().expect("daemon thread panicked");
                panic!("multiview daemon exited before ready_file: {res:?}");
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "timed out waiting for ready_file at {}",
                ready_file.display()
            );
            thread::sleep(Duration::from_millis(15));
        }

        let canon_main = fs::canonicalize(&mnt_main).unwrap();
        Self {
            root,
            lower: fs::canonicalize(&lower).unwrap(),
            mnt_main: canon_main,
            state_dir: fs::canonicalize(&state_dir).unwrap(),
            runtime_dir,
            probe,
            daemon_thread: Some(handle),
        }
    }

    fn create_isolated_view(
        &self,
        view_id: &str,
        dir_name: &str,
        actor: &str,
        session: &str,
    ) -> PathBuf {
        let mnt_path = self.root.path().join(dir_name);
        let resp = send_daemon_request(
            &self.state_dir,
            &DaemonRequest::CreateView {
                view_id: Some(view_id.to_string()),
                mountpoint: mnt_path,
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
            },
        )
        .expect("send CreateView request");
        match resp {
            DaemonResponse::ViewCreated { view } => {
                assert_eq!(view.view_id, view_id);
                assert!(!view.is_primary);
                assert_eq!(view.actor_id.as_str(), actor);
                assert_eq!(view.session_id.as_str(), session);
                assert_eq!(view.trust_level, TrustLevel::L3);
                view.mountpoint
            }
            other => panic!("expected ViewCreated for {view_id}, got {other:?}"),
        }
    }

    fn shutdown(&mut self) {
        if let Some(handle) = self.daemon_thread.take() {
            unmount(&self.mnt_main).expect("unmount primary view");
            handle
                .join()
                .expect("daemon thread panicked")
                .expect("run_mount_multiview returned error");
        }
    }
}

impl Drop for MultiviewTestEnv {
    fn drop(&mut self) {
        if let Some(handle) = self.daemon_thread.take() {
            let _ = unmount(&self.mnt_main);
            let _ = handle.join();
        }
    }
}

#[test]
fn test1_multiview_same_pid_l3_isolation_coalescer_flush_and_shared_router() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test1_multiview_same_pid_l3_isolation_coalescer_flush_and_shared_router: FUSE unavailable"
        );
        return;
    }

    // Use a 10-second coalescing window so timer expiry CANNOT mask cross-session coalescer bugs:
    // interleaved accesses across views MUST flush immediately without waiting for the timer.
    let mut env = MultiviewTestEnv::start(
        "mv-t1",
        Duration::from_secs(10),
        &[
            ("shared.rs", b"// baseline\n"),
            ("self_shared.rs", b"// self-baseline\n"),
            ("notes.md", b"# baseline\n"),
        ],
    );

    let mnt_agy_a =
        env.create_isolated_view("agy-view-a", "mnt_agy_a", "agent:antigravity", "agy-s1");
    let mnt_agy_b =
        env.create_isolated_view("agy-view-b", "mnt_agy_b", "agent:antigravity", "agy-s2");

    // Step 1a: Current test thread itself (`SYS_gettid` in Linux FUSE `fuse_in_header.pid`)
    // interleaves writes on `self_shared.rs` across `mnt_agy_a` and `mnt_agy_b`, proving
    // identical caller PID/TID splits into L3 `agy-s1` and `agy-s2`.
    let test_pid = std::process::id();
    // SAFETY: `SYS_gettid` takes no arguments and always succeeds on Linux.
    let caller_tid = unsafe { libc::syscall(libc::SYS_gettid) as u32 };
    fs::write(
        mnt_agy_a.join("self_shared.rs"),
        b"pub fn step() -> u32 { 1 }\n",
    )
    .unwrap();
    fs::write(
        mnt_agy_b.join("self_shared.rs"),
        b"pub fn step() -> u32 { 2 }\n",
    )
    .unwrap();
    // Reading from `mnt_agy_a` triggers `on_external_access` to flush `agy-s2`'s buffered write immediately.
    assert_eq!(
        fs::read(mnt_agy_a.join("self_shared.rs")).unwrap(),
        b"pub fn step() -> u32 { 2 }\n"
    );

    // Step 1b: Single OS process (100% identical PID!) interleaves writes across `mnt_agy_a/shared.rs`,
    // `mnt_agy_b/shared.rs`, and `mnt_main/notes.md`.
    // Note: If `cargo test` is executed inside Antigravity's own `language_server` process tree and
    // `systemd --user` is available, we run this single-PID actor in a transient `.service` unit
    // (`ppid` = `systemd --user`, outside `language_server` and outside any `.scope` unit) so its
    // untracked write to `mnt_main/notes.md` resolves as a genuine local user (`L1` `UntrackedUid`).
    let writer_pid: u32 = if process_has_antigravity_lineage(test_pid) && systemd_user_usable() {
        let py_script = r##"
import os, sys
mnt_a, mnt_b, mnt_main = sys.argv[1], sys.argv[2], sys.argv[3]
with open(os.path.join(mnt_a, "shared.rs"), "wb") as f:
    f.write(b"// v1 from agy-s1\n")
with open(os.path.join(mnt_b, "shared.rs"), "wb") as f:
    f.write(b"// v2 from agy-s2\n")
with open(os.path.join(mnt_a, "shared.rs"), "wb") as f:
    f.write(b"// v3 from agy-s1\n")
with open(os.path.join(mnt_main, "shared.rs"), "rb") as f:
    data = f.read()
assert data == b"// v3 from agy-s1\n", f"unexpected shared.rs content: {data!r}"
with open(os.path.join(mnt_main, "notes.md"), "wb") as f:
    f.write(b"# local human note\n")
with open(os.path.join(mnt_a, "notes.md"), "rb") as f:
    assert f.read() == b"# local human note\n"
print(os.getpid())
"##;
        let out = Command::new("systemd-run")
            .args([
                "--user",
                "--wait",
                "--pipe",
                "--collect",
                "--quiet",
                "--",
                "python3",
                "-c",
                py_script,
            ])
            .arg(&mnt_agy_a)
            .arg(&mnt_agy_b)
            .arg(&env.mnt_main)
            .output()
            .expect("spawn untracked single-PID multi-view writer");
        assert!(
            out.status.success(),
            "single-PID writer failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse::<u32>()
            .expect("parse writer PID")
    } else {
        fs::write(mnt_agy_a.join("shared.rs"), b"// v1 from agy-s1\n").unwrap();
        fs::write(mnt_agy_b.join("shared.rs"), b"// v2 from agy-s2\n").unwrap();
        fs::write(mnt_agy_a.join("shared.rs"), b"// v3 from agy-s1\n").unwrap();
        assert_eq!(
            fs::read(env.mnt_main.join("shared.rs")).unwrap(),
            b"// v3 from agy-s1\n"
        );
        fs::write(env.mnt_main.join("notes.md"), b"# local human note\n").unwrap();
        assert_eq!(
            fs::read(mnt_agy_a.join("notes.md")).unwrap(),
            b"# local human note\n"
        );
        caller_tid
    };

    // Verify WHILE STILL MOUNTED (well before the 10s coalescer timer expires!) that cross-view
    // accesses immediately flushed every buffered Write event without cross-session folding!
    {
        let live_db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();

        let mut self_events: Vec<_> = live_db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("self_shared.rs").unwrap()),
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap()
            .into_iter()
            .filter(|e| e.op == OpKind::Write)
            .collect();
        self_events.sort_by_key(|e| e.seq);
        assert_eq!(
            self_events.len(),
            2,
            "expected 2 separate Write events for self_shared.rs while mounted, got {self_events:?}"
        );
        assert_eq!(self_events[0].tool.pid, caller_tid);
        assert_eq!(self_events[1].tool.pid, caller_tid);
        assert_eq!(self_events[0].session_id.as_str(), "agy-s1");
        assert_eq!(self_events[1].session_id.as_str(), "agy-s2");
        assert_eq!(self_events[0].trust_level, TrustLevel::L3);
        assert_eq!(self_events[1].trust_level, TrustLevel::L3);
        assert_eq!(self_events[0].evidence, EvidenceSource::MountView);
        assert_eq!(self_events[1].evidence, EvidenceSource::MountView);
        assert!(self_events[0].inode_id.0 >= 2);
        assert_eq!(
            self_events[0].inode_id, self_events[1].inode_id,
            "modifications to self_shared.rs across views must share the exact same logical InodeId"
        );

        let mut shared_writes: Vec<_> = live_db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("shared.rs").unwrap()),
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap()
            .into_iter()
            .filter(|e| e.op == OpKind::Write)
            .collect();
        shared_writes.sort_by_key(|e| e.seq);
        assert_eq!(
            shared_writes.len(),
            3,
            "interleaved cross-view writes on shared.rs must flush immediately without merging: {shared_writes:?}"
        );

        let shared_ino = shared_writes[0].inode_id;
        assert!(shared_ino.0 >= 2);
        let expected_shared = [
            ("agy-s1", &b"// v1 from agy-s1\n"[..]),
            ("agy-s2", &b"// v2 from agy-s2\n"[..]),
            ("agy-s1", &b"// v3 from agy-s1\n"[..]),
        ];
        for (ev, (expected_sess, expected_bytes)) in shared_writes.iter().zip(expected_shared) {
            assert_eq!(
                ev.inode_id, shared_ino,
                "mnt_agy_a and mnt_agy_b modifying shared.rs must record identical logical InodeId"
            );
            assert_eq!(ev.tool.pid, writer_pid);
            assert_eq!(ev.actor_id.as_str(), "agent:antigravity");
            assert_eq!(ev.session_id.as_str(), expected_sess);
            assert_eq!(ev.trust_level, TrustLevel::L3);
            assert_eq!(ev.evidence, EvidenceSource::MountView);
            assert_eq!(ev.meta.coalesced_count, 1);
            assert_eq!(
                ev.after_state.content_hash,
                Some(ContentHash::of(expected_bytes))
            );
        }

        let notes_writes: Vec<_> = live_db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("notes.md").unwrap()),
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap()
            .into_iter()
            .filter(|e| e.op == OpKind::Write)
            .collect();
        assert_eq!(
            notes_writes.len(),
            1,
            "expected 1 Write on notes.md: {notes_writes:?}"
        );
        let note_ev = &notes_writes[0];
        assert_eq!(
            note_ev.tool.pid, writer_pid,
            "mnt_main/notes.md writer PID must match mnt_agy_a and mnt_agy_b writer PID"
        );
        assert_eq!(note_ev.actor_id.as_str(), "user:local");
        assert_eq!(note_ev.session_id.as_str(), "local");
        assert_eq!(note_ev.trust_level, TrustLevel::L1);
        assert_eq!(note_ev.evidence, EvidenceSource::UntrackedUid);
        assert_eq!(
            note_ev.after_state.content_hash,
            Some(ContentHash::of(b"# local human note\n"))
        );

        // Distinct files created across separate views (`a.txt` vs `b.txt`) must never collide on `inode_id`!
        {
            let mut fa = File::create(mnt_agy_a.join("a.txt")).unwrap();
            fa.write_all(b"distinct-a\n").unwrap();
            fa.sync_all().unwrap();
            let mut fb = File::create(mnt_agy_b.join("b.txt")).unwrap();
            fb.write_all(b"distinct-b\n").unwrap();
            fb.sync_all().unwrap();
        }
        let ev_a = live_db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("a.txt").unwrap()),
                limit: 5,
                ..HistoryFilter::default()
            })
            .unwrap();
        let ev_b = live_db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("b.txt").unwrap()),
                limit: 5,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert!(!ev_a.is_empty() && !ev_b.is_empty());
        let distinct_inodes = [
            shared_ino,
            self_events[0].inode_id,
            note_ev.inode_id,
            ev_a[0].inode_id,
            ev_b[0].inode_id,
        ];
        let unique_inodes: HashSet<_> = distinct_inodes.iter().copied().collect();
        assert_eq!(
            unique_inodes.len(),
            distinct_inodes.len(),
            "distinct workspace files across views must receive strictly distinct logical InodeIds: {distinct_inodes:?}"
        );
    }

    // Step 1c: Modify `.epochfsignore` through `mnt_agy_a` and immediately verify `mnt_agy_b`
    // and `mnt_main` enforce the updated bypass rules via the shared `RwLock<PathRouter>`!
    fs::write(
        mnt_agy_a.join(".epochfsignore"),
        b"gen_cache/**\n*.ephtmp\n",
    )
    .unwrap();
    fs::create_dir_all(mnt_agy_b.join("gen_cache")).unwrap();
    let ignored_b = b"bypassed-from-agy-b";
    let ignored_main = b"bypassed-from-main";
    let ignored_glob = b"bypassed-ephtmp-glob";
    fs::write(mnt_agy_b.join("gen_cache/out_b.bin"), ignored_b).unwrap();
    fs::write(env.mnt_main.join("gen_cache/out_main.bin"), ignored_main).unwrap();
    fs::write(env.mnt_main.join("scratch.ephtmp"), ignored_glob).unwrap();

    assert_eq!(
        fs::read(env.lower.join("gen_cache/out_b.bin")).unwrap(),
        ignored_b
    );
    assert_eq!(
        fs::read(env.lower.join("gen_cache/out_main.bin")).unwrap(),
        ignored_main
    );

    env.shutdown();

    let cas = CasStore::open(&env.state_dir, CasConfig::default()).unwrap();
    assert!(!cas.contains(&ContentHash::of(ignored_b)));
    assert!(!cas.contains(&ContentHash::of(ignored_main)));
    assert!(!cas.contains(&ContentHash::of(ignored_glob)));

    let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();
    let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
    assert!(
        tree.iter().any(|e| e.rel_path.as_str() == ".epochfsignore"),
        ".epochfsignore itself must remain tracked"
    );
    assert!(
        !tree.iter().any(|e| {
            e.rel_path.as_str().starts_with("gen_cache") || e.rel_path.as_str() == "scratch.ephtmp"
        }),
        "reloaded .epochfsignore paths must be excluded from tree_entries: {tree:?}"
    );

    let all_events = db
        .query_history(&HistoryFilter {
            limit: 100,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert!(
        all_events.iter().any(|e| {
            e.op == OpKind::BypassWrite
                && e.rel_path.as_str() == "gen_cache"
                && e.session_id.as_str() == "agy-s2"
                && e.trust_level == TrustLevel::L3
                && e.evidence == EvidenceSource::MountView
        }),
        "expected BypassWrite on gen_cache attributed to agy-s2: {all_events:?}"
    );
    assert!(
        all_events
            .iter()
            .any(|e| e.op == OpKind::BypassWrite && e.rel_path.as_str() == "scratch.ephtmp"),
        "expected BypassWrite on scratch.ephtmp from mnt_main: {all_events:?}"
    );
}

#[test]
fn test2_launcher_cgroup_scope_l3_attribution_and_env_clear_resilience() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test2_launcher_cgroup_scope_l3_attribution_and_env_clear_resilience: FUSE unavailable"
        );
        return;
    }
    if !systemd_user_usable() {
        eprintln!(
            "skipping test2_launcher_cgroup_scope_l3_attribution_and_env_clear_resilience: systemd --user unavailable"
        );
        return;
    }

    let mut env = MultiviewTestEnv::start("mv-t2", Duration::from_millis(50), &[]);

    // Compile static binary (`fixtures/static_patcher.c`) and prepare a git patch outside `mnt_main`.
    let patcher_src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/static_patcher.c");
    let patcher_bin = env.root.path().join("static_patcher");
    let cc = Command::new("gcc")
        .args(["-std=c11", "-static", "-O2", "-Wall", "-Wextra", "-o"])
        .arg(&patcher_bin)
        .arg(&patcher_src)
        .output()
        .expect("invoke gcc -static");
    assert!(
        cc.status.success(),
        "gcc -static failed: {}",
        String::from_utf8_lossy(&cc.stderr)
    );

    let patch_file = env.root.path().join("create_from_git.patch");
    fs::write(
        &patch_file,
        b"diff --git a/from_git.txt b/from_git.txt\n\
new file mode 100644\n\
--- /dev/null\n\
+++ b/from_git.txt\n\
@@ -0,0 +1 @@\n\
+applied-via-git-in-cgroup\n",
    )
    .unwrap();

    let env_cleared_src = env.root.path().join("dd_seed.bin");
    fs::write(&env_cleared_src, b"env-i-dd-payload").unwrap();

    // Launch `sh -c` chain inside cgroup v2 scope (`allow_cgroup: true`, isolated `runtime_dir`):
    // 1) `git init` + `git apply` (writes `from_git.txt` directly from `git` binary),
    // 2) `python3 -c` (writes `from_py.txt` from `python3`),
    // 3) `env -i /usr/bin/dd` (clears ALL env vars incl. `EPOCHFS_SESSION_TOKEN`, writes `from_dd.bin`),
    // 4) `env -i <static_patcher>` (clears ALL env vars + static binary, writes `from_static.txt`).
    let chain_cmd = format!(
        "git -c init.defaultBranch=main init -q && \
         git apply '{}' && \
         python3 -c \"open('from_py.txt', 'w').write('written-by-python3\\n')\" && \
         env -i /usr/bin/dd if='{}' of=from_dd.bin bs=16 count=1 status=none && \
         env -i '{}' from_static.txt static-cgroup-payload --chunks 2 --fsync && :",
        patch_file.display(),
        env_cleared_src.display(),
        patcher_bin.display(),
    );

    let rc = LinuxSessionLauncher::new()
        .run_with_options(&LaunchOptions {
            spec: LaunchSpec {
                actor_id: ActorId::new("agent:codex"),
                session_id: SessionId::new("codex-cg-s1"),
                workdir: env.mnt_main.clone(),
                command: vec!["sh".to_string(), "-c".to_string(), chain_cmd],
            },
            allow_cgroup: true,
            runtime_dir: Some(env.runtime_dir.clone()),
        })
        .expect("run cgroup controlled session");
    assert_eq!(rc, 0);

    assert_eq!(
        fs::read(env.mnt_main.join("from_git.txt")).unwrap(),
        b"applied-via-git-in-cgroup\n"
    );
    assert_eq!(
        fs::read(env.mnt_main.join("from_py.txt")).unwrap(),
        b"written-by-python3\n"
    );
    assert_eq!(
        fs::read(env.mnt_main.join("from_dd.bin")).unwrap(),
        b"env-i-dd-payload"
    );
    assert_eq!(
        fs::read(env.mnt_main.join("from_static.txt")).unwrap(),
        b"static-cgroup-payload"
    );

    env.shutdown();

    let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();

    for (rel, expected_tool_prefix) in [
        ("from_git.txt", "git"),
        ("from_py.txt", "python3"),
        ("from_dd.bin", "dd"),
        ("from_static.txt", "static_patcher"),
    ] {
        let events = db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new(rel).unwrap()),
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert!(
            !events.is_empty(),
            "expected captured events for {rel}, got empty"
        );
        for ev in &events {
            assert_eq!(
                ev.actor_id.as_str(),
                "agent:codex",
                "unexpected actor on {rel}: {ev:?}"
            );
            assert_eq!(
                ev.session_id.as_str(),
                "codex-cg-s1",
                "unexpected session on {rel}: {ev:?}"
            );
            assert_eq!(
                ev.trust_level,
                TrustLevel::L3,
                "expected L3 CgroupScope on {rel} (even under env -i): {ev:?}"
            );
            assert_eq!(
                ev.evidence,
                EvidenceSource::CgroupScope,
                "expected CgroupScope evidence on {rel}: {ev:?}"
            );
            assert_eq!(
                ev.tool.tool_name, expected_tool_prefix,
                "unexpected tool_name on {rel}: {ev:?}"
            );
        }
    }
}

#[test]
fn test3_launcher_no_cgroup_subreaper_proc_lineage_l2_and_single_nonzero_exit() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test3_launcher_no_cgroup_subreaper_proc_lineage_l2_and_single_nonzero_exit: FUSE unavailable"
        );
        return;
    }

    let mut env = MultiviewTestEnv::start("mv-t3", Duration::from_millis(50), &[]);

    // Part A: Multi-layer nested `sh -c "sh -c 'python3 -c ...'"` with `allow_cgroup: false`.
    // Trailing `&& :` prevents shell tail-exec optimization so all 3 levels exist in `/proc`.
    let nested_rc = LinuxSessionLauncher::new()
        .run_with_options(&LaunchOptions {
            spec: LaunchSpec {
                actor_id: ActorId::new("agent:claude"),
                session_id: SessionId::new("claude-sub-s1"),
                workdir: env.mnt_main.clone(),
                command: vec![
                    "sh".to_string(),
                    "-c".to_string(),
                    "sh -c 'python3 -c \"open(\\\"nested_lineage.txt\\\", \\\"w\\\").write(\\\"nested-l2-ok\\\\n\\\")\" && :' && :"
                        .to_string(),
                ],
            },
            allow_cgroup: false,
            runtime_dir: Some(env.runtime_dir.clone()),
        })
        .expect("run nested --no-cgroup session");
    assert_eq!(nested_rc, 0);
    assert_eq!(
        fs::read(env.mnt_main.join("nested_lineage.txt")).unwrap(),
        b"nested-l2-ok\n"
    );

    // Part B: Non-zero exit (`exit 37`) MUST execute `<cmd>` strictly ONCE and return `37` verbatim.
    let nonzero_rc = LinuxSessionLauncher::new()
        .run_with_options(&LaunchOptions {
            spec: LaunchSpec {
                actor_id: ActorId::new("agent:claude"),
                session_id: SessionId::new("claude-sub-nz37"),
                workdir: env.mnt_main.clone(),
                command: vec![
                    "sh".to_string(),
                    "-c".to_string(),
                    "sh -c 'printf \"run-once\\n\" >> nonzero_37.log && exit 37' && :".to_string(),
                ],
            },
            allow_cgroup: false,
            runtime_dir: Some(env.runtime_dir.clone()),
        })
        .expect("run non-zero exit session");
    assert_eq!(nonzero_rc, 37, "expected exact exit code 37");
    let log_content = fs::read_to_string(env.mnt_main.join("nonzero_37.log")).unwrap();
    assert_eq!(
        log_content.lines().count(),
        1,
        "non-zero command must execute strictly once, got: {log_content:?}"
    );
    assert_eq!(log_content, "run-once\n");

    env.shutdown();

    let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();

    let nested_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("nested_lineage.txt").unwrap()),
            limit: 20,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert!(!nested_events.is_empty());
    for ev in &nested_events {
        assert_eq!(ev.actor_id.as_str(), "agent:claude");
        assert_eq!(ev.session_id.as_str(), "claude-sub-s1");
        assert_eq!(ev.trust_level, TrustLevel::L2);
        assert_eq!(ev.evidence, EvidenceSource::ProcLineage);
        assert_eq!(ev.tool.tool_name, "python3");
    }

    let nz_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("nonzero_37.log").unwrap()),
            limit: 20,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert_eq!(nz_events.len(), 1);
    assert_eq!(nz_events[0].actor_id.as_str(), "agent:claude");
    assert_eq!(nz_events[0].session_id.as_str(), "claude-sub-nz37");
    assert_eq!(nz_events[0].trust_level, TrustLevel::L2);
    assert_eq!(nz_events[0].evidence, EvidenceSource::ProcLineage);
    assert_eq!(
        nz_events[0].after_state.content_hash,
        Some(ContentHash::of(b"run-once\n"))
    );
}

#[test]
fn test4_shared_mount_language_server_honest_l2_degradation_boundary() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test4_shared_mount_language_server_honest_l2_degradation_boundary: FUSE unavailable"
        );
        return;
    }

    let mut env = MultiviewTestEnv::start("mv-t4", Duration::from_millis(50), &[]);

    // Copy `/bin/sh` to `<tmp>/language_server_2_36` and also provide `<tmp>/bin/python3` wrapper
    // or copy `/usr/bin/python3`? Wait: check how real `/usr/bin/python3` behaves vs symlink:
    // Let's copy `/bin/sh` as `language_server_2_36` and run it directly without `epochfs run`
    // and without an isolated mount view!
    let fake_ls = env.root.path().join("language_server_2_36");
    fs::copy("/bin/sh", &fake_ls).expect("copy /bin/sh to language_server_2_36");
    fs::set_permissions(&fake_ls, fs::Permissions::from_mode(0o755)).unwrap();

    let direct_path = env.mnt_main.join("direct.txt");
    let sub_path = env.mnt_main.join("sub.txt");

    // Trailing `&& :` ensures `language_server_2_36` forks `python3` rather than `exec`-replacing itself.
    let out = Command::new(&fake_ls)
        .arg("-c")
        .arg(
            "printf 'direct-by-ls\\n' > \"$1\" && \
             python3 -c 'import sys; open(sys.argv[1], \"w\").write(\"sub-by-py\\n\")' \"$2\" && :",
        )
        .arg("language_server_2_36")
        .arg(&direct_path)
        .arg(&sub_path)
        .output()
        .expect("execute language_server_2_36");
    assert!(
        out.status.success(),
        "language_server_2_36 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    assert_eq!(fs::read(&direct_path).unwrap(), b"direct-by-ls\n");
    assert_eq!(fs::read(&sub_path).unwrap(), b"sub-by-py\n");

    env.shutdown();

    let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();

    let direct_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("direct.txt").unwrap()),
            limit: 20,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert_eq!(
        direct_events.len(),
        1,
        "expected 1 event on direct.txt: {direct_events:?}"
    );
    let direct_ev = &direct_events[0];
    assert_eq!(direct_ev.actor_id.as_str(), "agent:antigravity");
    assert_eq!(direct_ev.session_id.as_str(), "antigravity-shared");
    assert_eq!(direct_ev.trust_level, TrustLevel::L2);
    assert_eq!(direct_ev.evidence, EvidenceSource::ProcLineage);
    assert_eq!(direct_ev.tool.tool_name, "antigravity-builtin");
    assert_eq!(direct_ev.tool.exe_basename, "language_server_2_36");

    let sub_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("sub.txt").unwrap()),
            limit: 20,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert_eq!(
        sub_events.len(),
        1,
        "expected 1 event on sub.txt: {sub_events:?}"
    );
    let sub_ev = &sub_events[0];
    assert_eq!(sub_ev.actor_id.as_str(), "agent:antigravity");
    assert_eq!(
        sub_ev.session_id.as_str(),
        "antigravity-shared",
        "shared mount must NEVER fabricate synthetic per-task session IDs"
    );
    assert_eq!(sub_ev.trust_level, TrustLevel::L2);
    assert_eq!(sub_ev.evidence, EvidenceSource::ProcLineage);
    assert_eq!(
        sub_ev.tool.tool_name, "python3",
        "expected normalized python3 tool_name on sub.txt, got {}",
        sub_ev.tool.tool_name
    );
    assert_eq!(
        sub_ev.tool.ppid, direct_ev.tool.pid,
        "python3 child PPID must equal language_server_2_36 PID"
    );
}

#[test]
fn test5_dynamic_view_lifecycle_remove_view_and_zero_leak_cleanup() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test5_dynamic_view_lifecycle_remove_view_and_zero_leak_cleanup: FUSE unavailable"
        );
        return;
    }

    let mut env = MultiviewTestEnv::start(
        "mv-t5",
        Duration::from_millis(50),
        &[("seed.txt", b"initial\n")],
    );

    let mnt_agy_a = env.create_isolated_view("agy-a", "mnt_agy_a", "agent:antigravity", "agy-s1");
    let mnt_agy_b = env.create_isolated_view("agy-b", "mnt_agy_b", "agent:antigravity", "agy-s2");

    assert!(is_fuse_mounted(&env.mnt_main));
    assert!(is_fuse_mounted(&mnt_agy_a));
    assert!(is_fuse_mounted(&mnt_agy_b));

    // 1) Verify `ListViews` returns all 3 active views (`primary`, `agy-a`, `agy-b`), and that
    // the shared `"primary"` view reports its registered default `user:local` / `local` / `L1`
    // (never polluted by the mount daemon's own parent process lineage or cgroup scope).
    let views = match send_daemon_request(&env.state_dir, &DaemonRequest::ListViews).unwrap() {
        DaemonResponse::Views { views } => views,
        other => panic!("expected DaemonResponse::Views, got {other:?}"),
    };
    assert_eq!(views.len(), 3);
    let primary_view = views
        .iter()
        .find(|v| v.view_id == "primary")
        .expect("primary view present in ListViews");
    assert!(primary_view.is_primary);
    assert_eq!(primary_view.actor_id.as_str(), "user:local");
    assert_eq!(primary_view.session_id.as_str(), "local");
    assert_eq!(primary_view.trust_level, TrustLevel::L1);
    assert!(views.iter().any(|v| v.view_id == "agy-a" && !v.is_primary));
    assert!(views.iter().any(|v| v.view_id == "agy-b" && !v.is_primary));
    assert_eq!(env.probe.list_views().len(), 3);

    // 2) Attempting `RemoveView("primary")` (or by primary mountpoint) must return an explicit Error.
    match send_daemon_request(
        &env.state_dir,
        &DaemonRequest::RemoveView {
            target: "primary".to_string(),
        },
    )
    .unwrap()
    {
        DaemonResponse::Error { message } => {
            assert!(
                message.contains("primary"),
                "expected clear error mentioning primary view, got: {message}"
            );
        }
        other => panic!("expected Error when removing primary view, got {other:?}"),
    }
    assert!(is_fuse_mounted(&env.mnt_main));
    assert_eq!(query_daemon_views(&env.state_dir).unwrap().len(), 3);

    // 3) Remove `mnt_agy_a` via `RemoveView`; verify `mnt_agy_b` and `mnt_main` continue R/W cleanly.
    match send_daemon_request(
        &env.state_dir,
        &DaemonRequest::RemoveView {
            target: mnt_agy_a.display().to_string(),
        },
    )
    .unwrap()
    {
        DaemonResponse::ViewRemoved {
            view_id,
            mountpoint,
        } => {
            assert_eq!(view_id, "agy-a");
            assert_eq!(mountpoint, mnt_agy_a);
        }
        other => panic!("expected ViewRemoved for agy-a, got {other:?}"),
    }
    assert!(
        !is_fuse_mounted(&mnt_agy_a),
        "mnt_agy_a must be unmounted after RemoveView"
    );
    assert!(env.probe.get_view("agy-a").is_none());

    let remaining_views = query_daemon_views(&env.state_dir).unwrap();
    assert_eq!(remaining_views.len(), 2);
    assert!(remaining_views.iter().any(|v| v.view_id == "primary"));
    assert!(remaining_views.iter().any(|v| v.view_id == "agy-b"));

    let mut fb = File::create(mnt_agy_b.join("after_a_removed.txt")).unwrap();
    fb.write_all(b"written-via-b-after-remove\n").unwrap();
    fb.sync_all().unwrap();
    drop(fb);
    assert_eq!(
        fs::read(env.mnt_main.join("after_a_removed.txt")).unwrap(),
        b"written-via-b-after-remove\n"
    );

    let mut fm = File::create(env.mnt_main.join("from_main_live.txt")).unwrap();
    fm.write_all(b"written-via-main-live\n").unwrap();
    fm.sync_all().unwrap();
    drop(fm);
    assert_eq!(
        fs::read(mnt_agy_b.join("from_main_live.txt")).unwrap(),
        b"written-via-main-live\n"
    );

    // 4) Unmounting primary `mnt_main` must automatically cascade-unmount `mnt_agy_b` and delete `daemon.sock`!
    let sock_path = daemon_socket_path(&env.state_dir);
    assert!(fs::symlink_metadata(&sock_path).is_ok());

    env.shutdown();

    assert!(
        !is_fuse_mounted(&env.mnt_main),
        "primary mount mnt_main must be unmounted"
    );
    assert!(
        !is_fuse_mounted(&mnt_agy_b),
        "secondary mount mnt_agy_b must be cascade-unmounted on primary exit"
    );
    assert!(
        fs::symlink_metadata(&sock_path).is_err(),
        "daemon.sock must be removed on primary exit"
    );
    assert!(query_daemon_views(&env.state_dir).is_none());
    assert!(
        env.probe.get_view("agy-b").is_none(),
        "probe callback must unregister agy-b on cascade teardown"
    );

    let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();
    let mut b_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("after_a_removed.txt").unwrap()),
            limit: 10,
            ..HistoryFilter::default()
        })
        .unwrap();
    // The kernel releases handles asynchronously, so the read through `mnt_main` may still see the
    // writer as active and be logged as a concurrent `Read`.
    b_events.retain(|e| e.op != OpKind::Read);
    assert_eq!(b_events.len(), 1);
    assert_eq!(b_events[0].actor_id.as_str(), "agent:antigravity");
    assert_eq!(b_events[0].session_id.as_str(), "agy-s2");
    assert_eq!(b_events[0].trust_level, TrustLevel::L3);
    assert_eq!(b_events[0].evidence, EvidenceSource::MountView);
}

#[test]
fn test6_busy_secondary_view_remove_rejects_without_deadlock_preserves_l3_and_removes_after_close()
{
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test6_busy_secondary_view_remove_rejects_without_deadlock_preserves_l3_and_removes_after_close: FUSE unavailable"
        );
        return;
    }

    let mut env = MultiviewTestEnv::start(
        "mv-t6",
        Duration::from_millis(50),
        &[("held.txt", b"initial\n")],
    );

    let mnt_agy_a = env.create_isolated_view("agy-a", "mnt_agy_a", "agent:antigravity", "agy-s1");

    // Hold an open file handle inside `mnt_agy_a` so `fusermount3 -u` reports busy.
    let held_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt_agy_a.join("held.txt"))
        .expect("open held.txt inside mnt_agy_a");

    // 1) Sending `RemoveView` while busy must return `DaemonResponse::Error` immediately without blocking!
    let t_rm = Instant::now();
    match send_daemon_request(
        &env.state_dir,
        &DaemonRequest::RemoveView {
            target: mnt_agy_a.display().to_string(),
        },
    )
    .expect("send RemoveView on busy view")
    {
        DaemonResponse::Error { message } => {
            assert!(
                message.contains("agy-a") || message.contains("busy"),
                "expected busy error message, got: {message}"
            );
        }
        other => panic!("expected DaemonResponse::Error on busy RemoveView, got {other:?}"),
    }
    assert!(
        t_rm.elapsed() < Duration::from_secs(2),
        "busy RemoveView must not block daemon.sock (took {:?})",
        t_rm.elapsed()
    );

    // 2) `Ping` and `ListViews` must respond in milliseconds with `agy-a` still mounted and registered!
    let t_ping = Instant::now();
    assert!(matches!(
        send_daemon_request(&env.state_dir, &DaemonRequest::Ping).unwrap(),
        DaemonResponse::Pong { .. }
    ));
    let views = query_daemon_views(&env.state_dir).expect("ListViews reachable");
    assert!(
        t_ping.elapsed() < Duration::from_millis(500),
        "Ping + ListViews must respond quickly (took {:?})",
        t_ping.elapsed()
    );
    assert!(is_fuse_mounted(&mnt_agy_a));
    assert!(views.iter().any(|v| v.view_id == "agy-a"));
    assert!(
        env.probe.get_view("agy-a").is_some(),
        "busy RemoveView must NOT unregister L3 MountView attribution prematurely"
    );

    // 3) Writing a new file via `mnt_agy_a` after the rejected `RemoveView` must still record `L3(MountView)` `agy-s1`!
    {
        let mut f_new = File::create(mnt_agy_a.join("still_l3.rs")).unwrap();
        f_new.write_all(b"pub const OK: bool = true;\n").unwrap();
        f_new.sync_all().unwrap();
    }
    {
        let live_db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();
        let events = live_db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("still_l3.rs").unwrap()),
                limit: 10,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert!(
            !events.is_empty(),
            "expected flushed event on still_l3.rs while mounted"
        );
        for ev in &events {
            assert_eq!(ev.actor_id.as_str(), "agent:antigravity");
            assert_eq!(ev.session_id.as_str(), "agy-s1");
            assert_eq!(ev.trust_level, TrustLevel::L3);
            assert_eq!(ev.evidence, EvidenceSource::MountView);
        }
    }

    // 4) Close the open handle, then `RemoveView` must succeed and unregister `agy-a` cleanly!
    drop(held_file);

    match send_daemon_request(
        &env.state_dir,
        &DaemonRequest::RemoveView {
            target: "agy-a".to_string(),
        },
    )
    .expect("send RemoveView after closing handle")
    {
        DaemonResponse::ViewRemoved {
            view_id,
            mountpoint,
        } => {
            assert_eq!(view_id, "agy-a");
            assert_eq!(mountpoint, mnt_agy_a);
        }
        other => panic!("expected ViewRemoved after closing handle, got {other:?}"),
    }
    assert!(!is_fuse_mounted(&mnt_agy_a));
    assert!(env.probe.get_view("agy-a").is_none());

    env.shutdown();
    assert!(!is_fuse_mounted(&env.mnt_main));
}

#[test]
fn test7_cross_view_unlink_and_atomic_rename_never_resurrect_or_overwrite_with_orphaned_handles() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping test7_cross_view_unlink_and_atomic_rename_never_resurrect_or_overwrite_with_orphaned_handles: FUSE unavailable"
        );
        return;
    }

    let mut env = MultiviewTestEnv::start(
        "mv-t7",
        Duration::from_millis(50),
        &[
            ("victim.txt", b"baseline-victim\n"),
            ("atomic.txt", b"baseline-atomic\n"),
        ],
    );

    let mnt_agy_a = env.create_isolated_view("agy-a", "mnt_agy_a", "agent:antigravity", "agy-s1");
    let mnt_agy_b = env.create_isolated_view("agy-b", "mnt_agy_b", "agent:antigravity", "agy-s2");

    // -----------------------------------------------------------------------
    // Scenario 1: Cross-view `unlink` while View A holds an unsealed dirty write handle!
    // -----------------------------------------------------------------------
    let mut victim_handle_a = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt_agy_a.join("victim.txt"))
        .expect("open victim.txt in View A");
    victim_handle_a
        .write_all(b"resurrected-stale-from-view-a\n")
        .expect("write dirty data in View A before unlink");

    // View B (`agy-s2`) unlinks `victim.txt` while View A's dirty handle is still open.
    fs::remove_file(mnt_agy_b.join("victim.txt")).expect("unlink victim.txt in View B");
    assert!(!mnt_agy_b.join("victim.txt").exists());
    assert!(!env.lower.join("victim.txt").exists());

    // View A now closes its orphaned dirty handle -> MUST NOT promote stage or resurrect `victim.txt`!
    drop(victim_handle_a);

    assert!(
        !mnt_agy_a.join("victim.txt").exists(),
        "victim.txt must remain deleted in View A after closing orphaned dirty handle"
    );
    assert!(
        !mnt_agy_b.join("victim.txt").exists(),
        "victim.txt must remain deleted in View B"
    );
    assert!(
        !env.mnt_main.join("victim.txt").exists(),
        "victim.txt must remain deleted in primary view"
    );
    assert!(
        !env.lower.join("victim.txt").exists(),
        "victim.txt must remain deleted in lower_dir"
    );

    // -----------------------------------------------------------------------
    // Scenario 2: Cross-view `write .tmp -> rename` atomic replacement while View A holds
    // an unsealed dirty write handle (plus an orphaned read-only handle)!
    // -----------------------------------------------------------------------
    let ro_old_a = File::open(mnt_agy_a.join("atomic.txt")).expect("open RO handle in View A");
    let mut atomic_handle_a = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt_agy_a.join("atomic.txt"))
        .expect("open RW handle on atomic.txt in View A");
    atomic_handle_a
        .write_all(b"stale-a")
        .expect("stage stale-a in View A without closing");

    // View B (`agy-s2`) atomically writes `atomic.tmp` = `"fresh-b"` and renames it over `atomic.txt`.
    {
        let mut tmp_b = File::create(mnt_agy_b.join("atomic.tmp")).unwrap();
        tmp_b.write_all(b"fresh-b").unwrap();
        tmp_b.sync_all().unwrap();
    }
    fs::set_permissions(
        mnt_agy_b.join("atomic.tmp"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    fs::rename(mnt_agy_b.join("atomic.tmp"), mnt_agy_b.join("atomic.txt"))
        .expect("atomic rename in View B");

    // `fchmod` on View A's orphaned RO handle must NOT corrupt `fresh-b`'s mode or emit a Chmod event on `atomic.txt`!
    ro_old_a
        .set_permissions(fs::Permissions::from_mode(0o600))
        .expect("fchmod on unlinked RO handle");
    drop(ro_old_a);

    // View A now closes its orphaned dirty writable handle -> MUST NOT overwrite `"fresh-b"` with `"stale-a"`!
    drop(atomic_handle_a);

    assert_eq!(fs::read(mnt_agy_a.join("atomic.txt")).unwrap(), b"fresh-b");
    assert_eq!(fs::read(mnt_agy_b.join("atomic.txt")).unwrap(), b"fresh-b");
    assert_eq!(
        fs::read(env.mnt_main.join("atomic.txt")).unwrap(),
        b"fresh-b"
    );
    assert_eq!(fs::read(env.lower.join("atomic.txt")).unwrap(), b"fresh-b");
    assert_eq!(
        fs::symlink_metadata(env.lower.join("atomic.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o644,
        "fchmod on orphaned RO handle must not touch newly replaced atomic.txt"
    );

    env.shutdown();

    let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();
    let main_branch = BranchId::new("main");

    // 1) `victim.txt` must be absent from `tree_entries` and its latest event must be View B's `Unlink`.
    assert!(
        db.get_tree_entry(&main_branch, &RelPath::new("victim.txt").unwrap())
            .unwrap()
            .is_none(),
        "victim.txt must not exist in tree_entries"
    );
    let victim_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("victim.txt").unwrap()),
            limit: 20,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert!(!victim_events.is_empty());
    assert_eq!(victim_events[0].op, OpKind::Unlink);
    assert_eq!(victim_events[0].session_id.as_str(), "agy-s2");

    // 2) `atomic.txt` in `tree_entries` must strictly match `"fresh-b"` (`0o644`), and its latest event
    // must be View B's `Rename` (`agy-s2`), never overwritten by View A!
    let atomic_entry = db
        .get_tree_entry(&main_branch, &RelPath::new("atomic.txt").unwrap())
        .unwrap()
        .expect("atomic.txt must exist in tree_entries");
    assert_eq!(atomic_entry.size, 7);
    assert_eq!(atomic_entry.mode, 0o644);
    assert_eq!(atomic_entry.content_hash, Some(ContentHash::of(b"fresh-b")));

    let atomic_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("atomic.txt").unwrap()),
            limit: 20,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert!(!atomic_events.is_empty());
    assert_eq!(
        atomic_events[0].op,
        OpKind::Rename,
        "latest event on atomic.txt must be View B's Rename, got {atomic_events:?}"
    );
    assert_eq!(atomic_events[0].session_id.as_str(), "agy-s2");
    assert_eq!(
        atomic_events[0].after_state.content_hash,
        Some(ContentHash::of(b"fresh-b"))
    );
    assert!(
        !atomic_events.iter().any(|e| e.op == OpKind::Chmod),
        "orphaned RO handle fchmod must not record a Chmod event on atomic.txt: {atomic_events:?}"
    );
}

#[test]
fn warm_sibling_metadata_is_invalidated_before_ttl_expiry() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("FUSE unavailable");
        return;
    }
    let mut env = MultiviewTestEnv::start_with_ttl(
        "mv-cache",
        Duration::ZERO,
        &[("limit.conf", b"100"), ("other", b"other")],
        Duration::from_secs(60),
    );
    let a = env.create_isolated_view("a", "入口 A", "agent:a", "sess-a");
    let b = env.create_isolated_view("b", "入口 B", "agent:b", "sess-b");
    let x = a.join("limit.conf");
    let y = b.join("limit.conf");
    let main = env.mnt_main.join("limit.conf");
    assert_eq!(fs::metadata(&main).unwrap().len(), 3);
    assert_eq!(fs::metadata(&x).unwrap().len(), 3);
    let cp = send_daemon_request(
        &env.state_dir,
        &DaemonRequest::CheckpointCreate {
            name: "old".into(),
            note: None,
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap();
    assert!(
        matches!(cp, DaemonResponse::CheckpointCreated { .. }),
        "{cp:?}"
    );
    let mut first_stat = Vec::new();
    let mut delays = Vec::new();
    for len in 4..36 {
        let data = vec![b'a'; len];
        fs::write(&y, &data).unwrap();
        let begin = Instant::now();
        assert_eq!(fs::metadata(&x).unwrap().len(), len as u64);
        first_stat.push(begin.elapsed());
        assert_eq!(fs::metadata(&main).unwrap().len(), len as u64);
        assert_eq!(fs::read(&x).unwrap(), data);
        delays.push(begin.elapsed());
    }
    eprintln!(
        "first sibling stat after close: n={}, max={:?}, under 5 ms={}",
        first_stat.len(),
        first_stat.iter().max().unwrap(),
        first_stat
            .iter()
            .filter(|d| **d < Duration::from_millis(5))
            .count()
    );
    eprintln!(
        "immediate cross-view stat + read, n={}, max={:?}, under 5 ms={}",
        delays.len(),
        delays.iter().max().unwrap(),
        delays
            .iter()
            .filter(|d| **d < Duration::from_millis(5))
            .count()
    );
    fs::set_permissions(&y, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        fs::metadata(&x).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(fs::metadata(a.join("other")).unwrap().len(), 5);
    fs::rename(b.join("other"), &y).unwrap();
    assert!(!a.join("other").exists());
    assert_eq!(fs::metadata(&x).unwrap().len(), 5);
    assert_eq!(fs::read(&x).unwrap(), b"other");
    fs::remove_file(&main).unwrap();
    assert!(!x.exists());
    assert!(!y.exists());
    fs::write(&y, b"recreated").unwrap();
    assert_eq!(fs::metadata(&x).unwrap().len(), 9);
    fs::create_dir(b.join("new")).unwrap();
    assert!(a.join("new").is_dir());
    fs::remove_dir(b.join("new")).unwrap();
    assert!(!a.join("new").exists());
    let restored = send_daemon_request(
        &env.state_dir,
        &DaemonRequest::Restore {
            rev: "old".into(),
            paths: vec![],
            force: false,
            is_rollback: false,
            actor_id: None,
            session_id: None,
        },
    )
    .unwrap();
    assert!(
        matches!(restored, DaemonResponse::Restored { .. }),
        "{restored:?}"
    );
    for path in [&x, &y, &main] {
        assert_eq!(fs::metadata(path).unwrap().len(), 3);
        assert_eq!(fs::read(path).unwrap(), b"100");
    }
    assert_eq!(fs::read(b.join("other")).unwrap(), b"other");
    // Linkers rename the staged file while it is still open. The zero-size
    // lower entry from LOOKUP must not survive the seal on the writer's mount.
    let tmp = b.join("program.tmp");
    let exe = b.join("program");
    let mut output = File::create(&tmp).unwrap();
    output.write_all(b"complete").unwrap();
    fs::rename(&tmp, &exe).unwrap();
    drop(output);
    assert_eq!(fs::metadata(&exe).unwrap().len(), 8);
    assert_eq!(fs::read(a.join("program")).unwrap(), b"complete");
    fs::create_dir(b.join("target")).unwrap();
    let bypass = a.join("target/out");
    let mut writer = File::create(b.join("target/out")).unwrap();
    assert_eq!(fs::metadata(&bypass).unwrap().len(), 0);
    writer.write_all(b"12345678").unwrap();
    assert_eq!(fs::metadata(&bypass).unwrap().len(), 8);
    drop(writer);
    std::os::unix::fs::symlink("limit.conf", b.join("alias")).unwrap();
    assert_eq!(
        fs::read_link(a.join("alias")).unwrap(),
        Path::new("limit.conf")
    );
    fs::remove_file(b.join("alias")).unwrap();
    assert!(fs::symlink_metadata(a.join("alias")).is_err());

    // Sidecar conflict file creation inside `sub/` must invalidate sibling parent dir mtime (#9),
    // and keeping an open writer on `unrelated.log` must keep unrelated files cached (#10).
    fs::create_dir(b.join("sub")).unwrap();
    fs::write(b.join("sub/item.txt"), b"100").unwrap();
    let sub_mtime_before = fs::metadata(a.join("sub")).unwrap().modified().unwrap();
    thread::sleep(Duration::from_millis(20));
    let mut fa = File::create(a.join("sub/item.txt")).unwrap();
    let mut fb = File::create(b.join("sub/item.txt")).unwrap();
    fa.write_all(b"150").unwrap();
    drop(fa);
    fb.write_all(b"200").unwrap();
    drop(fb);
    let sub_mtime_after = fs::metadata(a.join("sub")).unwrap().modified().unwrap();
    assert!(
        sub_mtime_after > sub_mtime_before,
        "sibling view parent dir mtime must advance on conflict sidecar creation"
    );

    let _open_log = File::create(b.join("unrelated.log")).unwrap();
    let stat_start = Instant::now();
    for _ in 0..500 {
        assert_eq!(fs::metadata(&y).unwrap().len(), 3);
    }
    assert!(
        stat_start.elapsed() < Duration::from_millis(40),
        "open writer on unrelated.log must not disable kernel attr cache on limit.conf: {:?}",
        stat_start.elapsed()
    );
    env.shutdown();
}

#[test]
fn real_fuse_git_worktree_relative_gitdir_auto_records_commit_and_checkout_b() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!(
            "skipping real_fuse_git_worktree_relative_gitdir_auto_records_commit_and_checkout_b: FUSE unavailable"
        );
        return;
    }

    let run_git = |cwd: &Path, args: &[&str]| -> String {
        let out = Command::new("git")
            .arg("-c")
            .arg("user.name=EpochFS Worktree Tester")
            .arg("-c")
            .arg("user.email=wt@epochfs.local")
            .arg("-c")
            .arg("commit.gpgsign=false")
            .args(args)
            .current_dir(cwd)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .output()
            .expect("invoke git");
        assert!(
            out.status.success(),
            "git {:?} in {} failed: stdout={}, stderr={}",
            args,
            cwd.display(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("create tempdir on ext4");
    let main_repo = root.path().join("main_repo");
    // Nest `wt_lower` 3 levels deep (`a/b/wt_lower`) while `mnt_main` & `mnt_agy` are 1 level deep,
    // so a relative `gitdir: ../../../main_repo/.git/worktrees/wt_fuse` would FAIL inside the FUSE
    // mountpoint unless VFS transparently virtualizes `mnt/.git` to the canonical absolute path!
    let wt_lower = root.path().join("nested/worktrees/wt_fuse");
    let mnt_main = root.path().join("mnt_main");
    let state_dir = root.path().join("state");
    let runtime_dir = root.path().join("runtime");
    let ready_file = root.path().join("ready");

    fs::create_dir_all(&main_repo).unwrap();
    fs::create_dir_all(wt_lower.parent().unwrap()).unwrap();
    fs::create_dir_all(&mnt_main).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&runtime_dir).unwrap();

    run_git(&main_repo, &["init", "-b", "main"]);
    fs::write(main_repo.join("app.rs"), "pub fn v() -> u32 { 1 }\n").unwrap();
    run_git(&main_repo, &["add", "app.rs"]);
    run_git(&main_repo, &["commit", "-m", "init-main"]);
    let sha_init = run_git(&main_repo, &["rev-parse", "HEAD"]);

    run_git(
        &main_repo,
        &[
            "worktree",
            "add",
            "-b",
            "wt-base",
            wt_lower.to_str().unwrap(),
            "main",
        ],
    );

    let dot_git_lower = wt_lower.join(".git");
    let rel_gitdir = b"gitdir: ../../../main_repo/.git/worktrees/wt_fuse\n";
    fs::write(&dot_git_lower, rel_gitdir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&wt_lower).unwrap();
    let branch_id = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&wt_lower, &cas, &router, &branch_id)
        .unwrap();

    let (probe, callbacks) = build_multiview_probe(&mnt_main, Some(runtime_dir), None).unwrap();

    let lower_bg = wt_lower.clone();
    let mnt_bg = mnt_main.clone();
    let state_bg = state_dir.clone();
    let ready_bg = ready_file.clone();
    let probe_bg = Arc::clone(&probe);

    let daemon_handle = thread::spawn(move || {
        run_mount_multiview_with_cache(
            &lower_bg,
            &mnt_bg,
            "mv-wt-git",
            Some(&ready_bg),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_bg,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(40),
            },
            probe_bg,
            callbacks,
            epochfs_core::model::ConflictMode::Sidecar,
            true,
            Duration::from_millis(1000),
        )
    });

    let start = Instant::now();
    while !ready_file.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "timed out waiting for FUSE worktree mount ready_file"
        );
        thread::sleep(Duration::from_millis(15));
    }

    let mnt_agy_path = root.path().join("mnt_agy");
    let mnt_agy = match send_daemon_request(
        &state_dir,
        &DaemonRequest::CreateView {
            view_id: Some("agy-wt".to_string()),
            mountpoint: mnt_agy_path,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-wt-s1"),
        },
    )
    .unwrap()
    {
        DaemonResponse::ViewCreated { view } => view.mountpoint,
        other => panic!("expected ViewCreated, got {other:?}"),
    };

    // 1) Verify `stat(mnt_agy/.git).len()` strictly matches `read(mnt_agy/.git).len()` (canonical
    //    absolute `gitdir:`), while `wt_lower/.git` on disk remains the untouched relative bytes!
    let mnt_dot_git = mnt_agy.join(".git");
    let mnt_git_bytes = fs::read(&mnt_dot_git).unwrap();
    let mnt_git_meta = fs::symlink_metadata(&mnt_dot_git).unwrap();
    assert_eq!(mnt_git_meta.len(), mnt_git_bytes.len() as u64);
    assert!(
        String::from_utf8_lossy(&mnt_git_bytes).starts_with("gitdir: /"),
        "expected virtualized absolute gitdir via FUSE, got {:?}",
        String::from_utf8_lossy(&mnt_git_bytes)
    );
    assert_eq!(fs::read(&dot_git_lower).unwrap(), rel_gitdir);

    // 2) Run real `git checkout -b wt-feat` AND `git commit` directly inside the out-of-place FUSE
    //    mountpoint `mnt_agy` WITHOUT ever calling `observe_git_change` manually!
    run_git(&mnt_agy, &["checkout", "-b", "wt-feat"]);
    fs::write(mnt_agy.join("app.rs"), "pub fn v() -> u32 { 42 }\n").unwrap();
    run_git(&mnt_agy, &["add", "app.rs"]);
    run_git(&mnt_agy, &["commit", "-m", "commit-inside-fuse-worktree"]);
    let sha_feat = run_git(&mnt_agy, &["rev-parse", "HEAD"]);
    assert_ne!(sha_feat, sha_init);

    // Trigger read-only overview barrier (`FlushReadSets`) and verify live `meta.db` ALREADY has
    // both `GitTransition` events (`Switch` and `Commit`) attributed to `agent:antigravity` / `agy-wt-s1`!
    let flushed = send_daemon_request(&state_dir, &DaemonRequest::FlushReadSets).unwrap();
    assert!(matches!(flushed, DaemonResponse::Flushed), "{flushed:?}");

    {
        let live_db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let mut transitions: Vec<_> = live_db
            .query_history(&HistoryFilter {
                limit: 50,
                ..HistoryFilter::default()
            })
            .unwrap()
            .into_iter()
            .filter(|e| e.op == OpKind::GitTransition)
            .collect();
        transitions.sort_by_key(|e| e.seq);
        assert_eq!(
            transitions.len(),
            2,
            "expected 2 live GitTransition events in FUSE worktree, got: {transitions:#?}"
        );
        assert_eq!(
            transitions[0].meta.audit_reason.as_deref(),
            Some("git_op=Switch;branch_before=wt-base;branch_after=wt-feat")
        );
        assert_eq!(transitions[0].actor_id.as_str(), "agent:antigravity");
        assert_eq!(transitions[0].session_id.as_str(), "agy-wt-s1");
        assert_eq!(transitions[0].trust_level, TrustLevel::L3);

        assert_eq!(
            transitions[1].meta.git_head_before.as_deref(),
            Some(sha_init.as_str())
        );
        assert_eq!(
            transitions[1].meta.git_head_after.as_deref(),
            Some(sha_feat.as_str())
        );
        assert_eq!(
            transitions[1].meta.audit_reason.as_deref(),
            Some("git_op=Commit;branch_before=wt-feat;branch_after=wt-feat")
        );
        assert_eq!(transitions[1].actor_id.as_str(), "agent:antigravity");
        assert_eq!(transitions[1].session_id.as_str(), "agy-wt-s1");
        assert_eq!(transitions[1].trust_level, TrustLevel::L3);
    }

    let fsck_out = run_git(&mnt_agy, &["fsck", "--full"]);
    assert!(!fsck_out.to_ascii_lowercase().contains("error"));

    unmount(&mnt_main).expect("unmount primary worktree view");
    daemon_handle
        .join()
        .expect("daemon thread panicked")
        .expect("worktree mount exited cleanly");

    assert_eq!(
        fs::read(&dot_git_lower).unwrap(),
        rel_gitdir,
        "lower_dir/.git must remain untouched after FUSE worktree mount lifecycle"
    );
}

#[test]
fn attr_ttl_1000ms_caches_mkdir_symlink_and_path_setattr_with_zero_cross_view_staleness() {
    let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        eprintln!("skipping attr_ttl_1000ms test: FUSE unavailable");
        return;
    }

    let mut env = MultiviewTestEnv::start_with_ttl(
        "mv-ttl-1000",
        Duration::ZERO,
        &[("target.txt", b"hello\n")],
        Duration::from_millis(1000),
    );
    let view_a = env.create_isolated_view("a", "mnt_ttl_a", "agent:a", "sess-a");
    let view_b = env.create_isolated_view("b", "mnt_ttl_b", "agent:b", "sess-b");

    // 1. `mkdir`, `symlink`, and path-based `chmod` (`setattr` with `fh=None`, no open writer)
    //    on `view_b` populate `view_b`'s kernel entry/attr cache immediately (500 stats in <40ms)
    //    while cross-view mutations from `view_a` invalidate `view_b` with zero staleness.
    let dir_b = view_b.join("fresh_dir");
    fs::create_dir(&dir_b).unwrap();
    let t_dir = Instant::now();
    for _ in 0..500 {
        assert!(fs::symlink_metadata(&dir_b).unwrap().is_dir());
    }
    assert!(
        t_dir.elapsed() < Duration::from_millis(40),
        "mkdir reply should populate kernel attr cache under --attr-ttl-ms 1000, took {:?}",
        t_dir.elapsed()
    );

    let link_b = view_b.join("fresh_link");
    std::os::unix::fs::symlink("target.txt", &link_b).unwrap();
    let t_link = Instant::now();
    for _ in 0..500 {
        assert!(
            fs::symlink_metadata(&link_b)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
    assert!(
        t_link.elapsed() < Duration::from_millis(40),
        "symlink reply should populate kernel attr cache under --attr-ttl-ms 1000, took {:?}",
        t_link.elapsed()
    );

    let target_b = view_b.join("target.txt");
    let target_a = view_a.join("target.txt");
    assert_eq!(fs::metadata(&target_a).unwrap().len(), 6);
    fs::set_permissions(&target_b, fs::Permissions::from_mode(0o600)).unwrap();
    let t_chmod = Instant::now();
    for _ in 0..500 {
        assert_eq!(
            fs::symlink_metadata(&target_b)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    assert!(
        t_chmod.elapsed() < Duration::from_millis(40),
        "path-based setattr reply should populate kernel attr cache under --attr-ttl-ms 1000, took {:?}",
        t_chmod.elapsed()
    );
    // Sibling `view_a` immediately sees `0o600` (zero staleness).
    assert_eq!(
        fs::symlink_metadata(&target_a)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    // Cross-view mutations from `view_a` immediately invalidate `view_b`'s warm 1000ms cache!
    fs::set_permissions(&target_a, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        fs::symlink_metadata(&target_b)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o644
    );
    fs::remove_file(view_a.join("fresh_link")).unwrap();
    assert!(fs::symlink_metadata(&link_b).is_err());
    fs::remove_dir(view_a.join("fresh_dir")).unwrap();
    assert!(fs::symlink_metadata(&dir_b).is_err());

    env.shutdown();
}
