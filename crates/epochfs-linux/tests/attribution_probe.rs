//! Comprehensive unit and integration tests for
//! `SessionRegistry`, `LinuxAttributionProbe`, tool normalization, PID LRU cache, and
//! `LinuxSessionLauncher` (`cgroup` scope + `PR_SET_CHILD_SUBREAPER`).

use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use epochfs_core::model::{ActorId, EvidenceSource, SessionId, TrustLevel};
use epochfs_core::platform::{AttributionProbe, LaunchSpec, LauncherRuntime};
use epochfs_linux::proc_probe::{
    ControlledSessionRecord, LaunchOptions, LinuxAttributionProbe, LinuxProcInspector,
    LinuxSessionLauncher, PID_CACHE_CAPACITY, SessionRegistry, ViewKind, ViewRegistration,
    generate_token, is_valid_token, now_unix_ns, parse_proc_stat, probe_caller,
    systemd_user_usable,
};
use tempfile::TempDir;

/// Formats a realistic `/proc/<pid>/stat` line with exact 0-based post-`)` index 19 `starttime`.
fn make_stat_line(pid: u32, comm: &str, ppid: u32, starttime: u64) -> String {
    // Post-`)` fields:
    // [0]=state [1]=ppid [2]=pgrp [3]=session [4]=tty_nr [5]=tpgid [6]=flags
    // [7]=minflt [8]=cminflt [9]=majflt [10]=cmajflt [11]=utime [12]=stime
    // [13]=cutime [14]=cstime [15]=priority [16]=nice [17]=num_threads
    // [18]=itrealvalue [19]=starttime [20]=vsize [21]=rss
    format!(
        "{pid} ({comm}) S {ppid} {pid} {pid} 0 -1 4194304 10 0 0 0 1 1 0 0 20 0 1 0 {starttime} 4096000 128"
    )
}

struct FakeProcEntry<'a> {
    pid: u32,
    comm: &'a str,
    ppid: u32,
    starttime: u64,
    exe: Option<&'a str>,
    cmdline: Option<&'a [&'a str]>,
    cgroup: Option<&'a str>,
    environ: Option<&'a [&'a str]>,
}

fn write_fake_proc(proc_root: &Path, spec: &FakeProcEntry<'_>) {
    let dir = proc_root.join(spec.pid.to_string());
    fs::create_dir_all(&dir).expect("create fake /proc/<pid>");
    fs::write(
        dir.join("stat"),
        make_stat_line(spec.pid, spec.comm, spec.ppid, spec.starttime),
    )
    .expect("write stat");
    fs::write(dir.join("comm"), format!("{}\n", spec.comm)).expect("write comm");

    if let Some(exe_target) = spec.exe {
        let exe_link = dir.join("exe");
        let _ = fs::remove_file(&exe_link);
        symlink(exe_target, &exe_link).expect("symlink exe");
    }
    if let Some(args) = spec.cmdline {
        let mut bytes = Vec::new();
        for arg in args {
            bytes.extend_from_slice(arg.as_bytes());
            bytes.push(0);
        }
        fs::write(dir.join("cmdline"), bytes).expect("write cmdline");
    }
    if let Some(cg) = spec.cgroup {
        fs::write(dir.join("cgroup"), cg).expect("write cgroup");
    }
    if let Some(envs) = spec.environ {
        let mut bytes = Vec::new();
        for kv in envs {
            bytes.extend_from_slice(kv.as_bytes());
            bytes.push(0);
        }
        fs::write(dir.join("environ"), bytes).expect("write environ");
    }
}

#[test]
fn stat_parser_extracts_starttime_and_preserves_legacy_compat() {
    let line = make_stat_line(5432, "my (tricky) worker", 1000, 9_876_543);
    let parsed = parse_proc_stat(&line).expect("parse full stat line");
    assert_eq!(parsed.comm, "my (tricky) worker");
    assert_eq!(parsed.ppid, 1000);
    assert_eq!(parsed.starttime, 9_876_543);

    // Legacy synthetic short stat lines (< 20 fields after `)`) default `starttime` to `0`.
    let short = parse_proc_stat("99 (sh) R 42").expect("parse short stat line");
    assert_eq!(short.comm, "sh");
    assert_eq!(short.ppid, 42);
    assert_eq!(short.starttime, 0);

    // Legacy `probe_caller` signature and behavior remain intact.
    let (actor, session, tool, trust, ev) = probe_caller(std::process::id(), 1000);
    assert_eq!(actor.as_str(), "user:local");
    assert_eq!(session.as_str(), "local");
    assert_eq!(tool.pid, std::process::id());
    assert_eq!(trust, TrustLevel::L1);
    assert_eq!(ev, EvidenceSource::UntrackedUid);
}

#[test]
fn session_registry_permissions_token_validation_symlink_defense_and_gc() {
    let tmp = TempDir::new().unwrap();
    let runtime_dir = tmp.path().join("runtime");
    let fake_proc = tmp.path().join("proc");
    fs::create_dir_all(&fake_proc).unwrap();

    let registry = SessionRegistry::with_inspector(
        runtime_dir.clone(),
        Arc::new(LinuxProcInspector::new(fake_proc.clone())),
    );
    let tok_active = SessionRegistry::generate_token();
    assert_eq!(tok_active.len(), 32);
    assert!(is_valid_token(&tok_active));

    // Reject path traversal, uppercase, short/long tokens.
    for bad in [
        "",
        "0123456789abcde",
        &"a".repeat(65),
        "0123456789ABCDEF",
        "../0123456789abcdef",
        "01234567/9abcdef01",
    ] {
        assert!(!is_valid_token(bad), "expected invalid token: {bad}");
        let bad_rec = ControlledSessionRecord {
            token: bad.to_string(),
            actor_id: ActorId::new("agent:test"),
            session_id: SessionId::new("s1"),
            root_pid: 100,
            root_starttime: 1,
            cgroup_scope: None,
            created_ns: now_unix_ns(),
            ended_ns: None,
        };
        assert!(registry.register(&bad_rec).is_err());
        assert!(registry.load_by_token(bad).is_none());
    }

    let now = now_unix_ns();
    let rec_active = ControlledSessionRecord {
        token: tok_active.clone(),
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-active"),
        root_pid: 200,
        root_starttime: 777,
        cgroup_scope: Some(format!("epochfs-run-{tok_active}.scope")),
        created_ns: now,
        ended_ns: None,
    };
    registry.register(&rec_active).unwrap();

    // Verify 0700 directory permissions and 0600 session JSON permissions.
    let rt_mode = fs::symlink_metadata(&runtime_dir)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777;
    let sess_mode = fs::symlink_metadata(registry.sessions_dir())
        .unwrap()
        .permissions()
        .mode()
        & 0o7777;
    let file_path = registry.sessions_dir().join(format!("{tok_active}.json"));
    let file_mode = fs::symlink_metadata(&file_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777;
    assert_eq!(rt_mode, 0o700);
    assert_eq!(sess_mode, 0o700);
    assert_eq!(file_mode, 0o600);
    assert_eq!(
        registry.load_by_token(&tok_active),
        Some(rec_active.clone())
    );

    // Symlink attack defense (`O_NOFOLLOW`): refuse reading or overwriting a symlinked `<token>.json`.
    let tok_symlink = generate_token();
    let outside = tmp.path().join("outside.json");
    fs::write(&outside, b"{}").unwrap();
    let symlink_record_path = registry.sessions_dir().join(format!("{tok_symlink}.json"));
    symlink(&outside, &symlink_record_path).unwrap();
    assert!(registry.load_by_token(&tok_symlink).is_none());
    let mut rec_sym = rec_active.clone();
    rec_sym.token = tok_symlink;
    assert!(registry.register(&rec_sym).is_err());

    // Grace window & GC checks:
    // 1) Ended 10s ago (<= 30s grace window): kept and returned.
    let tok_grace = generate_token();
    registry
        .register(&ControlledSessionRecord {
            token: tok_grace.clone(),
            session_id: SessionId::new("grace-10s"),
            ended_ns: None,
            ..rec_active.clone()
        })
        .unwrap();
    registry
        .mark_ended(&tok_grace, now - 10_000_000_000)
        .unwrap();

    // 2) Ended 45s ago (30s < elapsed <= 60s): NOT returned as active/recent, file not yet deleted.
    let tok_expired_keep = generate_token();
    registry
        .register(&ControlledSessionRecord {
            token: tok_expired_keep.clone(),
            session_id: SessionId::new("expired-45s"),
            ended_ns: Some(now - 45_000_000_000),
            ..rec_active.clone()
        })
        .unwrap();

    // 3) Ended 75s ago (> 60s): NOT returned AND file deleted on disk.
    let tok_ended_gc = generate_token();
    let ended_gc_path = registry.sessions_dir().join(format!("{tok_ended_gc}.json"));
    registry
        .register(&ControlledSessionRecord {
            token: tok_ended_gc.clone(),
            session_id: SessionId::new("ended-75s"),
            ended_ns: Some(now - 75_000_000_000),
            ..rec_active.clone()
        })
        .unwrap();

    // 4) Unended > 24h ago with dead `root_pid`: NOT returned AND file deleted on disk.
    let tok_stale_dead = generate_token();
    let stale_dead_path = registry
        .sessions_dir()
        .join(format!("{tok_stale_dead}.json"));
    registry
        .register(&ControlledSessionRecord {
            token: tok_stale_dead.clone(),
            session_id: SessionId::new("stale-dead-25h"),
            root_pid: 888_888,
            root_starttime: 123,
            created_ns: now - 25 * 3600 * 1_000_000_000,
            ended_ns: None,
            ..rec_active.clone()
        })
        .unwrap();

    // 5) Unended > 24h ago whose `root_pid` IS still alive with matching `starttime`: retained!
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 7777,
            comm: "epochfs",
            ppid: 1,
            starttime: 5555,
            exe: Some("/usr/bin/epochfs"),
            cmdline: None,
            cgroup: None,
            environ: None,
        },
    );
    let tok_long_running = generate_token();
    registry
        .register(&ControlledSessionRecord {
            token: tok_long_running.clone(),
            session_id: SessionId::new("long-running-25h"),
            root_pid: 7777,
            root_starttime: 5555,
            created_ns: now - 25 * 3600 * 1_000_000_000,
            ended_ns: None,
            ..rec_active
        })
        .unwrap();

    let sessions = registry.active_or_recent_sessions();
    let ids: Vec<&str> = sessions.iter().map(|r| r.session_id.as_str()).collect();
    assert!(ids.contains(&"agy-active"));
    assert!(ids.contains(&"grace-10s"));
    assert!(ids.contains(&"long-running-25h"));
    assert!(!ids.contains(&"expired-45s"));
    assert!(!ids.contains(&"ended-75s"));
    assert!(!ids.contains(&"stale-dead-25h"));

    // Active sessions are ordered ahead of ended grace-window sessions.
    assert!(sessions[0].ended_ns.is_none());

    // Verify disk cleanup: 45s kept, 75s and 25h-dead removed.
    assert!(
        registry
            .sessions_dir()
            .join(format!("{tok_expired_keep}.json"))
            .exists()
    );
    assert!(!ended_gc_path.exists());
    assert!(!stale_dead_path.exists());
}

#[test]
fn l3_mount_view_splits_shared_pid_and_preserves_l3_after_process_exit() {
    let tmp = TempDir::new().unwrap();
    let fake_proc = tmp.path().join("proc");
    let runtime_dir = tmp.path().join("runtime");
    fs::create_dir_all(&fake_proc).unwrap();

    let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), runtime_dir);
    probe.register_view(ViewRegistration {
        view_id: "primary".to_string(),
        mount_point: PathBuf::from("/mnt/ws"),
        kind: ViewKind::PrimaryShared,
        default_actor: ActorId::new("user:local"),
        default_session: SessionId::new("human-main"),
    });
    probe.register_view(ViewRegistration {
        view_id: "agy-view-a".to_string(),
        mount_point: PathBuf::from("/mnt/ws_agy_a"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:antigravity"),
        default_session: SessionId::new("agy-s1"),
    });
    probe.register_view(ViewRegistration {
        view_id: "agy-view-b".to_string(),
        mount_point: PathBuf::from("/mnt/ws_agy_b"),
        kind: ViewKind::IsolatedSession,
        default_actor: ActorId::new("agent:antigravity"),
        default_session: SessionId::new("agy-s2"),
    });

    assert_eq!(probe.list_views().len(), 3);
    assert!(probe.get_view("agy-view-a").is_some());

    // Single shared Antigravity `language_server` daemon PID 5000.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 5000,
            comm: "language_server",
            ppid: 1,
            starttime: 42_000,
            exe: Some("/home/titi/.antigravity-server/bin/2.36.0/language_server_linux_x64"),
            cmdline: Some(&["language_server_linux_x64", "--stdio"]),
            cgroup: Some("0::/user.slice/user-1000.slice/session-1.scope\n"),
            environ: None,
        },
    );

    // Same PID 5000 resolves to distinct L3 sessions across isolated views.
    let id_a = probe.resolve("agy-view-a", 5000, 1000).unwrap();
    assert_eq!(id_a.actor_id.as_str(), "agent:antigravity");
    assert_eq!(id_a.session_id.as_str(), "agy-s1");
    assert_eq!(id_a.tool.tool_name, "antigravity-builtin");
    assert_eq!(id_a.tool.exe_basename, "language_server_linux_x64");
    assert_eq!(id_a.trust_level, TrustLevel::L3);
    assert_eq!(id_a.evidence, EvidenceSource::MountView);

    let id_b = probe.resolve("agy-view-b", 5000, 1000).unwrap();
    assert_eq!(id_b.actor_id.as_str(), "agent:antigravity");
    assert_eq!(id_b.session_id.as_str(), "agy-s2");
    assert_eq!(id_b.tool.tool_name, "antigravity-builtin");
    assert_eq!(id_b.trust_level, TrustLevel::L3);
    assert_eq!(id_b.evidence, EvidenceSource::MountView);

    // Meanwhile on `primary` shared view, PID 5000 is NOT falsely tagged as `agy-s1` or `agy-s2`;
    // it honestly degrades to `agent:antigravity` / `antigravity-shared` (`L2` + `ProcLineage`).
    let id_shared = probe.resolve("primary", 5000, 1000).unwrap();
    assert_eq!(id_shared.actor_id.as_str(), "agent:antigravity");
    assert_eq!(id_shared.session_id.as_str(), "antigravity-shared");
    assert_eq!(id_shared.tool.tool_name, "antigravity-builtin");
    assert_eq!(id_shared.trust_level, TrustLevel::L2);
    assert_eq!(id_shared.evidence, EvidenceSource::ProcLineage);

    // Simulate PID 5000 exiting (`ENOENT` in `/proc`): isolated view STILL preserves `L3` + `MountView`
    // and recovers cached `tool` from the 5s LRU!
    fs::remove_dir_all(fake_proc.join("5000")).unwrap();
    let id_a_after_exit = probe.resolve("agy-view-a", 5000, 1000).unwrap();
    assert_eq!(id_a_after_exit.actor_id.as_str(), "agent:antigravity");
    assert_eq!(id_a_after_exit.session_id.as_str(), "agy-s1");
    assert_eq!(id_a_after_exit.tool.tool_name, "antigravity-builtin");
    assert_eq!(id_a_after_exit.trust_level, TrustLevel::L3);
    assert_eq!(id_a_after_exit.evidence, EvidenceSource::MountView);

    // Uncached exited PID on isolated view falls back to `tool_name = "unknown"` while keeping L3.
    let id_a_uncached = probe.resolve("agy-view-a", 99_999, 1000).unwrap();
    assert_eq!(id_a_uncached.session_id.as_str(), "agy-s1");
    assert_eq!(id_a_uncached.tool.tool_name, "unknown");
    assert_eq!(id_a_uncached.trust_level, TrustLevel::L3);
    assert_eq!(id_a_uncached.evidence, EvidenceSource::MountView);

    // Dynamic `unregister_view` removes the view cleanly.
    probe.unregister_view("agy-view-b");
    assert!(probe.get_view("agy-view-b").is_none());
}

#[test]
fn l3_cgroup_scope_and_l2_proc_lineage_and_antigravity_shared_honest_degradation() {
    let tmp = TempDir::new().unwrap();
    let fake_proc = tmp.path().join("proc");
    let runtime_dir = tmp.path().join("runtime");
    fs::create_dir_all(&fake_proc).unwrap();

    let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), runtime_dir);

    // Register Session 1 (cgroup-backed) and Session 2 (subreaper lineage-backed).
    let tok_cg = generate_token();
    let scope_cg = format!("epochfs-run-{tok_cg}.scope");
    probe
        .registry()
        .register(&ControlledSessionRecord {
            token: tok_cg.clone(),
            actor_id: ActorId::new("agent:codex"),
            session_id: SessionId::new("codex-cg-1"),
            root_pid: 1100,
            root_starttime: 10_001,
            cgroup_scope: Some(scope_cg.clone()),
            created_ns: now_unix_ns(),
            ended_ns: None,
        })
        .unwrap();

    let tok_lin = generate_token();
    probe
        .registry()
        .register(&ControlledSessionRecord {
            token: tok_lin,
            actor_id: ActorId::new("agent:claude"),
            session_id: SessionId::new("claude-subreaper-2"),
            root_pid: 2100,
            root_starttime: 20_002,
            cgroup_scope: None,
            created_ns: now_unix_ns(),
            ended_ns: None,
        })
        .unwrap();

    // Case A: L3 `CgroupScope` (even if PPID is 1 due to `env -i` daemonized binary).
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 1150,
            comm: "rustc",
            ppid: 1,
            starttime: 10_050,
            exe: Some("/home/titi/.rustup/toolchains/stable/bin/rustc"),
            cmdline: Some(&["rustc", "src/lib.rs"]),
            cgroup: Some(&format!(
                "12:pids:/user.slice\n0::/user.slice/user-1000.slice/user@1000.service/app.slice/{scope_cg}\n"
            )),
            environ: None,
        },
    );
    let res_cg = probe.resolve("primary", 1150, 1000).unwrap();
    assert_eq!(res_cg.actor_id.as_str(), "agent:codex");
    assert_eq!(res_cg.session_id.as_str(), "codex-cg-1");
    assert_eq!(res_cg.tool.tool_name, "rustc");
    assert_eq!(res_cg.trust_level, TrustLevel::L3);
    assert_eq!(res_cg.evidence, EvidenceSource::CgroupScope);

    // Case B: L2 `ProcLineage` across multi-hop parent chain (2100 -> 2110 -> 2120 -> 2130).
    // Even if ancestor 2000 above 2100 is `language_server`, inner controlled session 2100 wins!
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 2000,
            comm: "language_server",
            ppid: 1,
            starttime: 19_000,
            exe: Some("/opt/.antigravity-server/language_server"),
            cmdline: None,
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 2100,
            comm: "epochfs",
            ppid: 2000,
            starttime: 20_002,
            exe: Some("/usr/local/bin/epochfs"),
            cmdline: None,
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 2110,
            comm: "bash",
            ppid: 2100,
            starttime: 20_010,
            exe: Some("/usr/bin/bash"),
            cmdline: Some(&["bash", "-c", "cargo test"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 2120,
            comm: "cargo",
            ppid: 2110,
            starttime: 20_020,
            exe: Some("/home/titi/.cargo/bin/cargo"),
            cmdline: Some(&["cargo", "test"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 2130,
            comm: "git",
            ppid: 2120,
            starttime: 20_030,
            exe: Some("/usr/bin/git"),
            cmdline: Some(&["git", "status"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );

    let res_lin = probe.resolve("primary", 2130, 1000).unwrap();
    assert_eq!(res_lin.actor_id.as_str(), "agent:claude");
    assert_eq!(res_lin.session_id.as_str(), "claude-subreaper-2");
    assert_eq!(res_lin.tool.tool_name, "git");
    assert_eq!(res_lin.tool.ppid, 2120);
    assert_eq!(res_lin.trust_level, TrustLevel::L2);
    assert_eq!(res_lin.evidence, EvidenceSource::ProcLineage);

    // Case C: Uncontrolled `bash -> git` child spawned directly under Antigravity `language_server` (PID 2000)
    // on a shared mount view -> honestly degrades to `agent:antigravity` / `antigravity-shared` (`L2`),
    // preserving child tool `bash` without fabricating a sub-session ID.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 2050,
            comm: "bash",
            ppid: 2000,
            starttime: 19_500,
            exe: Some("/usr/bin/bash"),
            cmdline: Some(&["bash", "-c", "ls"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let res_agy_child = probe.resolve("primary", 2050, 1000).unwrap();
    assert_eq!(res_agy_child.actor_id.as_str(), "agent:antigravity");
    assert_eq!(res_agy_child.session_id.as_str(), "antigravity-shared");
    assert_eq!(res_agy_child.tool.tool_name, "bash");
    assert_eq!(res_agy_child.trust_level, TrustLevel::L2);
    assert_eq!(res_agy_child.evidence, EvidenceSource::ProcLineage);

    // Case D: Synthetic PPID cycle (`3001 -> 3002 -> 3001`) terminates cleanly without hanging.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 3001,
            comm: "loop_a",
            ppid: 3002,
            starttime: 1,
            exe: Some("/bin/loop_a"),
            cmdline: None,
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 3002,
            comm: "loop_b",
            ppid: 3001,
            starttime: 2,
            exe: Some("/bin/loop_b"),
            cmdline: None,
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let res_cycle = probe.resolve("primary", 3001, 1000).unwrap();
    assert_eq!(res_cycle.trust_level, TrustLevel::L1);
    assert_eq!(res_cycle.evidence, EvidenceSource::UntrackedUid);
}

#[test]
fn l1_session_token_whitelists_only_epochfs_token_and_never_leaks_secrets() {
    let tmp = TempDir::new().unwrap();
    let fake_proc = tmp.path().join("proc");
    let runtime_dir = tmp.path().join("runtime");
    fs::create_dir_all(&fake_proc).unwrap();

    let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), runtime_dir.clone());
    let token = generate_token();
    probe
        .registry()
        .register(&ControlledSessionRecord {
            token: token.clone(),
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("tok-fallback-s1"),
            root_pid: 4000,
            root_starttime: 99_000,
            cgroup_scope: None,
            created_ns: now_unix_ns(),
            ended_ns: None,
        })
        .unwrap();

    let secret_marker = "sk-secret-DO-NOT-LEAK-9988776655";
    let github_marker = "ghp_TopSecretTokenValue1234567890";
    let token_kv = format!("EPOCHFS_SESSION_TOKEN={token}");
    let openai_kv = format!("OPENAI_API_KEY={secret_marker}");
    let gh_kv = format!("GITHUB_TOKEN={github_marker}");
    let fake_prefix_kv = format!("EPOCHFS_SESSION_TOKEN_EXTRA={secret_marker}");

    // Detached process (`ppid = 1`, no cgroup scope), carrying adjacent secret env vars.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 4050,
            comm: "node",
            ppid: 1,
            starttime: 99_050,
            exe: Some("/usr/bin/node"),
            cmdline: Some(&["node", "worker.js"]),
            cgroup: Some("0::/\n"),
            environ: Some(&[
                &openai_kv,
                &fake_prefix_kv,
                &token_kv,
                &gh_kv,
                "PATH=/usr/bin",
            ]),
        },
    );

    let resolved = probe.resolve("primary", 4050, 1000).unwrap();
    assert_eq!(resolved.actor_id.as_str(), "agent:antigravity");
    assert_eq!(resolved.session_id.as_str(), "tok-fallback-s1");
    assert_eq!(resolved.tool.tool_name, "node");
    assert_eq!(resolved.trust_level, TrustLevel::L1);
    assert_eq!(resolved.evidence, EvidenceSource::SessionToken);

    // Inspect Debug output of `resolved`, `probe`, and every persisted file under `runtime_dir`
    // to prove `OPENAI_API_KEY` / `GITHUB_TOKEN` never leaked into structs or disk state.
    let debug_dump = format!("{resolved:?}\n{probe:?}");
    assert!(!debug_dump.contains(secret_marker));
    assert!(!debug_dump.contains(github_marker));
    assert!(!debug_dump.contains("OPENAI_API_KEY"));
    assert!(!debug_dump.contains("GITHUB_TOKEN"));

    for entry in fs::read_dir(probe.registry().sessions_dir()).unwrap() {
        let content = fs::read_to_string(entry.unwrap().path()).unwrap();
        assert!(!content.contains(secret_marker));
        assert!(!content.contains(github_marker));
        assert!(!content.contains("OPENAI_API_KEY"));
    }
}

#[test]
fn l1_pid_cache_hit_within_5s_ttl_eviction_capacity_and_starttime_reuse_defense() {
    let tmp = TempDir::new().unwrap();
    let fake_proc = tmp.path().join("proc");
    let runtime_dir = tmp.path().join("runtime");
    fs::create_dir_all(&fake_proc).unwrap();

    // Part 1: Default 5s TTL hit + PID `starttime` reuse protection.
    let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), runtime_dir.clone());
    let token = generate_token();
    let scope = format!("epochfs-run-{token}.scope");
    probe
        .registry()
        .register(&ControlledSessionRecord {
            token: token.clone(),
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-cache-s1"),
            root_pid: 6000,
            root_starttime: 50_000,
            cgroup_scope: Some(scope.clone()),
            created_ns: now_unix_ns(),
            ended_ns: None,
        })
        .unwrap();

    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 6001,
            comm: "cargo",
            ppid: 6000,
            starttime: 50_010,
            exe: Some("/home/titi/.cargo/bin/cargo"),
            cmdline: Some(&["cargo", "check"]),
            cgroup: Some(&format!("0::/user.slice/{scope}\n")),
            environ: None,
        },
    );

    // Live observation populates the 5s LRU cache (`L3` + `CgroupScope`).
    let live = probe.resolve("primary", 6001, 1000).unwrap();
    assert_eq!(live.trust_level, TrustLevel::L3);
    assert_eq!(live.evidence, EvidenceSource::CgroupScope);
    assert_eq!(live.session_id.as_str(), "agy-cache-s1");

    // Process 6001 exits (`ENOENT`): within 5s, resolves to `L1` + `PidCache` with cached tool `cargo`.
    fs::remove_dir_all(fake_proc.join("6001")).unwrap();
    let cached = probe.resolve("primary", 6001, 1000).unwrap();
    assert_eq!(cached.actor_id.as_str(), "agent:antigravity");
    assert_eq!(cached.session_id.as_str(), "agy-cache-s1");
    assert_eq!(cached.tool.tool_name, "cargo");
    assert_eq!(cached.trust_level, TrustLevel::L1);
    assert_eq!(cached.evidence, EvidenceSource::PidCache);

    // Kernel reuses PID 6001 for an unrelated untracked process with a NEW `starttime` (`60_999 != 50_010`)!
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 6001,
            comm: "vim",
            ppid: 1,
            starttime: 60_999,
            exe: Some("/usr/bin/vim"),
            cmdline: Some(&["vim", "README.md"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let reused_live = probe.resolve("primary", 6001, 1000).unwrap();
    assert_eq!(reused_live.actor_id.as_str(), "user:local");
    assert_eq!(reused_live.session_id.as_str(), "local");
    assert_eq!(reused_live.tool.tool_name, "vim");
    assert_eq!(reused_live.trust_level, TrustLevel::L1);
    assert_eq!(reused_live.evidence, EvidenceSource::UntrackedUid);

    // Even when the reused untracked PID 6001 subsequently exits, the stale `agy-cache-s1` session
    // was already overwritten and MUST NOT resurrect!
    fs::remove_dir_all(fake_proc.join("6001")).unwrap();
    let reused_after_exit = probe.resolve("primary", 6001, 1000).unwrap();
    assert_eq!(reused_after_exit.actor_id.as_str(), "user:local");
    assert_eq!(reused_after_exit.session_id.as_str(), "local");
    assert_eq!(reused_after_exit.tool.tool_name, "unknown");
    assert_eq!(reused_after_exit.trust_level, TrustLevel::L1);
    assert_eq!(reused_after_exit.evidence, EvidenceSource::UntrackedUid);

    // Also verify `ProcLineage` rejects PID reuse of `root_pid` itself (`6000` with wrong `starttime`).
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 6000,
            comm: "unrelated_daemon",
            ppid: 1,
            starttime: 99_999, // != root_starttime 50_000
            exe: Some("/usr/bin/unrelated_daemon"),
            cmdline: None,
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 6002,
            comm: "sh",
            ppid: 6000,
            starttime: 100_000,
            exe: Some("/bin/sh"),
            cmdline: None,
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let wrong_root_st = probe.resolve("primary", 6002, 1000).unwrap();
    assert_eq!(wrong_root_st.actor_id.as_str(), "user:local");
    assert_eq!(wrong_root_st.evidence, EvidenceSource::UntrackedUid);

    // Part 2: TTL expiration eviction + 4096 bounded capacity eviction.
    let short_ttl_probe = LinuxAttributionProbe::with_roots_and_ttl(
        fake_proc.clone(),
        runtime_dir,
        Duration::from_millis(80),
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 6100,
            comm: "git",
            ppid: 1,
            starttime: 51_000,
            exe: Some("/usr/bin/git"),
            cmdline: None,
            cgroup: Some(&format!("0::/user.slice/{scope}\n")),
            environ: None,
        },
    );
    assert_eq!(
        short_ttl_probe
            .resolve("primary", 6100, 1000)
            .unwrap()
            .evidence,
        EvidenceSource::CgroupScope
    );
    fs::remove_dir_all(fake_proc.join("6100")).unwrap();
    assert_eq!(
        short_ttl_probe
            .resolve("primary", 6100, 1000)
            .unwrap()
            .evidence,
        EvidenceSource::PidCache
    );
    thread::sleep(Duration::from_millis(120));
    let expired = short_ttl_probe.resolve("primary", 6100, 1000).unwrap();
    assert_eq!(expired.actor_id.as_str(), "user:local");
    assert_eq!(expired.tool.tool_name, "unknown");
    assert_eq!(expired.evidence, EvidenceSource::UntrackedUid);

    // Capacity bound check (4096 entries): inserting 4097 PIDs evicts the oldest LRU PID.
    let base_pid = 10_000u32;
    for offset in 0..=(PID_CACHE_CAPACITY as u32) {
        let pid = base_pid + offset;
        write_fake_proc(
            &fake_proc,
            &FakeProcEntry {
                pid,
                comm: "git",
                ppid: 1,
                starttime: u64::from(pid),
                exe: Some("/usr/bin/git"),
                cmdline: None,
                cgroup: Some(&format!("0::/user.slice/{scope}\n")),
                environ: None,
            },
        );
        let _ = probe.resolve("primary", pid, 1000).unwrap();
        fs::remove_dir_all(fake_proc.join(pid.to_string())).unwrap();
    }
    // First PID (`base_pid`) was evicted when `base_pid + 4096` entered; latest PID remains cached.
    assert_eq!(
        probe.resolve("primary", base_pid, 1000).unwrap().evidence,
        EvidenceSource::UntrackedUid
    );
    assert_eq!(
        probe
            .resolve("primary", base_pid + PID_CACHE_CAPACITY as u32, 1000)
            .unwrap()
            .evidence,
        EvidenceSource::PidCache
    );
}

#[test]
fn tool_name_normalization_handles_pytest_antigravity_builtin_and_static_patcher() {
    let tmp = TempDir::new().unwrap();
    let fake_proc = tmp.path().join("proc");
    let runtime_dir = tmp.path().join("runtime");
    fs::create_dir_all(&fake_proc).unwrap();

    let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), runtime_dir);

    // 1) `python3 -B -m pytest -q` -> `tool_name = "pytest"`, `exe_basename = "python3.12"`
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 7001,
            comm: "python3",
            ppid: 1,
            starttime: 100,
            exe: Some("/usr/bin/python3.12"),
            cmdline: Some(&["python3", "-B", "-m", "pytest", "-q"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let t1 = probe.resolve("primary", 7001, 1000).unwrap().tool;
    assert_eq!(t1.tool_name, "pytest");
    assert_eq!(t1.exe_basename, "python3.12");

    // 2) `python3 /usr/bin/pytest tests/` -> `tool_name = "pytest"`
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 7002,
            comm: "pytest",
            ppid: 1,
            starttime: 101,
            exe: Some("/usr/bin/python3"),
            cmdline: Some(&["python3", "/usr/bin/pytest", "tests/"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let t2 = probe.resolve("primary", 7002, 1000).unwrap().tool;
    assert_eq!(t2.tool_name, "pytest");
    assert_eq!(t2.exe_basename, "python3");

    // 3) Regular `python3.10 scripts/bench_eval.py --suite pytest` MUST normalize `tool_name = "python3"`
    // while preserving `exe_basename = "python3.10"` (never misclassified as `"pytest"`!).
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 7003,
            comm: "python3.10",
            ppid: 1,
            starttime: 102,
            exe: Some("/usr/bin/python3.10"),
            cmdline: Some(&["python3.10", "scripts/bench_eval.py", "--suite", "pytest"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let t3 = probe.resolve("primary", 7003, 1000).unwrap().tool;
    assert_eq!(t3.tool_name, "python3");
    assert_eq!(t3.exe_basename, "python3.10");

    // 4) Antigravity `language_server` -> `tool_name = "antigravity-builtin"`, `exe_basename = "language_server"`
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 7004,
            comm: "language_server",
            ppid: 1,
            starttime: 103,
            exe: Some("/home/titi/.antigravity-server/bin/2.36.0/language_server"),
            cmdline: Some(&["language_server"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let t4 = probe.resolve("primary", 7004, 1000).unwrap().tool;
    assert_eq!(t4.tool_name, "antigravity-builtin");
    assert_eq!(t4.exe_basename, "language_server");

    // 5) `static_patcher (deleted)` -> strips `" (deleted)"` and preserves `"static_patcher"`.
    // Note: in fake_proc, symlink target literally ending in `" (deleted)"` mimics Linux unlinked binaries.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 7005,
            comm: "static_patcher",
            ppid: 1,
            starttime: 104,
            exe: Some("/tmp/build/static_patcher (deleted)"),
            cmdline: Some(&["/tmp/build/static_patcher"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let t5 = probe.resolve("primary", 7005, 1000).unwrap().tool;
    assert_eq!(t5.tool_name, "static_patcher");
    assert_eq!(t5.exe_basename, "static_patcher");
}

#[test]
fn linux_session_launcher_cgroup_mode_subreaper_mode_and_single_run_nonzero_exit() {
    let tmp = TempDir::new().unwrap();
    let workdir = tmp.path().join("work");
    fs::create_dir_all(&workdir).unwrap();

    // 1) Input validation checks.
    let bad_empty_actor = LaunchOptions {
        spec: LaunchSpec {
            actor_id: ActorId::new(""),
            session_id: SessionId::new("s1"),
            workdir: workdir.clone(),
            command: vec!["true".to_string()],
        },
        allow_cgroup: false,
        runtime_dir: Some(tmp.path().join("rt_bad")),
    };
    assert!(
        LinuxSessionLauncher
            .run_with_options(&bad_empty_actor)
            .is_err()
    );

    let bad_ctrl_session = LaunchOptions {
        spec: LaunchSpec {
            actor_id: ActorId::new("agent:test"),
            session_id: SessionId::new("bad\nsession"),
            workdir: workdir.clone(),
            command: vec!["true".to_string()],
        },
        allow_cgroup: false,
        runtime_dir: Some(tmp.path().join("rt_bad")),
    };
    assert!(
        LinuxSessionLauncher
            .run_with_options(&bad_ctrl_session)
            .is_err()
    );

    let bad_missing_workdir = LaunchOptions {
        spec: LaunchSpec {
            actor_id: ActorId::new("agent:test"),
            session_id: SessionId::new("s1"),
            workdir: tmp.path().join("does_not_exist"),
            command: vec!["true".to_string()],
        },
        allow_cgroup: false,
        runtime_dir: Some(tmp.path().join("rt_bad")),
    };
    assert!(
        LinuxSessionLauncher
            .run_with_options(&bad_missing_workdir)
            .is_err()
    );

    // 2) Non-zero exit code MUST execute `<cmd>` ONCE (both `allow_cgroup = true` and `false`).
    for (idx, allow_cgroup) in [(1, true), (2, false)] {
        let rt_dir = tmp.path().join(format!("rt_nonzero_{idx}"));
        let counter_file = workdir.join(format!("runs_{idx}.log"));
        let opts = LaunchOptions {
            spec: LaunchSpec {
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new(format!("nz-{idx}")),
                workdir: workdir.clone(),
                command: vec![
                    "sh".to_string(),
                    "-c".to_string(),
                    format!("echo run >> '{}' && exit 37", counter_file.display()),
                ],
            },
            allow_cgroup,
            runtime_dir: Some(rt_dir.clone()),
        };
        let rc = LinuxSessionLauncher.run_with_options(&opts).unwrap();
        assert_eq!(
            rc, 37,
            "expected exact exit status 37 (allow_cgroup={allow_cgroup})"
        );
        let lines: Vec<_> = fs::read_to_string(&counter_file)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "non-zero exit command must NEVER be executed twice (allow_cgroup={allow_cgroup})"
        );
        // Session record is marked ended (within 30s grace window).
        let sessions = SessionRegistry::new(rt_dir).active_or_recent_sessions();
        assert_eq!(sessions.len(), 1);
        assert!(sessions[0].ended_ns.is_some());
    }

    // 3) Live cgroup mode (`allow_cgroup = true`): probe the running child from parent process!
    let rt_cg = tmp.path().join("rt_live_cg");
    let pid_file_cg = workdir.join("cg_child.pid");
    let gate_file_cg = workdir.join("cg_release.gate");
    let probe_cg = LinuxAttributionProbe::new(rt_cg.clone());
    let has_systemd_user = systemd_user_usable();

    let cg_opts = LaunchOptions {
        spec: LaunchSpec {
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("live-cg-session"),
            workdir: workdir.clone(),
            command: vec![
                "sh".to_string(),
                "-c".to_string(),
                format!(
                    "test -n \"$EPOCHFS_SESSION_TOKEN\" && \
                     test \"$EPOCHFS_ACTOR\" = 'agent:antigravity' && \
                     test \"$EPOCHFS_SESSION\" = 'live-cg-session' && \
                     echo $$ > '{}' && \
                     while [ ! -f '{}' ]; do sleep 0.02; done",
                    pid_file_cg.display(),
                    gate_file_cg.display()
                ),
            ],
        },
        allow_cgroup: true,
        runtime_dir: Some(rt_cg),
    };

    let launcher_handle =
        thread::spawn(move || LinuxSessionLauncher::new().run_with_options(&cg_opts));

    let child_pid_cg = wait_for_pid_file(&pid_file_cg);
    let live_cg_attr = probe_cg.resolve("primary", child_pid_cg, 1000).unwrap();
    assert_eq!(live_cg_attr.actor_id.as_str(), "agent:antigravity");
    assert_eq!(live_cg_attr.session_id.as_str(), "live-cg-session");
    if has_systemd_user {
        assert_eq!(live_cg_attr.trust_level, TrustLevel::L3);
        assert_eq!(live_cg_attr.evidence, EvidenceSource::CgroupScope);
    } else {
        assert_eq!(live_cg_attr.trust_level, TrustLevel::L2);
        assert_eq!(live_cg_attr.evidence, EvidenceSource::ProcLineage);
    }
    fs::write(&gate_file_cg, b"go").unwrap();
    assert_eq!(launcher_handle.join().unwrap().unwrap(), 0);

    // 4) Subreaper mode (`allow_cgroup = false`) with double-forked orphan grandchild!
    // Intermediate shell spawns a backgrounded grandchild and exits; `PR_SET_CHILD_SUBREAPER`
    // reparents the orphan grandchild to this process (`root_pid`), NOT PID 1, preserving `L2`!
    let rt_sub = tmp.path().join("rt_live_subreaper");
    let orphan_pid_file = workdir.join("orphan.pid");
    let orphan_gate_file = workdir.join("orphan.gate");
    let probe_sub = LinuxAttributionProbe::new(rt_sub.clone());

    let sub_opts = LaunchOptions {
        spec: LaunchSpec {
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("live-subreaper-session"),
            workdir: workdir.clone(),
            command: vec![
                "sh".to_string(),
                "-c".to_string(),
                format!(
                    "(sh -c 'echo $$ > \"{}\"; while [ ! -f \"{}\" ]; do sleep 0.02; done' >/dev/null 2>&1 &) && sleep 0.05",
                    orphan_pid_file.display(),
                    orphan_gate_file.display()
                ),
            ],
        },
        allow_cgroup: false,
        runtime_dir: Some(rt_sub),
    };

    let rc_sub = LinuxSessionLauncher.run_with_options(&sub_opts).unwrap();
    assert_eq!(rc_sub, 0);

    let orphan_pid = wait_for_pid_file(&orphan_pid_file);
    // Verify kernel reparented the orphan grandchild to our subreaper (`std::process::id()`), NOT PID 1!
    let orphan_stat_raw = fs::read_to_string(format!("/proc/{orphan_pid}/stat")).unwrap();
    let orphan_stat = parse_proc_stat(&orphan_stat_raw).unwrap();
    assert_eq!(
        orphan_stat.ppid,
        std::process::id(),
        "PR_SET_CHILD_SUBREAPER must reparent orphaned grandchild to launcher PID"
    );

    // Within the 30s grace window, `LinuxAttributionProbe` attributes the reparented orphan to `L2` + `ProcLineage`!
    let orphan_attr = probe_sub.resolve("primary", orphan_pid, 1000).unwrap();
    assert_eq!(orphan_attr.actor_id.as_str(), "agent:antigravity");
    assert_eq!(orphan_attr.session_id.as_str(), "live-subreaper-session");
    assert_eq!(orphan_attr.trust_level, TrustLevel::L2);
    assert_eq!(orphan_attr.evidence, EvidenceSource::ProcLineage);

    // Release the orphan and reap it cleanly via a quick no-op launcher run.
    fs::write(&orphan_gate_file, b"done").unwrap();
    for _ in 0..50 {
        let _ = Command::new("true").status();
        thread::sleep(Duration::from_millis(10));
        if !Path::new(&format!("/proc/{orphan_pid}")).exists() {
            break;
        }
    }
    let cleanup_opts = LaunchOptions {
        spec: LaunchSpec {
            actor_id: ActorId::new("system:epochfs"),
            session_id: SessionId::new("reap-check"),
            workdir: workdir.clone(),
            command: vec!["true".to_string()],
        },
        allow_cgroup: false,
        runtime_dir: Some(tmp.path().join("rt_reap")),
    };
    assert_eq!(
        LinuxSessionLauncher
            .run_with_options(&cleanup_opts)
            .unwrap(),
        0
    );

    // 5) Signal termination returns `128 + signal` (SIGTERM = 15 -> 143) via `LauncherRuntime` trait,
    // and `allow_cgroup = true` preserves literal `$$` and `$HOME` arguments without `systemd-run` expansion.
    for (idx, allow_cgroup) in [(1, false), (2, true)] {
        let sig_rt = tmp.path().join(format!("rt_sig_{idx}"));
        let sig_opts = LaunchOptions {
            spec: LaunchSpec {
                actor_id: ActorId::new("agent:test"),
                session_id: SessionId::new(format!("sigterm-test-{idx}")),
                workdir: workdir.clone(),
                command: vec![
                    "sh".to_string(),
                    "-c".to_string(),
                    "test \"$1\" = '$$' && test \"$2\" = '$HOME' && kill -TERM $$".to_string(),
                    "sh".to_string(),
                    "$$".to_string(),
                    "$HOME".to_string(),
                ],
            },
            allow_cgroup,
            runtime_dir: Some(sig_rt),
        };
        assert_eq!(
            LinuxSessionLauncher.run_with_options(&sig_opts).unwrap(),
            143,
            "expected literal $$ / $HOME preservation and SIGTERM exit 143 (allow_cgroup={allow_cgroup})"
        );
    }
    let launcher_trait_ref: &dyn LauncherRuntime = &LinuxSessionLauncher;

    // 6) Verify `EPOCHFS_RUNTIME_DIR` resolution with `with_default_runtime()` and `LauncherRuntime::spawn_session`.
    let env_rt = tmp.path().join("rt_from_env");
    // SAFETY: No other test in this integration test binary reads `EPOCHFS_RUNTIME_DIR`
    // concurrently (all other tests pass explicit `runtime_dir` paths).
    unsafe {
        std::env::set_var("EPOCHFS_RUNTIME_DIR", &env_rt);
    }
    let default_probe = LinuxAttributionProbe::with_default_runtime().unwrap();
    assert_eq!(default_probe.registry().runtime_dir(), env_rt.as_path());
    let spawn_rc = launcher_trait_ref
        .spawn_session(&LaunchSpec {
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("trait-spawn"),
            workdir: tmp.path().to_path_buf(),
            command: vec!["true".to_string()],
        })
        .unwrap();
    assert_eq!(spawn_rc, 0);
    assert_eq!(
        default_probe.registry().active_or_recent_sessions()[0]
            .session_id
            .as_str(),
        "trait-spawn"
    );
    // SAFETY: Restore process environment after verification.
    unsafe {
        std::env::remove_var("EPOCHFS_RUNTIME_DIR");
    }
}

fn wait_for_pid_file(path: &Path) -> u32 {
    for _ in 0..250 {
        if let Ok(raw) = fs::read_to_string(path)
            && let Some(line) = raw.lines().next()
            && let Ok(pid) = line.trim().parse::<u32>()
            && pid > 0
        {
            return pid;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for pid file {}", path.display());
}

#[test]
fn mainstream_agents_windsurf_disambiguation_and_whitelisted_env_zero_leak_probe() {
    let tmp = TempDir::new().unwrap();
    let fake_proc = tmp.path().join("proc");
    let runtime_dir = tmp.path().join("runtime");
    fs::create_dir_all(&fake_proc).unwrap();

    let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), runtime_dir);

    // 1) Windsurf `language_server_linux_x64` + child `bash` -> `agent:windsurf` / `windsurf-shared`.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 8100,
            comm: "language_server",
            ppid: 1,
            starttime: 810,
            exe: Some("/home/dev/.codeium/windsurf/bin/language_server_linux_x64"),
            cmdline: Some(&["language_server_linux_x64"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 8101,
            comm: "bash",
            ppid: 8100,
            starttime: 811,
            exe: Some("/usr/bin/bash"),
            cmdline: Some(&["bash", "-c", "ls"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let ws_self = probe.resolve("primary", 8100, 1000).unwrap();
    assert_eq!(ws_self.actor_id.as_str(), "agent:windsurf");
    assert_eq!(ws_self.session_id.as_str(), "windsurf-shared");
    assert_eq!(ws_self.tool.tool_name, "windsurf-builtin");
    assert_eq!(ws_self.trust_level, TrustLevel::L2);
    assert_eq!(ws_self.evidence, EvidenceSource::ProcLineage);

    let ws_child = probe.resolve("primary", 8101, 1000).unwrap();
    assert_eq!(ws_child.actor_id.as_str(), "agent:windsurf");
    assert_eq!(ws_child.session_id.as_str(), "windsurf-shared");
    assert_eq!(ws_child.tool.tool_name, "bash");
    assert_eq!(ws_child.trust_level, TrustLevel::L2);

    // 2) JS/Python/gh agent wrappers & user-script non-false-positive check.
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 8200,
            comm: "node",
            ppid: 1,
            starttime: 820,
            exe: Some("/usr/bin/node"),
            cmdline: Some(&["node", "/usr/lib/node_modules/@openai/codex/bin/codex.js"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let codex = probe.resolve("primary", 8200, 1000).unwrap();
    assert_eq!(codex.actor_id.as_str(), "agent:codex");
    assert_eq!(codex.session_id.as_str(), "codex-shared");
    assert_eq!(codex.tool.tool_name, "codex");

    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 8201,
            comm: "node",
            ppid: 1,
            starttime: 821,
            exe: Some("/usr/bin/node"),
            cmdline: Some(&["node", "test.js", "--claude", "@anthropic-ai/claude-code"]),
            cgroup: Some("0::/\n"),
            environ: None,
        },
    );
    let plain_node = probe.resolve("primary", 8201, 1000).unwrap();
    assert_eq!(plain_node.actor_id.as_str(), "user:local");
    assert_eq!(plain_node.tool.tool_name, "node");
    assert_eq!(plain_node.evidence, EvidenceSource::UntrackedUid);

    // 3) Detached child (`ppid = 1`) carrying `CLAUDECODE=1` alongside raw Google/OpenAI secrets in `/proc/<pid>/environ`.
    let google_secret = "AIzaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGewQe";
    let openai_secret = "sk-detachedEnvSecretDoNotLeak123456";
    let google_kv = format!("GOOGLE_API_KEY={google_secret}");
    let openai_kv = format!("OPENAI_API_KEY={openai_secret}");
    write_fake_proc(
        &fake_proc,
        &FakeProcEntry {
            pid: 8300,
            comm: "git",
            ppid: 1,
            starttime: 830,
            exe: Some("/usr/bin/git"),
            cmdline: Some(&["git", "diff"]),
            cgroup: Some("0::/\n"),
            environ: Some(&[&google_kv, "ZED_TERM=true", "CLAUDECODE=1", &openai_kv]),
        },
    );
    let env_hit = probe.resolve("primary", 8300, 1000).unwrap();
    assert_eq!(env_hit.actor_id.as_str(), "agent:claude-code");
    assert_eq!(env_hit.session_id.as_str(), "claude-code-shared");
    assert_eq!(env_hit.tool.tool_name, "git");
    assert_eq!(env_hit.trust_level, TrustLevel::L1);
    assert_eq!(env_hit.evidence, EvidenceSource::SessionToken);

    let dump = format!("{env_hit:?}\n{probe:?}");
    assert!(!dump.contains(google_secret));
    assert!(!dump.contains(openai_secret));
    assert!(!dump.contains("GOOGLE_API_KEY"));
    assert!(!dump.contains("OPENAI_API_KEY"));
}
