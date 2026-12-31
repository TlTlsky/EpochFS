//! End-to-end Linux FUSE integration tests for `epochfs view run` and `epochfs view prune`.
#![cfg(target_os = "linux")]

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn epochfs_bin() -> &'static str {
    env!("CARGO_BIN_EXE_epochfs")
}

fn fuse_available() -> bool {
    let fuse_ok = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_ok();
    let fusermount_ok = Command::new("fusermount3")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    fuse_ok && fusermount_ok
}

struct ViewTestEnv {
    root: PathBuf,
    lower: PathBuf,
    state_dir: PathBuf,
    xdg_home: PathBuf,
    runtime_dir: PathBuf,
    primary_mount: PathBuf,
    extra_mounts: Vec<PathBuf>,
    daemon: Option<Child>,
}

impl ViewTestEnv {
    fn new(tag: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "epochfs_view_run_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let lower = root.join("lower");
        let state_dir = root.join("state");
        let xdg_home = root.join("xdg");
        let runtime_dir = root.join("run");
        let primary_mount = root.join("primary_mnt");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&xdg_home).unwrap();
        fs::create_dir_all(&runtime_dir).unwrap();
        fs::create_dir_all(&primary_mount).unwrap();
        fs::write(lower.join("seed.txt"), b"initial-seed-content\n").unwrap();

        let mut env = Self {
            root,
            lower,
            state_dir,
            xdg_home,
            runtime_dir,
            primary_mount,
            extra_mounts: Vec::new(),
            daemon: None,
        };
        env.run_cli(
            &[
                "init",
                "--lower",
                env.lower.to_str().unwrap(),
                "--state-dir",
                env.state_dir.to_str().unwrap(),
                "--name",
                "view-run-demo",
            ],
            0,
        );
        env.mount_primary();
        env
    }

    fn cmd(&self) -> Command {
        let mut c = Command::new(epochfs_bin());
        c.current_dir(&self.root)
            .env("XDG_STATE_HOME", &self.xdg_home)
            .env("EPOCHFS_RUNTIME_DIR", &self.runtime_dir)
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_FAILPOINT");
        c
    }

    fn run_cli(&self, args: &[&str], expected_code: i32) -> String {
        let out = self.cmd().args(args).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(expected_code),
            "CLI {args:?} failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn mount_primary(&mut self) {
        let ready = self.root.join("mount.ready");
        let child = self
            .cmd()
            .args([
                "mount",
                "--workspace",
                "view-run-demo",
                "--mountpoint",
                self.primary_mount.to_str().unwrap(),
                "--coalesce-ms",
                "0",
                "--ready-file",
                ready.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        self.daemon = Some(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if ready.is_file() {
                return;
            }
            thread::sleep(Duration::from_millis(25));
        }
        panic!("primary FUSE mount did not become ready");
    }

    fn list_views(&self) -> Vec<Value> {
        let out = self.run_cli(
            &["view", "list", "--workspace", "view-run-demo", "--json"],
            0,
        );
        serde_json::from_str(&out).unwrap()
    }
}

impl Drop for ViewTestEnv {
    fn drop(&mut self) {
        for m in self.extra_mounts.drain(..).rev() {
            let _ = Command::new("fusermount3")
                .args(["-u", m.to_str().unwrap()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            let _ = Command::new("fusermount3")
                .args(["-uz", m.to_str().unwrap()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        let _ = Command::new("fusermount3")
            .args(["-u", self.primary_mount.to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if let Some(mut d) = self.daemon.take() {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = d.try_wait() {
                    break;
                }
                thread::sleep(Duration::from_millis(25));
            }
            let _ = d.kill();
            let _ = d.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn find_non_ext4_dir() -> Option<PathBuf> {
    for cand in ["/dev/shm", "/run"] {
        let p = Path::new(cand);
        if p.is_dir() {
            let out = Command::new("stat")
                .args(["-f", "-c", "%T", cand])
                .output()
                .ok()?;
            let fstype = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if fstype != "ext2/ext3" && fstype != "ext4" {
                return Some(p.to_path_buf());
            }
        }
    }
    None
}

#[test]
fn view_run_auto_allocates_ext4_view_and_attributes_readset_and_writes_from_ms_zero() {
    if !fuse_available() {
        eprintln!("skipping FUSE test: /dev/fuse unavailable");
        return;
    }
    let env = ViewTestEnv::new("auto_l3");
    let report_file = env.root.join("child_env.json");

    let mut cmd = env.cmd();
    // Point XDG_RUNTIME_DIR at a non-ext4 tmpfs dir if available so fallback is exercised!
    if let Some(tmpfs_dir) = find_non_ext4_dir() {
        cmd.env("XDG_RUNTIME_DIR", &tmpfs_dir);
    } else {
        cmd.env_remove("XDG_RUNTIME_DIR");
    }

    let py = r#"
import json, os, sys
from pathlib import Path

cwd = os.getcwd()
with open("seed.txt", "r", encoding="utf-8") as f:
    seed = f.read()
Path("created_by_view_run.txt").write_text("hello-from-l3\n", encoding="utf-8")
info = {
    "cwd": cwd,
    "seed": seed,
    "EPOCHFS_WORKSPACE": os.environ.get("EPOCHFS_WORKSPACE"),
    "EPOCHFS_MOUNT": os.environ.get("EPOCHFS_MOUNT"),
    "EPOCHFS_ACTOR": os.environ.get("EPOCHFS_ACTOR"),
    "EPOCHFS_SESSION": os.environ.get("EPOCHFS_SESSION"),
    "EPOCHFS_VIEW_ID": os.environ.get("EPOCHFS_VIEW_ID"),
}
Path(sys.argv[1]).write_text(json.dumps(info), encoding="utf-8")
"#;

    let out = cmd
        .args([
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "agent:runner",
            "--session",
            "sess-zero-friction",
            "--",
            "python3",
            "-c",
            py,
            report_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "view run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let child_info: Value =
        serde_json::from_str(&fs::read_to_string(&report_file).unwrap()).unwrap();
    let view_mnt = PathBuf::from(child_info["EPOCHFS_MOUNT"].as_str().unwrap());
    assert_eq!(
        child_info["cwd"].as_str().unwrap(),
        view_mnt.to_str().unwrap()
    );
    assert_eq!(
        child_info["seed"].as_str().unwrap(),
        "initial-seed-content\n"
    );
    assert_eq!(
        child_info["EPOCHFS_WORKSPACE"].as_str().unwrap(),
        "view-run-demo"
    );
    assert_eq!(
        child_info["EPOCHFS_ACTOR"].as_str().unwrap(),
        "agent:runner"
    );
    assert_eq!(
        child_info["EPOCHFS_SESSION"].as_str().unwrap(),
        "sess-zero-friction"
    );
    assert_eq!(
        child_info["EPOCHFS_VIEW_ID"].as_str().unwrap(),
        "sess-zero-friction"
    );

    // Teardown removed the secondary view, its lease file, and the empty mountpoint dir.
    let views = env.list_views();
    assert_eq!(
        views.len(),
        1,
        "expected only primary view left, got: {views:?}"
    );
    assert!(
        !view_mnt.exists(),
        "empty auto-view dir should be cleaned up: {}",
        view_mnt.display()
    );
    assert!(
        !env.state_dir
            .join("view_leases")
            .join("sess-zero-friction.json")
            .exists(),
        "lease file should be removed after exit"
    );

    // Check the first read and write were attributed to the isolated session.
    let rs_out = env.run_cli(
        &[
            "readset",
            "show",
            "--workspace",
            "view-run-demo",
            "--session",
            "sess-zero-friction",
            "--json",
        ],
        0,
    );
    let rs_val: Value = serde_json::from_str(&rs_out).unwrap();
    let rs_entries = rs_val
        .as_array()
        .unwrap_or_else(|| rs_val["entries"].as_array().expect("readset entries array"));
    assert!(
        rs_entries.iter().any(|e| {
            e["rel_path"] == "seed.txt"
                && e["actor_id"] == "agent:runner"
                && e["session_id"] == "sess-zero-friction"
                && e["trust_level"] == "L3"
        }),
        "missing L3 ReadSet entry for seed.txt: {rs_val}"
    );

    let hist_out = env.run_cli(
        &[
            "history",
            "--workspace",
            "view-run-demo",
            "--session",
            "sess-zero-friction",
            "--json",
        ],
        0,
    );
    let hist_val: Value = serde_json::from_str(&hist_out).unwrap();
    let events = hist_val
        .as_array()
        .unwrap_or_else(|| hist_val["events"].as_array().expect("history events array"));
    assert!(
        events.iter().any(|e| {
            e["rel_path"] == "created_by_view_run.txt"
                && e["actor_id"] == "agent:runner"
                && e["session_id"] == "sess-zero-friction"
                && e["trust_level"] == "L3"
        }),
        "missing L3 write event for created_by_view_run.txt: {hist_val}"
    );
}

#[test]
fn view_run_forwards_nonzero_exit_code_and_cleans_up() {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("exit_code");
    let explicit_dir = env.root.join("explicit_exit_view");
    let out = env
        .cmd()
        .args([
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "agent:exiter",
            "--session",
            "sess-exit-42",
            "--dir",
            explicit_dir.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "exit 42",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(42));
    assert_eq!(env.list_views().len(), 1);
    assert!(!env.state_dir.join("view_leases/sess-exit-42.json").exists());
    assert!(!explicit_dir.exists());
}

#[test]
fn view_run_forwards_sigterm_and_cleans_up_view_and_lease() {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("sigterm");
    let ready_marker = env.root.join("child_ready");
    let mut child = env
        .cmd()
        .args([
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "agent:sig",
            "--session",
            "sess-sigterm",
            "--",
            "python3",
            "-c",
            "import pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text('ok'); time.sleep(60)",
            ready_marker.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !ready_marker.is_file() {
        thread::sleep(Duration::from_millis(25));
    }
    assert!(ready_marker.is_file(), "child never started inside view");
    assert_eq!(env.list_views().len(), 2, "secondary view should be live");
    assert!(
        env.state_dir
            .join("view_leases/sess-sigterm.json")
            .is_file()
    );

    let kill_status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(kill_status.success());

    let status = child.wait().unwrap();
    assert_eq!(
        status.code(),
        Some(143),
        "expected 128 + SIGTERM (143), got {status:?}"
    );
    assert_eq!(
        env.list_views().len(),
        1,
        "secondary view must be torn down on SIGTERM"
    );
    assert!(
        !env.state_dir.join("view_leases/sess-sigterm.json").exists(),
        "lease must be cleaned on SIGTERM"
    );
}

#[test]
fn view_run_sigterm_reaches_noninteractive_shell_descendants() {
    check_shell_descendant_cleanup(false);
}

#[test]
fn view_run_kills_term_ignoring_descendant_after_shell_exits() {
    check_shell_descendant_cleanup(true);
}

fn check_shell_descendant_cleanup(ignore_term: bool) {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("shell_term");
    let ready = env.root.join("grandchild-ready");
    let script = r#"
import os, pathlib, signal, sys, time
if os.environ["IGNORE_TERM"] == "1":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
ready = pathlib.Path(sys.argv[1])
tmp = ready.with_suffix('.tmp')
tmp.write_text(f'{os.getppid()} {os.getpgrp()} {os.getpid()}')
tmp.replace(ready)
time.sleep(30)
"#;
    // Keep the shell alive as the direct child while its descendant holds
    // the view as its cwd. Only the CLI wrapper receives the external TERM.
    let mut wrapper = env
        .cmd()
        .args([
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "tester",
            "--session",
            "shell-term",
            "--dir",
            "shell-view",
            "--",
            "sh",
            "-c",
            r#"python3 -c "$1" "$2" & wait "$!""#,
            "sh",
            script,
        ])
        .arg(&ready)
        .env("IGNORE_TERM", if ignore_term { "1" } else { "0" })
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready.is_file() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(25));
    }
    let ids: Vec<u32> = fs::read_to_string(&ready)
        .expect("grandchild never started")
        .split_whitespace()
        .map(|part| part.parse().unwrap())
        .collect();
    assert_eq!(ids[0], ids[1], "the shell should own its process group");
    assert_ne!(ids[1], wrapper.id());
    let sent = Instant::now();
    assert!(
        Command::new("kill")
            .args(["-TERM", &wrapper.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(wrapper.wait().unwrap().code(), Some(143));
    if ignore_term {
        // The shell exited on TERM but its child would otherwise sleep for 30s.
        assert!(
            sent.elapsed() >= Duration::from_secs(5),
            "grace period skipped"
        );
        assert!(
            sent.elapsed() < Duration::from_secs(20),
            "grandchild exited on its own"
        );
        // PID 1 may not have reaped the grandchild yet.
        if let Ok(stat) = fs::read_to_string(format!("/proc/{}/stat", ids[2])) {
            let mut fields = stat.rsplit_once(')').unwrap().1.split_ascii_whitespace();
            let state = fields.next().unwrap();
            let group = fields.nth(1).unwrap().parse::<u32>().unwrap();
            assert!(
                group != ids[1] || matches!(state, "Z" | "X" | "x"),
                "grandchild is still live: {stat}"
            );
        }
    }
    assert_eq!(env.list_views().len(), 1);
    assert!(!env.state_dir.join("view_leases/shell-term.json").exists());
    assert!(!env.root.join("shell-view").exists());
}

#[test]
fn live_lease_blocks_manual_replacement_even_when_the_mount_is_idle() {
    if !fuse_available() {
        return;
    }
    let mut env = ViewTestEnv::new("lease_reuse");
    let dir = env.root.join("reserved");
    env.extra_mounts.push(dir.clone());
    let create = [
        "view",
        "create",
        "--workspace",
        "view-run-demo",
        "--actor",
        "manual",
        "--session",
        "reserved",
        "--dir",
        "reserved",
    ];
    let remove = |flag, target| {
        env.cmd()
            .args([
                "view",
                "remove",
                "--workspace",
                "view-run-demo",
                flag,
                target,
            ])
            .output()
            .unwrap()
    };
    env.run_cli(&create, 0);
    // Simulate a live wrapper whose child has changed cwd outside the mount.
    // There is no open reference to make fusermount reject this operation.
    let leases = env.state_dir.join("view_leases");
    fs::create_dir_all(&leases).unwrap();
    let lease = leases.join("reserved.json");
    let record = serde_json::to_vec(&serde_json::json!({
        "view_id": "reserved",
        "branch": "main",
        "mountpoint": fs::canonicalize(&dir).unwrap(),
        "owner_pid": std::process::id(),
    }))
    .unwrap();
    fs::write(&lease, &record).unwrap();
    for (flag, target) in [("--view-id", "reserved"), ("--dir", "./reserved")] {
        let result = remove(flag, target);
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("active lease"));
    }
    assert_eq!(env.list_views().len(), 2);
    fs::remove_file(&lease).unwrap();
    assert!(remove("--dir", "reserved").status.success());

    // Also cover external detach while the lease owner is still alive.
    fs::write(&lease, &record).unwrap();
    let result = env.cmd().args(create).output().unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("active lease"));
    assert_eq!(env.list_views().len(), 1);
    fs::remove_file(lease).unwrap();
    env.run_cli(&create, 0);
    assert!(remove("--view-id", "reserved").status.success());
}

#[test]
fn view_run_rejects_unremovable_mountpoints_before_spawning() {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("ambiguous");
    let marker = env.root.join("ran");
    env.run_cli(
        &[
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "tester",
            "--session",
            "ambiguous",
            "--dir",
            "trailing-space ",
            "--",
            "touch",
            marker.to_str().unwrap(),
        ],
        1,
    );
    assert!(!marker.exists());
    assert!(!env.root.join("trailing-space ").exists());
    assert_eq!(env.list_views().len(), 1);
}

#[test]
fn view_prune_removes_orphaned_views_and_preserves_active_occupied_views() {
    if !fuse_available() {
        return;
    }
    let mut env = ViewTestEnv::new("prune");
    let orphan_dir = env.root.join("v_orphan");
    let idle_dir = env.root.join("v_idle");
    let active_dir = env.root.join("v_active");
    env.extra_mounts
        .extend([orphan_dir.clone(), idle_dir.clone(), active_dir.clone()]);

    for (sess, dir) in [
        ("sess-orphan", &orphan_dir),
        ("sess-idle", &idle_dir),
        ("sess-active", &active_dir),
    ] {
        env.run_cli(
            &[
                "view",
                "create",
                "--workspace",
                "view-run-demo",
                "--actor",
                "agent:p",
                "--session",
                sess,
                "--dir",
                dir.to_str().unwrap(),
            ],
            0,
        );
    }

    // Use impossible Linux PIDs so this remains deterministic on large systems.
    let leases_dir = env.state_dir.join("view_leases");
    fs::create_dir_all(&leases_dir).unwrap();
    fs::write(
        leases_dir.join("sess-orphan.json"),
        serde_json::to_string(&serde_json::json!({
            "view_id": "sess-orphan",
            "branch": "main",
            "mountpoint": fs::canonicalize(&orphan_dir).unwrap(),
            "owner_pid": u32::MAX,
            "child_pid": u32::MAX - 1,
            "created_at_ms": 1_u64,
        }))
        .unwrap(),
    )
    .unwrap();

    // A stale lease is metadata, never permission to delete a directory from disk.
    let unrelated = env.root.join("unrelated");
    fs::create_dir(&unrelated).unwrap();
    for branch in ["main", "fork"] {
        fs::write(
            leases_dir.join(format!("stale-{branch}.json")),
            serde_json::to_vec(&serde_json::json!({
                "view_id": format!("stale-{branch}"),
                "branch": branch,
                "mountpoint": unrelated,
                "owner_pid": u32::MAX,
            }))
            .unwrap(),
        )
        .unwrap();
    }

    // Occupy active_dir with a live child whose CWD is inside active_dir (no lease file!).
    let mut occupier = Command::new("sleep")
        .arg("60")
        .current_dir(&active_dir)
        .spawn()
        .unwrap();

    let dry_out = env.run_cli(
        &[
            "view",
            "prune",
            "--workspace",
            "view-run-demo",
            "--dry-run",
            "--json",
        ],
        0,
    );
    let dry_val: Value = serde_json::from_str(&dry_out).unwrap();
    assert_eq!(dry_val["dry_run"], true);
    assert!(leases_dir.join("stale-main.json").is_file());
    assert_eq!(
        dry_val["stale_leases_removed"],
        serde_json::json!(["stale-main"])
    );
    let dry_pruned: Vec<&str> = dry_val["pruned"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["view_id"].as_str().unwrap())
        .collect();
    assert!(dry_pruned.contains(&"sess-orphan"), "{dry_val}");
    assert!(dry_pruned.contains(&"sess-idle"), "{dry_val}");
    assert!(!dry_pruned.contains(&"sess-active"), "{dry_val}");
    assert_eq!(env.list_views().len(), 4, "dry-run must not unmount views");

    let real_out = env.run_cli(
        &["view", "prune", "--workspace", "view-run-demo", "--json"],
        0,
    );
    let real_val: Value = serde_json::from_str(&real_out).unwrap();
    let real_pruned: Vec<&str> = real_val["pruned"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["view_id"].as_str().unwrap())
        .collect();
    assert!(real_pruned.contains(&"sess-orphan"), "{real_val}");
    assert!(real_pruned.contains(&"sess-idle"), "{real_val}");
    assert!(!real_pruned.contains(&"sess-active"), "{real_val}");
    assert!(!leases_dir.join("sess-orphan.json").exists());
    assert!(!leases_dir.join("stale-main.json").exists());
    assert!(leases_dir.join("stale-fork.json").is_file());
    assert!(unrelated.is_dir());
    assert!(idle_dir.is_dir(), "manual mountpoint must be preserved");

    let remaining: Vec<String> = env
        .list_views()
        .into_iter()
        .map(|v| v["view_id"].as_str().unwrap().to_string())
        .collect();
    assert!(remaining.contains(&"primary".to_string()), "{remaining:?}");
    assert!(
        remaining.contains(&"sess-active".to_string()),
        "{remaining:?}"
    );
    assert_eq!(remaining.len(), 2, "{remaining:?}");

    let _ = occupier.kill();
    let _ = occupier.wait();
}

#[test]
fn view_run_rejects_nested_or_non_ext4_explicit_dir() {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("reject_dir");
    let nested = env.lower.join("bad_nested_view");
    let out_nested = env
        .cmd()
        .args([
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "agent:bad",
            "--session",
            "sess-nested",
            "--dir",
            nested.to_str().unwrap(),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!out_nested.status.success());
    let nested_err = String::from_utf8_lossy(&out_nested.stderr);
    assert!(
        nested_err.contains("nested") || nested_err.contains("overlap"),
        "expected overlap/nested error, got: {nested_err}"
    );
    assert!(!nested.exists());

    if let Some(tmpfs_dir) = find_non_ext4_dir() {
        let non_ext4 = tmpfs_dir.join(format!("epochfs_bad_tmpfs_{}", std::process::id()));
        let out_fs = env
            .cmd()
            .args([
                "view",
                "run",
                "--workspace",
                "view-run-demo",
                "--actor",
                "agent:bad",
                "--session",
                "sess-tmpfs",
                "--dir",
                non_ext4.to_str().unwrap(),
                "--",
                "true",
            ])
            .output()
            .unwrap();
        assert!(!out_fs.status.success());
        let fs_err = String::from_utf8_lossy(&out_fs.stderr);
        assert!(
            fs_err.contains("ext4"),
            "expected ext4 validation error, got: {fs_err}"
        );
        assert!(!non_ext4.exists());
    }
}

#[test]
fn view_run_preserves_user_directories_on_success_and_error() {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("preserve");
    let dir = env.root.join("existing");
    fs::create_dir(&dir).unwrap();
    let run = |session, command| {
        env.cmd()
            .args([
                "view",
                "run",
                "--workspace",
                "view-run-demo",
                "--actor",
                "tester",
                "--session",
                session,
                "--dir",
                "existing",
                "--",
                command,
            ])
            .output()
            .unwrap()
            .status
    };
    assert!(run("ok", "true").success());
    assert!(dir.is_dir());
    assert!(!run("spawn-failed", "/epochfs/nonexistent-executable").success());
    assert!(dir.is_dir());
    assert!(!run("primary", "true").success());
    assert!(dir.is_dir());
    assert_eq!(env.list_views().len(), 1);
    assert!(!env.state_dir.join("view_leases/spawn-failed.json").exists());
}

#[test]
fn view_lease_directory_symlink_blocks_run_and_prune() {
    if !fuse_available() {
        return;
    }
    let env = ViewTestEnv::new("lease_symlink");
    let outside = env.root.join("outside");
    fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, env.state_dir.join("view_leases")).unwrap();
    let marker = env.root.join("ran");
    env.run_cli(
        &[
            "view",
            "run",
            "--workspace",
            "view-run-demo",
            "--actor",
            "tester",
            "--session",
            "untracked",
            "--",
            "touch",
            marker.to_str().unwrap(),
        ],
        1,
    );
    assert!(!marker.exists());
    assert_eq!(env.list_views().len(), 1);
    env.run_cli(&["view", "prune", "--workspace", "view-run-demo"], 1);
    assert!(fs::read_dir(&outside).unwrap().next().is_none());
}
