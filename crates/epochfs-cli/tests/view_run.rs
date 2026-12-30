//! End-to-end Linux FUSE integration tests for `epochfs view run` and `epochfs view prune` (Mainline A).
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

    // Verify 100% L3 attribution for BOTH ReadSet reads and file writes from millisecond 0.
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

    // Write a dead-PID lease for sess-orphan.
    let leases_dir = env.state_dir.join("view_leases");
    fs::create_dir_all(&leases_dir).unwrap();
    fs::write(
        leases_dir.join("sess-orphan.json"),
        serde_json::to_string(&serde_json::json!({
            "view_id": "sess-orphan",
            "branch": "main",
            "mountpoint": fs::canonicalize(&orphan_dir).unwrap(),
            "owner_pid": 999_999_u32,
            "child_pid": 999_998_u32,
            "created_at_ms": 1_u64,
        }))
        .unwrap(),
    )
    .unwrap();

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
