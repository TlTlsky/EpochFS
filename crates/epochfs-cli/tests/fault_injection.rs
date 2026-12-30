//! Real-FUSE Fault-Injection Integration Suite (`FI-1`..`FI-5`,,).
#![cfg(target_os = "linux")]
//!
//! Spawns the real `epochfs` binary (`CARGO_BIN_EXE_epochfs`) with real FUSE mounts,
//! sets `EPOCHFS_FAILPOINT` strictly in the spawned daemon's environment (never in-process),
//! verifies `SIGKILL` death, `fusermount3 -uz` cleanup, `epochfs fsck --json` repair,
//! `lost+found/` quarantine + `manifest.json`, `RecoverySync` audit events, and post-recovery
//! remount + continued work (`write`, `checkpoint create`, `git status`).

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use epochfs_core::model::ContentHash;
use serde_json::Value;

/// Serialize FUSE-mounting tests in this binary so mountpoints and `/proc/self/mountinfo`
/// assertions never interfere across parallel test threads.
static TEST_SERIAL_LOCK: Mutex<()> = Mutex::new(());
static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn epochfs_bin() -> &'static str {
    env!("CARGO_BIN_EXE_epochfs")
}

fn workspace_target_dir() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .join("target")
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

fn is_mounted(mountpoint: &Path) -> bool {
    let Ok(raw) = fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    let target = fs::canonicalize(mountpoint).unwrap_or_else(|_| mountpoint.to_path_buf());
    raw.lines().any(|line| {
        line.split_whitespace()
            .nth(4)
            .is_some_and(|mp| Path::new(mp) == target)
    })
}

fn wait_for_ready_file(ready_file: &Path, child: &mut Child, timeout: Duration) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(meta) = fs::metadata(ready_file)
            && meta.len() > 0
        {
            return;
        }
        if let Some(status) = child.try_wait().expect("poll child") {
            panic!(
                "epochfs mount exited before ready file '{}' appeared: {status:?}",
                ready_file.display()
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!(
        "timed out after {timeout:?} waiting for ready file '{}'",
        ready_file.display()
    );
}

fn wait_for_sigkill(child: &mut Child, timeout: Duration) -> ExitStatus {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Some(status) = child.try_wait().expect("poll child") {
            assert_eq!(
                status.signal(),
                Some(9),
                "expected daemon death by SIGKILL (signal 9), got {status:?}"
            );
            return status;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out after {timeout:?} waiting for daemon SIGKILL");
}

fn run_fusermount_lazy_unmount(mountpoint: &Path) {
    let _ = Command::new("fusermount3")
        .arg("-uz")
        .arg(mountpoint)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

struct TestWorkspace {
    root: PathBuf,
    lower: PathBuf,
    mnt: PathBuf,
    state_home: PathBuf,
    runtime_dir: PathBuf,
    ready_file: PathBuf,
    children: Vec<Child>,
}

impl TestWorkspace {
    fn new(tag: &str) -> Self {
        let base = workspace_target_dir().join("fault-fi-tmp");
        fs::create_dir_all(&base).expect("create target/fault-fi-tmp");
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = base.join(format!("{tag}-{}-{seq}", std::process::id()));
        if root.exists() {
            let _ = fs::remove_dir_all(&root);
        }
        let lower = root.join("lower");
        let mnt = root.join("mnt");
        let state_home = root.join("state");
        let runtime_dir = root.join("runtime");
        let ready_file = root.join("ready");
        fs::create_dir_all(&lower).expect("create lower");
        fs::create_dir_all(&mnt).expect("create mnt");
        fs::create_dir_all(&state_home).expect("create state_home");
        fs::create_dir_all(&runtime_dir).expect("create runtime_dir");
        Self {
            root,
            lower,
            mnt,
            state_home,
            runtime_dir,
            ready_file,
            children: Vec::new(),
        }
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(epochfs_bin());
        cmd.args(args)
            .env("XDG_STATE_HOME", &self.state_home)
            .env("EPOCHFS_RUNTIME_DIR", &self.runtime_dir)
            .env_remove("EPOCHFS_FAILPOINT");
        cmd
    }

    fn run_output(&self, args: &[&str]) -> Output {
        self.cmd(args)
            .output()
            .unwrap_or_else(|e| panic!("failed to run epochfs {:?}: {e}", args))
    }

    fn run_ok(&self, args: &[&str]) -> String {
        let out = self.run_output(args);
        assert!(
            out.status.success(),
            "epochfs {:?} failed (status={:?})\nstdout:\n{}\nstderr:\n{}",
            args,
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn run_json(&self, args: &[&str]) -> Value {
        let stdout = self.run_ok(args);
        serde_json::from_str(&stdout).unwrap_or_else(|e| {
            panic!(
                "failed to parse JSON from epochfs {:?}: {e}\nraw:\n{stdout}",
                args
            )
        })
    }

    fn git(&self, dir: &Path, args: &[&str]) -> Output {
        Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap_or_else(|e| panic!("failed to run git {:?}: {e}", args))
    }

    fn init_git_and_epochfs(&self, ws_name: &str, seed_files: &[(&str, &str)]) {
        for (rel, content) in seed_files {
            let p = self.lower.join(rel);
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent).expect("create seed parent");
            }
            fs::write(&p, content).expect("write seed file");
        }
        let out = self.git(&self.lower, &["init", "-q"]);
        assert!(out.status.success(), "git init failed: {out:?}");
        let out = self.git(&self.lower, &["add", "."]);
        assert!(out.status.success(), "git add failed: {out:?}");
        let out = self.git(
            &self.lower,
            &[
                "-c",
                "user.name=fault-test",
                "-c",
                "user.email=fault@local",
                "commit",
                "-qm",
                "seed",
            ],
        );
        assert!(out.status.success(), "git commit failed: {out:?}");

        let lower_str = self.lower.to_str().expect("utf8 lower");
        self.run_ok(&["init", "--lower", lower_str, "--name", ws_name]);
    }

    fn spawn_mount(&mut self, coalesce_ms: u64, failpoint: Option<&str>) -> usize {
        let _ = fs::remove_file(&self.ready_file);
        let lower_str = self.lower.to_str().expect("utf8 lower");
        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        let rf_str = self.ready_file.to_str().expect("utf8 ready_file");
        let coal_str = coalesce_ms.to_string();

        let mut cmd = self.cmd(&[
            "mount",
            "--lower",
            lower_str,
            "--mountpoint",
            mnt_str,
            "--ready-file",
            rf_str,
            "--coalesce-ms",
            &coal_str,
        ]);
        if let Some(fp) = failpoint {
            cmd.env("EPOCHFS_FAILPOINT", fp);
        }
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        let mut child = cmd.spawn().expect("spawn epochfs mount");
        wait_for_ready_file(&self.ready_file, &mut child, Duration::from_secs(10));
        self.children.push(child);
        self.children.len() - 1
    }

    fn unmount_clean(&mut self, child_idx: usize) {
        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        self.run_ok(&["unmount", "--mountpoint", mnt_str]);
        let status = self.children[child_idx]
            .wait()
            .expect("wait unmounted daemon");
        assert!(
            status.success(),
            "expected clean daemon exit after unmount, got {status:?}"
        );
    }

    fn wait_daemon_crash(&mut self, child_idx: usize) {
        let _ = wait_for_sigkill(&mut self.children[child_idx], Duration::from_secs(10));
        self.cleanup_mountpoint();
    }

    fn kill_daemon_sigkill(&mut self, child_idx: usize) {
        self.children[child_idx].kill().expect("send SIGKILL");
        let _ = wait_for_sigkill(&mut self.children[child_idx], Duration::from_secs(5));
        self.cleanup_mountpoint();
    }

    fn cleanup_mountpoint(&self) {
        run_fusermount_lazy_unmount(&self.mnt);
        let start = Instant::now();
        while is_mounted(&self.mnt) && start.elapsed() < Duration::from_secs(3) {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !is_mounted(&self.mnt),
            "mountpoint '{}' still mounted after fusermount3 -uz",
            self.mnt.display()
        );
    }

    fn fsck_offline_json(&self) -> Value {
        let lower_str = self.lower.to_str().expect("utf8 lower");
        self.run_json(&["fsck", "--lower", lower_str, "--json"])
    }

    fn fsck_online_json(&self) -> Value {
        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        self.run_json(&["fsck", "--mount", mnt_str, "--json"])
    }

    fn verify_continue_working(&mut self, new_file: &str, cp_name: &str) {
        let idx = self.spawn_mount(50, None);
        write_and_fsync(
            &self.mnt.join(new_file),
            format!("post-recovery-{cp_name}\n").as_bytes(),
        )
        .expect("write post-recovery file");

        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        self.run_ok(&[
            "checkpoint",
            "create",
            "--mount",
            mnt_str,
            cp_name,
            "--json",
        ]);

        let git_out = self.git(&self.mnt, &["status", "--short"]);
        assert!(
            git_out.status.success(),
            "git status in recovered mount failed: {git_out:?}"
        );

        let online = self.fsck_online_json();
        assert_eq!(online["ok"], Value::Bool(true), "online fsck: {online}");
        assert_eq!(
            online["dangling_refs"],
            Value::from(0),
            "online fsck: {online}"
        );

        self.unmount_clean(idx);
        let offline = self.fsck_offline_json();
        assert_eq!(offline["ok"], Value::Bool(true), "offline fsck: {offline}");
        assert_eq!(
            offline["dangling_refs"],
            Value::from(0),
            "offline fsck: {offline}"
        );
    }
}

impl Drop for TestWorkspace {
    fn drop(&mut self) {
        for child in &mut self.children {
            if let Ok(None) = child.try_wait() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        run_fusermount_lazy_unmount(&self.mnt);
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn write_and_fsync(path: &Path, data: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    f.write_all(data)?;
    f.sync_all()?;
    drop(f);
    Ok(())
}

fn write_without_fsync(path: &Path, data: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    f.write_all(data)?;
    drop(f);
    Ok(())
}

fn read_dir_count(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    fs::read_dir(dir).map(|rd| rd.count()).unwrap_or(0)
}

fn manifest_items(manifest: &Value) -> &[Value] {
    if let Some(arr) = manifest.as_array() {
        arr
    } else if let Some(arr) = manifest.get("items").and_then(Value::as_array) {
        arr
    } else {
        panic!("unexpected lost+found manifest shape: {manifest}");
    }
}

fn checkpoint_names(list_json: &Value) -> Vec<String> {
    list_json
        .as_array()
        .expect("checkpoint list array")
        .iter()
        .filter_map(|v| v.get("name").and_then(Value::as_str).map(ToOwned::to_owned))
        .collect()
}

#[test]
fn fi1_cas_tmp_partial_cleans_part_and_preserves_cp0() {
    if !fuse_available() {
        eprintln!("skipping fi1_cas_tmp_partial: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = TestWorkspace::new("fi1");
    ws.init_git_and_epochfs("fi1-ws", &[("a.txt", "baseline-fi1\n")]);

    // Baseline mount + checkpoint cp0.
    let idx0 = ws.spawn_mount(50, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);
    ws.unmount_clean(idx0);

    // Mount with FI-1 failpoint (`cas_tmp_partial`) and trigger CAS temp write.
    let idx1 = ws.spawn_mount(50, Some("cas_tmp_partial"));
    let _ = write_and_fsync(&ws.mnt.join("fi1_new.txt"), b"fi1-partial-cas-payload\n");
    ws.wait_daemon_crash(idx1);

    let fsck = ws.fsck_offline_json();
    assert_eq!(fsck["ok"], Value::Bool(true), "fsck: {fsck}");
    assert_eq!(fsck["dangling_refs"], Value::from(0), "fsck: {fsck}");
    assert!(
        fsck["temp"]["cas_tmp_removed"].as_u64().unwrap_or(0) >= 1,
        "expected temp.cas_tmp_removed >= 1, got {fsck}"
    );
    assert_eq!(
        fsck["temp"]["residue_remaining"],
        Value::from(0),
        "expected residue_remaining == 0, got {fsck}"
    );

    let state_dir = PathBuf::from(fsck["state_dir"].as_str().expect("state_dir in fsck"));
    assert_eq!(
        read_dir_count(&state_dir.join("cas/tmp")),
        0,
        "cas/tmp must be empty after fsck"
    );

    // Verify cp0 is diffable/restorable and workspace continues working cleanly.
    let lower_str = ws.lower.to_str().unwrap().to_string();
    ws.run_ok(&["diff", "--lower", &lower_str, "@cp:cp0"]);
    ws.verify_continue_working("after_fi1.txt", "cp1");
}

#[test]
fn fi2_before_wal_commit_aborts_tx_quarantines_dirty_and_reverts() {
    if !fuse_available() {
        eprintln!("skipping fi2_before_wal_commit: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = TestWorkspace::new("fi2");
    ws.init_git_and_epochfs("fi2-ws", &[("a.txt", "committed-v0\n")]);

    let idx0 = ws.spawn_mount(50, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);
    ws.unmount_clean(idx0);

    // Remount with FI-2 (`before_wal_commit`) and overwrite tracked a.txt.
    let idx1 = ws.spawn_mount(50, Some("before_wal_commit"));
    let dirty_bytes = b"dirty-uncommitted-fi2\n";
    let _ = write_and_fsync(&ws.mnt.join("a.txt"), dirty_bytes);
    ws.wait_daemon_crash(idx1);

    let fsck = ws.fsck_offline_json();
    assert_eq!(fsck["ok"], Value::Bool(true), "fsck: {fsck}");
    assert_eq!(fsck["dangling_refs"], Value::from(0), "fsck: {fsck}");
    assert!(
        fsck["wal"]["aborted_txs"].as_u64().unwrap_or(0) >= 1,
        "expected wal.aborted_txs >= 1, got {fsck}"
    );
    assert_eq!(
        fsck["lower_sync"]["triggered"],
        Value::Bool(true),
        "expected lower_sync.triggered == true, got {fsck}"
    );

    // Lower file must be reverted to committed content.
    assert_eq!(
        fs::read_to_string(ws.lower.join("a.txt")).expect("read reverted a.txt"),
        "committed-v0\n"
    );

    // Verify lost+found manifest contains a.txt with the dirty bytes.
    let lf_dir = PathBuf::from(
        fsck["lower_sync"]["lost_found_dir"]
            .as_str()
            .expect("lost_found_dir in fsck"),
    );
    let manifest_raw =
        fs::read_to_string(lf_dir.join("manifest.json")).expect("read manifest.json");
    let manifest: Value = serde_json::from_str(&manifest_raw).expect("parse manifest.json");
    let items = manifest_items(&manifest);
    let dirty_hash = ContentHash::of(dirty_bytes).to_hex();
    assert!(
        items.iter().any(|item| {
            item.get("original_path").and_then(Value::as_str) == Some("a.txt")
                && item.get("kind").and_then(Value::as_str) == Some("lower_dirty")
                && item.get("blake3").and_then(Value::as_str) == Some(dirty_hash.as_str())
        }),
        "expected a.txt lower_dirty item with hash {dirty_hash} in manifest: {manifest}"
    );
    assert_eq!(
        fs::read(lf_dir.join("lower/a.txt")).expect("read quarantined a.txt"),
        dirty_bytes
    );

    // Verify RecoverySync event recorded in history.
    let lower_str = ws.lower.to_str().unwrap().to_string();
    let hist = ws.run_json(&[
        "history",
        "--lower",
        &lower_str,
        "--op",
        "recoverysync",
        "--json",
    ]);
    let evs = hist.as_array().expect("history array");
    assert!(
        evs.iter()
            .any(|e| e.get("op").and_then(Value::as_str) == Some("RecoverySync")),
        "expected RecoverySync event in history: {hist}"
    );

    ws.verify_continue_working("after_fi2.txt", "cp1");
}

#[test]
fn fi3_checkpoint_mid_write_leaves_no_partial_cp_and_retries_cleanly() {
    if !fuse_available() {
        eprintln!("skipping fi3_checkpoint_mid_write: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = TestWorkspace::new("fi3");
    ws.init_git_and_epochfs("fi3-ws", &[("a.txt", "cp0-base\n")]);

    let idx0 = ws.spawn_mount(50, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);
    ws.unmount_clean(idx0);

    // Mount with FI-3 (`checkpoint_mid_write`), commit a normal file write, then create cpX.
    let idx1 = ws.spawn_mount(50, Some("checkpoint_mid_write"));
    write_and_fsync(&ws.mnt.join("b.txt"), b"before-cpX\n").expect("write b.txt");
    thread::sleep(Duration::from_millis(120));

    let cp_out = ws.run_output(&["checkpoint", "create", "--mount", &mnt_str, "cpX", "--json"]);
    assert!(
        !cp_out.status.success(),
        "expected checkpoint create cpX to fail when daemon dies"
    );
    ws.wait_daemon_crash(idx1);

    let fsck = ws.fsck_offline_json();
    assert_eq!(fsck["ok"], Value::Bool(true), "fsck: {fsck}");
    assert_eq!(fsck["dangling_refs"], Value::from(0), "fsck: {fsck}");
    assert!(
        fsck["wal"]["aborted_txs"].as_u64().unwrap_or(0) >= 1,
        "expected aborted_txs >= 1, got {fsck}"
    );

    let lower_str = ws.lower.to_str().unwrap().to_string();
    let cps = ws.run_json(&["checkpoint", "list", "--lower", &lower_str, "--json"]);
    let names = checkpoint_names(&cps);
    assert!(
        names.iter().any(|n| n == "cp0"),
        "cp0 must remain intact: {cps}"
    );
    assert!(
        !names.iter().any(|n| n == "cpX"),
        "partial cpX must not appear in checkpoint list: {cps}"
    );

    // Remount without failpoint: cpX must now succeed cleanly.
    let idx2 = ws.spawn_mount(50, None);
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cpX", "--json"]);
    ws.run_ok(&[
        "checkpoint",
        "inspect",
        "--mount",
        &mnt_str,
        "cp0",
        "--json",
    ]);
    ws.unmount_clean(idx2);

    ws.verify_continue_working("after_fi3.txt", "cp1");
}

#[test]
fn fi4_restore_mid_apply_reverts_to_pre_restore_and_retry_converges() {
    if !fuse_available() {
        eprintln!("skipping fi4_restore_mid_apply: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let seed: Vec<(&str, &str)> = vec![
        ("f1.txt", "v0-1\n"),
        ("f2.txt", "v0-2\n"),
        ("f3.txt", "v0-3\n"),
        ("f4.txt", "v0-4\n"),
        ("f5.txt", "v0-5\n"),
        ("f6.txt", "v0-6\n"),
    ];
    let mut ws = TestWorkspace::new("fi4");
    ws.init_git_and_epochfs("fi4-ws", &seed);

    let idx0 = ws.spawn_mount(50, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);
    ws.unmount_clean(idx0);

    // Mount with FI-4 (`restore_mid_apply`), modify all 6 files and commit past coalesce window.
    let idx1 = ws.spawn_mount(50, Some("restore_mid_apply"));
    for i in 1..=6 {
        write_and_fsync(
            &ws.mnt.join(format!("f{i}.txt")),
            format!("v1-{i}\n").as_bytes(),
        )
        .expect("write v1 file");
    }
    thread::sleep(Duration::from_millis(120));

    let restore_out = ws.run_output(&["restore", "--mount", &mnt_str, "cp0", "--json"]);
    assert!(
        !restore_out.status.success(),
        "expected restore cp0 to fail when daemon hits restore_mid_apply"
    );
    ws.wait_daemon_crash(idx1);

    let fsck = ws.fsck_offline_json();
    assert_eq!(fsck["ok"], Value::Bool(true), "fsck: {fsck}");
    assert_eq!(fsck["dangling_refs"], Value::from(0), "fsck: {fsck}");
    assert!(
        fsck["wal"]["aborted_txs"].as_u64().unwrap_or(0) >= 1,
        "expected RestorePrepare tx aborted, got {fsck}"
    );
    assert_eq!(
        fsck["lower_sync"]["triggered"],
        Value::Bool(true),
        "expected lower_sync.triggered == true, got {fsck}"
    );
    assert!(
        fsck["lower_sync"]["reverted_paths"].as_u64().unwrap_or(0) >= 1,
        "expected reverted_paths >= 1 after half-applied restore, got {fsck}"
    );

    // Lower tree must be converged back to pre-restore committed v1-* state.
    for i in 1..=6 {
        assert_eq!(
            fs::read_to_string(ws.lower.join(format!("f{i}.txt"))).expect("read lower file"),
            format!("v1-{i}\n"),
            "f{i}.txt should be reverted to pre-restore committed content"
        );
    }

    // Remount and retry restore cp0: must converge to exact cp0 content.
    let idx2 = ws.spawn_mount(50, None);
    ws.run_ok(&["restore", "--mount", &mnt_str, "cp0", "--json"]);
    for i in 1..=6 {
        assert_eq!(
            fs::read_to_string(ws.mnt.join(format!("f{i}.txt"))).expect("read restored file"),
            format!("v0-{i}\n"),
            "f{i}.txt should match cp0 after retry restore"
        );
    }
    ws.unmount_clean(idx2);

    ws.verify_continue_working("after_fi4.txt", "cp1");
}

#[test]
fn fi5_sigkill_in_coalesce_window_preserves_committed_and_quarantines_uncommitted() {
    if !fuse_available() {
        eprintln!("skipping fi5_sigkill: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = TestWorkspace::new("fi5");
    ws.init_git_and_epochfs("fi5-ws", &[("tracked.txt", "initial-committed\n")]);

    let idx = ws.spawn_mount(5000, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();

    // Fully committed write (fsync + checkpoint).
    write_and_fsync(&ws.mnt.join("committed.txt"), b"committed-durable\n")
        .expect("write committed.txt");
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    // Uncommitted write inside the 5000ms coalesce window (close without fsync).
    let uncommitted_dirty = b"uncommitted-coalesce-window\n";
    write_without_fsync(&ws.mnt.join("tracked.txt"), uncommitted_dirty)
        .expect("write tracked.txt without fsync");

    // Plain kill -9 immediately while inside the coalesce window.
    ws.kill_daemon_sigkill(idx);

    let fsck = ws.fsck_offline_json();
    assert_eq!(fsck["ok"], Value::Bool(true), "fsck: {fsck}");
    assert_eq!(fsck["dangling_refs"], Value::from(0), "fsck: {fsck}");
    assert_eq!(
        fsck["temp"]["residue_remaining"],
        Value::from(0),
        "expected staging/deferred residue cleaned, got {fsck}"
    );
    assert_eq!(
        fsck["lower_sync"]["triggered"],
        Value::Bool(true),
        "expected lower_sync triggered by .mounted marker, got {fsck}"
    );

    let state_dir = PathBuf::from(fsck["state_dir"].as_str().expect("state_dir in fsck"));
    assert_eq!(
        read_dir_count(&state_dir.join("staging/deferred/main")),
        0,
        "staging/deferred/main must have 0 leftover .pending files after fsck"
    );
    let uncommitted_hex = ContentHash::of(uncommitted_dirty).to_hex();
    assert!(
        !state_dir
            .join("cas")
            .join(&uncommitted_hex[..2])
            .join(&uncommitted_hex)
            .exists(),
        "un-fsynced write in deferred window must not have been written to cas/"
    );

    // Committed write survives; uncommitted write is reverted and quarantined.
    assert_eq!(
        fs::read_to_string(ws.lower.join("committed.txt")).expect("read committed.txt"),
        "committed-durable\n"
    );
    assert_eq!(
        fs::read_to_string(ws.lower.join("tracked.txt")).expect("read tracked.txt"),
        "initial-committed\n"
    );
    let lf_dir = PathBuf::from(
        fsck["lower_sync"]["lost_found_dir"]
            .as_str()
            .expect("lost_found_dir in fsck"),
    );
    assert_eq!(
        fs::read(lf_dir.join("lower/tracked.txt")).expect("read quarantined tracked.txt"),
        uncommitted_dirty
    );

    // Events and checkpoints remain queryable.
    let lower_str = ws.lower.to_str().unwrap().to_string();
    let cps = ws.run_json(&["checkpoint", "list", "--lower", &lower_str, "--json"]);
    assert!(
        checkpoint_names(&cps).iter().any(|n| n == "cp0"),
        "cp0 missing after kill -9: {cps}"
    );
    let hist = ws.run_json(&["history", "--lower", &lower_str, "--limit", "50", "--json"]);
    assert!(
        !hist.as_array().expect("history array").is_empty(),
        "expected non-empty history after kill -9"
    );

    ws.verify_continue_working("after_fi5.txt", "cp1");
}

#[test]
fn fi6_offline_fsck_check_only_preserves_three_byte_torn_wal_without_mutation() {
    let ws = TestWorkspace::new("fi6");
    ws.init_git_and_epochfs("fi6-ws", &[("a.txt", "baseline-fi6\n")]);

    let lower_str = ws.lower.to_str().unwrap().to_string();
    let status = ws.run_json(&["status", "--lower", &lower_str, "--json"]);
    let state_dir = PathBuf::from(status["state_dir"].as_str().expect("state_dir"));
    let wal_path = state_dir.join("wal").join("wal.log");
    let db_path = state_dir.join("meta.db");

    fs::write(&wal_path, b"EPO").expect("write 3-byte torn wal.log");
    let db_before = fs::read(&db_path).expect("read meta.db before check-only");

    let fsck = ws.run_json(&["fsck", "--lower", &lower_str, "--check-only", "--json"]);
    assert_eq!(fsck["ok"], Value::Bool(true), "fsck: {fsck}");
    assert_eq!(fsck["mode"], Value::from("offline_check"), "fsck: {fsck}");
    assert_eq!(
        fsck["wal"]["torn_tail_repaired"],
        Value::Bool(false),
        "fsck: {fsck}"
    );
    assert_eq!(
        fs::metadata(&wal_path).expect("stat wal.log").len(),
        3,
        "fsck --check-only must not truncate 3-byte torn wal.log"
    );
    assert_eq!(fs::read(&wal_path).expect("read wal.log"), b"EPO");
    assert_eq!(
        fs::read(&db_path).expect("read meta.db after check-only"),
        db_before,
        "fsck --check-only must not mutate meta.db"
    );
}

#[test]
fn table3_pos1_before_wal_commit_recovers_cp_a_quarantines_b_is_idempotent_and_writes_c() {
    if !fuse_available() {
        eprintln!("skipping table3_pos1_before_wal_commit: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let content_a = "table3-pos1-checkpoint-A\n";
    let content_b = b"table3-pos1-uncommitted-B\n";
    let content_c = b"table3-pos1-post-recovery-C\n";
    let hash_b = ContentHash::of(content_b).to_hex();

    let mut ws = TestWorkspace::new("table3-pos1");
    ws.init_git_and_epochfs("t3-pos1-ws", &[("data.txt", content_a)]);

    // 1. Save checkpoint `cp-A` with content `A`.
    let idx0 = ws.spawn_mount(200, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let lower_str = ws.lower.to_str().unwrap().to_string();
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp-A",
        "--json",
    ]);
    ws.unmount_clean(idx0);

    // 2. Write `B` crashing at `before_wal_commit` (Position 1 of Course Design Plan Table 3).
    let idx1 = ws.spawn_mount(200, Some("before_wal_commit"));
    let _ = write_and_fsync(&ws.mnt.join("data.txt"), content_b);
    ws.wait_daemon_crash(idx1);

    // 3. First restart / recovery recovers `A` and moves dirty `B` to `lost+found/`.
    let fsck1 = ws.fsck_offline_json();
    assert_eq!(fsck1["ok"], Value::Bool(true), "fsck1: {fsck1}");
    assert_eq!(fsck1["dangling_refs"], Value::from(0), "fsck1: {fsck1}");
    assert!(
        fsck1["wal"]["aborted_txs"].as_u64().unwrap_or(0) >= 1,
        "expected incomplete WAL tx aborted: {fsck1}"
    );
    assert_eq!(
        fs::read_to_string(ws.lower.join("data.txt")).expect("read data.txt after recovery"),
        content_a
    );

    let lf_dir = PathBuf::from(
        fsck1["lower_sync"]["lost_found_dir"]
            .as_str()
            .expect("lost_found_dir"),
    );
    assert_eq!(
        fs::read(lf_dir.join("lower/data.txt")).expect("read quarantined B"),
        content_b
    );

    let hist1 = ws.run_json(&["history", "--lower", &lower_str, "--limit", "100", "--json"]);
    let evs1 = hist1.as_array().expect("history array");
    assert!(
        !evs1.iter().any(|ev| {
            ev.pointer("/after_state/content_hash")
                .and_then(Value::as_str)
                == Some(hash_b.as_str())
        }),
        "uncommitted B must not appear in committed history: {hist1}"
    );

    // 4. Second restart (offline fsck + remount/unmount) is 100% idempotent.
    let fsck2 = ws.fsck_offline_json();
    assert_eq!(fsck2["ok"], Value::Bool(true), "fsck2: {fsck2}");
    assert_eq!(
        fsck2["wal"]["aborted_txs"],
        Value::from(0),
        "fsck2: {fsck2}"
    );
    assert_eq!(
        fsck2["lower_sync"]["triggered"],
        Value::Bool(false),
        "second restart must be a no-op: {fsck2}"
    );
    assert_eq!(
        fsck2["lower_sync"]["reverted_paths"],
        Value::from(0),
        "fsck2: {fsck2}"
    );

    let idx2 = ws.spawn_mount(200, None);
    assert_eq!(
        fs::read_to_string(ws.mnt.join("data.txt")).expect("read mounted data.txt"),
        content_a
    );
    ws.unmount_clean(idx2);

    let hist2 = ws.run_json(&["history", "--lower", &lower_str, "--limit", "100", "--json"]);
    assert_eq!(
        hist1, hist2,
        "second restart must not duplicate or alter history events"
    );

    // 5. Subsequent write `C` works cleanly.
    let idx3 = ws.spawn_mount(200, None);
    write_and_fsync(&ws.mnt.join("c.txt"), content_c).expect("write c.txt");
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp-C",
        "--json",
    ]);
    assert_eq!(
        fs::read(ws.mnt.join("c.txt")).expect("read c.txt"),
        content_c
    );
    ws.unmount_clean(idx3);

    let fsck_final = ws.run_json(&["fsck", "--lower", &lower_str, "--verify-content", "--json"]);
    assert_eq!(
        fsck_final["ok"],
        Value::Bool(true),
        "fsck_final: {fsck_final}"
    );
    assert_eq!(fsck_final["dangling_refs"], Value::from(0));
}

#[test]
fn table3_pos2_after_wal_commit_before_sqlite_replays_b_strictly_once_and_writes_c() {
    if !fuse_available() {
        eprintln!(
            "skipping table3_pos2_after_wal_commit_before_sqlite: /dev/fuse or fusermount3 unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let content_a = "table3-pos2-checkpoint-A\n";
    let content_b = b"table3-pos2-committed-in-wal-B\n";
    let content_c = b"table3-pos2-post-recovery-C\n";
    let hash_b = ContentHash::of(content_b).to_hex();

    let mut ws = TestWorkspace::new("table3-pos2");
    ws.init_git_and_epochfs("t3-pos2-ws", &[("data.txt", content_a)]);

    // 1. Save checkpoint `cp-A` with content `A`.
    let idx0 = ws.spawn_mount(200, None);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let lower_str = ws.lower.to_str().unwrap().to_string();
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp-A",
        "--json",
    ]);
    ws.unmount_clean(idx0);

    // 2. Write `B` crashing at `after_wal_commit_before_sqlite` (Position 2 of Table 3):
    //    `wal.log` Commit frame is written and fsynced, SQLite `meta.db` has NOT materialized `B` yet.
    let idx1 = ws.spawn_mount(200, Some("after_wal_commit_before_sqlite"));
    let _ = write_and_fsync(&ws.mnt.join("data.txt"), content_b);
    ws.wait_daemon_crash(idx1);

    // Read-only status confirms WAL has committed tx(s) pending materialization into SQLite.
    let pre_status = ws.run_json(&["status", "--lower", &lower_str, "--json"]);
    assert!(
        pre_status["unmaterialized_txs"].as_u64().unwrap_or(0) >= 1,
        "expected unmaterialized_txs >= 1 right after after_wal_commit_before_sqlite crash: {pre_status}"
    );
    let state_dir = PathBuf::from(pre_status["state_dir"].as_str().expect("state_dir"));
    let cas_b_path = state_dir.join("cas").join(&hash_b[..2]).join(&hash_b);
    assert_eq!(
        fs::read(&cas_b_path).expect("read B directly from CAS"),
        content_b,
        "full bytes of B must be durable and readable in CAS"
    );

    // 3. First restart / recovery replays `wal.log` into SQLite recovering `B` strictly once.
    let fsck1 = ws.run_json(&["fsck", "--lower", &lower_str, "--verify-content", "--json"]);
    assert_eq!(fsck1["ok"], Value::Bool(true), "fsck1: {fsck1}");
    assert_eq!(fsck1["dangling_refs"], Value::from(0), "fsck1: {fsck1}");
    assert!(
        fsck1["wal"]["replayed_txs"].as_u64().unwrap_or(0) >= 1,
        "expected WAL replay to materialize B into SQLite: {fsck1}"
    );
    assert_eq!(
        fsck1["cas"]["hash_mismatches"],
        Value::from(0),
        "CAS content hash verification must pass: {fsck1}"
    );
    assert_eq!(
        fs::read(ws.lower.join("data.txt")).expect("read recovered data.txt"),
        content_b
    );

    let hist1 = ws.run_json(&["history", "--lower", &lower_str, "--limit", "100", "--json"]);
    let evs1 = hist1.as_array().expect("history array");
    let b_commits_1 = evs1
        .iter()
        .filter(|ev| {
            ev.get("rel_path").and_then(Value::as_str) == Some("data.txt")
                && ev
                    .pointer("/after_state/content_hash")
                    .and_then(Value::as_str)
                    == Some(hash_b.as_str())
        })
        .count();
    assert_eq!(
        b_commits_1, 1,
        "B's commit must appear strictly once after WAL replay: {hist1}"
    );

    // 4. Second restart (fsck + remount/unmount) does NOT duplicate B's commit.
    let fsck2 = ws.run_json(&["fsck", "--lower", &lower_str, "--verify-content", "--json"]);
    assert_eq!(fsck2["ok"], Value::Bool(true), "fsck2: {fsck2}");
    assert_eq!(
        fsck2["wal"]["replayed_txs"],
        Value::from(0),
        "second restart must replay 0 transactions: {fsck2}"
    );
    assert_eq!(
        fsck2["lower_sync"]["triggered"],
        Value::Bool(false),
        "second restart must not trigger lower_sync: {fsck2}"
    );

    let idx2 = ws.spawn_mount(200, None);
    assert_eq!(
        fs::read(ws.mnt.join("data.txt")).expect("read mounted B"),
        content_b
    );
    ws.unmount_clean(idx2);

    let hist2 = ws.run_json(&["history", "--lower", &lower_str, "--limit", "100", "--json"]);
    assert_eq!(
        hist1, hist2,
        "second restart must be 100% idempotent without duplicating records"
    );

    // 5. Subsequent write `C` works cleanly.
    let idx3 = ws.spawn_mount(200, None);
    write_and_fsync(&ws.mnt.join("c.txt"), content_c).expect("write c.txt");
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp-C",
        "--json",
    ]);
    assert_eq!(
        fs::read(ws.mnt.join("c.txt")).expect("read c.txt"),
        content_c
    );
    assert_eq!(
        fs::read(ws.mnt.join("data.txt")).expect("read data.txt"),
        content_b
    );
    ws.unmount_clean(idx3);

    let fsck_final = ws.run_json(&["fsck", "--lower", &lower_str, "--verify-content", "--json"]);
    assert_eq!(
        fsck_final["ok"],
        Value::Bool(true),
        "fsck_final: {fsck_final}"
    );
    assert_eq!(fsck_final["dangling_refs"], Value::from(0));
}

#[test]
fn clean_unmount_remount_fast_path_and_sigkill_tamper_fallback_over_real_fuse() {
    if !fuse_available() {
        eprintln!(
            "skipping clean_unmount_remount_fast_path_and_sigkill_tamper_fallback_over_real_fuse: /dev/fuse or fusermount3 unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = TestWorkspace::new("clean-seal-fast-mount");
    ws.init_git_and_epochfs(
        "clean-seal-ws",
        &[("a.txt", "seed-a\n"), ("sub/b.txt", "seed-b\n")],
    );

    // Reject `--passthrough --ttl-policy adaptive`.
    let lower_str = ws.lower.to_str().unwrap().to_string();
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let bad_ttl = ws.run_output(&[
        "mount",
        "--passthrough",
        "--ttl-policy",
        "adaptive",
        "--lower",
        &lower_str,
        "--mountpoint",
        &mnt_str,
    ]);
    assert!(
        !bad_ttl.status.success(),
        "--passthrough --ttl-policy adaptive must be rejected"
    );

    // 1. First mount -> write -> checkpoint -> clean unmount.
    let idx0 = ws.spawn_mount(50, None);
    write_and_fsync(&ws.mnt.join("a.txt"), b"committed-v1\n").expect("write a.txt");
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);
    ws.unmount_clean(idx0);

    let status = ws.run_json(&["status", "--lower", &lower_str, "--json"]);
    let state_dir = PathBuf::from(status["state_dir"].as_str().expect("state_dir"));
    let seal_path = state_dir.join("recovery").join("main.clean_unmount.json");
    let mounted_path = state_dir.join("recovery").join("main.mounted");
    assert!(
        seal_path.is_file(),
        "clean unmount must create main.clean_unmount.json"
    );
    assert!(
        !mounted_path.exists(),
        "clean unmount must remove main.mounted"
    );
    let db_wal = state_dir.join("meta.db-wal");
    assert!(
        !db_wal.exists() || fs::metadata(&db_wal).map(|m| m.len()).unwrap_or(1) == 0,
        "clean unmount should checkpoint/truncate meta.db-wal"
    );

    // 2. Remount cleanly -> must take incremental fast path and delete seal while mounted.
    let idx1 = ws.spawn_mount(50, None);
    assert!(
        !seal_path.exists(),
        "active mount must have removed main.clean_unmount.json"
    );
    assert!(
        mounted_path.is_file(),
        "active mount must have main.mounted"
    );
    assert_eq!(
        fs::read_to_string(ws.mnt.join("a.txt")).expect("read a.txt"),
        "committed-v1\n"
    );

    // 3. SIGKILL during active mount, then tamper `lower_dir` (modify, delete, add unauthorized).
    ws.kill_daemon_sigkill(idx1);
    assert!(!seal_path.exists());
    assert!(mounted_path.is_file());

    let tampered_bytes = b"evil-lower-overwrite\n";
    let evil_bytes = b"unauthorized-extra-file\n";
    fs::write(ws.lower.join("a.txt"), tampered_bytes).expect("tamper a.txt");
    fs::remove_file(ws.lower.join("sub/b.txt")).expect("delete sub/b.txt");
    fs::write(ws.lower.join("evil.txt"), evil_bytes).expect("add evil.txt");

    // 4. Direct remount (without running offline fsck first) MUST fall back to full OfflineRepair,
    //    quarantine dirty files into lost+found, and 100% restore committed `lower_dir`!
    let idx2 = ws.spawn_mount(50, None);
    assert_eq!(
        fs::read_to_string(ws.mnt.join("a.txt")).expect("read restored a.txt"),
        "committed-v1\n"
    );
    assert_eq!(
        fs::read_to_string(ws.mnt.join("sub/b.txt")).expect("read restored sub/b.txt"),
        "seed-b\n"
    );
    assert!(
        !ws.mnt.join("evil.txt").exists(),
        "unauthorized evil.txt must be removed on crash remount"
    );
    ws.unmount_clean(idx2);

    // Check lost+found quarantined both tampered `a.txt` and unauthorized `evil.txt`.
    let lf_root = state_dir.join("lost+found");
    let lf_entries: Vec<PathBuf> = fs::read_dir(&lf_root)
        .expect("read lost+found")
        .map(|e| e.unwrap().path())
        .collect();
    assert!(
        !lf_entries.is_empty(),
        "crash remount must create a lost+found quarantine directory"
    );
    let mut found_tampered_a = false;
    let mut found_evil = false;
    for dir in lf_entries {
        if fs::read(dir.join("lower/a.txt")).ok().as_deref() == Some(tampered_bytes) {
            found_tampered_a = true;
        }
        if fs::read(dir.join("lower/evil.txt")).ok().as_deref() == Some(evil_bytes) {
            found_evil = true;
        }
    }
    assert!(
        found_tampered_a,
        "tampered a.txt must be quarantined in lost+found"
    );
    assert!(
        found_evil,
        "unauthorized evil.txt must be quarantined in lost+found"
    );

    // Clean unmount after recovered mount must re-create the clean seal.
    assert!(
        seal_path.is_file(),
        "clean unmount after recovered mount must re-write main.clean_unmount.json"
    );

    // Verify fast remount stderr logs `incremental=true` on the next clean mount.
    let idx3 = ws.spawn_mount(50, None);
    let mnt_str2 = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["unmount", "--mountpoint", &mnt_str2]);
    let child = ws.children.remove(idx3);
    let output = child.wait_with_output().expect("wait_with_output");
    assert!(output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("incremental=true"),
        "expected clean remount stderr to report incremental=true, got:\n{stderr}"
    );
}
