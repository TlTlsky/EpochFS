//! Real-FUSE E2E Tests for `--passthrough`, default `target/` bypass, and `--no-bypass`.
#![cfg(target_os = "linux")]

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::model::{BranchId, FileKind, OpKind};
use epochfs_core::version::HistoryFilterExt;
use epochfs_core::wal_meta::MetaDb;
use serde_json::Value;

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

fn run_fusermount_lazy_unmount(mountpoint: &Path) {
    let _ = Command::new("fusermount3")
        .arg("-uz")
        .arg(mountpoint)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

struct BypassWorkspace {
    root: PathBuf,
    lower: PathBuf,
    mnt: PathBuf,
    state_home: PathBuf,
    runtime_dir: PathBuf,
    ready_file: PathBuf,
    children: Vec<Child>,
}

impl BypassWorkspace {
    fn new(tag: &str) -> Self {
        let base = workspace_target_dir().join("bypass-e2e-tmp");
        fs::create_dir_all(&base).expect("create target/bypass-e2e-tmp");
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
            .unwrap_or_else(|e| panic!("failed to run epochfs {args:?}: {e}"))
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
        serde_json::from_str(&stdout)
            .unwrap_or_else(|e| panic!("failed to parse JSON from epochfs {args:?}: {e}\n{stdout}"))
    }

    fn init_workspace(&self, ws_name: &str) {
        let lower_str = self.lower.to_str().expect("utf8 lower");
        self.run_ok(&["init", "--lower", lower_str, "--name", ws_name]);
    }

    fn spawn_mount_with_args(&mut self, extra_args: &[&str]) -> usize {
        let _ = fs::remove_file(&self.ready_file);
        let lower_str = self.lower.to_str().expect("utf8 lower");
        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        let rf_str = self.ready_file.to_str().expect("utf8 ready_file");

        let mut args = vec![
            "mount",
            "--lower",
            lower_str,
            "--mountpoint",
            mnt_str,
            "--ready-file",
            rf_str,
        ];
        args.extend_from_slice(extra_args);

        let mut cmd = self.cmd(&args);
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = cmd.spawn().expect("spawn epochfs mount");
        wait_for_ready_file(&self.ready_file, &mut child, Duration::from_secs(10));
        self.children.push(child);
        self.children.len() - 1
    }

    fn state_dir(&self) -> PathBuf {
        let lower_str = self.lower.to_str().expect("utf8 lower");
        let status = self.run_json(&["status", "--lower", lower_str, "--json"]);
        PathBuf::from(
            status["state_dir"]
                .as_str()
                .expect("state_dir in status JSON"),
        )
    }

    fn unmount_clean(&mut self, child_idx: usize) {
        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        let _ = self.run_output(&["unmount", "--mountpoint", mnt_str]);
        let child = &mut self.children[child_idx];
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().expect("wait child") {
                assert!(
                    status.success(),
                    "epochfs mount exited unsuccessfully: {status:?}"
                );
                assert!(
                    !is_mounted(&self.mnt),
                    "mountpoint {} still listed in /proc/self/mountinfo",
                    self.mnt.display()
                );
                return;
            }
            thread::sleep(Duration::from_millis(25));
        }
        let _ = child.kill();
        let _ = child.wait();
        run_fusermount_lazy_unmount(&self.mnt);
        panic!("timed out waiting for epochfs mount exit");
    }
}

impl Drop for BypassWorkspace {
    fn drop(&mut self) {
        if is_mounted(&self.mnt) {
            let mnt_str = self.mnt.to_string_lossy().into_owned();
            let _ = self.run_output(&["unmount", "--mountpoint", &mnt_str]);
            if is_mounted(&self.mnt) {
                run_fusermount_lazy_unmount(&self.mnt);
            }
        }
        for child in &mut self.children {
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn write_rust_fixture(lower: &Path) {
    fs::create_dir_all(lower.join("src")).unwrap();
    fs::create_dir_all(lower.join("tests")).unwrap();
    fs::write(
        lower.join("Cargo.toml"),
        "[package]\nname = \"tiny_fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    )
    .unwrap();
    fs::write(
        lower.join("src/lib.rs"),
        "pub fn add(a: i32, b: i32) -> i32 {\n    a + b\n}\n",
    )
    .unwrap();
    fs::write(
        lower.join("tests/basic.rs"),
        "#[test]\nfn adds() {\n    assert_eq!(tiny_fixture::add(2, 3), 5);\n}\n",
    )
    .unwrap();
}

fn run_cargo(dir: &Path, args: &[&str]) {
    let target_dir = dir.join("target");
    let out = Command::new("cargo")
        .args(args)
        .current_dir(dir)
        .env("CARGO_TARGET_DIR", &target_dir)
        .output()
        .unwrap_or_else(|e| panic!("failed to run cargo {args:?}: {e}"));
    assert!(
        out.status.success(),
        "cargo {:?} failed:\nstdout:\n{}\nstderr:\n{}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap_or_else(|e| panic!("failed to run git {args:?}: {e}"));
    assert!(
        out.status.success(),
        "git {:?} failed:\nstdout:\n{}\nstderr:\n{}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn scan_bytes_recursive(dir: &Path, needle: &[u8], hits: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            scan_bytes_recursive(&path, needle, hits);
        } else if meta.is_file()
            && let Ok(bytes) = fs::read(&path)
            && bytes.windows(needle.len()).any(|w| w == needle)
        {
            hits.push(path);
        }
    }
}

#[test]
fn test_passthrough_uninitialized_dir_creates_zero_state_files() {
    if !fuse_available() {
        eprintln!(
            "skipping case_passthrough_uninitialized_dir_creates_zero_state_files: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = BypassWorkspace::new("pass");
    fs::write(ws.lower.join("hello.txt"), b"initial\n").unwrap();

    // Non-main branch with --passthrough must fail cleanly.
    let lower_str = ws.lower.to_str().unwrap().to_string();
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let bad = ws.run_output(&[
        "mount",
        "--passthrough",
        "--lower",
        &lower_str,
        "--mountpoint",
        &mnt_str,
        "--branch",
        "feat-x",
    ]);
    assert!(!bad.status.success());
    assert!(
        String::from_utf8_lossy(&bad.stderr).contains("--passthrough only supports"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&bad.stderr)
    );

    let idx = ws.spawn_mount_with_args(&["--passthrough"]);
    assert_eq!(
        fs::read_to_string(ws.mnt.join("hello.txt")).unwrap(),
        "initial\n"
    );
    fs::write(ws.mnt.join("created.txt"), b"from-passthrough\n").unwrap();
    fs::rename(ws.mnt.join("hello.txt"), ws.mnt.join("renamed.txt")).unwrap();
    assert_eq!(
        fs::read_to_string(ws.lower.join("created.txt")).unwrap(),
        "from-passthrough\n"
    );
    assert_eq!(
        fs::read_to_string(ws.lower.join("renamed.txt")).unwrap(),
        "initial\n"
    );

    ws.unmount_clean(idx);

    assert_eq!(
        fs::read_dir(&ws.state_home).unwrap().count(),
        0,
        "--passthrough must create zero state files"
    );
}

#[test]
fn test_default_mount_bypasses_target_during_real_cargo_test() {
    if !fuse_available() {
        eprintln!(
            "skipping case_default_mount_bypasses_target_during_real_cargo_test: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = BypassWorkspace::new("default-bypass");
    write_rust_fixture(&ws.lower);
    ws.init_workspace("bypass-default");

    let idx = ws.spawn_mount_with_args(&["--coalesce-ms", "50"]);
    run_cargo(&ws.mnt, &["test"]);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    thread::sleep(Duration::from_millis(150));

    let bypass = ws.run_json(&[
        "history",
        "--mount",
        &mnt_str,
        "--op",
        "BypassWrite",
        "--limit",
        "50",
        "--json",
    ]);
    let arr = bypass.as_array().expect("BypassWrite array");
    assert!(
        arr.iter().any(|ev| ev["rel_path"] == "target"),
        "expected BypassWrite recorded on target, got: {bypass}"
    );

    let state_dir = ws.state_dir();
    ws.unmount_clean(idx);

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let entries = db.list_tree_entries(&BranchId::new("main")).unwrap();
    assert!(
        entries
            .iter()
            .all(|e| e.rel_path.as_str() != "target" && !e.rel_path.as_str().starts_with("target/")),
        "expected 0 target/** entries in tree_entries, found: {entries:?}"
    );
}

#[test]
fn test_no_bypass_tracks_target_and_dist_while_still_bypassing_git_secrets_and_sidecars() {
    if !fuse_available() {
        eprintln!(
            "skipping case_no_bypass_tracks_target_and_dist_while_still_bypassing_git_secrets_and_sidecars: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = BypassWorkspace::new("no-bypass");
    write_rust_fixture(&ws.lower);
    fs::write(ws.lower.join(".epochfsignore"), "dist/\n").unwrap();
    run_git(&ws.lower, &["init", "-b", "main"]);
    run_git(&ws.lower, &["config", "user.email", "test@example.com"]);
    run_git(&ws.lower, &["config", "user.name", "Test User"]);
    run_git(&ws.lower, &["add", "."]);
    run_git(&ws.lower, &["commit", "-m", "initial"]);

    ws.init_workspace("bypass-disabled");
    let idx = ws.spawn_mount_with_args(&["--no-bypass", "--coalesce-ms", "50"]);

    run_cargo(&ws.mnt, &["build"]);
    fs::create_dir_all(ws.mnt.join("dist")).unwrap();
    fs::write(ws.mnt.join("dist/bundle.txt"), b"dist-payload\n").unwrap();

    let secret_token = "sk-bypass-disabled-secret-9876543210";
    fs::write(ws.mnt.join(".env"), format!("API_KEY={secret_token}\n")).unwrap();
    fs::write(ws.mnt.join("src/lib.rs.epochfs-conflict.1"), b"sidecar1").unwrap();
    fs::write(ws.mnt.join(".epochfs-conflict.2"), b"sidecar2").unwrap();

    fs::write(
        ws.mnt.join("src/lib.rs"),
        "pub fn add(a: i32, b: i32) -> i32 {\n    a + b + 0\n}\n",
    )
    .unwrap();
    run_git(&ws.mnt, &["add", "src/lib.rs"]);
    run_git(&ws.mnt, &["commit", "-m", "second"]);

    thread::sleep(Duration::from_millis(150));

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let bypass = ws.run_json(&[
        "history",
        "--mount",
        &mnt_str,
        "--op",
        "BypassWrite",
        "--limit",
        "50",
        "--json",
    ]);
    let arr = bypass.as_array().expect("BypassWrite array");
    assert!(
        arr.iter().any(|ev| {
            ev["rel_path"] == ".env" && ev["meta"]["audit_reason"] == "bypass:secret:.env"
        }),
        "expected BypassWrite for .env with bypass:secret:.env, got: {bypass}"
    );
    assert!(
        arr.iter().any(|ev| {
            ev["rel_path"] == "src" && ev["meta"]["audit_reason"] == "bypass:*.epochfs-conflict.*"
        }),
        "expected BypassWrite for src/lib.rs.epochfs-conflict.1, got: {bypass}"
    );
    assert!(
        arr.iter().any(|ev| {
            ev["rel_path"] == ".epochfs-conflict.2"
                && ev["meta"]["audit_reason"] == "bypass:*.epochfs-conflict.*"
        }),
        "expected BypassWrite for .epochfs-conflict.2, got: {bypass}"
    );

    let state_dir = ws.state_dir();
    ws.unmount_clean(idx);

    // Git integrity remains clean.
    run_git(&ws.lower, &["fsck", "--full"]);

    // Secrets must not leak into state_dir.
    let mut hits = Vec::new();
    scan_bytes_recursive(&state_dir, secret_token.as_bytes(), &mut hits);
    assert!(
        hits.is_empty(),
        "sensitive .env token leaked into state_dir: {hits:?}"
    );

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let entries = db.list_tree_entries(&BranchId::new("main")).unwrap();

    let target_files: Vec<_> = entries
        .iter()
        .filter(|e| e.rel_path.as_str().starts_with("target/") && e.kind == FileKind::File)
        .collect();
    assert!(
        !target_files.is_empty(),
        "expected target/** files tracked in tree_entries under --no-bypass"
    );
    for entry in &target_files {
        let hash = entry
            .content_hash
            .expect("tracked target file must have content hash");
        assert!(
            cas.contains(&hash),
            "expected CAS object for {} ({hash:?})",
            entry.rel_path
        );
    }
    assert!(
        entries
            .iter()
            .any(|e| e.rel_path.as_str() == "dist/bundle.txt"),
        "expected dist/bundle.txt tracked under --no-bypass"
    );
    assert!(
        entries.iter().all(|e| e.rel_path.as_str() != ".git"
            && !e.rel_path.as_str().starts_with(".git/")
            && e.rel_path.as_str() != ".env"
            && !e.rel_path.as_str().contains(".epochfs-conflict.")),
        "expected .git/**, .env, and conflict sidecars excluded from tree_entries, got: {entries:?}"
    );

    // Verify BypassWrite was NOT emitted for target/ under --no-bypass.
    let history = db
        .query_history_ext(&HistoryFilterExt {
            op: Some(OpKind::BypassWrite),
            limit: 100,
            ..Default::default()
        })
        .unwrap();
    assert!(
        history
            .iter()
            .all(|ev| ev.rel_path.as_str() != "target"
                && !ev.rel_path.as_str().starts_with("target/")),
        "did not expect BypassWrite for target under --no-bypass: {history:?}"
    );
}
