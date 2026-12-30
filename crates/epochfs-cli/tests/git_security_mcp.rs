//! Real-FUSE E2E Integration Suite (`G1`..`G3`, `S1`..`S4`, `M1`,-).
#![cfg(target_os = "linux")]
//!
//! Exercises real `epochfs` mounts, isolated views, Git coexistence, sensitive-path bypass &
//! secret redaction, physical `purge` & `gc`, and live `epochfs mcp` stdio JSON-RPC 2.0 tools.

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Output, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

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

fn run_fusermount_lazy_unmount(mountpoint: &Path) {
    let _ = Command::new("fusermount3")
        .arg("-uz")
        .arg(mountpoint)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

struct GitSecWorkspace {
    root: PathBuf,
    lower: PathBuf,
    mnt: PathBuf,
    view_a: PathBuf,
    view_b: PathBuf,
    state_home: PathBuf,
    runtime_dir: PathBuf,
    ready_file: PathBuf,
    children: Vec<Child>,
    views_mounted: Vec<PathBuf>,
}

impl GitSecWorkspace {
    fn new(tag: &str) -> Self {
        let base = workspace_target_dir().join("gitsec-e2e-tmp");
        fs::create_dir_all(&base).expect("create target/gitsec-e2e-tmp");
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = base.join(format!("{tag}-{}-{seq}", std::process::id()));
        if root.exists() {
            let _ = fs::remove_dir_all(&root);
        }
        let lower = root.join("lower");
        let mnt = root.join("mnt");
        let view_a = root.join("view_agy_s1");
        let view_b = root.join("view_agy_s2");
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
            view_a,
            view_b,
            state_home,
            runtime_dir,
            ready_file,
            children: Vec::new(),
            views_mounted: Vec::new(),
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

    fn run_expect_code(&self, args: &[&str], expected_code: i32) -> (String, String) {
        let out = self.run_output(args);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(
            out.status.code(),
            Some(expected_code),
            "epochfs {:?} expected exit code {expected_code}, got {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            args,
            out.status
        );
        (stdout, stderr)
    }

    fn run_json_expect_code(&self, args: &[&str], expected_code: i32) -> (Value, String) {
        let (stdout, stderr) = self.run_expect_code(args, expected_code);
        let val = serde_json::from_str(&stdout).unwrap_or_else(|e| {
            panic!(
                "failed to parse JSON from epochfs {:?} (exit {expected_code}): {e}\nraw:\n{stdout}\nstderr:\n{stderr}",
                args
            )
        });
        (val, stderr)
    }

    fn init_workspace(&self, ws_name: &str) {
        let lower_str = self.lower.to_str().expect("utf8 lower");
        self.run_ok(&["init", "--lower", lower_str, "--name", ws_name]);
    }

    fn spawn_mount(&mut self, coalesce_ms: u64) -> usize {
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
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        let mut child = cmd.spawn().expect("spawn epochfs mount");
        wait_for_ready_file(&self.ready_file, &mut child, Duration::from_secs(10));
        self.children.push(child);
        self.children.len() - 1
    }

    fn create_view(&mut self, actor: &str, session: &str, dir: &Path) {
        let mnt_str = self.mnt.to_str().expect("utf8 mnt");
        let dir_str = dir.to_str().expect("utf8 view dir");
        self.run_ok(&[
            "view",
            "create",
            "--mount",
            mnt_str,
            "--actor",
            actor,
            "--session",
            session,
            "--dir",
            dir_str,
            "--json",
        ]);
        self.views_mounted.push(dir.to_path_buf());
    }

    fn setup_standard_views(&mut self) {
        let view_a = self.view_a.clone();
        let view_b = self.view_b.clone();
        self.create_view("agent:antigravity", "agy-s1", &view_a);
        self.create_view("agent:antigravity", "agy-s2", &view_b);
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
        self.views_mounted.clear();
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

    fn spawn_mcp(&self, ws_name: &str) -> McpSession {
        let mut child = self
            .cmd(&["mcp", "--workspace", ws_name])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn epochfs mcp");
        let stdin = child.stdin.take().expect("mcp stdin");
        let stdout = BufReader::new(child.stdout.take().expect("mcp stdout"));
        McpSession {
            child,
            stdin,
            stdout,
            next_id: 1,
        }
    }
}

impl Drop for GitSecWorkspace {
    fn drop(&mut self) {
        for view in self.views_mounted.iter().rev() {
            if is_mounted(view) {
                run_fusermount_lazy_unmount(view);
            }
        }
        if is_mounted(&self.mnt) {
            let _ = Command::new(epochfs_bin())
                .args(["unmount", "--mountpoint"])
                .arg(&self.mnt)
                .env("XDG_STATE_HOME", &self.state_home)
                .env("EPOCHFS_RUNTIME_DIR", &self.runtime_dir)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            run_fusermount_lazy_unmount(&self.mnt);
        }
        for child in &mut self.children {
            if let Ok(None) = child.try_wait() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        for view in self.views_mounted.iter().rev() {
            run_fusermount_lazy_unmount(view);
        }
        run_fusermount_lazy_unmount(&self.mnt);
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct McpSession {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl McpSession {
    fn notify(&mut self, method: &str, params: Option<Value>) {
        let msg = match params {
            Some(p) => json!({"jsonrpc": "2.0", "method": method, "params": p}),
            None => json!({"jsonrpc": "2.0", "method": method}),
        };
        writeln!(self.stdin, "{msg}").expect("write mcp notification");
        self.stdin.flush().expect("flush mcp notification");
    }

    fn call(&mut self, method: &str, params: Option<Value>) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let msg = match params {
            Some(p) => json!({"jsonrpc": "2.0", "id": id, "method": method, "params": p}),
            None => json!({"jsonrpc": "2.0", "id": id, "method": method}),
        };
        writeln!(self.stdin, "{msg}").expect("write mcp request");
        self.stdin.flush().expect("flush mcp request");

        let mut line = String::new();
        let n = self
            .stdout
            .read_line(&mut line)
            .expect("read mcp response line");
        assert!(n > 0, "unexpected EOF from epochfs mcp");
        let val: Value = serde_json::from_str(&line)
            .unwrap_or_else(|e| panic!("invalid JSON from epochfs mcp: {e}\nline={line}"));
        assert_eq!(val["id"], json!(id), "response id mismatch: {val}");
        val
    }

    fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        let resp = self.call(
            "tools/call",
            Some(json!({
                "name": name,
                "arguments": arguments,
            })),
        );
        assert!(
            resp.get("error").is_none(),
            "unexpected JSON-RPC error for tool {name}: {resp}"
        );
        resp["result"].clone()
    }
}

impl Drop for McpSession {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn write_file(path: &Path, data: &[u8]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)
        .unwrap_or_else(|e| panic!("open {} for write: {e}", path.display()));
    f.write_all(data)
        .unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
    f.sync_all()
        .unwrap_or_else(|e| panic!("sync {}: {e}", path.display()));
}

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-c")
        .arg("user.name=EpochFS Test")
        .arg("-c")
        .arg("user.email=test@epochfs.local")
        .arg("-c")
        .arg("commit.gpgsign=false")
        .arg("-c")
        .arg("init.defaultBranch=main")
        .args(args)
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .unwrap_or_else(|e| panic!("failed to run git {:?}: {e}", args));
    assert!(
        out.status.success(),
        "git {:?} in {} failed (status={:?})\nstdout:\n{}\nstderr:\n{}",
        args,
        dir.display(),
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn assert_git_fsck_clean(dir: &Path) {
    let out = Command::new("git")
        .args(["fsck", "--full"])
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .output()
        .expect("run git fsck --full");
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.status.success(),
        "git fsck --full in {} failed: {combined}",
        dir.display()
    );
    let lower = combined.to_ascii_lowercase();
    assert!(!lower.contains("error"), "git fsck error: {combined}");
    assert!(!lower.contains("missing"), "git fsck missing: {combined}");
    assert!(!lower.contains("broken"), "git fsck broken: {combined}");
}

fn scan_bytes_recursive(root: &Path, needle: &[u8], hits: &mut Vec<PathBuf>) {
    if !root.exists() {
        return;
    }
    if root.is_file() {
        if let Ok(bytes) = fs::read(root)
            && bytes.windows(needle.len()).any(|w| w == needle)
        {
            hits.push(root.to_path_buf());
        }
        return;
    }
    if let Ok(entries) = fs::read_dir(root) {
        for entry in entries.flatten() {
            scan_bytes_recursive(&entry.path(), needle, hits);
        }
    }
}

fn has_conflict_sidecar(root: &Path) -> bool {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.contains(".epochfs-conflict.") {
                    return true;
                }
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    stack.push(entry.path());
                }
            }
        }
    }
    false
}

#[test]
fn g1_real_fuse_git_workflow_and_fsck_clean() {
    if !fuse_available() {
        eprintln!("skipping g1_real_fuse_git_workflow_and_fsck_clean: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("g1");
    ws.init_workspace("gitsec-g1");
    let idx = ws.spawn_mount(50);

    // Run full 4-op sequence inside the real FUSE mount:
    // init -> commit -> switch -c -> commit -> switch -> commit -> switch -> rebase -> switch -> reset --hard
    run_git(&ws.mnt, &["init", "-b", "main"]);
    write_file(&ws.mnt.join("app.txt"), b"v1\n");
    run_git(&ws.mnt, &["add", "app.txt"]);
    run_git(&ws.mnt, &["commit", "-m", "c1"]);

    run_git(&ws.mnt, &["switch", "-c", "feat"]);
    write_file(&ws.mnt.join("feat.txt"), b"feat1\n");
    run_git(&ws.mnt, &["add", "feat.txt"]);
    run_git(&ws.mnt, &["commit", "-m", "f1"]);

    run_git(&ws.mnt, &["switch", "main"]);
    write_file(&ws.mnt.join("app.txt"), b"v2\n");
    run_git(&ws.mnt, &["add", "app.txt"]);
    run_git(&ws.mnt, &["commit", "-m", "c2"]);

    run_git(&ws.mnt, &["switch", "feat"]);
    run_git(&ws.mnt, &["rebase", "main"]);

    run_git(&ws.mnt, &["switch", "main"]);
    run_git(&ws.mnt, &["reset", "--hard", "HEAD~1"]);

    assert_git_fsck_clean(&ws.mnt);
    assert_git_fsck_clean(&ws.lower);
    assert!(
        !has_conflict_sidecar(&ws.lower),
        "git workflow must never produce conflict sidecars"
    );

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let transitions = ws.run_json(&[
        "history",
        "--mount",
        &mnt_str,
        "--op",
        "GitTransition",
        "--limit",
        "50",
        "--json",
    ]);
    let arr = transitions.as_array().expect("GitTransition JSON array");
    let reasons: Vec<&str> = arr
        .iter()
        .filter_map(|e| e["meta"]["audit_reason"].as_str())
        .collect();
    let count_op = |op_tag: &str| {
        reasons
            .iter()
            .filter(|r| r.starts_with(&format!("git_op={op_tag};")))
            .count()
    };

    assert_eq!(count_op("Commit"), 3, "reasons={reasons:?}");
    assert_eq!(count_op("Switch"), 4, "reasons={reasons:?}");
    assert_eq!(count_op("Rebase"), 1, "reasons={reasons:?}");
    assert_eq!(count_op("Reset"), 1, "reasons={reasons:?}");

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
    assert!(
        bypass
            .as_array()
            .unwrap()
            .iter()
            .all(|e| !e["rel_path"].as_str().unwrap_or("").starts_with(".git")),
        ".git operations must never emit BypassWrite: {bypass}"
    );

    ws.unmount_clean(idx);
}

#[test]
fn g2_claim_invalidated_stale_by_git_switch() {
    if !fuse_available() {
        eprintln!("skipping g2_claim_invalidated_stale_by_git_switch: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("g2");
    ws.init_workspace("gitsec-g2");
    let idx = ws.spawn_mount(50);
    ws.setup_standard_views();

    // Seed two git branches with differing src/lib.rs content.
    run_git(&ws.mnt, &["init", "-b", "main"]);
    write_file(
        &ws.mnt.join("src/lib.rs"),
        b"pub fn branch() -> &'static str { \"main\" }\n",
    );
    run_git(&ws.mnt, &["add", "src/lib.rs"]);
    run_git(&ws.mnt, &["commit", "-m", "main-v1"]);

    run_git(&ws.mnt, &["switch", "-c", "feature"]);
    write_file(
        &ws.mnt.join("src/lib.rs"),
        b"pub fn branch() -> &'static str { \"feature\" }\n",
    );
    run_git(&ws.mnt, &["add", "src/lib.rs"]);
    run_git(&ws.mnt, &["commit", "-m", "feature-v1"]);

    run_git(&ws.mnt, &["switch", "main"]);

    // agy-s1 reads src/lib.rs on main and registers a claim.
    let contents = fs::read_to_string(ws.view_a.join("src/lib.rs")).unwrap();
    assert!(contents.contains("main"));

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let claim = ws.run_json(&[
        "claim",
        "add",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--actor",
        "agent:antigravity",
        "--kind",
        "CodeReview",
        "--summary",
        "reviewed main branch lib.rs",
        "--paths",
        "src/lib.rs",
        "--json",
    ]);
    assert_eq!(claim["status"], "Fresh");

    // Switch to `feature` branch (which modifies src/lib.rs).
    run_git(&ws.mnt, &["switch", "feature"]);

    let (verify, _) = ws.run_json_expect_code(
        &[
            "claim",
            "verify",
            "--mount",
            &mnt_str,
            "--session",
            "agy-s1",
            "--json",
        ],
        3,
    );
    assert_eq!(
        verify["status"], "Stale",
        "verify after git switch: {verify}"
    );
    assert_eq!(
        verify["claims"][0]["stale_reasons"][0]["path"], "src/lib.rs",
        "verify after git switch: {verify}"
    );

    ws.unmount_clean(idx);
}

#[test]
fn g3_restore_leaves_git_dir_intact_and_fsck_clean() {
    if !fuse_available() {
        eprintln!("skipping g3_restore_leaves_git_dir_intact_and_fsck_clean: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("g3");
    ws.init_workspace("gitsec-g3");
    let idx = ws.spawn_mount(50);

    run_git(&ws.mnt, &["init", "-b", "main"]);
    write_file(&ws.mnt.join("src/lib.rs"), b"pub fn v() -> i32 { 1 }\n");
    run_git(&ws.mnt, &["add", "src/lib.rs"]);
    run_git(&ws.mnt, &["commit", "-m", "c1"]);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp-pre",
        "--json",
    ]);

    // Advance git history with a second commit and dirty worktree edits.
    write_file(&ws.mnt.join("src/lib.rs"), b"pub fn v() -> i32 { 2 }\n");
    run_git(&ws.mnt, &["add", "src/lib.rs"]);
    run_git(&ws.mnt, &["commit", "-m", "c2"]);
    let head_before_restore = run_git(&ws.mnt, &["rev-parse", "HEAD"]);
    let head_file_before = fs::read_to_string(ws.lower.join(".git/HEAD")).unwrap();

    // Restore workspace source tree to @cp:cp-pre.
    ws.run_ok(&[
        "restore",
        "--mount",
        &mnt_str,
        "@cp:cp-pre",
        "--force",
        "--json",
    ]);

    assert_eq!(
        fs::read_to_string(ws.mnt.join("src/lib.rs")).unwrap(),
        "pub fn v() -> i32 { 1 }\n"
    );
    let head_after_restore = run_git(&ws.mnt, &["rev-parse", "HEAD"]);
    let head_file_after = fs::read_to_string(ws.lower.join(".git/HEAD")).unwrap();
    assert_eq!(head_after_restore, head_before_restore);
    assert_eq!(head_file_after, head_file_before);
    assert_git_fsck_clean(&ws.mnt);
    assert_git_fsck_clean(&ws.lower);

    ws.unmount_clean(idx);
}

#[test]
fn s1_sensitive_env_bypass_write_absent_from_state_and_kept_on_restore() {
    if !fuse_available() {
        eprintln!(
            "skipping s1_sensitive_env_bypass_write_absent_from_state_and_kept_on_restore: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("s1");
    ws.init_workspace("gitsec-s1");
    let idx = ws.spawn_mount(50);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    write_file(&ws.mnt.join("src/lib.rs"), b"pub fn a() {}\n");
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    let secret_token = "sk-proj-testenvsecret1234567890abcdef";
    let env_payload = format!("OPENAI_API_KEY={secret_token}\n");
    write_file(&ws.mnt.join(".env"), env_payload.as_bytes());
    write_file(&ws.mnt.join("src/lib.rs"), b"pub fn b() {}\n");

    let bypass = ws.run_json(&[
        "history",
        "--mount",
        &mnt_str,
        "--op",
        "BypassWrite",
        "--limit",
        "20",
        "--json",
    ]);
    let arr = bypass.as_array().expect("BypassWrite array");
    assert!(
        arr.iter().any(|ev| {
            ev["rel_path"] == ".env"
                && ev["meta"]["audit_reason"] == "bypass:secret:.env"
                && ev["after_state"]["content_hash"].is_null()
        }),
        "expected BypassWrite for .env with bypass:secret:.env, got: {bypass}"
    );

    let state_dir = ws.state_dir();
    ws.unmount_clean(idx);

    let mut hits = Vec::new();
    scan_bytes_recursive(&state_dir, secret_token.as_bytes(), &mut hits);
    assert!(
        hits.is_empty(),
        "sensitive .env token leaked into state_dir: {hits:?}"
    );

    // Remount and restore cp0: .env must remain intact while src/lib.rs reverts.
    let idx2 = ws.spawn_mount(50);
    ws.run_ok(&["restore", "--mount", &mnt_str, "cp0", "--force", "--json"]);
    assert_eq!(
        fs::read_to_string(ws.mnt.join(".env")).unwrap(),
        env_payload
    );
    assert_eq!(
        fs::read_to_string(ws.mnt.join("src/lib.rs")).unwrap(),
        "pub fn a() {}\n"
    );

    ws.unmount_clean(idx2);
}

#[test]
fn s2_claim_summary_github_token_redacted_and_status_security() {
    if !fuse_available() {
        eprintln!(
            "skipping s2_claim_summary_github_token_redacted_and_status_security: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("s2");
    ws.init_workspace("gitsec-s2");
    let idx = ws.spawn_mount(50);
    ws.setup_standard_views();

    write_file(
        &ws.mnt.join("src/lib.rs"),
        b"pub fn ok() -> bool { true }\n",
    );
    assert_eq!(
        fs::read_to_string(ws.view_a.join("src/lib.rs")).unwrap(),
        "pub fn ok() -> bool { true }\n"
    );

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let raw_ghp = "ghp_1234567890abcdefghij1234567890";
    let claim = ws.run_json(&[
        "claim",
        "add",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--actor",
        "agent:antigravity",
        "--kind",
        "Summary",
        "--summary",
        &format!("audited token {raw_ghp} usage"),
        "--json",
    ]);
    assert_eq!(claim["summary"], "audited token [REDACTED:github] usage");

    let listed = ws.run_json(&[
        "claim",
        "list",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--json",
    ]);
    assert_eq!(
        listed[0]["summary"],
        "audited token [REDACTED:github] usage"
    );

    let sec = ws.run_json(&["status", "--mount", &mnt_str, "--security", "--json"]);
    assert_eq!(sec["state_dir"]["mode"], "0700");
    assert_eq!(sec["state_dir"]["mode_ok"], true);
    assert_eq!(sec["meta_db_mode_ok"], true);
    assert!(
        sec["redaction_rule_count"]
            .as_u64()
            .is_some_and(|n| (5..=6).contains(&n)),
        "unexpected redaction_rule_count: {sec}"
    );
    assert_eq!(sec["large_file_threshold_bytes"], 64 * 1024 * 1024);

    let state_dir = ws.state_dir();
    ws.unmount_clean(idx);

    let mut hits = Vec::new();
    scan_bytes_recursive(&state_dir, raw_ghp.as_bytes(), &mut hits);
    assert!(
        hits.is_empty(),
        "raw GitHub token leaked into state_dir: {hits:?}"
    );
}

#[test]
fn s3_purge_tracked_secret_wipes_state_and_lower_and_passes_fsck() {
    if !fuse_available() {
        eprintln!(
            "skipping s3_purge_tracked_secret_wipes_state_and_lower_and_passes_fsck: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("s3");
    ws.init_workspace("gitsec-s3");
    let idx = ws.spawn_mount(50);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let secret_v1 = "CUSTOM_TEST_LEAK_SECRET_ALPHA_999111";
    let secret_v2 = "CUSTOM_TEST_LEAK_SECRET_ALPHA_999222";

    write_file(&ws.mnt.join("src/keep.rs"), b"pub fn keep() {}\n");
    write_file(
        &ws.mnt.join("src/leak.rs"),
        format!("pub const SECRET: &str = \"{secret_v1}\";\n").as_bytes(),
    );
    write_file(
        &ws.mnt.join("src/leak.rs"),
        format!("pub const SECRET: &str = \"{secret_v2}\";\n").as_bytes(),
    );
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp-with-leak",
        "--json",
    ]);

    // Delete the leaked file through the mount so it is absent from live tree_entries & lower_dir.
    fs::remove_file(ws.mnt.join("src/leak.rs")).unwrap();
    // Flush via history query before unmount.
    ws.run_ok(&["history", "--mount", &mnt_str, "--limit", "5", "--json"]);

    let state_dir = ws.state_dir();
    let state_str = state_dir.to_str().unwrap().to_string();
    ws.unmount_clean(idx);

    let purge_rep = ws.run_json(&[
        "purge",
        "--state-dir",
        &state_str,
        "--path",
        "src/leak.rs",
        "--json",
    ]);
    assert_eq!(purge_rep["dry_run"], false);
    assert!(
        purge_rep["purged_objects"]
            .as_array()
            .is_some_and(|a| !a.is_empty()),
        "expected purged objects: {purge_rep}"
    );
    assert!(purge_rep["purge_event_seq"].is_u64());

    for needle in [secret_v1.as_bytes(), secret_v2.as_bytes()] {
        let mut state_hits = Vec::new();
        scan_bytes_recursive(&state_dir, needle, &mut state_hits);
        assert!(
            state_hits.is_empty(),
            "purged secret still present in state_dir: {state_hits:?}"
        );
        let mut lower_hits = Vec::new();
        scan_bytes_recursive(&ws.lower, needle, &mut lower_hits);
        assert!(
            lower_hits.is_empty(),
            "purged secret still present in lower_dir: {lower_hits:?}"
        );
    }

    let fsck = ws.run_json(&[
        "fsck",
        "--state-dir",
        &state_str,
        "--check-only",
        "--verify-content",
        "--json",
    ]);
    assert_eq!(fsck["ok"], true, "fsck after purge: {fsck}");
    assert_eq!(fsck["dangling_refs"], 0, "fsck after purge: {fsck}");
    assert!(
        fsck["tombstoned_refs"].as_u64().unwrap_or(0) >= 1,
        "expected tombstoned_refs >= 1: {fsck}"
    );
}

#[test]
fn s4_gc_dry_run_and_real_gc_preserve_checkpoint_restore_and_fsck() {
    if !fuse_available() {
        eprintln!(
            "skipping s4_gc_dry_run_and_real_gc_preserve_checkpoint_restore_and_fsck: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("s4");
    ws.init_workspace("gitsec-s4");
    let idx = ws.spawn_mount(50);
    let mnt_str = ws.mnt.to_str().unwrap().to_string();

    write_file(&ws.mnt.join("src/work.rs"), b"pub fn ver() -> u32 { 1 }\n");
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp1", "--json"]);

    // Write v2 and flush to committed WAL/CAS, then overwrite with v3 and flush again so v2 is
    // unreferenced by tree_entries and checkpoints (only older event history).
    write_file(&ws.mnt.join("src/work.rs"), b"pub fn ver() -> u32 { 2 }\n");
    ws.run_ok(&["history", "--mount", &mnt_str, "--limit", "5", "--json"]);
    write_file(&ws.mnt.join("src/work.rs"), b"pub fn ver() -> u32 { 3 }\n");
    ws.run_ok(&["history", "--mount", &mnt_str, "--limit", "5", "--json"]);

    let state_dir = ws.state_dir();
    let state_str = state_dir.to_str().unwrap().to_string();
    ws.unmount_clean(idx);

    let dry = ws.run_json(&[
        "gc",
        "--state-dir",
        &state_str,
        "--dry-run",
        "--grace-secs",
        "0",
        "--keep-events",
        "1",
        "--json",
    ]);
    assert_eq!(dry["dry_run"], true);
    assert!(
        dry["deleted_objects"].as_u64().unwrap_or(0) >= 1,
        "expected dry-run gc to find >=1 collectable object: {dry}"
    );

    let real = ws.run_json(&[
        "gc",
        "--state-dir",
        &state_str,
        "--grace-secs",
        "0",
        "--keep-events",
        "1",
        "--json",
    ]);
    assert_eq!(real["dry_run"], false);
    assert_eq!(real["deleted_objects"], dry["deleted_objects"]);

    let fsck = ws.run_json(&[
        "fsck",
        "--state-dir",
        &state_str,
        "--check-only",
        "--verify-content",
        "--json",
    ]);
    assert_eq!(fsck["ok"], true, "fsck after gc: {fsck}");
    assert_eq!(fsck["dangling_refs"], 0, "fsck after gc: {fsck}");

    // Remount and verify cp1 restore still succeeds cleanly.
    let idx2 = ws.spawn_mount(50);
    ws.run_ok(&["restore", "--mount", &mnt_str, "cp1", "--force", "--json"]);
    assert_eq!(
        fs::read_to_string(ws.mnt.join("src/work.rs")).unwrap(),
        "pub fn ver() -> u32 { 1 }\n"
    );
    ws.unmount_clean(idx2);
}

#[test]
fn m1_mcp_stdio_all_eight_tools_and_stale_claim_check() {
    if !fuse_available() {
        eprintln!("skipping m1_mcp_stdio_all_eight_tools_and_stale_claim_check: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = GitSecWorkspace::new("m1");
    let ws_name = "gitsec-m1";
    ws.init_workspace(ws_name);
    let idx = ws.spawn_mount(50);
    ws.setup_standard_views();

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    write_file(&ws.mnt.join("src/lib.rs"), b"pub fn val() -> i32 { 1 }\n");

    let mut mcp = ws.spawn_mcp(ws_name);

    // 1. Handshake + notifications/initialized + ping
    let init = mcp.call(
        "initialize",
        Some(json!({
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": { "name": "gitsec-e2e", "version": "1.0" }
        })),
    );
    assert_eq!(init["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(init["result"]["serverInfo"]["name"], "epochfs");
    assert!(
        init["result"]["instructions"]
            .as_str()
            .is_some_and(|s| s.contains("workspace_status"))
    );
    mcp.notify("notifications/initialized", None);

    let ping = mcp.call("ping", Some(json!({})));
    assert_eq!(ping["result"], json!({}));

    // 2. tools/list returns exact 14 tools with MCP annotations
    let listed = mcp.call("tools/list", Some(json!({})));
    let tools = listed["result"]["tools"].as_array().expect("tools array");
    let tool_names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    assert_eq!(
        tool_names,
        vec![
            "workspace_status",
            "workspace_history",
            "workspace_stats",
            "workspace_branches",
            "workspace_diff",
            "workspace_checkpoint",
            "workspace_readset",
            "claim_register",
            "claim_list",
            "claim_check",
            "handoff_export",
            "handoff_verify",
            "conflicts_list",
            "conflicts_resolve",
            "merge_preview",
            "merge_apply",
        ]
    );
    for tool in tools {
        assert!(tool["annotations"]["readOnlyHint"].is_boolean());
    }

    // 3. Call tools against the live workspace
    let status_res = mcp.call_tool("workspace_status", json!({}));
    assert_eq!(status_res["isError"], false);
    assert_eq!(status_res["structuredContent"]["ws_id"], ws_name);

    let stats_res = mcp.call_tool("workspace_stats", json!({}));
    assert_eq!(stats_res["isError"], false);

    let branches_res = mcp.call_tool("workspace_branches", json!({}));
    assert_eq!(branches_res["isError"], false);
    assert!(branches_res["structuredContent"]["data"].is_array());

    let cp_res = mcp.call_tool(
        "workspace_checkpoint",
        json!({ "name": "cp-mcp", "note": "mcp baseline" }),
    );
    assert_eq!(cp_res["isError"], false);
    assert_eq!(cp_res["structuredContent"]["name"], "cp-mcp");

    let hist_res = mcp.call_tool("workspace_history", json!({ "limit": 10 }));
    assert_eq!(hist_res["isError"], false);
    assert!(hist_res["structuredContent"]["data"].is_array());

    // Read src/lib.rs in agy-s1 so ReadSet captures it.
    assert_eq!(
        fs::read_to_string(ws.view_a.join("src/lib.rs")).unwrap(),
        "pub fn val() -> i32 { 1 }\n"
    );

    let rs_res = mcp.call_tool("workspace_readset", json!({ "session": "agy-s1" }));
    assert_eq!(rs_res["isError"], false);
    let rs_items = rs_res["structuredContent"]["data"]
        .as_array()
        .expect("readset data");
    assert!(
        rs_items.iter().any(|e| e["rel_path"] == "src/lib.rs"),
        "expected src/lib.rs in workspace_readset: {rs_res}"
    );

    // Register claim without explicit paths/actor -> binds full session ReadSet & attributes clientInfo.name
    let reg_res = mcp.call_tool(
        "claim_register",
        json!({
            "session": "agy-s1",
            "kind": "TestResult",
            "summary": "val() == 1 verified via mcp"
        }),
    );
    assert_eq!(reg_res["isError"], false);
    assert_eq!(reg_res["structuredContent"]["status"], "Fresh");
    assert_eq!(reg_res["structuredContent"]["actor_id"], "agent:gitsec-e2e");
    let claim_id = reg_res["structuredContent"]["display_id"]
        .as_str()
        .expect("claim display_id")
        .to_string();

    let list_claims_res = mcp.call_tool(
        "claim_list",
        json!({ "session": "agy-s1", "status": "Fresh" }),
    );
    assert_eq!(list_claims_res["isError"], false);
    assert_eq!(
        list_claims_res["structuredContent"]["data"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let cfl_res = mcp.call_tool("conflicts_list", json!({ "status": "open" }));
    assert_eq!(cfl_res["isError"], false);
    assert!(cfl_res["structuredContent"]["data"].is_array());

    let bundle_path = ws.root.join("mcp_handoff.json");
    let bundle_str = bundle_path.to_str().unwrap().to_string();
    let export_res = mcp.call_tool(
        "handoff_export",
        json!({ "session": "agy-s1", "bundle_path": bundle_str }),
    );
    assert_eq!(export_res["isError"], false);

    let handoff_ok = mcp.call_tool("handoff_verify", json!({ "bundle_path": bundle_str }));
    assert_eq!(handoff_ok["isError"], false);
    assert_eq!(handoff_ok["structuredContent"]["verdict"], "Accept");

    // Mutate src/lib.rs via agy-s2 -> diff shows change & claim_check returns Stale with isError: false
    write_file(
        &ws.view_b.join("src/lib.rs"),
        b"pub fn val() -> i32 { 2 }\n",
    );
    ws.run_ok(&["history", "--mount", &mnt_str, "--limit", "5", "--json"]);

    let diff_res = mcp.call_tool(
        "workspace_diff",
        json!({ "from": "@cp:cp-mcp", "to": "@work", "path": "src/lib.rs" }),
    );
    assert_eq!(diff_res["isError"], false);

    let check_res = mcp.call_tool(
        "claim_check",
        json!({ "claim_id": claim_id, "session": "agy-s1" }),
    );
    assert_eq!(
        check_res["isError"], false,
        "claim_check stale must not set isError=true: {check_res}"
    );
    assert_eq!(check_res["structuredContent"]["status"], "Stale");
    assert_eq!(check_res["structuredContent"]["exit_code"], 3);

    drop(mcp);
    ws.unmount_clean(idx);
}
