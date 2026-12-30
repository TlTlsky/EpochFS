//! Real-FUSE E2E Integration Suite (`T1`..`T7`,).
#![cfg(target_os = "linux")]
//!
//! Spawns the real `epochfs` binary (`CARGO_BIN_EXE_epochfs`) with real FUSE mounts
//! (main mount + isolated L3 views `agy-s1` and `agy-s2` under `agent:antigravity`)
//! and verifies live ReadSet binding, claim registration, write-driven `Stale`
//! invalidation without sleeps, culprit attribution, handoff export/verify,
//! tamper detection, persistence across unmount/remount, and Stale-at-birth.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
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

fn run_fusermount_lazy_unmount(mountpoint: &Path) {
    let _ = Command::new("fusermount3")
        .arg("-uz")
        .arg(mountpoint)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

struct ClaimsWorkspace {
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

impl ClaimsWorkspace {
    fn new(tag: &str) -> Self {
        let base = workspace_target_dir().join("claims-e2e-tmp");
        fs::create_dir_all(&base).expect("create target/claims-e2e-tmp");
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
}

impl Drop for ClaimsWorkspace {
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

fn append_bytes_and_close(path: &Path, extra: &[u8]) {
    let mut f = OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap_or_else(|e| panic!("open {} for append: {e}", path.display()));
    f.write_all(extra)
        .unwrap_or_else(|e| panic!("append {}: {e}", path.display()));
    drop(f);
}

#[test]
fn t1_demo_readset_claim_handoff_stale_and_culprit() {
    if !fuse_available() {
        eprintln!("skipping t1_demo_readset_claim_handoff_stale_and_culprit: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t1");
    ws.init_workspace("claims-t1");
    let _idx = ws.spawn_mount(200);
    ws.setup_standard_views();

    let lib_v1 = b"pub fn add(a: i32, b: i32) -> i32 {\n    a + b\n}\n";
    let util_v1 = b"pub fn double(x: i32) -> i32 {\n    x * 2\n}\n";
    write_file(&ws.mnt.join("src/lib.rs"), lib_v1);
    write_file(&ws.mnt.join("src/util.rs"), util_v1);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    // agy-s1 reads both files through its isolated FUSE view.
    assert_eq!(fs::read(ws.view_a.join("src/lib.rs")).unwrap(), lib_v1);
    assert_eq!(fs::read(ws.view_a.join("src/util.rs")).unwrap(), util_v1);

    let readset = ws.run_json(&[
        "readset",
        "show",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--json",
    ]);
    let rs_arr = readset.as_array().expect("readset JSON array");
    let lib_hash = ContentHash::of(lib_v1).to_hex();
    let util_hash = ContentHash::of(util_v1).to_hex();
    assert!(
        rs_arr
            .iter()
            .any(|e| { e["rel_path"] == "src/lib.rs" && e["content_hash"] == lib_hash.as_str() }),
        "expected src/lib.rs hash {lib_hash} in readset: {readset}"
    );
    assert!(
        rs_arr
            .iter()
            .any(|e| { e["rel_path"] == "src/util.rs" && e["content_hash"] == util_hash.as_str() }),
        "expected src/util.rs hash {util_hash} in readset: {readset}"
    );

    // Register claim bound to all read files.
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
        "TestResult",
        "--summary",
        "all unit tests pass",
        "--json",
    ]);
    assert_eq!(claim["status"], "Fresh", "claim: {claim}");
    assert_eq!(
        claim["dependencies"].as_array().map(Vec::len),
        Some(2),
        "expected 2 dependencies in claim: {claim}"
    );

    // Export handoff bundle and verify Accept before B's edit.
    let bundle_path = ws.root.join("handoff.json");
    let bundle_str = bundle_path.to_str().unwrap().to_string();
    ws.run_json(&[
        "handoff",
        "export",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--out",
        &bundle_str,
        "--json",
    ]);
    let initial_verify = ws.run_json(&[
        "handoff",
        "verify",
        "--mount",
        &mnt_str,
        &bundle_str,
        "--json",
    ]);
    assert_eq!(
        initial_verify["verdict"], "Accept",
        "expected Accept before edit: {initial_verify}"
    );

    // agy-s2 appends 1 byte to src/lib.rs; NO sleep before verify!
    append_bytes_and_close(&ws.view_b.join("src/lib.rs"), b"\n");
    let mut lib_v2 = lib_v1.to_vec();
    lib_v2.push(b'\n');
    let lib_v2_hash = ContentHash::of(&lib_v2).to_hex();

    let (verify_json, _) = ws.run_json_expect_code(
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
    assert_eq!(verify_json["status"], "Stale", "verify: {verify_json}");
    let reasons = verify_json["claims"][0]["stale_reasons"]
        .as_array()
        .expect("stale_reasons array");
    let lib_reason = reasons
        .iter()
        .find(|r| r["path"] == "src/lib.rs")
        .unwrap_or_else(|| panic!("expected src/lib.rs in stale_reasons: {verify_json}"));
    assert_eq!(
        lib_reason["changed_by_session"], "agy-s2",
        "stale reason: {lib_reason}"
    );
    assert_eq!(
        lib_reason["changed_by_actor"], "agent:antigravity",
        "stale reason: {lib_reason}"
    );
    assert_eq!(
        lib_reason["current_hash"],
        Value::String(lib_v2_hash),
        "stale reason: {lib_reason}"
    );
    assert!(
        !reasons.iter().any(|r| r["path"] == "src/util.rs"),
        "src/util.rs must NOT appear in stale_reasons: {verify_json}"
    );

    // Handoff verify must now reject with exit 3 naming src/lib.rs and agy-s2.
    let (handoff_reject, _) = ws.run_json_expect_code(
        &[
            "handoff",
            "verify",
            "--mount",
            &mnt_str,
            &bundle_str,
            "--json",
        ],
        3,
    );
    assert_eq!(
        handoff_reject["verdict"], "Reject",
        "handoff reject: {handoff_reject}"
    );
    let handoff_str = handoff_reject.to_string();
    assert!(
        handoff_str.contains("src/lib.rs") && handoff_str.contains("agy-s2"),
        "expected handoff verify report to name src/lib.rs and agy-s2: {handoff_reject}"
    );
    let (rejected_zh, _) = ws.run_expect_code(
        &[
            "--lang",
            "zh",
            "handoff",
            "verify",
            "--mount",
            &mnt_str,
            &bundle_str,
        ],
        3,
    );
    assert!(
        rejected_zh.contains("文件版本已过期（退出状态码: 3）"),
        "{rejected_zh}"
    );
    let views = ws.run_ok(&["view", "list", "--mount", &mnt_str, "--lang", "zh"]);
    assert!(
        views.contains("视图") && views.contains("agy-s1"),
        "{views}"
    );

    let stats = ws.run_json(&["stats", "--mount", &mnt_str, "--json", "--lang", "zh"]);
    let writes = (lib_v1.len() + util_v1.len() + lib_v2.len()) as u64;
    assert_eq!(stats["write_naive_bytes"], writes, "{stats}");
    assert_eq!(stats["seed_logical_bytes"], 0);
    let expected = (1.0 - stats["cas_physical_bytes"].as_f64().unwrap() / writes as f64) * 100.0;
    for key in ["dedup_saving_total_pct", "dedup_saving_delta_pct"] {
        assert!(
            (stats[key].as_f64().unwrap() - expected).abs() < 1e-9,
            "{stats}"
        );
    }
}

#[test]
fn t2_paths_subset_isolation_and_refuse_unread_path() {
    if !fuse_available() {
        eprintln!("skipping t2_paths_subset_isolation_and_refuse_unread_path: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t2");
    ws.init_workspace("claims-t2");
    let _idx = ws.spawn_mount(200);
    ws.setup_standard_views();

    write_file(&ws.mnt.join("src/lib.rs"), b"pub fn a() {}\n");
    write_file(&ws.mnt.join("src/util.rs"), b"pub fn b() {}\n");
    write_file(&ws.mnt.join("src/unread.rs"), b"pub fn secret() {}\n");

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    // agy-s1 reads src/lib.rs and src/util.rs, but NOT src/unread.rs.
    let _ = fs::read(ws.view_a.join("src/lib.rs")).unwrap();
    let _ = fs::read(ws.view_a.join("src/util.rs")).unwrap();

    // Claim bound strictly to src/util.rs.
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
        "util.rs is clean",
        "--paths",
        "src/util.rs",
        "--json",
    ]);
    assert_eq!(claim["status"], "Fresh");
    assert_eq!(claim["dependencies"].as_array().map(Vec::len), Some(1));
    assert_eq!(claim["dependencies"][0]["rel_path"], "src/util.rs");

    // agy-s2 modifies src/lib.rs; the src/util.rs claim must remain Fresh (exit 0).
    append_bytes_and_close(&ws.view_b.join("src/lib.rs"), b"// modified\n");
    let verify = ws.run_json(&[
        "claim",
        "verify",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--json",
    ]);
    assert_eq!(verify["status"], "Fresh", "verify: {verify}");

    // Refusal to bind an unread path.
    let (_stdout, stderr) = ws.run_expect_code(
        &[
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
            "forged unread claim",
            "--paths",
            "src/unread.rs",
            "--json",
        ],
        1,
    );
    assert!(
        stderr.contains("ReadSet") || stderr.contains("src/unread.rs"),
        "expected unread path refusal in stderr: {stderr}"
    );
}

#[test]
fn t3_unlink_and_rename_mark_claim_stale() {
    if !fuse_available() {
        eprintln!("skipping t3_unlink_and_rename_mark_claim_stale: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t3");
    ws.init_workspace("claims-t3");
    let _idx = ws.spawn_mount(200);
    ws.setup_standard_views();

    write_file(&ws.mnt.join("src/a.rs"), b"pub fn a() {}\n");
    write_file(&ws.mnt.join("src/b.rs"), b"pub fn b() {}\n");

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    let _ = fs::read(ws.view_a.join("src/a.rs")).unwrap();
    let _ = fs::read(ws.view_a.join("src/b.rs")).unwrap();

    let clm_a = ws.run_json(&[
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
        "reviewed a.rs",
        "--paths",
        "src/a.rs",
        "--json",
    ]);
    let clm_b = ws.run_json(&[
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
        "reviewed b.rs",
        "--paths",
        "src/b.rs",
        "--json",
    ]);
    let id_a = clm_a["display_id"].as_str().unwrap().to_string();
    let id_b = clm_b["display_id"].as_str().unwrap().to_string();

    // Delete src/a.rs via agy-s2.
    fs::remove_file(ws.view_b.join("src/a.rs")).unwrap();
    let (verify_a, _) = ws.run_json_expect_code(
        &[
            "claim",
            "verify",
            "--mount",
            &mnt_str,
            "--session",
            "agy-s1",
            &id_a,
            "--json",
        ],
        3,
    );
    assert_eq!(verify_a["status"], "Stale", "verify_a: {verify_a}");
    assert_eq!(
        verify_a["claims"][0]["stale_reasons"][0]["reason"], "Deleted",
        "verify_a: {verify_a}"
    );
    assert_eq!(
        verify_a["claims"][0]["stale_reasons"][0]["changed_by_session"], "agy-s2",
        "verify_a: {verify_a}"
    );

    // Rename src/b.rs -> src/b_moved.rs via agy-s2.
    fs::rename(ws.view_b.join("src/b.rs"), ws.view_b.join("src/b_moved.rs")).unwrap();
    let (verify_b, _) = ws.run_json_expect_code(
        &[
            "claim",
            "verify",
            "--mount",
            &mnt_str,
            "--session",
            "agy-s1",
            &id_b,
            "--json",
        ],
        3,
    );
    assert_eq!(verify_b["status"], "Stale", "verify_b: {verify_b}");
    assert_eq!(
        verify_b["claims"][0]["stale_reasons"][0]["path"], "src/b.rs",
        "verify_b: {verify_b}"
    );
    assert_eq!(
        verify_b["claims"][0]["stale_reasons"][0]["changed_by_session"], "agy-s2",
        "verify_b: {verify_b}"
    );
}

#[test]
fn t4_checkpoint_edit_and_restore_marks_claim_stale() {
    if !fuse_available() {
        eprintln!("skipping t4_checkpoint_edit_and_restore_marks_claim_stale: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t4");
    ws.init_workspace("claims-t4");
    let _idx = ws.spawn_mount(200);
    ws.setup_standard_views();

    let v1 = b"pub const VERSION: u32 = 1;\n";
    let v2 = b"pub const VERSION: u32 = 2;\n";
    write_file(&ws.mnt.join("src/lib.rs"), v1);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&[
        "checkpoint",
        "create",
        "--mount",
        &mnt_str,
        "cp_v1",
        "--json",
    ]);

    // Edit to v2 via agy-s2, then agy-s1 reads v2 and registers claim on v2.
    write_file(&ws.view_b.join("src/lib.rs"), v2);
    assert_eq!(fs::read(ws.view_a.join("src/lib.rs")).unwrap(), v2);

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
        "TestResult",
        "--summary",
        "tests pass on v2",
        "--json",
    ]);
    assert_eq!(claim["status"], "Fresh", "claim: {claim}");

    // Restore back to cp_v1; claim bound to v2 must become Stale.
    let mut active = OpenOptions::new()
        .write(true)
        .open(ws.view_b.join("src/lib.rs"))
        .unwrap();
    let (_, busy) = ws.run_expect_code(
        &["--lang", "zh", "restore", "--mount", &mnt_str, "cp_v1"],
        1,
    );
    assert!(
        busy.contains("EBUSY, errno=16") && busy.contains("--force"),
        "{busy}"
    );
    ws.run_ok(&["restore", "--mount", &mnt_str, "cp_v1", "--force", "--json"]);
    assert_eq!(active.write(b"x").unwrap_err().raw_os_error(), Some(116));
    drop(active);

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
    assert_eq!(verify["status"], "Stale", "verify after restore: {verify}");
    let v1_hash = ContentHash::of(v1).to_hex();
    assert_eq!(
        verify["claims"][0]["stale_reasons"][0]["path"], "src/lib.rs",
        "verify after restore: {verify}"
    );
    assert_eq!(
        verify["claims"][0]["stale_reasons"][0]["current_hash"],
        Value::String(v1_hash),
        "verify after restore: {verify}"
    );
}

#[test]
fn t5_tampered_handoff_bundle_rejected_with_integrity_false() {
    if !fuse_available() {
        eprintln!(
            "skipping t5_tampered_handoff_bundle_rejected_with_integrity_false: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t5");
    ws.init_workspace("claims-t5");
    let _idx = ws.spawn_mount(200);
    ws.setup_standard_views();

    write_file(
        &ws.mnt.join("src/lib.rs"),
        b"pub fn ok() -> bool { true }\n",
    );
    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    let _ = fs::read(ws.view_a.join("src/lib.rs")).unwrap();
    ws.run_json(&[
        "claim",
        "add",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--actor",
        "agent:antigravity",
        "--kind",
        "TestResult",
        "--summary",
        "original verified summary",
        "--json",
    ]);

    let bundle_path = ws.root.join("handoff_t5.json");
    let bundle_str = bundle_path.to_str().unwrap().to_string();
    ws.run_json(&[
        "handoff",
        "export",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--out",
        &bundle_str,
        "--json",
    ]);

    // Tamper with claim summary inside bundle JSON.
    let mut bundle_val: Value =
        serde_json::from_str(&fs::read_to_string(&bundle_path).unwrap()).unwrap();
    bundle_val["claims"][0]["summary"] = Value::String("tampered summary".to_string());
    fs::write(
        &bundle_path,
        serde_json::to_string_pretty(&bundle_val).unwrap(),
    )
    .unwrap();

    let (verify, _) = ws.run_json_expect_code(
        &[
            "handoff",
            "verify",
            "--mount",
            &mnt_str,
            &bundle_str,
            "--json",
        ],
        3,
    );
    assert_eq!(verify["verdict"], "Reject", "tamper verify: {verify}");
    assert_eq!(
        verify["integrity_ok"],
        Value::Bool(false),
        "tamper verify: {verify}"
    );
}

#[test]
fn t6_stale_persists_across_remount_offline_and_revert_sticky() {
    if !fuse_available() {
        eprintln!(
            "skipping t6_stale_persists_across_remount_offline_and_revert_sticky: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t6");
    ws.init_workspace("claims-t6");
    let idx0 = ws.spawn_mount(200);
    ws.setup_standard_views();

    let v1 = b"pub fn val() -> i32 { 1 }\n";
    let v2 = b"pub fn val() -> i32 { 2 }\n";
    write_file(&ws.mnt.join("src/lib.rs"), v1);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    assert_eq!(fs::read(ws.view_a.join("src/lib.rs")).unwrap(), v1);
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
        "TestResult",
        "--summary",
        "val == 1 verified",
        "--json",
    ]);
    assert_eq!(claim["status"], "Fresh");

    // agy-s2 mutates src/lib.rs -> claim becomes Stale.
    write_file(&ws.view_b.join("src/lib.rs"), v2);
    let (v_stale, _) = ws.run_json_expect_code(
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
    assert_eq!(v_stale["status"], "Stale");

    // Revert bytes back to v1: Stale must be sticky!
    write_file(&ws.view_b.join("src/lib.rs"), v1);
    let (v_reverted, _) = ws.run_json_expect_code(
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
        v_reverted["status"], "Stale",
        "stale must remain sticky after revert: {v_reverted}"
    );

    let state_dir = ws.state_dir();
    let state_dir_str = state_dir.to_str().unwrap().to_string();
    ws.unmount_clean(idx0);

    // Offline verify while unmounted via --state-dir.
    let (v_offline, _) = ws.run_json_expect_code(
        &[
            "claim",
            "verify",
            "--state-dir",
            &state_dir_str,
            "--session",
            "agy-s1",
            "--json",
        ],
        3,
    );
    assert_eq!(
        v_offline["status"], "Stale",
        "offline verify must report Stale: {v_offline}"
    );

    let list_offline = ws.run_json(&[
        "claim",
        "list",
        "--state-dir",
        &state_dir_str,
        "--session",
        "agy-s1",
        "--json",
    ]);
    assert_eq!(list_offline[0]["status"], "Stale");

    // Remount and confirm Stale persists.
    let idx1 = ws.spawn_mount(200);
    let (v_remount, _) = ws.run_json_expect_code(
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
        v_remount["status"], "Stale",
        "remounted verify must report Stale: {v_remount}"
    );
    ws.unmount_clean(idx1);
}

#[test]
fn t7_stale_at_birth_warns_and_exits_zero() {
    if !fuse_available() {
        eprintln!("skipping t7_stale_at_birth_warns_and_exits_zero: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t7");
    ws.init_workspace("claims-t7");
    let _idx = ws.spawn_mount(200);
    ws.setup_standard_views();

    let v1 = b"pub fn f() -> i32 { 10 }\n";
    let v2 = b"pub fn f() -> i32 { 20 }\n";
    write_file(&ws.mnt.join("src/lib.rs"), v1);

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    ws.run_ok(&["checkpoint", "create", "--mount", &mnt_str, "cp0", "--json"]);

    // A reads v1, then B writes v2 before A registers its claim.
    assert_eq!(fs::read(ws.view_a.join("src/lib.rs")).unwrap(), v1);
    write_file(&ws.view_b.join("src/lib.rs"), v2);

    let (claim, stderr) = ws.run_json_expect_code(
        &[
            "claim",
            "add",
            "--mount",
            &mnt_str,
            "--session",
            "agy-s1",
            "--actor",
            "agent:antigravity",
            "--kind",
            "TestResult",
            "--summary",
            "tested v1 before observing v2",
            "--json",
        ],
        0,
    );
    assert!(
        stderr.to_ascii_lowercase().contains("stale")
            || stderr.to_ascii_lowercase().contains("warning"),
        "expected Stale-at-birth warning on stderr, got: {stderr}"
    );
    assert_eq!(claim["status"], "Stale", "claim: {claim}");
    assert_eq!(
        claim["stale_reasons"][0]["path"], "src/lib.rs",
        "claim: {claim}"
    );
    assert_eq!(
        claim["stale_reasons"][0]["changed_by_session"], "agy-s2",
        "claim: {claim}"
    );
}

#[test]
fn t8_agent_list_and_config_cli_cover_json_toml_yaml_and_markdown() {
    let ws = ClaimsWorkspace::new("t8-agent");

    let list = ws.run_json(&["agent", "list", "--json"]);
    let targets: Vec<&str> = list
        .as_array()
        .expect("agent list array")
        .iter()
        .filter_map(|v| v["target"].as_str())
        .collect();
    for expected in [
        "claude-code",
        "cursor",
        "windsurf",
        "antigravity",
        "gemini-cli",
        "cline",
        "roo",
        "codex",
        "opencode",
        "vscode",
        "zed",
        "continue",
        "agents-md",
    ] {
        assert!(
            targets.contains(&expected),
            "missing target {expected} in {targets:?}"
        );
    }

    // Zero-arg global JSON configs.
    let claude_cfg = ws.run_json(&["agent", "config", "claude-code"]);
    assert_eq!(
        claude_cfg["mcpServers"]["epochfs"]["args"],
        serde_json::json!(["mcp"])
    );
    let opencode_cfg = ws.run_json(&["agent", "config", "opencode"]);
    assert_eq!(
        opencode_cfg["mcp"]["epochfs"]["command"],
        serde_json::json!(["epochfs", "mcp"])
    );
    let vscode_cfg = ws.run_json(&["agent", "config", "vscode"]);
    assert_eq!(vscode_cfg["servers"]["epochfs"]["type"], "stdio");
    let zed_cfg = ws.run_json(&["agent", "config", "zed"]);
    assert_eq!(
        zed_cfg["context_servers"]["epochfs"]["command"]["args"],
        serde_json::json!(["mcp"])
    );

    // TOML, YAML, Markdown, and --out file creation.
    let codex_toml = ws.run_ok(&["agent", "config", "codex", "--workspace", "demo"]);
    assert!(codex_toml.contains("[mcp_servers.epochfs]"), "{codex_toml}");
    assert!(codex_toml.contains("--add-dir"), "{codex_toml}");
    assert!(
        codex_toml.contains("args = [\"mcp\", \"--workspace\", \"demo\"]"),
        "{codex_toml}"
    );

    let continue_yaml = ws.run_ok(&["agent", "config", "continue"]);
    assert!(continue_yaml.contains("mcpServers:"), "{continue_yaml}");
    assert!(continue_yaml.contains("- \"mcp\""), "{continue_yaml}");

    let agents_md = ws.run_ok(&["agent", "config", "agents-md"]);
    assert!(agents_md.contains("epochfs status --json"), "{agents_md}");

    let out_file = ws.root.join("nested/.cursor/mcp.json");
    let out_str = out_file.to_str().unwrap();
    ws.run_ok(&["agent", "config", "cursor", "--out", out_str]);
    let written: Value = serde_json::from_str(&fs::read_to_string(&out_file).unwrap()).unwrap();
    assert_eq!(
        written["mcpServers"]["epochfs"]["args"],
        serde_json::json!(["mcp"])
    );
}

#[test]
fn t9_zero_config_cwd_env_discovery_session_fallback_and_optional_run() {
    let mut ws = ClaimsWorkspace::new("t9-zerocfg");
    let nested_lower = ws.lower.join("src/deep");
    let outside = ws.root.join("outside_untracked");
    fs::create_dir_all(&nested_lower).unwrap();
    fs::create_dir_all(&outside).unwrap();
    write_file(&ws.lower.join("src/lib.rs"), b"pub fn zero_cfg() {}\n");

    ws.init_workspace("claims-t9");

    // 1. Registered lower_dir ancestor auto-discovery from nested CWD (zero locator flags).
    let status_out = ws
        .cmd(&["status", "--json"])
        .current_dir(&nested_lower)
        .output()
        .unwrap();
    assert!(
        status_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["ws_id"], "claims-t9");

    // 2. EPOCHFS_WORKSPACE env discovery from outside directory + error when neither matches.
    let env_out = ws
        .cmd(&["status", "--json"])
        .current_dir(&outside)
        .env("EPOCHFS_WORKSPACE", "claims-t9")
        .output()
        .unwrap();
    assert!(env_out.status.success());
    let env_json: Value = serde_json::from_slice(&env_out.stdout).unwrap();
    assert_eq!(env_json["ws_id"], "claims-t9");

    let missing_out = ws
        .cmd(&["status", "--json"])
        .current_dir(&outside)
        .output()
        .unwrap();
    assert!(!missing_out.status.success());
    assert!(
        String::from_utf8_lossy(&missing_out.stderr).contains("no EpochFS workspace found"),
        "stderr: {}",
        String::from_utf8_lossy(&missing_out.stderr)
    );

    // 3. Missing --session without EPOCHFS_SESSION fails clearly on `claim add` and `handoff export`.
    let no_sess_claim = ws
        .cmd(&["claim", "add", "--kind", "Summary", "--summary", "missing"])
        .current_dir(&nested_lower)
        .env_remove("EPOCHFS_SESSION")
        .output()
        .unwrap();
    assert!(!no_sess_claim.status.success());
    assert!(
        String::from_utf8_lossy(&no_sess_claim.stderr).contains("EPOCHFS_SESSION"),
        "stderr: {}",
        String::from_utf8_lossy(&no_sess_claim.stderr)
    );

    if !fuse_available() {
        eprintln!("skipping FUSE portion of t9_zero_config: FUSE unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    // 4. Zero-config `epochfs mount` (discovering workspace from CWD without --lower/--workspace).
    let _ = fs::remove_file(&ws.ready_file);
    let mut mnt_cmd = ws.cmd(&[
        "mount",
        "--mountpoint",
        ws.mnt.to_str().unwrap(),
        "--ready-file",
        ws.ready_file.to_str().unwrap(),
        "--coalesce-ms",
        "100",
    ]);
    mnt_cmd
        .current_dir(&nested_lower)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = mnt_cmd.spawn().expect("spawn zero-config mount");
    wait_for_ready_file(&ws.ready_file, &mut child, Duration::from_secs(10));
    ws.children.push(child);
    let idx_main = ws.children.len() - 1;

    // 5. Launch a fake `claude` executable via `epochfs run --no-cgroup -- <bin>/claude`
    // WITHOUT `--actor` or `--session`: auto-infers `agent:claude-code` + `claude-<8hex>`,
    // exports `EPOCHFS_ACTOR` & `EPOCHFS_SESSION`, and runs zero-flag readset/claim/handoff!
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let fake_bin_dir = ws.root.join("fake_bin");
        fs::create_dir_all(&fake_bin_dir).unwrap();
        let fake_claude = fake_bin_dir.join("claude");
        let bundle_path = ws.root.join("zero_cfg_handoff.json");
        let script = format!(
            "#!/usr/bin/env bash\n\
             set -euo pipefail\n\
             cat src/lib.rs >/dev/null\n\
             \"{bin}\" readset show --json >/dev/null\n\
             \"{bin}\" claim add --kind TestResult --summary \"zero-config run claim\" --json\n\
             \"{bin}\" handoff export --out \"{bundle}\" --json >/dev/null\n",
            bin = epochfs_bin(),
            bundle = bundle_path.display(),
        );
        fs::write(&fake_claude, script).unwrap();
        fs::set_permissions(&fake_claude, fs::Permissions::from_mode(0o755)).unwrap();

        let run_out = ws
            .cmd(&["run", "--no-cgroup", "--", fake_claude.to_str().unwrap()])
            .current_dir(&ws.mnt)
            .output()
            .unwrap();
        assert!(
            run_out.status.success(),
            "epochfs run failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&run_out.stdout),
            String::from_utf8_lossy(&run_out.stderr)
        );
        let created_claim: Value = serde_json::from_slice(&run_out.stdout).unwrap();
        assert_eq!(created_claim["actor_id"], "agent:claude-code");
        let sess = created_claim["session_id"].as_str().unwrap();
        assert!(
            sess.starts_with("claude-") && sess.len() == "claude-".len() + 8,
            "unexpected inferred session: {sess}"
        );
        assert_eq!(created_claim["status"], "Fresh");

        // Zero-flag handoff verify from inside mounted workspace CWD (`ws.mnt/src`).
        let verify_out = ws
            .cmd(&["handoff", "verify", bundle_path.to_str().unwrap(), "--json"])
            .current_dir(ws.mnt.join("src"))
            .output()
            .unwrap();
        assert!(verify_out.status.success());
        let verify_json: Value = serde_json::from_slice(&verify_out.stdout).unwrap();
        assert_eq!(verify_json["verdict"], "Accept");
    }

    // 6. Fork a branch `feat-z`, mount it, and verify CWD auto-discovery inside `mnt_feat`
    // picks up BOTH the workspace AND the mounted branch `feat-z`!
    let cp_out = ws
        .cmd(&["checkpoint", "create", "cp-base", "--json"])
        .current_dir(&ws.mnt)
        .output()
        .unwrap();
    assert!(cp_out.status.success());

    let fork_out = ws
        .cmd(&["fork", "@cp:cp-base", "--name", "feat-z", "--json"])
        .current_dir(&ws.mnt)
        .output()
        .unwrap();
    assert!(fork_out.status.success());

    let mnt_feat = ws.root.join("mnt_feat_z");
    let rf_feat = ws.root.join("ready_feat_z");
    fs::create_dir_all(&mnt_feat).unwrap();
    let mut feat_cmd = ws.cmd(&[
        "mount",
        "--branch",
        "feat-z",
        "--mountpoint",
        mnt_feat.to_str().unwrap(),
        "--ready-file",
        rf_feat.to_str().unwrap(),
        "--coalesce-ms",
        "100",
    ]);
    feat_cmd
        .current_dir(&nested_lower)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut feat_child = feat_cmd.spawn().expect("spawn feat-z mount");
    wait_for_ready_file(&rf_feat, &mut feat_child, Duration::from_secs(10));

    let feat_cp_out = ws
        .cmd(&["checkpoint", "create", "cp-on-feat", "--json"])
        .current_dir(mnt_feat.join("src"))
        .output()
        .unwrap();
    let _ = ws.run_output(&["unmount", "--mountpoint", mnt_feat.to_str().unwrap()]);
    let _ = feat_child.wait();
    run_fusermount_lazy_unmount(&mnt_feat);

    assert!(
        feat_cp_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&feat_cp_out.stderr)
    );
    let feat_cp: Value = serde_json::from_slice(&feat_cp_out.stdout).unwrap();
    assert_eq!(
        feat_cp["branch_id"], "feat-z",
        "CWD mount auto-discovery must detect mounted branch feat-z: {feat_cp}"
    );

    ws.unmount_clean(idx_main);
}

#[test]
fn t8_readset_a_b_a_revert_binds_fresh_claim_across_five_rounds() {
    if !fuse_available() {
        eprintln!("skipping t8_readset_a_b_a_revert: /dev/fuse or fusermount3 unavailable");
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t8-aba");
    fs::write(ws.lower.join("aba.txt"), b"seed\n").unwrap();
    ws.init_workspace("t8-ws");
    let idx = ws.spawn_mount(40);
    ws.setup_standard_views();

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let reader_path = ws.view_a.join("aba.txt");
    let writer_path = ws.view_b.join("aba.txt");

    let write_sync = |p: &Path, data: &[u8]| {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(p)
            .unwrap();
        f.write_all(data).unwrap();
        f.sync_all().unwrap();
    };

    for round in 0..5usize {
        let content_a = format!("content-A-round-{round}\n").into_bytes();
        let content_b = format!("content-B-round-{round}\n").into_bytes();
        let hash_a_hex = ContentHash::of(&content_a).to_hex();

        write_sync(&writer_path, &content_a);
        assert_eq!(fs::read(&reader_path).unwrap(), content_a);

        write_sync(&writer_path, &content_b);
        assert_eq!(fs::read(&reader_path).unwrap(), content_b);

        write_sync(&writer_path, &content_a);
        assert_eq!(fs::read(&reader_path).unwrap(), content_a);

        let rs = ws.run_json(&[
            "readset",
            "show",
            "--mount",
            &mnt_str,
            "--session",
            "agy-s1",
            "--json",
        ]);
        let entries = rs.as_array().expect("readset array");
        let aba_entry = entries
            .iter()
            .find(|e| e["rel_path"].as_str() == Some("aba.txt"))
            .unwrap_or_else(|| panic!("aba.txt missing in readset round {round}: {rs}"));
        assert_eq!(
            aba_entry["content_hash"].as_str(),
            Some(hash_a_hex.as_str())
        );
        assert_eq!(aba_entry["status"].as_str(), Some("Fresh"));

        let summary = format!("Round {round} A->B->A verified");
        let clm = ws.run_json(&[
            "claim",
            "add",
            "--mount",
            &mnt_str,
            "--session",
            "agy-s1",
            "--kind",
            "summary",
            "--summary",
            &summary,
            "--paths",
            "aba.txt",
            "--json",
        ]);
        assert_eq!(
            clm["status"].as_str(),
            Some("Fresh"),
            "claim add after A->B->A in round {round} must be Fresh: {clm}"
        );
        assert_eq!(
            clm["dependencies"][0]["bound_hash"].as_str(),
            Some(hash_a_hex.as_str())
        );
    }

    ws.unmount_clean(idx);
}

#[test]
fn t10_live_fuse_readset_v2_attribution_and_daemon_flush_readsets_barrier() {
    use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
    use epochfs_core::wal_meta::MetaDb;
    use epochfs_linux::mount::send_daemon_request;

    if !fuse_available() {
        eprintln!(
            "skipping t10_live_fuse_readset_v2_attribution_and_daemon_flush_readsets_barrier: FUSE unavailable"
        );
        return;
    }
    let _guard = TEST_SERIAL_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    let mut ws = ClaimsWorkspace::new("t10-v2");
    fs::write(ws.lower.join("limit.conf"), b"batch_limit = 100\n").unwrap();
    fs::write(ws.lower.join("dir_sync_read.txt"), b"fsyncdir-barrier\n").unwrap();
    fs::write(ws.lower.join("unmount_read.txt"), b"unmount-barrier\n").unwrap();
    ws.init_workspace("t10-v2-ws");

    // Mount with a 5000ms coalesce/flush window so background periodic ticks CANNOT mask
    // missing synchronous flush barriers!
    let idx = ws.spawn_mount(5000);
    ws.setup_standard_views();

    let mnt_str = ws.mnt.to_str().unwrap().to_string();
    let state_dir = ws.state_dir();

    // 1. Pure read through isolated L3 view `agy-s1`, then IMMEDIATELY run `epochfs readset show --json`
    // (0ms sleep, well before 5000ms periodic flush!).
    assert_eq!(
        fs::read(ws.view_a.join("limit.conf")).unwrap(),
        b"batch_limit = 100\n"
    );
    let rs = ws.run_json(&[
        "readset",
        "show",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--json",
    ]);
    let arr = rs.as_array().expect("readset JSON array");
    assert_eq!(arr.len(), 1, "readset: {rs}");
    assert_eq!(arr[0]["rel_path"], "limit.conf");
    assert_eq!(arr[0]["actor_id"], "agent:antigravity");
    assert_eq!(arr[0]["trust_level"], "L3");
    assert!(
        !arr[0]["last_tool_name"].as_str().unwrap_or("").is_empty(),
        "expected non-empty resolved last_tool_name on pure read: {rs}"
    );
    assert_eq!(arr[0]["status"], "Fresh");

    // 2. Direct `DaemonRequest::FlushReadSets` over `daemon.sock` + `fsyncdir` over FUSE.
    assert_eq!(
        fs::read(ws.view_a.join("dir_sync_read.txt")).unwrap(),
        b"fsyncdir-barrier\n"
    );
    let dir_file = fs::File::open(&ws.view_a).unwrap();
    dir_file.sync_all().unwrap();
    drop(dir_file);

    assert_eq!(
        send_daemon_request(&state_dir, &DaemonRequest::FlushReadSets).unwrap(),
        DaemonResponse::Flushed
    );
    match send_daemon_request(&state_dir, &DaemonRequest::LockMetrics).unwrap() {
        DaemonResponse::LockMetrics { metrics } => {
            assert!(metrics.acquire_count >= 1, "metrics: {metrics:?}");
            assert!(metrics.wait_max_us >= 0.0);
        }
        other => panic!("expected LockMetrics response, got {other:?}"),
    }
    let live_stats = ws.run_json(&["stats", "--mount", &mnt_str, "--json"]);
    assert_eq!(live_stats["daemon_online"], true, "{live_stats}");
    assert!(
        live_stats["lock_acquire_count"].as_u64().unwrap_or(0) >= 1,
        "{live_stats}"
    );
    assert!(live_stats["lock_wait_avg_us"].is_f64(), "{live_stats}");
    assert!(live_stats["lock_wait_max_us"].is_f64(), "{live_stats}");

    // 3. Immediate `claim add`, `handoff export`, and `gc --dry-run` while mounted.
    let clm = ws.run_json(&[
        "claim",
        "add",
        "--mount",
        &mnt_str,
        "--session",
        "agy-s1",
        "--actor",
        "agent:antigravity",
        "--kind",
        "TestResult",
        "--summary",
        "v2 attribution + immediate flush barrier",
        "--json",
    ]);
    assert_eq!(clm["status"], "Fresh");
    assert_eq!(clm["dependencies"].as_array().map(Vec::len), Some(2));

    let gc_json = ws.run_json(&["gc", "--mount", &mnt_str, "--dry-run", "--json"]);
    assert_eq!(gc_json["dry_run"], true);

    // 4. Read `unmount_read.txt` right before unmount (without any CLI query) and verify
    // unmount barrier flushes it durably into `meta.db` v2!
    assert_eq!(
        fs::read(ws.view_a.join("unmount_read.txt")).unwrap(),
        b"unmount-barrier\n"
    );
    ws.unmount_clean(idx);

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    assert_eq!(db.schema_version().unwrap(), "2");
    let persisted = db.list_readset(None, None).unwrap();
    assert_eq!(persisted.len(), 3);
    assert!(
        persisted
            .iter()
            .any(|e| e.rel_path.as_str() == "unmount_read.txt"
                && e.actor_id.as_str() == "agent:antigravity"
                && !e.last_tool_name.is_empty())
    );
}
