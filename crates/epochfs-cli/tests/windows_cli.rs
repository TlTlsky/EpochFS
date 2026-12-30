#![cfg(windows)]

//! End-to-end Windows NTFS tests for non-FUSE `epochfs.exe` control plane commands
//! (`init`, `stats`, `history`, `fsck --incremental`, `run` via Job Objects, offline `ui`,
//! Chinese `--lang zh` diagnostics, and Linux-only FUSE command guardrails).

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join("epochfs-cli-win-tests")
            .join(format!("{tag}-{}-{nanos}-{seq}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn epochfs_bin() -> PathBuf {
    std::env::var_os("EPOCHFS_BIN_OVERRIDE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_epochfs")))
}

fn http_get(addr: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect to offline ui");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    raw
}

#[test]
fn windows_cli_init_stats_history_fsck_run_offline_ui_and_fuse_guardrails() {
    let tmp = TempDir::new("control-plane");
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    let state_home = tmp.path().join("state-home");
    fs::create_dir_all(&lower).unwrap();
    fs::create_dir_all(&state_home).unwrap();
    fs::write(lower.join("hello.txt"), b"hello windows epochfs\n").unwrap();

    let bin = epochfs_bin();

    // 1. `epochfs.exe init` works directly on Windows NTFS without Linux FUSE.
    let init_out = Command::new(&bin)
        .args(["init", "--lower"])
        .arg(&lower)
        .arg("--state-dir")
        .arg(&state)
        .args(["--name", "win-demo"])
        .env("XDG_STATE_HOME", &state_home)
        .output()
        .expect("run epochfs.exe init");
    assert!(
        init_out.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init_out.stderr)
    );
    let init_stdout = String::from_utf8_lossy(&init_out.stdout);
    assert!(init_stdout.contains("ws_id: win-demo"), "{init_stdout}");
    assert!(init_stdout.contains("seeded_entries: 1"), "{init_stdout}");

    // 2. `stats --json` and `history --json`.
    let stats_out = Command::new(&bin)
        .args(["stats", "--state-dir"])
        .arg(&state)
        .arg("--json")
        .output()
        .expect("run epochfs.exe stats");
    assert!(
        stats_out.status.success(),
        "stats failed: {}",
        String::from_utf8_lossy(&stats_out.stderr)
    );
    let stats_json: Value = serde_json::from_slice(&stats_out.stdout).unwrap();
    assert_eq!(stats_json["tree_entries"].as_u64(), Some(1));

    let hist_out = Command::new(&bin)
        .args(["history", "--state-dir"])
        .arg(&state)
        .arg("--json")
        .output()
        .expect("run epochfs.exe history");
    assert!(
        hist_out.status.success(),
        "history failed: {}",
        String::from_utf8_lossy(&hist_out.stderr)
    );
    let hist_json: Value = serde_json::from_slice(&hist_out.stdout).unwrap();
    assert!(hist_json.is_array());

    // 3. `fsck --incremental --json`.
    let fsck_out = Command::new(&bin)
        .args(["fsck", "--state-dir"])
        .arg(&state)
        .args(["--incremental", "--json"])
        .output()
        .expect("run epochfs.exe fsck");
    assert!(
        fsck_out.status.success(),
        "fsck failed: {}",
        String::from_utf8_lossy(&fsck_out.stderr)
    );
    let fsck_json: Value = serde_json::from_slice(&fsck_out.stdout).unwrap();
    assert_eq!(fsck_json["ok"].as_bool(), Some(true));
    assert_eq!(fsck_json["incremental_requested"].as_bool(), Some(true));

    // 4. `epochfs.exe run` delegates to Windows Job Object launcher with inherited stdio and env.
    let run_out = Command::new(&bin)
        .args([
            "run",
            "--actor",
            "agent:win-cli",
            "--session",
            "sess-cli",
            "--",
            "cmd.exe",
            "/c",
            "echo %EPOCHFS_ACTOR%;%EPOCHFS_SESSION%",
        ])
        .current_dir(&lower)
        .output()
        .expect("run epochfs.exe run");
    assert!(
        run_out.status.success(),
        "run failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let run_stdout = String::from_utf8_lossy(&run_out.stdout);
    assert!(
        run_stdout.contains("agent:win-cli;sess-cli"),
        "expected Job Object env in output, got: {run_stdout:?}"
    );

    // 5. Offline `epochfs.exe ui --port 0` serves the embedded Chinese Web Workbench over loopback.
    struct ChildGuard(std::process::Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let mut ui_child = ChildGuard(
        Command::new(&bin)
            .args(["ui", "--state-dir"])
            .arg(&state)
            .args(["--host", "127.0.0.1", "--port", "0"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn epochfs.exe ui"),
    );
    let stdout = ui_child.0.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut first_line = String::new();
    reader.read_line(&mut first_line).unwrap();
    let addr = first_line
        .split("http://")
        .nth(1)
        .and_then(|s| s.split_whitespace().next())
        .map(|s| s.trim_end_matches(|c| matches!(c, '）' | ')')))
        .unwrap_or_else(|| panic!("unexpected ui startup banner: {first_line:?}"))
        .to_string();

    let index_resp = http_get(&addr, "/");
    assert!(index_resp.starts_with("HTTP/1.1 200"), "{index_resp}");
    assert!(index_resp.contains("EpochFS"), "{index_resp}");

    let overview_resp = http_get(&addr, "/api/overview");
    assert!(overview_resp.starts_with("HTTP/1.1 200"), "{overview_resp}");
    let body = overview_resp.split("\r\n\r\n").nth(1).unwrap_or("");
    let overview_json: Value = serde_json::from_str(body).unwrap();
    assert_eq!(overview_json["workspace_id"].as_str(), Some("win-demo"));
    assert_eq!(overview_json["branch"].as_str(), Some("main"));

    drop(ui_child);

    // 6. FUSE-only command reports a clear Linux-only message (with friendly Chinese output under `--lang zh`).
    let mnt = tmp.path().join("mnt");
    fs::create_dir_all(&mnt).unwrap();
    let mount_out = Command::new(&bin)
        .args(["--lang", "zh", "mount", "--lower"])
        .arg(&lower)
        .arg("--mountpoint")
        .arg(&mnt)
        .output()
        .expect("run epochfs.exe mount");
    assert!(!mount_out.status.success());
    let mount_stderr = String::from_utf8_lossy(&mount_out.stderr);
    assert!(
        mount_stderr.contains("仅支持 Linux 平台")
            || mount_stderr.contains("only supported on Linux"),
        "unexpected mount error: {mount_stderr}"
    );
}
