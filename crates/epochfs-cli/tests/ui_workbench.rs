//! End-to-end integration tests for `epochfs ui` embedded Chinese Web Workbench (`WHT-06` + `WHL-01`).
#![cfg(target_os = "linux")]

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::model::{
    ActorId, BranchId, ConflictEventMeta, ConflictMode, ConflictStatus, EventMeta, EvidenceSource,
    FileKind, FileState, InodeId, OpKind, ReadSetEntry, RelPath, SessionId, ToolContext,
    TrustLevel, WorkspaceEvent,
};
use epochfs_core::wal_meta::Journal;
use serde_json::{Value, json};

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

struct UiTestEnv {
    root: PathBuf,
    lower: PathBuf,
    state_dir: PathBuf,
    xdg_home: PathBuf,
    runtime_dir: PathBuf,
    mounts: Vec<PathBuf>,
    daemons: Vec<Child>,
}

impl UiTestEnv {
    fn new(tag: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "epochfs_ui_e2e_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let lower = root.join("lower");
        let state_dir = root.join("state");
        let xdg_home = root.join("xdg");
        let runtime_dir = root.join("run");
        fs::create_dir_all(lower.join("src")).unwrap();
        fs::create_dir_all(&xdg_home).unwrap();
        fs::create_dir_all(&runtime_dir).unwrap();
        fs::write(
            lower.join("src/calc.py"),
            b"def limit():\n    return 100\n",
        )
        .unwrap();
        fs::write(lower.join("src/shared.py"), b"x = 0\n").unwrap();

        let env = Self {
            root,
            lower,
            state_dir,
            xdg_home,
            runtime_dir,
            mounts: Vec::new(),
            daemons: Vec::new(),
        };
        env.run_cli(
            &[
                "init",
                "--lower",
                env.lower.to_str().unwrap(),
                "--state-dir",
                env.state_dir.to_str().unwrap(),
                "--name",
                "ui-demo",
            ],
            0,
        );
        env
    }

    fn cmd(&self) -> Command {
        let mut c = Command::new(epochfs_bin());
        c.current_dir(&self.root)
            .env("XDG_STATE_HOME", &self.xdg_home)
            .env("EPOCHFS_RUNTIME_DIR", &self.runtime_dir)
            .env("EPOCHFS_LANG", "zh")
            .env_remove("EPOCHFS_FAILPOINT");
        c
    }

    fn run_cli(&self, args: &[&str], expected_code: i32) -> String {
        let out = self.cmd().args(args).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(expected_code),
            "CLI {args:?} failed: stdout={}, stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn spawn_ui(&self, extra_args: &[&str]) -> RunningUiServer {
        let mut child = self
            .cmd()
            .args(["ui", "--workspace", "ui-demo", "--host", "127.0.0.1", "--port", "0"])
            .args(extra_args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn epochfs ui");

        let stdout = child.stdout.take().expect("ui stdout");
        let mut reader = BufReader::new(stdout);
        let mut banner = String::new();
        reader
            .read_line(&mut banner)
            .expect("read ui startup banner");
        let addr = extract_http_addr(&banner).unwrap_or_else(|| {
            panic!("failed to extract http://host:port from UI banner: {banner:?}")
        });

        // Drain any remaining stdout asynchronously so the child never blocks on pipe buffers.
        thread::spawn(move || {
            let mut sink = String::new();
            while reader.read_line(&mut sink).unwrap_or(0) > 0 {
                sink.clear();
            }
        });

        let (status, html, _) = http_raw_request(&addr, "GET", "/", None, None);
        assert_eq!(status, 200, "GET / failed on startup");
        let html_str = String::from_utf8(html).expect("valid utf-8 index.html");
        let token = extract_meta_content(&html_str, "epochfs-ui-token")
            .expect("missing <meta name=\"epochfs-ui-token\"> in index.html");

        RunningUiServer {
            child,
            addr,
            csrf_token: token,
            startup_html: html_str,
        }
    }
}

impl Drop for UiTestEnv {
    fn drop(&mut self) {
        for mnt in self.mounts.iter().rev() {
            let _ = Command::new("fusermount3")
                .arg("-uz")
                .arg(mnt)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        for child in &mut self.daemons {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct RunningUiServer {
    child: Child,
    addr: String,
    csrf_token: String,
    startup_html: String,
}

impl RunningUiServer {
    fn get_json(&self, target: &str) -> (u16, Value) {
        let (status, body, content_type) = http_raw_request(&self.addr, "GET", target, None, None);
        assert!(
            content_type.starts_with("application/json"),
            "expected JSON content-type for GET {target}, got {content_type}"
        );
        let val: Value = serde_json::from_slice(&body)
            .unwrap_or_else(|e| panic!("invalid JSON from GET {target}: {e}; raw={:?}", String::from_utf8_lossy(&body)));
        (status, val)
    }

    fn post_json(&self, target: &str, token: Option<&str>, payload: &Value) -> (u16, Value) {
        let raw = serde_json::to_vec(payload).unwrap();
        let (status, body, content_type) =
            http_raw_request(&self.addr, "POST", target, token, Some(&raw));
        assert!(
            content_type.starts_with("application/json"),
            "expected JSON content-type for POST {target}, got {content_type}"
        );
        let val: Value = serde_json::from_slice(&body).unwrap_or_else(|e| {
            panic!(
                "invalid JSON from POST {target}: {e}; raw={:?}",
                String::from_utf8_lossy(&body)
            )
        });
        (status, val)
    }
}

impl Drop for RunningUiServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn extract_http_addr(line: &str) -> Option<String> {
    let idx = line.find("http://")?;
    let after = &line[idx + "http://".len()..];
    let end = after
        .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '.' | ':' | '-')))
        .unwrap_or(after.len());
    Some(after[..end].to_string())
}

fn extract_meta_content(html: &str, meta_name: &str) -> Option<String> {
    let needle = format!("name=\"{meta_name}\"");
    let pos = html.find(&needle)?;
    let tail = &html[pos..];
    let c_pos = tail.find("content=\"")?;
    let after = &tail[c_pos + "content=\"".len()..];
    let end = after.find('"')?;
    Some(after[..end].to_string())
}

fn http_raw_request(
    addr: &str,
    method: &str,
    target: &str,
    csrf_token: Option<&str>,
    body: Option<&[u8]>,
) -> (u16, Vec<u8>, String) {
    let mut stream = TcpStream::connect(addr).unwrap_or_else(|e| panic!("connect {addr}: {e}"));
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let payload = body.unwrap_or(&[]);
    let mut req = format!(
        "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
    }
    if let Some(tok) = csrf_token {
        req.push_str(&format!("X-EpochFS-UI-Token: {tok}\r\n"));
    }
    req.push_str("\r\n");

    stream.write_all(req.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(payload).unwrap();
    }
    stream.flush().unwrap();

    let mut raw_resp = Vec::new();
    stream.read_to_end(&mut raw_resp).unwrap();
    let sep = raw_resp
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response header separator");
    let header_text = std::str::from_utf8(&raw_resp[..sep]).expect("utf8 response headers");
    let mut lines = header_text.split("\r\n");
    let status_line = lines.next().expect("status line");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse::<u16>()
        .expect("numeric status code");
    let mut content_type = String::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-type")
        {
            content_type = v.trim().to_string();
        }
    }
    (status, raw_resp[sep + 4..].to_vec(), content_type)
}

#[test]
fn ui_static_assets_csrf_stale_claims_conflicts_checkpoints_and_incremental_fsck() {
    let env = UiTestEnv::new("offline_all_12_apis");
    let ui = env.spawn_ui(&[]);

    // 1. Static assets: HTTP 200, Chinese UI, WHL-01 modular IDs, 64-hex CSRF token, ZERO external URLs.
    assert_eq!(ui.csrf_token.len(), 64);
    assert!(!ui.startup_html.contains("{{EPOCHFS_UI_TOKEN}}"));
    assert!(ui.startup_html.contains("id=\"workspace-overview-bar\""));
    assert!(ui.startup_html.contains("id=\"disconnect-banner\""));
    assert!(ui.startup_html.contains("EpochFS 中文图形工作台"));
    assert!(
        !ui.startup_html.contains("http://") && !ui.startup_html.contains("https://"),
        "index.html must not reference any external http(s) URL"
    );

    for (asset_path, expected_ct) in [
        ("/styles.css", "text/css"),
        ("/app.js", "application/javascript"),
        ("/favicon.svg", "image/svg+xml"),
    ] {
        let (st, bytes, ct) = http_raw_request(&ui.addr, "GET", asset_path, None, None);
        assert_eq!(st, 200, "GET {asset_path}");
        assert!(ct.starts_with(expected_ct), "unexpected ct for {asset_path}: {ct}");
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            !text.contains("http://") && !text.contains("https://"),
            "asset {asset_path} must not contain any external URL"
        );
    }
    let (ico_st, _, _) = http_raw_request(&ui.addr, "GET", "/favicon.ico", None, None);
    assert_eq!(ico_st, 204);

    // 2. CSRF protection: missing token and wrong token on all 4 POST endpoints must return 403.
    for post_ep in [
        "/api/checkpoints",
        "/api/restore",
        "/api/conflicts/resolve",
        "/api/fsck",
    ] {
        let (st_missing, body_missing) = ui.post_json(post_ep, None, &json!({"name": "x"}));
        assert_eq!(st_missing, 403, "missing token on {post_ep} must be 403");
        assert_eq!(body_missing["ok"], false);

        let (st_wrong, body_wrong) =
            ui.post_json(post_ep, Some("0000deadbeef"), &json!({"name": "x"}));
        assert_eq!(st_wrong, 403, "wrong token on {post_ep} must be 403");
        assert_eq!(body_wrong["ok"], false);
    }

    // 3. Table 1 stale claim provenance contract + Table 2 conflict sidecar seeding.
    let culprit_seq;
    let sidecar_rel = RelPath::new("src/shared.py.epochfs-conflict.agy-s1.1000").unwrap();
    {
        let (journal, _) = Journal::open(&env.state_dir).unwrap();
        let cas = CasStore::open(&env.state_dir, CasConfig::default()).unwrap();
        let main_branch = BranchId::new("main");
        let calc_rel = RelPath::new("src/calc.py").unwrap();
        let h_calc_v1 = cas.put_bytes(b"def limit():\n    return 100\n").unwrap().hash;

        // Session agy-s1 reads src/calc.py with L3 ReadSet v2 attribution.
        journal
            .db()
            .batch_upsert_readset_entries(&[ReadSetEntry {
                session_id: SessionId::new("agy-s1"),
                branch_id: main_branch.clone(),
                rel_path: calc_rel.clone(),
                content_hash: h_calc_v1,
                first_seq: 0,
                last_read_ns: 1_700_000_000_000_000_100,
                actor_id: ActorId::new("agent:antigravity"),
                last_tool_name: "pytest".to_string(),
                trust_level: TrustLevel::L3,
            }])
            .unwrap();
        drop(journal);

        // Register Fresh TestResult claim via CLI.
        env.run_cli(
            &[
                "claim",
                "add",
                "--workspace",
                "ui-demo",
                "--session",
                "agy-s1",
                "--actor",
                "agent:antigravity",
                "--kind",
                "TestResult",
                "--summary",
                "3 passed",
                "--paths",
                "src/calc.py",
            ],
            0,
        );

        let (st_clm_fresh, clm_fresh) = ui.get_json("/api/claims?branch=main");
        assert_eq!(st_clm_fresh, 200);
        assert_eq!(clm_fresh["claims"][0]["status"], "Fresh");
        assert_eq!(clm_fresh["claims"][0]["status_zh"], "有效");
        assert_eq!(clm_fresh["claims"][0]["summary"], "3 passed");

        let (st_rs, rs_fresh) = ui.get_json("/api/readsets?branch=main&session=agy-s1");
        assert_eq!(st_rs, 200);
        assert_eq!(rs_fresh["entries"][0]["actor_id"], "agent:antigravity");
        assert_eq!(rs_fresh["entries"][0]["last_tool_name"], "pytest");
        assert_eq!(rs_fresh["entries"][0]["trust_level"], "L3");
        assert_eq!(rs_fresh["entries"][0]["status"], "Fresh");

        // Now Session agy-s2 modifies src/calc.py (invalidating agy-s1's claim) AND triggers a write-write conflict on src/shared.py.
        let (mut journal, _) = Journal::open(&env.state_dir).unwrap();
        let h_calc_v2 = cas.put_bytes(b"def limit():\n    return 200\n").unwrap().hash;
        fs::write(
            env.lower.join("src/calc.py"),
            b"def limit():\n    return 200\n",
        )
        .unwrap();

        let committed_calc = journal
            .commit(vec![WorkspaceEvent {
                seq: 0,
                tx_id: 0,
                timestamp_ns: 1_700_000_000_000_000_200,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s2"),
                tool: ToolContext {
                    tool_name: "language_server".into(),
                    pid: 4242,
                    ppid: 1,
                    exe_basename: "language_server".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
                op: OpKind::Write,
                branch_id: main_branch.clone(),
                rel_path: calc_rel.clone(),
                dst_path: None,
                inode_id: InodeId(11),
                before_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 28,
                    mode: 0o644,
                    content_hash: Some(h_calc_v1),
                },
                after_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 28,
                    mode: 0o644,
                    content_hash: Some(h_calc_v2),
                },
                meta: EventMeta {
                    coalesced_count: 3,
                    ..EventMeta::default()
                },
            }])
            .unwrap();
        culprit_seq = committed_calc.seqs[0];

        // Seed Table 2 conflict on src/shared.py
        let shared_rel = RelPath::new("src/shared.py").unwrap();
        let h_base = cas.put_bytes(b"x = 0\n").unwrap().hash;
        let h_prev = cas.put_bytes(b"x = 1 # agy-s1\n").unwrap().hash;
        let h_curr = cas.put_bytes(b"x = 2 # agy-s2\n").unwrap().hash;
        fs::write(env.lower.join("src/shared.py"), b"x = 2 # agy-s2\n").unwrap();
        fs::write(env.lower.join(sidecar_rel.as_str()), b"x = 1 # agy-s1\n").unwrap();

        journal
            .commit(vec![WorkspaceEvent {
                seq: 0,
                tx_id: 0,
                timestamp_ns: 1_700_000_000_000_000_300,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s2"),
                tool: ToolContext {
                    tool_name: "write_file".into(),
                    pid: 4242,
                    ppid: 1,
                    exe_basename: "language_server".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
                op: OpKind::Write,
                branch_id: main_branch,
                rel_path: shared_rel,
                dst_path: None,
                inode_id: InodeId(12),
                before_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 15,
                    mode: 0o644,
                    content_hash: Some(h_prev),
                },
                after_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 15,
                    mode: 0o644,
                    content_hash: Some(h_curr),
                },
                meta: EventMeta {
                    coalesced_count: 1,
                    conflict_status: ConflictStatus::WriteWriteConflict {
                        base: Some(h_base),
                        prev: Some(h_prev),
                        curr: Some(h_curr),
                    },
                    conflict: Some(ConflictEventMeta {
                        conflict_id: Some("cfl-1".into()),
                        mode: ConflictMode::Sidecar,
                        base_hash: Some(h_base),
                        prev_hash: Some(h_prev),
                        curr_hash: Some(h_curr),
                        base_mode: Some(0o644),
                        base_size: Some(6),
                        prev_mode: Some(0o644),
                        prev_size: Some(15),
                        curr_mode: Some(0o644),
                        curr_size: Some(15),
                        prev_actor: Some(ActorId::new("agent:antigravity")),
                        prev_session: Some(SessionId::new("agy-s1")),
                        sidecar_path: Some(sidecar_rel.clone()),
                    }),
                    ..EventMeta::default()
                },
            }])
            .unwrap();
    }

    // Verify /api/overview reflects offline mode, stale_claims=1, open_conflicts=1.
    let (st_ov, ov) = ui.get_json("/api/overview?branch=main");
    assert_eq!(st_ov, 200);
    assert_eq!(ov["workspace_id"], "ui-demo");
    assert_eq!(ov["daemon_online"], false);
    assert_eq!(ov["stale_claims"], 1);
    assert_eq!(ov["open_conflicts"], 1);

    // Verify /api/claims stale provenance fields & follow jump to /api/diff?seq=<culprit_seq>.
    let (st_clm, clm) = ui.get_json("/api/claims?branch=main&status=Stale");
    assert_eq!(st_clm, 200);
    let c0 = &clm["claims"][0];
    assert_eq!(c0["claim_id"], "clm-1");
    assert_eq!(c0["summary"], "3 passed");
    assert_eq!(c0["status"], "Stale");
    assert_eq!(c0["status_zh"], "已过期");
    assert_eq!(c0["stale_reason"]["path"], "src/calc.py");
    assert_eq!(c0["stale_reason"]["culprit_seq"], culprit_seq);
    assert_eq!(c0["stale_reason"]["culprit_session"], "agy-s2");
    assert_eq!(c0["stale_reason"]["culprit_actor"], "agent:antigravity");
    assert_eq!(c0["stale_reason"]["culprit_tool"], "language_server");
    assert!(
        c0["stale_reason"]["cause_zh"]
            .as_str()
            .unwrap()
            .contains(&format!("#{culprit_seq}"))
    );

    let (st_diff, culprit_diff) = ui.get_json(&format!("/api/diff?seq={culprit_seq}"));
    assert_eq!(st_diff, 200);
    assert_eq!(culprit_diff["attribution"]["session_id"], "agy-s2");
    assert_eq!(culprit_diff["attribution"]["pid"], 4242);
    assert_eq!(culprit_diff["attribution"]["trust_level"], "L3");
    assert_eq!(
        culprit_diff["attribution"]["evidence_label_zh"],
        "独立挂载视图"
    );
    assert_eq!(culprit_diff["modified_lines"], 1);
    assert_eq!(culprit_diff["rows"][1]["change_kind"], "modify");
    assert_eq!(culprit_diff["rows"][1]["left_lineno"], 2);
    assert_eq!(culprit_diff["rows"][1]["left_text"], "    return 100");
    assert_eq!(culprit_diff["rows"][1]["right_lineno"], 2);
    assert_eq!(culprit_diff["rows"][1]["right_text"], "    return 200");

    // 4. Table 2 conflict inspection & POST /api/conflicts/resolve keeping prev (sidecar).
    let (st_cfl, cfl_open) = ui.get_json("/api/conflicts?branch=main&status=open");
    assert_eq!(st_cfl, 200);
    assert_eq!(cfl_open["conflicts"].as_array().unwrap().len(), 1);
    assert_eq!(cfl_open["conflicts"][0]["conflict_id"], "cfl-1");
    assert_eq!(cfl_open["conflicts"][0]["sidecar_exists_on_disk"], true);
    assert_eq!(cfl_open["conflicts"][0]["base_text"], "x = 0\n");
    assert_eq!(cfl_open["conflicts"][0]["prev_text"], "x = 1 # agy-s1\n");
    assert_eq!(cfl_open["conflicts"][0]["curr_text"], "x = 2 # agy-s2\n");
    assert_eq!(
        cfl_open["conflicts"][0]["sidecar_diff_rows"][0]["change_kind"],
        "modify"
    );

    let (st_res, res_body) = ui.post_json(
        "/api/conflicts/resolve",
        Some(&ui.csrf_token),
        &json!({
            "branch": "main",
            "target": "cfl-1",
            "keep": "prev",
        }),
    );
    assert_eq!(st_res, 200, "conflict resolve failed: {res_body}");
    assert_eq!(res_body["ok"], true);
    assert_eq!(res_body["conflict_id"], "cfl-1");
    assert_eq!(
        fs::read_to_string(env.lower.join("src/shared.py")).unwrap(),
        "x = 1 # agy-s1\n"
    );
    assert!(
        !env.lower.join(sidecar_rel.as_str()).exists(),
        "sidecar file must be automatically deleted on conflict resolution"
    );

    let (_, cfl_resolved) = ui.get_json("/api/conflicts?branch=main&status=resolved");
    assert_eq!(cfl_resolved["conflicts"][0]["status"], "Resolved");
    assert_eq!(cfl_resolved["conflicts"][0]["sidecar_exists_on_disk"], false);

    // 5. Checkpoints: POST create, GET preview_cp affected_files, POST restore, and GET branches.
    let (st_cp, cp_created) = ui.post_json(
        "/api/checkpoints",
        Some(&ui.csrf_token),
        &json!({
            "branch": "main",
            "name": "cp-safe",
            "note": "回退前中文基线",
        }),
    );
    assert_eq!(st_cp, 200, "create checkpoint failed: {cp_created}");
    assert_eq!(cp_created["ok"], true);
    assert_eq!(cp_created["checkpoint"]["name"], "cp-safe");

    // Mutate work tree + Journal after cp-safe to test preview_cp & restore.
    {
        let (mut journal, _) = Journal::open(&env.state_dir).unwrap();
        let cas = CasStore::open(&env.state_dir, CasConfig::default()).unwrap();
        let h_calc_prev = cas.put_bytes(b"def limit():\n    return 200\n").unwrap().hash;
        let h_calc_9999 = cas
            .put_bytes(b"def limit():\n    return 9999\n")
            .unwrap()
            .hash;
        let h_rogue = cas.put_bytes(b"rogue = True\n").unwrap().hash;
        fs::write(
            env.lower.join("src/calc.py"),
            b"def limit():\n    return 9999\n",
        )
        .unwrap();
        fs::write(env.lower.join("src/temp_rogue.py"), b"rogue = True\n").unwrap();
        journal
            .commit(vec![
                WorkspaceEvent {
                    seq: 0,
                    tx_id: 0,
                    timestamp_ns: 1_700_000_000_000_000_400,
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("agy-s2"),
                    tool: ToolContext {
                        tool_name: "write_file".into(),
                        pid: 4242,
                        ppid: 1,
                        exe_basename: "language_server".into(),
                    },
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::MountView,
                    op: OpKind::Write,
                    branch_id: BranchId::new("main"),
                    rel_path: RelPath::new("src/calc.py").unwrap(),
                    dst_path: None,
                    inode_id: InodeId(11),
                    before_state: FileState {
                        exists: true,
                        kind: Some(FileKind::File),
                        size: 28,
                        mode: 0o644,
                        content_hash: Some(h_calc_prev),
                    },
                    after_state: FileState {
                        exists: true,
                        kind: Some(FileKind::File),
                        size: 29,
                        mode: 0o644,
                        content_hash: Some(h_calc_9999),
                    },
                    meta: EventMeta::default(),
                },
                WorkspaceEvent {
                    seq: 0,
                    tx_id: 0,
                    timestamp_ns: 1_700_000_000_000_000_401,
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("agy-s2"),
                    tool: ToolContext {
                        tool_name: "write_file".into(),
                        pid: 4242,
                        ppid: 1,
                        exe_basename: "language_server".into(),
                    },
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::MountView,
                    op: OpKind::Create,
                    branch_id: BranchId::new("main"),
                    rel_path: RelPath::new("src/temp_rogue.py").unwrap(),
                    dst_path: None,
                    inode_id: InodeId(99),
                    before_state: FileState::default(),
                    after_state: FileState {
                        exists: true,
                        kind: Some(FileKind::File),
                        size: 13,
                        mode: 0o644,
                        content_hash: Some(h_rogue),
                    },
                    meta: EventMeta::default(),
                },
            ])
            .unwrap();
    }

    let (st_prev, cp_prev) = ui.get_json("/api/checkpoints?branch=main&preview_cp=cp-safe");
    assert_eq!(st_prev, 200);
    let affected = cp_prev["affected_files"].as_array().unwrap();
    assert_eq!(affected.len(), 2, "affected_files: {affected:?}");
    assert!(
        affected
            .iter()
            .any(|f| f["rel_path"] == "src/calc.py" && f["delta_kind"] == "Modified")
    );
    assert!(
        affected
            .iter()
            .any(|f| f["rel_path"] == "src/temp_rogue.py" && f["delta_kind"] == "DeleteExtra")
    );

    let (st_rest, rest_rep) = ui.post_json(
        "/api/restore",
        Some(&ui.csrf_token),
        &json!({
            "branch": "main",
            "rev": "cp-safe",
            "force": false,
        }),
    );
    assert_eq!(st_rest, 200, "restore failed: {rest_rep}");
    assert_eq!(rest_rep["ok"], true);
    assert_eq!(rest_rep["restored_files"], 1);
    assert_eq!(rest_rep["deleted_files"], 1);
    assert!(!env.lower.join("src/temp_rogue.py").exists());
    assert_eq!(
        fs::read_to_string(env.lower.join("src/calc.py")).unwrap(),
        "def limit():\n    return 200\n"
    );

    // History must record system:epochfs append-only Restore event without erasing earlier history.
    let (st_hist, hist) = ui.get_json("/api/history?branch=main&op=Restore");
    assert_eq!(st_hist, 200);
    assert!(
        hist["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["actor_id"] == "system:epochfs" && e["op_label_zh"] == "版本恢复/裁决")
    );

    // Fork a branch and verify /api/branches returns topology.
    env.run_cli(
        &["fork", "--workspace", "ui-demo", "cp-safe", "--name", "feat-ui"],
        0,
    );
    let (st_br, br_list) = ui.get_json("/api/branches");
    assert_eq!(st_br, 200);
    let branches = br_list["branches"].as_array().unwrap();
    assert!(branches.iter().any(|b| b["branch_id"] == "main"));
    assert!(
        branches
            .iter()
            .any(|b| b["branch_id"] == "feat-ui" && b["parent_branch"] == "main")
    );

    // 6. POST /api/fsck full content verification -> establishes watermark -> incremental fsck uses watermark.
    let (st_fsck_full, fsck_full) = ui.post_json(
        "/api/fsck",
        Some(&ui.csrf_token),
        &json!({
            "branch": "main",
            "incremental": false,
            "verify_content": true,
        }),
    );
    assert_eq!(st_fsck_full, 200);
    assert_eq!(fsck_full["ok"], true);
    assert!(env.state_dir.join("fsck_watermark.json").is_file());

    let (st_fsck_inc, fsck_inc) = ui.post_json(
        "/api/fsck",
        Some(&ui.csrf_token),
        &json!({
            "branch": "main",
            "incremental": true,
            "verify_content": false,
        }),
    );
    assert_eq!(st_fsck_inc, 200);
    assert_eq!(fsck_inc["ok"], true);
    assert_eq!(fsck_inc["incremental_requested"], true);
    assert_eq!(fsck_inc["incremental_used"], true);
    assert!(fsck_inc["watermark_seq"].as_u64().is_some());
    assert_eq!(fsck_inc["wal"]["frames"], 0);
}

#[test]
fn ui_dev_assets_hot_reload_and_live_fuse_online_restore_409_guard() {
    let mut env = UiTestEnv::new("dev_assets_and_live_fuse");

    // 1. Verify `--dev-assets <DIR>` hot-reloads CSS without recompilation and injects CSRF meta tags.
    let custom_assets = env.root.join("custom_ui_assets");
    fs::create_dir_all(&custom_assets).unwrap();
    fs::write(
        custom_assets.join("index.html"),
        "<!DOCTYPE html><html lang=\"zh-CN\"><head><title>热重载测试</title></head><body><div id=\"workspace-overview-bar\"></div></body></html>",
    )
    .unwrap();
    fs::write(
        custom_assets.join("styles.css"),
        "#workspace-overview-bar { background: #112233; }\n",
    )
    .unwrap();
    fs::write(custom_assets.join("app.js"), "console.log('local');\n").unwrap();

    {
        let dev_ui = env.spawn_ui(&["--dev-assets", custom_assets.to_str().unwrap()]);
        assert_eq!(dev_ui.csrf_token.len(), 64);
        let (st1, css1, _) = http_raw_request(&dev_ui.addr, "GET", "/styles.css", None, None);
        assert_eq!(st1, 200);
        assert!(String::from_utf8(css1).unwrap().contains("#112233"));

        // Edit styles.css on disk while server is running -> next GET immediately returns updated CSS!
        fs::write(
            custom_assets.join("styles.css"),
            "#workspace-overview-bar { background: #445566; }\n",
        )
        .unwrap();
        let (st2, css2, _) = http_raw_request(&dev_ui.addr, "GET", "/styles.css", None, None);
        assert_eq!(st2, 200);
        assert!(String::from_utf8(css2).unwrap().contains("#445566"));
    }

    // 2. If /dev/fuse is available, mount live workspace + L3 views and verify online daemon routing & 409 handle guard.
    if !fuse_available() {
        return;
    }

    let mnt = env.root.join("mnt_main");
    let view_a = env.root.join("view_s1");
    let view_b = env.root.join("view_s2");
    let ready_file = env.root.join("mount.ready");
    fs::create_dir_all(&mnt).unwrap();

    let mut mount_child = env
        .cmd()
        .args([
            "mount",
            "--workspace",
            "ui-demo",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--ready-file",
            ready_file.to_str().unwrap(),
            "--attr-ttl-ms",
            "1000",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn epochfs mount");

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if ready_file.is_file() && fs::metadata(&ready_file).unwrap().len() > 0 {
            break;
        }
        if let Some(st) = mount_child.try_wait().unwrap() {
            let mut err_out = String::new();
            if let Some(mut se) = mount_child.stderr.take() {
                let _ = se.read_to_string(&mut err_out);
            }
            panic!("epochfs mount exited early ({st:?}): {err_out}");
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(ready_file.is_file(), "FUSE mount did not become ready");
    env.mounts.push(mnt.clone());
    env.daemons.push(mount_child);

    env.run_cli(
        &[
            "view",
            "create",
            "--workspace",
            "ui-demo",
            "--actor",
            "agent:antigravity",
            "--session",
            "agy-s1",
            "--dir",
            view_a.to_str().unwrap(),
        ],
        0,
    );
    env.mounts.push(view_a.clone());

    env.run_cli(
        &[
            "view",
            "create",
            "--workspace",
            "ui-demo",
            "--actor",
            "agent:antigravity",
            "--session",
            "agy-s2",
            "--dir",
            view_b.to_str().unwrap(),
        ],
        0,
    );
    env.mounts.push(view_b.clone());

    let ui = env.spawn_ui(&[]);
    let (st_ov, ov) = ui.get_json("/api/overview?branch=main");
    assert_eq!(st_ov, 200);
    assert_eq!(ov["daemon_online"], true);
    assert_eq!(ov["views"].as_array().unwrap().len(), 3);
    assert!(ov["stats"]["lock_wait_avg_us"].is_number());
    assert!(ov["stats"]["lock_wait_max_us"].is_number());

    // Create checkpoint online through daemon.sock via POST /api/checkpoints.
    let (st_cp, _) = ui.post_json(
        "/api/checkpoints",
        Some(&ui.csrf_token),
        &json!({ "branch": "main", "name": "cp-live" }),
    );
    assert_eq!(st_cp, 200);

    // Modify file through view_a and cache the new value in view_b's kernel page cache.
    fs::write(
        view_a.join("src/calc.py"),
        b"def limit():\n    return 777\n",
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(view_b.join("src/calc.py")).unwrap(),
        "def limit():\n    return 777\n"
    );

    // Hold an open writable file handle in view_a -> POST /api/restore with force=false MUST return 409!
    let open_writer = OpenOptions::new()
        .write(true)
        .open(view_a.join("src/shared.py"))
        .unwrap();
    let (st_409, err_409) = ui.post_json(
        "/api/restore",
        Some(&ui.csrf_token),
        &json!({ "branch": "main", "rev": "cp-live", "force": false }),
    );
    assert_eq!(st_409, 409, "expected 409 while writable handle is open: {err_409}");
    assert_eq!(err_409["code"], "ACTIVE_WRITABLE_HANDLES");
    assert!(
        err_409["error"]
            .as_str()
            .unwrap()
            .contains("未关闭的写入文件句柄")
    );

    // Close the open writer, then restore cleanly via POST /api/restore -> view_b immediately sees restored bytes!
    drop(open_writer);
    let (st_ok, rep_ok) = ui.post_json(
        "/api/restore",
        Some(&ui.csrf_token),
        &json!({ "branch": "main", "rev": "cp-live", "force": false }),
    );
    assert_eq!(st_ok, 200, "online restore failed after closing handle: {rep_ok}");
    assert_eq!(
        fs::read_to_string(view_b.join("src/calc.py")).unwrap(),
        "def limit():\n    return 100\n",
        "view_b kernel cache must be invalidated immediately by online daemon restore"
    );
}
