use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::{self, Permissions};
use std::io::{BufReader, Cursor, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use epochfs_mcp::{resolve_epochfs_bin_with, serve_stdio_with_io};
use serde_json::{Value, json};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "epochfs_mcp_test_{label}_{}_{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp test dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn write_executable(path: &Path, body: &str) {
    fs::write(path, body).expect("write stub script");
    fs::set_permissions(path, Permissions::from_mode(0o755)).expect("chmod +x stub script");
}

/// Stub `epochfs` binary that records received argv lines to `EPOCHFS_ARGV_LOG`
/// and emits deterministic JSON responses (including exit code 3 for Stale/Reject).
fn create_stub_epochfs(dir: &Path) -> (PathBuf, PathBuf) {
    let script_path = dir.join("stub-epochfs.sh");
    let log_path = dir.join("argv.log");
    let script = r#"#!/usr/bin/env bash
set -euo pipefail
{
  printf 'ARGV:'
  for a in "$@"; do
    printf ' [%s]' "$a"
  done
  printf '\n'
} >> "${EPOCHFS_ARGV_LOG}"

cmd="${1:-}"
sub="${2:-}"

if [[ "$cmd" == "claim" && "$sub" == "verify" ]]; then
  if [[ "${STUB_CLAIM_ERROR:-0}" == "1" ]]; then
    echo "error: no matching claims found" >&2
    exit 1
  fi
  echo '{"status":"Stale","verified_count":1,"stale_count":1,"claims":[{"claim_id":1,"status":"Stale"}]}'
  exit 3
fi

if [[ "$cmd" == "handoff" && "$sub" == "verify" ]]; then
  echo '{"verdict":"Reject","status":"Stale","integrity_ok":true,"reject_reasons":["src/lib.rs changed"]}'
  exit 3
fi

if [[ "$cmd" == "history" || ( "$cmd" == "readset" && "$sub" == "show" ) ]]; then
  echo '[{"seq":1,"op":"Write"}]'
  exit 0
fi

if [[ "${STUB_BAD_JSON:-0}" == "1" ]]; then
  echo 'not-valid-json'
  exit 0
fi

if [[ "${STUB_FAIL_EXIT:-0}" == "1" ]]; then
  echo 'error: simulated failure' >&2
  exit 1
fi

echo "{\"ok\":true,\"cmd\":\"$cmd\",\"sub\":\"$sub\"}"
exit 0
"#;
    write_executable(&script_path, script);
    (script_path, log_path)
}

fn run_mcp_subprocess(
    stub_bin: &Path,
    argv_log: &Path,
    extra_env: &[(&str, &str)],
    input_lines: &[&str],
) -> (Vec<Value>, String) {
    let bin = env!("CARGO_BIN_EXE_epochfs-mcp");
    let mut cmd = Command::new(bin);
    cmd.args(["--workspace", "demo", "--epochfs-bin"])
        .arg(stub_bin)
        .env("EPOCHFS_ARGV_LOG", argv_log)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let mut child = cmd.spawn().expect("spawn epochfs-mcp");
    {
        let mut stdin = child.stdin.take().expect("piped stdin");
        for line in input_lines {
            writeln!(stdin, "{line}").expect("write jsonrpc line");
        }
        stdin.flush().expect("flush stdin");
    }

    let output = child.wait_with_output().expect("wait epochfs-mcp");
    assert!(
        output.status.success(),
        "epochfs-mcp exited non-zero: {:?}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout_str = String::from_utf8_lossy(&output.stdout);
    let mut responses = Vec::new();
    for line in stdout_str.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: Value = serde_json::from_str(trimmed)
            .unwrap_or_else(|e| panic!("stdout contained non-JSON line '{trimmed}': {e}"));
        responses.push(parsed);
    }
    let stderr_str = String::from_utf8_lossy(&output.stderr).into_owned();
    (responses, stderr_str)
}

#[test]
fn initialize_ping_notifications_tools_list_and_errors() {
    let dir = TempDir::new("protocol");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        // 1. Supported protocolVersion echoed
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}"#,
        // 2. Unsupported protocolVersion falls back to 2025-06-18
        r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2020-01-01"}}"#,
        // 3. Notifications MUST NOT emit any reply
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":99}}"#,
        // 4. ping
        r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#,
        // 5. tools/list
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/list"}"#,
        // 6. -32700 Parse error
        r#"{not valid json"#,
        // 7. -32600 Invalid Request (missing jsonrpc 2.0 / non-object)
        r#"{"id":5,"method":"ping"}"#,
        r#"[1, 2, 3]"#,
        // 8. -32601 Method not found
        r#"{"jsonrpc":"2.0","id":6,"method":"resources/list"}"#,
        // 9. -32602 Invalid params (unknown tool, missing required, leading '-' injection)
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"unknown_tool","arguments":{}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"workspace_diff","arguments":{}}}"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"--help"}}}"#,
        r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"workspace_checkpoint","arguments":{"name":"-evil"}}}"#,
        r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"claim_check","arguments":{"claim_id":"--all"}}}"#,
        r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"handoff_verify","arguments":{"bundle_path":"-bundle.json"}}}"#,
        r#"{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"s1","kind":"Summary","summary":"ok","paths":["-flag"]}}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);

    // 17 input lines minus 2 notifications = exactly 15 responses
    assert_eq!(responses.len(), 15, "responses: {responses:#?}");

    // id 1: echoed protocolVersion
    assert_eq!(responses[0]["id"], 1);
    assert_eq!(responses[0]["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(
        responses[0]["result"]["capabilities"]["tools"]["listChanged"],
        false
    );
    assert_eq!(responses[0]["result"]["serverInfo"]["name"], "epochfs");

    // id 2: fallback protocolVersion
    assert_eq!(responses[1]["id"], 2);
    assert_eq!(responses[1]["result"]["protocolVersion"], "2025-06-18");

    // id 3: ping (no response emitted for notifications!)
    assert_eq!(responses[2]["id"], 3);
    assert_eq!(responses[2]["result"], json!({}));

    // id 4: tools/list exact 8 tools
    assert_eq!(responses[3]["id"], 4);
    let tools = responses[3]["result"]["tools"]
        .as_array()
        .expect("tools array");
    let tool_names: BTreeSet<&str> = tools
        .iter()
        .map(|t| t["name"].as_str().expect("tool name"))
        .collect();
    let expected_names: BTreeSet<&str> = [
        "workspace_status",
        "workspace_history",
        "workspace_diff",
        "workspace_checkpoint",
        "workspace_readset",
        "claim_register",
        "claim_check",
        "handoff_verify",
    ]
    .into_iter()
    .collect();
    assert_eq!(tool_names, expected_names);
    for tool in tools {
        assert!(tool["inputSchema"].is_object());
    }

    // Parse error -32700
    assert_eq!(responses[4]["id"], Value::Null);
    assert_eq!(responses[4]["error"]["code"], -32700);

    // Invalid request -32600
    assert_eq!(responses[5]["id"], 5);
    assert_eq!(responses[5]["error"]["code"], -32600);
    assert_eq!(responses[6]["id"], Value::Null);
    assert_eq!(responses[6]["error"]["code"], -32600);

    // Method not found -32601
    assert_eq!(responses[7]["id"], 6);
    assert_eq!(responses[7]["error"]["code"], -32601);

    // Invalid params -32602 (all 7 invalid tools/call lines)
    for (idx, resp) in responses[8..].iter().enumerate() {
        assert_eq!(resp["id"], (idx + 7) as i64);
        assert_eq!(
            resp["error"]["code"],
            -32602,
            "expected -32602 for id {}: {resp}",
            idx + 7
        );
    }
    assert!(
        !argv_log.exists(),
        "stub epochfs should not have been called for invalid requests"
    );
}

#[test]
fn all_eight_tools_map_exact_argv_and_handle_stale_and_array_results() {
    let dir = TempDir::new("tools");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"workspace_history","arguments":{"path":"src/lib.rs","session":"agy-s1","op":"Write","limit":25}}}"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"@cp:init","to":"@work","path":"src/lib.rs"}}}"#,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"workspace_checkpoint","arguments":{"name":"cp-1","note":"before refactor"}}}"#,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"workspace_readset","arguments":{"session":"agy-s1"}}}"#,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"agy-s1","kind":"TestResult","summary":"tests pass","paths":["src/lib.rs","src/util.rs"]}}}"#,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"claim_check","arguments":{"claim_id":"clm-1","session":"agy-s1"}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"handoff_verify","arguments":{"bundle_path":"/tmp/handoff.json"}}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);
    assert_eq!(responses.len(), 8);

    // 1. workspace_status -> object with exit_code=0, isError=false
    assert_eq!(responses[0]["result"]["isError"], false);
    assert_eq!(responses[0]["result"]["structuredContent"]["exit_code"], 0);
    assert_eq!(responses[0]["result"]["structuredContent"]["ok"], true);

    // 2. workspace_history -> JSON array wrapped into { data, exit_code: 0 }
    assert_eq!(responses[1]["result"]["isError"], false);
    assert_eq!(responses[1]["result"]["structuredContent"]["exit_code"], 0);
    assert!(responses[1]["result"]["structuredContent"]["data"].is_array());

    // 5. workspace_readset -> JSON array wrapped into { data, exit_code: 0 }
    assert_eq!(responses[4]["result"]["isError"], false);
    assert_eq!(responses[4]["result"]["structuredContent"]["exit_code"], 0);
    assert!(responses[4]["result"]["structuredContent"]["data"].is_array());

    // 7. claim_check -> exit code 3 (Stale) MUST yield isError: false
    assert_eq!(responses[6]["result"]["isError"], false);
    assert_eq!(
        responses[6]["result"]["structuredContent"]["status"],
        "Stale"
    );
    assert_eq!(responses[6]["result"]["structuredContent"]["exit_code"], 3);

    // 8. handoff_verify -> exit code 3 (Reject/Stale) MUST yield isError: false
    assert_eq!(responses[7]["result"]["isError"], false);
    assert_eq!(
        responses[7]["result"]["structuredContent"]["verdict"],
        "Reject"
    );
    assert_eq!(responses[7]["result"]["structuredContent"]["exit_code"], 3);

    let log_contents = fs::read_to_string(&argv_log).expect("read argv log");
    let lines: Vec<&str> = log_contents.lines().collect();
    assert_eq!(
        lines,
        vec![
            "ARGV: [status] [--workspace] [demo] [--json]",
            "ARGV: [history] [--workspace] [demo] [--path] [src/lib.rs] [--session] [agy-s1] [--op] [Write] [--limit] [25] [--json]",
            "ARGV: [diff] [--workspace] [demo] [--path] [src/lib.rs] [--json] [@cp:init] [@work]",
            "ARGV: [checkpoint] [create] [--workspace] [demo] [--note] [before refactor] [--json] [cp-1]",
            "ARGV: [readset] [show] [--workspace] [demo] [--session] [agy-s1] [--json]",
            "ARGV: [claim] [add] [--workspace] [demo] [--session] [agy-s1] [--kind] [TestResult] [--summary] [tests pass] [--json] [--paths] [src/lib.rs] [src/util.rs]",
            "ARGV: [claim] [verify] [--workspace] [demo] [--session] [agy-s1] [--json] [clm-1]",
            "ARGV: [handoff] [verify] [--workspace] [demo] [--json] [/tmp/handoff.json]",
        ]
    );
}

#[test]
fn unexpected_exit_non_json_and_timeout_set_is_error_true() {
    let dir = TempDir::new("errors");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    // Unexpected exit code 1 (claim verify with no matching claims)
    let (resps, _) = run_mcp_subprocess(
        &stub_bin,
        &argv_log,
        &[("STUB_CLAIM_ERROR", "1")],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"claim_check","arguments":{}}}"#,
        ],
    );
    assert_eq!(resps[0]["result"]["isError"], true);
    assert_eq!(resps[0]["result"]["structuredContent"]["exit_code"], 1);

    // Exit 0 with invalid JSON stdout -> isError: true
    let (resps, _) = run_mcp_subprocess(
        &stub_bin,
        &argv_log,
        &[("STUB_BAD_JSON", "1")],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
        ],
    );
    assert_eq!(resps[0]["result"]["isError"], true);

    // Timeout kills child quickly and sets isError: true
    let slow_script = dir.path.join("slow-epochfs.sh");
    write_executable(&slow_script, "#!/usr/bin/env bash\nexec sleep 10\n");

    let input = Cursor::new(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"workspace_status\",\"arguments\":{}}}\n",
    );
    let mut out = Vec::new();
    let started = Instant::now();
    serve_stdio_with_io(
        BufReader::new(input),
        &mut out,
        slow_script,
        vec![OsString::from("--workspace"), OsString::from("demo")],
        Duration::from_millis(150),
    )
    .expect("serve_stdio_with_io");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "timeout took too long: {:?}",
        started.elapsed()
    );
    let out_str = String::from_utf8(out).expect("utf8 stdout");
    let resp: Value = serde_json::from_str(out_str.trim()).expect("json response");
    assert_eq!(resp["result"]["isError"], true);
    assert_eq!(resp["result"]["structuredContent"]["error"], "timeout");
}

#[test]
fn resolve_epochfs_bin_precedence_order() {
    let dir = TempDir::new("resolve");
    let mcp_exe = dir.path.join("epochfs-mcp");
    let sibling_epochfs = dir.path.join("epochfs");
    write_executable(&mcp_exe, "#!/bin/sh\n");
    write_executable(&sibling_epochfs, "#!/bin/sh\n");

    let explicit = Path::new("/custom/epochfs");
    let env_val = OsString::from("/env/epochfs");

    // 1. Explicit --epochfs-bin wins
    assert_eq!(
        resolve_epochfs_bin_with(Some(explicit), Some(&env_val), Some(&mcp_exe)),
        PathBuf::from("/custom/epochfs")
    );
    // 2. EPOCHFS_BIN env var wins over sibling
    assert_eq!(
        resolve_epochfs_bin_with(None, Some(&env_val), Some(&mcp_exe)),
        PathBuf::from("/env/epochfs")
    );
    // 3. Sibling epochfs next to current_exe wins over PATH fallback (empty env ignored)
    assert_eq!(
        resolve_epochfs_bin_with(None, Some(OsString::new().as_os_str()), Some(&mcp_exe)),
        sibling_epochfs
    );
    // 4. Fallback to "epochfs" on PATH
    let no_sibling_exe = dir.path.join("nested/epochfs-mcp");
    assert_eq!(
        resolve_epochfs_bin_with(None, None, Some(&no_sibling_exe)),
        PathBuf::from("epochfs")
    );
}
