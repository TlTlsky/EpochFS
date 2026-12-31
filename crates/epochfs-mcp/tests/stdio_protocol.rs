#![cfg(unix)]

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::{self, Permissions};
use std::io::{BufReader, Cursor, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use epochfs_mcp::{
    DEFAULT_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS, resolve_epochfs_bin_with,
    serve_stdio_with_io,
};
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
  printf '%s\n' "${STUB_HANDOFF_NOTICE:-}" >&2
  if [[ "${STUB_HANDOFF_ACCEPT:-0}" == "1" ]]; then
    echo '{"branch_id":"feat","verdict":"Accept","status":"Fresh","integrity_ok":true}'
    exit 0
  fi
  echo '{"branch_id":"feat","verdict":"Reject","status":"Stale","integrity_ok":true,"reject_reasons":["src/lib.rs changed"]}'
  exit 3
fi

if [[ "$cmd" == "history" || "$cmd" == "branches" || ( "$cmd" == "readset" && "$sub" == "show" ) || ( "$cmd" == "claim" && "$sub" == "list" ) || ( "$cmd" == "conflicts" && "$sub" == "list" ) ]]; then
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

fn run_mcp_subprocess_with_args(
    cli_args: &[&str],
    stub_bin: &Path,
    argv_log: &Path,
    extra_env: &[(&str, &str)],
    input_lines: &[&str],
) -> (Vec<Value>, String) {
    let bin = env!("CARGO_BIN_EXE_epochfs-mcp");
    let mut cmd = Command::new(bin);
    cmd.args(cli_args)
        .arg("--epochfs-bin")
        .arg(stub_bin)
        .env("EPOCHFS_ARGV_LOG", argv_log)
        .env_remove("EPOCHFS_ACTOR")
        .env_remove("EPOCHFS_SESSION")
        .env_remove("EPOCHFS_MOUNT")
        .env_remove("EPOCHFS_STATE_DIR")
        .env_remove("EPOCHFS_WORKSPACE")
        .env_remove("EPOCHFS_LOWER")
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

fn run_mcp_subprocess(
    stub_bin: &Path,
    argv_log: &Path,
    extra_env: &[(&str, &str)],
    input_lines: &[&str],
) -> (Vec<Value>, String) {
    run_mcp_subprocess_with_args(
        &["--workspace", "demo"],
        stub_bin,
        argv_log,
        extra_env,
        input_lines,
    )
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
        // 9. -32602 Invalid params (unknown tool, missing required, leading '-' injection on
        //    positional args, empty path)
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"unknown_tool","arguments":{}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"workspace_diff","arguments":{}}}"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"--help"}}}"#,
        r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"workspace_checkpoint","arguments":{"name":"-evil"}}}"#,
        r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"claim_check","arguments":{"claim_id":"--all"}}}"#,
        r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"handoff_verify","arguments":{"bundle_path":"-bundle.json"}}}"#,
        r#"{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"s1","kind":"Summary","summary":"ok","paths":[""]}}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);

    // 17 input lines minus 2 notifications = exactly 15 responses
    assert_eq!(responses.len(), 15, "responses: {responses:#?}");

    // id 1: echoed protocolVersion + instructions
    assert_eq!(responses[0]["id"], 1);
    assert_eq!(responses[0]["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(
        responses[0]["result"]["capabilities"]["tools"]["listChanged"],
        false
    );
    assert_eq!(responses[0]["result"]["serverInfo"]["name"], "epochfs");
    let instructions = responses[0]["result"]["instructions"]
        .as_str()
        .expect("InitializeResult instructions");
    for expected_kw in [
        "workspace_status",
        "workspace_checkpoint",
        "workspace_readset",
        "claim_register",
        "claim_check",
        "handoff_export",
        "handoff_verify",
        "conflicts_list",
    ] {
        assert!(
            instructions.contains(expected_kw),
            "instructions missing {expected_kw}: {instructions}"
        );
    }

    // id 2: fallback protocolVersion
    assert_eq!(responses[1]["id"], 2);
    assert_eq!(
        responses[1]["result"]["protocolVersion"],
        DEFAULT_PROTOCOL_VERSION
    );

    // id 3: ping (no response emitted for notifications!)
    assert_eq!(responses[2]["id"], 3);
    assert_eq!(responses[2]["result"], json!({}));

    // id 4: tools/list exact 16 tools with inputSchema and MCP annotations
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
    .into_iter()
    .collect();
    assert_eq!(tool_names, expected_names);
    for tool in tools {
        assert!(tool["inputSchema"].is_object());
        let ann = tool["annotations"].as_object().expect("tool annotations");
        assert!(ann["readOnlyHint"].is_boolean());
        assert!(ann["destructiveHint"].is_boolean());
        assert!(ann["idempotentHint"].is_boolean());
        assert_eq!(ann["openWorldHint"], false);

        let name = tool["name"].as_str().unwrap();
        let is_mutating = matches!(
            name,
            "workspace_checkpoint"
                | "claim_register"
                | "handoff_export"
                | "conflicts_resolve"
                | "merge_preview"
                | "merge_apply"
        );
        assert_eq!(ann["readOnlyHint"], !is_mutating, "tool {name}");
        assert_eq!(
            ann["destructiveHint"],
            matches!(name, "conflicts_resolve" | "merge_apply"),
            "tool {name}"
        );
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
fn handoff_verify_schema_documents_branch_priority_and_forwards_stderr_notices() {
    let dir = TempDir::new("e08_mcp_schema");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);
    let requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"handoff_verify","arguments":{"bundle_path":"/tmp/h.json"}}}"#,
    ];
    let en = "note: cross-branch verification: bundle source branch 'main' verified against target branch 'feat'";
    let zh = "提示：跨分支核验：交接包来源分支“main”正在按目标分支“feat”进行核验";
    for (notice, accept, code) in [(en, "0", 3), (zh, "1", 0)] {
        let stderr = format!(
            "private log\n{}\n{}\n{notice}\nprivate path",
            en.replace("feat", "wrong"),
            en.replace("main", "\x1b[31mmain"),
        );
        let (responses, _) = run_mcp_subprocess(
            &stub_bin,
            &argv_log,
            &[
                ("STUB_HANDOFF_NOTICE", &stderr),
                ("STUB_HANDOFF_ACCEPT", accept),
            ],
            &requests,
        );
        let tool = responses[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "handoff_verify")
            .unwrap();
        let desc = tool["description"].as_str().unwrap();
        assert!(desc.contains("specified branch, the active mounted branch, or the bundle source branch, in that order"));
        let branch = tool["inputSchema"]["properties"]["branch"]["description"]
            .as_str()
            .unwrap();
        assert!(branch.contains("mounted branch, then the bundle source branch"));
        let result = &responses[2]["result"];
        assert_eq!(result["isError"], false);
        assert_eq!(result["structuredContent"]["exit_code"], code);
        assert_eq!(result["structuredContent"]["notices"], json!([notice]));
        assert!(!result.to_string().contains("private"));
    }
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
    assert!(
        responses[7]["result"]["structuredContent"]
            .get("notices")
            .is_none()
    );

    let log_contents = fs::read_to_string(&argv_log).expect("read argv log");
    let lines: Vec<&str> = log_contents.lines().collect();
    assert_eq!(
        lines,
        vec![
            "ARGV: [status] [--workspace] [demo] [--json]",
            "ARGV: [history] [--workspace] [demo] [--path] [src/lib.rs] [--session] [agy-s1] [--op] [Write] [--limit] [25] [--json]",
            "ARGV: [diff] [--workspace] [demo] [--path-literal] [src/lib.rs] [--json] [@cp:init] [@work]",
            "ARGV: [checkpoint] [create] [--workspace] [demo] [--note] [before refactor] [--json] [cp-1]",
            "ARGV: [readset] [show] [--workspace] [demo] [--session] [agy-s1] [--json]",
            "ARGV: [claim] [add] [--workspace] [demo] [--session] [agy-s1] [--kind] [TestResult] [--summary] [tests pass] [--json] [--path-literal] [src/lib.rs] [--path-literal] [src/util.rs]",
            "ARGV: [claim] [verify] [--workspace] [demo] [--session] [agy-s1] [--json] [clm-1]",
            "ARGV: [handoff] [verify] [--workspace] [demo] [--json] [/tmp/handoff.json]",
        ]
    );
}

#[test]
fn protocol_versions_2024_to_2025_11_25_gate_structured_content() {
    assert_eq!(
        SUPPORTED_PROTOCOL_VERSIONS,
        &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"]
    );
    assert_eq!(DEFAULT_PROTOCOL_VERSION, "2025-06-18");

    let dir = TempDir::new("versions");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        // 2024-11-05 MUST omit structuredContent on both success and tool error
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{}}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
        // 2025-03-26 MUST omit structuredContent
        r#"{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{}}}"#,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
        // 2025-06-18 MUST include structuredContent
        r#"{"jsonrpc":"2.0","id":5,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{}}}"#,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
        // 2025-11-25 MUST be negotiated directly and include structuredContent
        r#"{"jsonrpc":"2.0","id":7,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
        // Optional helper endpoints
        r#"{"jsonrpc":"2.0","id":9,"method":"prompts/list"}"#,
        r#"{"jsonrpc":"2.0","id":10,"method":"logging/setLevel","params":{"level":"info"}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);
    assert_eq!(responses.len(), 10);

    assert_eq!(responses[0]["result"]["protocolVersion"], "2024-11-05");
    assert_eq!(responses[1]["result"]["isError"], false);
    assert!(responses[1]["result"]["content"].is_array());
    assert!(
        responses[1]["result"].get("structuredContent").is_none(),
        "2024-11-05 must omit structuredContent: {}",
        responses[1]
    );

    assert_eq!(responses[2]["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(responses[3]["result"]["isError"], false);
    assert!(
        responses[3]["result"].get("structuredContent").is_none(),
        "2025-03-26 must omit structuredContent: {}",
        responses[3]
    );

    assert_eq!(responses[4]["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(responses[5]["result"]["structuredContent"]["ok"], true);

    assert_eq!(responses[6]["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(responses[7]["result"]["structuredContent"]["ok"], true);

    assert_eq!(responses[8]["result"], json!({ "prompts": [] }));
    assert_eq!(responses[9]["result"], json!({}));

    // Verify error responses under 2024-11-05 also omit structuredContent
    let (err_resps, _) = run_mcp_subprocess(
        &stub_bin,
        &argv_log,
        &[("STUB_CLAIM_ERROR", "1")],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"claim_check","arguments":{}}}"#,
        ],
    );
    assert_eq!(err_resps[1]["result"]["isError"], true);
    assert!(err_resps[1]["result"].get("structuredContent").is_none());
}

#[test]
fn expanded_collaboration_tools_env_session_and_client_actor_attribution() {
    let dir = TempDir::new("collab");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"Claude Code","version":"1.0"}}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"workspace_stats","arguments":{"branch":"feat-a"}}}"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"workspace_branches","arguments":{}}}"#,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"workspace_history","arguments":{"branch":"feat-a","actor":"agent:claude-code","since_seq":5,"until_seq":20,"limit":10}}}"#,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"workspace_readset","arguments":{"branch":"feat-a"}}}"#,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"claim_register","arguments":{"branch":"feat-a","kind":"CodeReview","summary":"- full readset review"}}}"#,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"claim_list","arguments":{"branch":"feat-a","session":"sess-env","status":"Fresh"}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"handoff_export","arguments":{"bundle_path":"/tmp/out.json","checkpoint":"cp-1","branch":"feat-a"}}}"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"conflicts_list","arguments":{"branch":"feat-a","status":"open","path":"src/lib.rs"}}}"#,
        r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"conflicts_resolve","arguments":{"target":"@seq:42","keep":"prev","branch":"feat-a","force":true}}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(
        &stub_bin,
        &argv_log,
        &[("EPOCHFS_SESSION", "sess-env")],
        &requests,
    );
    assert_eq!(responses.len(), 10);
    for resp in &responses[1..] {
        assert_eq!(
            resp["result"]["isError"], false,
            "unexpected tool error: {resp}"
        );
    }

    let log_contents = fs::read_to_string(&argv_log).expect("read argv log");
    let lines: Vec<&str> = log_contents.lines().collect();
    assert_eq!(
        lines,
        vec![
            "ARGV: [stats] [--workspace] [demo] [--branch] [feat-a] [--json]",
            "ARGV: [branches] [--workspace] [demo] [--json]",
            "ARGV: [history] [--workspace] [demo] [--branch] [feat-a] [--actor] [agent:claude-code] [--since-seq] [5] [--until-seq] [20] [--limit] [10] [--json]",
            "ARGV: [readset] [show] [--workspace] [demo] [--branch] [feat-a] [--session] [sess-env] [--json]",
            "ARGV: [claim] [add] [--workspace] [demo] [--branch] [feat-a] [--session] [sess-env] [--actor] [agent:claude-code] [--kind] [CodeReview] [--summary=- full readset review] [--json]",
            "ARGV: [claim] [list] [--workspace] [demo] [--branch] [feat-a] [--session] [sess-env] [--status] [Fresh] [--json]",
            "ARGV: [handoff] [export] [--workspace] [demo] [--branch] [feat-a] [--session] [sess-env] [--checkpoint] [cp-1] [--out] [/tmp/out.json] [--json]",
            "ARGV: [conflicts] [list] [--workspace] [demo] [--branch] [feat-a] [--status] [open] [--path] [src/lib.rs] [--json]",
            "ARGV: [conflicts] [resolve] [--workspace] [demo] [--branch] [feat-a] [@seq:42] [--keep] [prev] [--force] [--json]",
        ]
    );

    // Without EPOCHFS_SESSION, workspace_readset omits --session so CLI lists all sessions
    let argv_log_all = dir.path.join("argv_all.log");
    let (rs_resps, _) = run_mcp_subprocess(
        &stub_bin,
        &argv_log_all,
        &[],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_readset","arguments":{}}}"#,
        ],
    );
    assert_eq!(rs_resps[0]["result"]["isError"], false);
    assert_eq!(
        fs::read_to_string(&argv_log_all).unwrap().trim(),
        "ARGV: [readset] [show] [--workspace] [demo] [--json]"
    );
}

#[test]
fn zero_arg_startup_per_call_overrides_env_fallbacks_and_serde_validation() {
    let dir = TempDir::new("zeroarg");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    // 1. Zero-arg startup with no env vars -> CWD discovery + per-call workspace/mount overrides
    let (resps, _) = run_mcp_subprocess_with_args(
        &[],
        &stub_bin,
        &argv_log,
        &[],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"workspace_status","arguments":{"workspace":"ws-a"}}}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"workspace_status","arguments":{"mount":"/tmp/mnt-a"}}}"#,
        ],
    );
    assert_eq!(resps.len(), 3);
    for r in &resps {
        assert_eq!(r["result"]["isError"], false);
    }

    // 2. Zero-arg startup with EPOCHFS_MOUNT env fallback + per-call override precedence
    let (env_resps, _) = run_mcp_subprocess_with_args(
        &[],
        &stub_bin,
        &argv_log,
        &[("EPOCHFS_MOUNT", "/tmp/env-mnt")],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_branches","arguments":{}}}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"workspace_branches","arguments":{"workspace":"ws-override"}}}"#,
        ],
    );
    assert_eq!(env_resps.len(), 2);

    let log_raw = fs::read_to_string(&argv_log).unwrap();
    let lines: Vec<&str> = log_raw.lines().map(str::trim).collect();
    assert_eq!(
        lines,
        vec![
            "ARGV: [status] [--json]",
            "ARGV: [status] [--workspace] [ws-a] [--json]",
            "ARGV: [status] [--mount] [/tmp/mnt-a] [--json]",
            "ARGV: [branches] [--mount] [/tmp/env-mnt] [--json]",
            "ARGV: [branches] [--workspace] [ws-override] [--json]",
        ]
    );

    // 3. Strict -32602 serde & security rejections
    let bad_log = dir.path.join("bad_argv.log");
    let invalid_calls = [
        // Both workspace and mount specified
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_status","arguments":{"workspace":"a","mount":"/b"}}}"#,
        // Unknown field rejected by #[serde(deny_unknown_fields)] on both empty and non-empty tools
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"workspace_status","arguments":{"extra":1}}}"#,
        r#"{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"@head","extra":1}}}"#,
        // NUL byte rejected
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"workspace_checkpoint","arguments":{"name":"bad\u0000cp"}}}"#,
        // Leading '-' on new fields
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"conflicts_resolve","arguments":{"target":"--help","keep":"prev"}}}"#,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"workspace_status","arguments":{"workspace":"-flag"}}}"#,
        // Invalid enum values and zero limit
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"claim_list","arguments":{"status":"unknown"}}}"#,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"conflicts_list","arguments":{"status":"invalid"}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"conflicts_resolve","arguments":{"target":"cfl-1","keep":"drop"}}}"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"workspace_history","arguments":{"limit":0}}}"#,
        // Missing session when EPOCHFS_SESSION unset
        r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"claim_register","arguments":{"kind":"Summary","summary":"ok"}}}"#,
        r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"handoff_export","arguments":{"bundle_path":"/tmp/h.json"}}}"#,
    ];
    let (bad_resps, _) =
        run_mcp_subprocess_with_args(&[], &stub_bin, &bad_log, &[], &invalid_calls);
    for (idx, resp) in bad_resps.iter().enumerate() {
        assert_eq!(
            resp["error"]["code"],
            -32602,
            "expected -32602 for bad request {}: {resp}",
            idx + 1
        );
    }

    // Pinned startup locator rejects per-call workspace override
    let (pinned_resps, _) = run_mcp_subprocess(
        &stub_bin,
        &bad_log,
        &[],
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_status","arguments":{"workspace":"other"}}}"#,
        ],
    );
    assert_eq!(pinned_resps[0]["error"]["code"], -32602);
    assert!(!bad_log.exists());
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
fn resolve_epochfs_bin_precedence_order_and_example_config_valid_json() {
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

    // 5. docs/mcp_config.example.json must remain valid strict JSON with mcpServers.epochfs
    let example_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .join("docs/mcp_config.example.json");
    let raw = fs::read_to_string(&example_path).expect("read docs/mcp_config.example.json");
    let parsed: Value =
        serde_json::from_str(&raw).expect("docs/mcp_config.example.json must be valid JSON");
    assert!(parsed["mcpServers"]["epochfs"].is_object());
}

#[test]
fn comma_containing_paths_pass_intact_without_delimiter_splitting() {
    let dir = TempDir::new("commas");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"@cp:init","to":"@work","path":"dir,1/file,2.rs"}}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"agy-s1","kind":"Summary","summary":"comma paths","paths":["dir,1/file,2.rs","a,b,c.txt"]}}}"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"workspace_history","arguments":{"path":"dir,1/file,2.rs","limit":5}}}"#,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"conflicts_list","arguments":{"path":"dir,1/file,2.rs"}}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);
    assert_eq!(responses.len(), 4);
    for resp in &responses {
        assert_eq!(
            resp["result"]["isError"], false,
            "unexpected tool error: {resp}"
        );
    }

    let log_contents = fs::read_to_string(&argv_log).expect("read argv log");
    let lines: Vec<&str> = log_contents.lines().collect();
    assert_eq!(
        lines,
        vec![
            "ARGV: [diff] [--workspace] [demo] [--path-literal] [dir,1/file,2.rs] [--json] [@cp:init] [@work]",
            "ARGV: [claim] [add] [--workspace] [demo] [--session] [agy-s1] [--kind] [Summary] [--summary] [comma paths] [--json] [--path-literal] [dir,1/file,2.rs] [--path-literal] [a,b,c.txt]",
            "ARGV: [history] [--workspace] [demo] [--path] [dir,1/file,2.rs] [--limit] [5] [--json]",
            "ARGV: [conflicts] [list] [--workspace] [demo] [--path] [dir,1/file,2.rs] [--json]",
        ]
    );
}

#[test]
fn json_rpc_batches_follow_negotiated_protocol_version() {
    let dir = TempDir::new("batch");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        // Before initialize the default (2025-06-18) applies: batches are rejected.
        r#"[{"jsonrpc":"2.0","id":100,"method":"ping"}]"#,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"stdio-test","version":"1"}}}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        // 2025-03-26: batch answered with one response per request, in order.
        r#"[{"jsonrpc":"2.0","id":2,"method":"ping"},{"jsonrpc":"2.0","id":3,"method":"tools/list"},{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"workspace_status","arguments":{}}}]"#,
        // Notification-only batch: no response at all.
        r#"[{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2}}]"#,
        // Empty batch: single Invalid Request.
        r#"[]"#,
        // Mixed batch: invalid element, notification (skipped), initialize (forbidden in batch), ping.
        r#"[1,{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","id":5,"method":"initialize","params":{"protocolVersion":"2025-11-25"}},{"jsonrpc":"2.0","id":6,"method":"ping"}]"#,
        // Renegotiate to 2025-06-18: batches are rejected again.
        r#"{"jsonrpc":"2.0","id":7,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#,
        r#"[{"jsonrpc":"2.0","id":8,"method":"ping"}]"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"ping"}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);
    assert_eq!(responses.len(), 8, "responses: {responses:#?}");

    assert_eq!(responses[0]["id"], Value::Null);
    assert_eq!(responses[0]["error"]["code"], -32600);
    assert!(
        responses[0]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("2025-06-18")
    );

    assert_eq!(responses[1]["result"]["protocolVersion"], "2025-03-26");

    let batch = responses[2].as_array().expect("batch response array");
    assert_eq!(batch.len(), 3, "batch: {batch:#?}");
    assert_eq!(batch[0]["id"], 2);
    assert_eq!(batch[0]["result"], json!({}));
    assert_eq!(batch[1]["id"], 3);
    assert_eq!(batch[1]["result"]["tools"].as_array().unwrap().len(), 16);
    assert_eq!(batch[2]["id"], 4);
    assert_eq!(batch[2]["result"]["isError"], false);

    // `[]` -> single error object (not an array); notification-only batch produced nothing.
    assert!(responses[3].is_object());
    assert_eq!(responses[3]["id"], Value::Null);
    assert_eq!(responses[3]["error"]["code"], -32600);

    let mixed = responses[4].as_array().expect("mixed batch array");
    assert_eq!(mixed.len(), 3, "mixed: {mixed:#?}");
    assert_eq!(mixed[0]["id"], Value::Null);
    assert_eq!(mixed[0]["error"]["code"], -32600);
    assert_eq!(mixed[1]["id"], 5);
    assert_eq!(mixed[1]["error"]["code"], -32600);
    assert_eq!(mixed[2]["id"], 6);
    assert_eq!(mixed[2]["result"], json!({}));

    // The forbidden in-batch initialize must not have changed the negotiated version.
    assert_eq!(responses[5]["id"], 7);
    assert_eq!(responses[5]["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(responses[6]["id"], Value::Null);
    assert_eq!(responses[6]["error"]["code"], -32600);
    assert_eq!(responses[7]["id"], 9);
    assert_eq!(responses[7]["result"], json!({}));

    assert_eq!(
        fs::read_to_string(&argv_log).unwrap().trim(),
        "ARGV: [status] [--workspace] [demo] [--json]"
    );
}

#[test]
fn empty_and_malformed_objects_in_batches_emit_invalid_request_errors() {
    let dir = TempDir::new("batch_empty_obj");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    // Exact Issue #15 sequence under 2025-03-26 on a single stdio connection:
    // mixed batch (2 items), all-invalid [{}] batch (1 item), pure notification batch (0 lines),
    // followed by a single ping succeeding on the same connection.
    let issue_15_sequence = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"probe","version":"1"}}}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"[{},{"jsonrpc":"2.0","id":2,"method":"ping"}]"#,
        r#"[{}]"#,
        r#"[{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2}}]"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &issue_15_sequence);
    assert_eq!(responses.len(), 4, "responses: {responses:#?}");

    assert_eq!(responses[0]["id"], 1);
    assert_eq!(responses[0]["result"]["protocolVersion"], "2025-03-26");

    let mixed = responses[1].as_array().expect("mixed batch response array");
    assert_eq!(mixed.len(), 2, "mixed: {mixed:#?}");
    assert_eq!(mixed[0]["jsonrpc"], "2.0");
    assert_eq!(mixed[0]["id"], Value::Null);
    assert_eq!(mixed[0]["error"]["code"], -32600);
    assert_eq!(mixed[1], json!({"jsonrpc": "2.0", "id": 2, "result": {}}));

    let all_invalid = responses[2]
        .as_array()
        .expect("all-invalid batch response array");
    assert_eq!(all_invalid.len(), 1, "all_invalid: {all_invalid:#?}");
    assert_eq!(all_invalid[0]["jsonrpc"], "2.0");
    assert_eq!(all_invalid[0]["id"], Value::Null);
    assert_eq!(all_invalid[0]["error"]["code"], -32600);

    assert_eq!(
        responses[3],
        json!({"jsonrpc": "2.0", "id": 3, "result": {}})
    );

    // Additional JSON-RPC 2.0 edge cases: standalone `{}`, missing/non-string method without id,
    // invalid id types (array/object/bool -> error id: null), scalar id on invalid request, and
    // explicit `"id": null` request (must respond, never treated as notification).
    let edge_requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#,
        r#"{}"#,
        r#"[{"jsonrpc":"2.0"},{"jsonrpc":"2.0","method":42},{"method":"notifications/initialized"},{"jsonrpc":"2.0","id":[1],"method":"ping"},{"id":{"bad":true}},{"jsonrpc":"2.0","id":true,"method":"ping"},{"id":"keep-str"},{"jsonrpc":"2.0","id":99}]"#,
        r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
    ];
    let (edge_resps, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &edge_requests);
    assert_eq!(edge_resps.len(), 4, "edge_resps: {edge_resps:#?}");

    assert_eq!(edge_resps[1]["id"], Value::Null);
    assert_eq!(edge_resps[1]["error"]["code"], -32600);

    let edge_batch = edge_resps[2].as_array().expect("edge batch array");
    assert_eq!(edge_batch.len(), 8, "edge_batch: {edge_batch:#?}");
    for item in &edge_batch[..6] {
        assert_eq!(item["id"], Value::Null, "expected null id: {item}");
        assert_eq!(item["error"]["code"], -32600);
    }
    assert_eq!(edge_batch[6]["id"], "keep-str");
    assert_eq!(edge_batch[6]["error"]["code"], -32600);
    assert_eq!(edge_batch[7]["id"], 99);
    assert_eq!(edge_batch[7]["error"]["code"], -32600);

    assert_eq!(
        edge_resps[3],
        json!({"jsonrpc": "2.0", "id": null, "result": {}})
    );
}

#[test]
fn dash_leading_paths_are_bound_via_glued_path_literal() {
    let dir = TempDir::new("dashpaths");
    let (stub_bin, argv_log) = create_stub_epochfs(&dir.path);

    let requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"first","kind":"TestResult","summary":"Read file","paths":["-draft.txt","-draft,old.txt","--help","  "]}}}"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"@cp:init","path":"-draft.txt"}}}"#,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"workspace_history","arguments":{"path":"-draft.txt","limit":5}}}"#,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"conflicts_list","arguments":{"path":"-draft.txt"}}}"#,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"@cp:init","path":"  "}}}"#,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"workspace_history","arguments":{"path":"  ","limit":5}}}"#,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"conflicts_list","arguments":{"path":"  "}}}"#,
        // Positional argv values and non-path fields keep rejecting leading '-' and whitespace-only strings,
        // and zero-length paths remain rejected.
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"-draft.txt"}}}"#,
        r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"workspace_diff","arguments":{"from":"  "}}}"#,
        r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"  ","kind":"TestResult","summary":"Read file","paths":["  "]}}}"#,
        r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"first","kind":"TestResult","summary":"  ","paths":["  "]}}}"#,
        r#"{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"claim_register","arguments":{"session":"first","kind":"TestResult","summary":"Read file","paths":[""]}}}"#,
    ];

    let (responses, _) = run_mcp_subprocess(&stub_bin, &argv_log, &[], &requests);
    assert_eq!(responses.len(), 13, "responses: {responses:#?}");
    for resp in &responses[1..8] {
        assert_eq!(
            resp["result"]["isError"], false,
            "unexpected tool error: {resp}"
        );
    }
    for resp in &responses[8..] {
        assert_eq!(
            resp["error"]["code"], -32602,
            "expected -32602 for invalid non-path/empty arg: {resp}"
        );
    }

    let log_contents = fs::read_to_string(&argv_log).expect("read argv log");
    let lines: Vec<&str> = log_contents.lines().collect();
    assert_eq!(
        lines,
        vec![
            "ARGV: [claim] [add] [--workspace] [demo] [--session] [first] [--kind] [TestResult] [--summary] [Read file] [--json] [--path-literal=-draft.txt] [--path-literal=-draft,old.txt] [--path-literal=--help] [--path-literal] [  ]",
            "ARGV: [diff] [--workspace] [demo] [--path-literal=-draft.txt] [--json] [@cp:init]",
            "ARGV: [history] [--workspace] [demo] [--path=-draft.txt] [--limit] [5] [--json]",
            "ARGV: [conflicts] [list] [--workspace] [demo] [--path=-draft.txt] [--json]",
            "ARGV: [diff] [--workspace] [demo] [--path-literal] [  ] [--json] [@cp:init]",
            "ARGV: [history] [--workspace] [demo] [--path] [  ] [--limit] [5] [--json]",
            "ARGV: [conflicts] [list] [--workspace] [demo] [--path] [  ] [--json]",
        ]
    );
}
