//! Synchronous stdio JSON-RPC 2.0 MCP server for EpochFS.
//!
//! Each MCP tool maps directly to an `epochfs` CLI invocation via `std::process::Command`
//! (argv-only, no shell) with a bounded timeout and JSON output parsing.

use std::ffi::{OsStr, OsString};
use std::io::{self, BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

/// Supported MCP protocol versions, ordered from newest to oldest.
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
/// Fallback MCP protocol version when the client requests an unsupported version.
pub const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";
/// Default timeout for each `epochfs` subprocess invocation.
pub const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_secs(60);

const DEFAULT_HISTORY_LIMIT: u64 = 50;

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

/// Builds CLI locator flags from optional workspace locator fields.
pub fn build_locator_args(
    lower: Option<&Path>,
    state_dir: Option<&Path>,
    workspace: Option<&str>,
    mount: Option<&Path>,
) -> Vec<OsString> {
    let mut args = Vec::new();
    if let Some(p) = lower {
        args.push(OsString::from("--lower"));
        args.push(p.as_os_str().to_os_string());
    }
    if let Some(p) = state_dir {
        args.push(OsString::from("--state-dir"));
        args.push(p.as_os_str().to_os_string());
    }
    if let Some(ws) = workspace {
        args.push(OsString::from("--workspace"));
        args.push(OsString::from(ws));
    }
    if let Some(p) = mount {
        args.push(OsString::from("--mount"));
        args.push(p.as_os_str().to_os_string());
    }
    args
}

/// Resolves the `epochfs` CLI binary using precedence:
/// `--epochfs-bin` flag > `EPOCHFS_BIN` env var > sibling `epochfs` next to `current_exe()` > `"epochfs"` on `PATH`.
pub fn resolve_epochfs_bin(explicit: Option<&Path>) -> PathBuf {
    let env_bin = std::env::var_os("EPOCHFS_BIN");
    let current_exe = std::env::current_exe().ok();
    resolve_epochfs_bin_with(explicit, env_bin.as_deref(), current_exe.as_deref())
}

/// Testable helper for [`resolve_epochfs_bin`].
pub fn resolve_epochfs_bin_with(
    explicit: Option<&Path>,
    env_bin: Option<&OsStr>,
    current_exe: Option<&Path>,
) -> PathBuf {
    if let Some(path) = explicit {
        return path.to_path_buf();
    }
    if let Some(val) = env_bin
        && !val.is_empty()
    {
        return PathBuf::from(val);
    }
    if let Some(exe) = current_exe
        && let Some(parent) = exe.parent()
    {
        let sibling_name = if cfg!(windows) {
            "epochfs.exe"
        } else {
            "epochfs"
        };
        let sibling = parent.join(sibling_name);
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from("epochfs")
}

/// Runs the synchronous stdio JSON-RPC 2.0 MCP server on `stdin`/`stdout`.
pub fn serve_stdio(epochfs_bin: PathBuf, locator_args: Vec<OsString>) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    serve_stdio_with_io(
        stdin.lock(),
        stdout.lock(),
        epochfs_bin,
        locator_args,
        DEFAULT_TOOL_TIMEOUT,
    )
}

/// Runs the synchronous JSON-RPC 2.0 MCP server against caller-supplied I/O streams and timeout.
pub fn serve_stdio_with_io<R: BufRead, W: Write>(
    mut reader: R,
    mut writer: W,
    epochfs_bin: PathBuf,
    locator_args: Vec<OsString>,
    timeout: Duration,
) -> io::Result<()> {
    let mut line = String::new();
    loop {
        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(resp) = process_line(trimmed, &epochfs_bin, &locator_args, timeout) {
            serde_json::to_writer(&mut writer, &resp).map_err(io::Error::other)?;
            writer.write_all(b"\n")?;
            writer.flush()?;
        }
    }
    Ok(())
}

struct RpcError {
    code: i64,
    message: String,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn into_response(self, id: Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": self.code,
                "message": self.message,
            }
        })
    }
}

fn is_valid_jsonrpc_id(val: &Value) -> bool {
    matches!(val, Value::Null | Value::String(_) | Value::Number(_))
}

fn process_line(
    line: &str,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
) -> Option<Value> {
    let parsed: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(err) => {
            return Some(
                RpcError::new(PARSE_ERROR, format!("parse error: {err}"))
                    .into_response(Value::Null),
            );
        }
    };

    let Some(obj) = parsed.as_object() else {
        return Some(
            RpcError::new(INVALID_REQUEST, "request must be a JSON object")
                .into_response(Value::Null),
        );
    };

    // JSON-RPC 2.0 notifications omit the "id" field and MUST never receive a reply.
    let raw_id = obj.get("id")?;

    if !is_valid_jsonrpc_id(raw_id) {
        return Some(
            RpcError::new(INVALID_REQUEST, "invalid request id type").into_response(Value::Null),
        );
    }
    let id = raw_id.clone();

    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Some(
            RpcError::new(INVALID_REQUEST, "missing or invalid jsonrpc version").into_response(id),
        );
    }

    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return Some(
            RpcError::new(INVALID_REQUEST, "missing or non-string method").into_response(id),
        );
    };
    if method.is_empty() {
        return Some(RpcError::new(INVALID_REQUEST, "method must not be empty").into_response(id));
    }

    let params = obj.get("params");
    match handle_request(method, params, epochfs_bin, locator_args, timeout) {
        Ok(result) => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        })),
        Err(err) => Some(err.into_response(id)),
    }
}

fn handle_request(
    method: &str,
    params: Option<&Value>,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
) -> Result<Value, RpcError> {
    match method {
        "initialize" => handle_initialize(params),
        "ping" => handle_ping(params),
        "tools/list" => handle_tools_list(params),
        "tools/call" => handle_tools_call(params, epochfs_bin, locator_args, timeout),
        _ => Err(RpcError::new(
            METHOD_NOT_FOUND,
            format!("method not found: {method}"),
        )),
    }
}

fn expect_optional_object_params(
    params: Option<&Value>,
) -> Result<Option<&Map<String, Value>>, RpcError> {
    match params {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(_) => Err(RpcError::new(
            INVALID_PARAMS,
            "params must be a JSON object",
        )),
    }
}

fn handle_initialize(params: Option<&Value>) -> Result<Value, RpcError> {
    let negotiated = if let Some(map) = expect_optional_object_params(params)? {
        match map.get("protocolVersion") {
            None | Some(Value::Null) => DEFAULT_PROTOCOL_VERSION,
            Some(Value::String(requested)) => {
                if let Some(&matched) = SUPPORTED_PROTOCOL_VERSIONS
                    .iter()
                    .find(|&&v| v == requested.as_str())
                {
                    matched
                } else {
                    DEFAULT_PROTOCOL_VERSION
                }
            }
            Some(_) => {
                return Err(RpcError::new(
                    INVALID_PARAMS,
                    "protocolVersion must be a string",
                ));
            }
        }
    } else {
        DEFAULT_PROTOCOL_VERSION
    };

    Ok(json!({
        "protocolVersion": negotiated,
        "capabilities": {
            "tools": {
                "listChanged": false
            }
        },
        "serverInfo": {
            "name": "epochfs",
            "version": env!("CARGO_PKG_VERSION")
        }
    }))
}

fn handle_ping(params: Option<&Value>) -> Result<Value, RpcError> {
    expect_optional_object_params(params)?;
    Ok(json!({}))
}

fn handle_tools_list(params: Option<&Value>) -> Result<Value, RpcError> {
    expect_optional_object_params(params)?;
    Ok(json!({
        "tools": [
            {
                "name": "workspace_status",
                "description": "Show EpochFS workspace status, active mounts, isolated views, WAL/SQLite state, and attribution boundaries.",
                "inputSchema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }
            },
            {
                "name": "workspace_history",
                "description": "Query attributable EpochFS workspace event history.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": {
                            "type": "string",
                            "description": "Filter events by workspace-relative path."
                        },
                        "session": {
                            "type": "string",
                            "description": "Filter events by session ID."
                        },
                        "op": {
                            "type": "string",
                            "description": "Filter events by operation kind (e.g. Create, Write, Truncate, Unlink, Rename, Mkdir, Rmdir, Symlink, Chmod, Read, Checkpoint, Restore, Fork, GitTransition, BypassWrite, RecoverySync)."
                        },
                        "limit": {
                            "type": "integer",
                            "minimum": 1,
                            "default": 50,
                            "description": "Maximum number of events to return."
                        }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "workspace_diff",
                "description": "Show structured content diffs between workspace revisions or checkpoints.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "from": {
                            "type": "string",
                            "description": "Source revision spec (e.g. @cp:base, @seq:10, @work, @head)."
                        },
                        "to": {
                            "type": "string",
                            "description": "Target revision spec (defaults to @work)."
                        },
                        "path": {
                            "type": "string",
                            "description": "Optional workspace-relative path filter."
                        }
                    },
                    "required": ["from"],
                    "additionalProperties": false
                }
            },
            {
                "name": "workspace_checkpoint",
                "description": "Create a named EpochFS checkpoint on the target branch.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": {
                            "type": "string",
                            "description": "Checkpoint name."
                        },
                        "note": {
                            "type": "string",
                            "description": "Optional checkpoint note."
                        }
                    },
                    "required": ["name"],
                    "additionalProperties": false
                }
            },
            {
                "name": "workspace_readset",
                "description": "Inspect ReadSet entries and their Fresh/Stale status for a session.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "session": {
                            "type": "string",
                            "description": "Session ID to inspect ReadSet entries for."
                        }
                    },
                    "required": ["session"],
                    "additionalProperties": false
                }
            },
            {
                "name": "claim_register",
                "description": "Register a derived claim bound to the session's current ReadSet dependencies.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "session": {
                            "type": "string",
                            "description": "Session ID whose ReadSet binds the claim."
                        },
                        "kind": {
                            "type": "string",
                            "enum": ["Summary", "RiskAnalysis", "TestResult", "CodeReview"],
                            "description": "Derived claim category."
                        },
                        "summary": {
                            "type": "string",
                            "description": "Human-readable claim summary."
                        },
                        "paths": {
                            "type": "array",
                            "items": { "type": "string" },
                            "minItems": 1,
                            "description": "Workspace-relative file paths from the session ReadSet to bind."
                        }
                    },
                    "required": ["session", "kind", "summary", "paths"],
                    "additionalProperties": false
                }
            },
            {
                "name": "claim_check",
                "description": "Live-verify derived claims against the current workspace branch tree.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "claim_id": {
                            "type": "string",
                            "description": "Optional claim ID (e.g. clm-1 or 1)."
                        },
                        "session": {
                            "type": "string",
                            "description": "Optional session ID filter."
                        }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "handoff_verify",
                "description": "Verify an exported cross-agent handoff bundle against the current workspace state.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "bundle_path": {
                            "type": "string",
                            "description": "Path to the exported handoff bundle JSON file."
                        }
                    },
                    "required": ["bundle_path"],
                    "additionalProperties": false
                }
            }
        ]
    }))
}

struct ToolInvocation {
    args: Vec<OsString>,
    allowed_exit_codes: &'static [i32],
}

fn handle_tools_call(
    params: Option<&Value>,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
) -> Result<Value, RpcError> {
    let Some(params_map) = params.and_then(Value::as_object) else {
        return Err(RpcError::new(
            INVALID_PARAMS,
            "tools/call params must be a JSON object",
        ));
    };

    let Some(name) = params_map.get("name").and_then(Value::as_str) else {
        return Err(RpcError::new(
            INVALID_PARAMS,
            "tools/call requires string 'name'",
        ));
    };

    let empty_map = Map::new();
    let args_map = match params_map.get("arguments") {
        None | Some(Value::Null) => &empty_map,
        Some(Value::Object(map)) => map,
        Some(_) => {
            return Err(RpcError::new(
                INVALID_PARAMS,
                "tools/call 'arguments' must be a JSON object",
            ));
        }
    };

    let invocation = build_tool_invocation(name, args_map, locator_args)?;
    let output = run_epochfs_command(epochfs_bin, &invocation.args, timeout);
    Ok(format_tool_result(output, invocation.allowed_exit_codes))
}

fn reject_unknown_keys(args: &Map<String, Value>, allowed: &[&str]) -> Result<(), RpcError> {
    for key in args.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("unexpected parameter '{key}'"),
            ));
        }
    }
    Ok(())
}

fn validate_no_nul(key: &str, value: &str) -> Result<(), RpcError> {
    if value.contains('\0') {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must not contain NUL bytes"),
        ));
    }
    Ok(())
}

fn validate_no_leading_dash(key: &str, value: &str) -> Result<(), RpcError> {
    if value.starts_with('-') {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must not start with '-'"),
        ));
    }
    Ok(())
}

fn opt_non_empty_str<'a>(
    args: &'a Map<String, Value>,
    key: &str,
    reject_leading_dash: bool,
) -> Result<Option<&'a str>, RpcError> {
    let Some(val) = args.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(s) = val.as_str() else {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must be a string"),
        ));
    };
    if s.trim().is_empty() {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must not be empty"),
        ));
    }
    validate_no_nul(key, s)?;
    if reject_leading_dash {
        validate_no_leading_dash(key, s)?;
    }
    Ok(Some(s))
}

fn req_non_empty_str<'a>(
    args: &'a Map<String, Value>,
    key: &str,
    reject_leading_dash: bool,
) -> Result<&'a str, RpcError> {
    opt_non_empty_str(args, key, reject_leading_dash)?.ok_or_else(|| {
        RpcError::new(
            INVALID_PARAMS,
            format!("missing required parameter '{key}'"),
        )
    })
}

fn opt_positive_u64(args: &Map<String, Value>, key: &str, default: u64) -> Result<u64, RpcError> {
    let Some(val) = args.get(key) else {
        return Ok(default);
    };
    if val.is_null() {
        return Ok(default);
    }
    let Some(n) = val.as_u64() else {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must be a positive integer"),
        ));
    };
    if n == 0 {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must be >= 1"),
        ));
    }
    Ok(n)
}

fn req_positional_paths(args: &Map<String, Value>, key: &str) -> Result<Vec<String>, RpcError> {
    let Some(val) = args.get(key) else {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("missing required parameter '{key}'"),
        ));
    };
    let Some(arr) = val.as_array() else {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must be an array of strings"),
        ));
    };
    if arr.is_empty() {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("parameter '{key}' must contain at least one path"),
        ));
    }
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(s) = item.as_str() else {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("parameter '{key}' elements must be strings"),
            ));
        };
        if s.trim().is_empty() {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("parameter '{key}' elements must not be empty"),
            ));
        }
        validate_no_nul(key, s)?;
        validate_no_leading_dash(key, s)?;
        out.push(s.to_string());
    }
    Ok(out)
}

fn validate_claim_kind(raw: &str) -> Result<(), RpcError> {
    let normalized: String = raw
        .trim()
        .chars()
        .filter(|c| !matches!(c, '-' | '_'))
        .flat_map(|c| c.to_lowercase())
        .collect();
    match normalized.as_str() {
        "summary" | "riskanalysis" | "testresult" | "codereview" => Ok(()),
        _ => Err(RpcError::new(
            INVALID_PARAMS,
            format!(
                "invalid claim kind '{raw}'; expected Summary, RiskAnalysis, TestResult, or CodeReview"
            ),
        )),
    }
}

fn push_flag_str(argv: &mut Vec<OsString>, flag: &str, value: &str) {
    if value.starts_with('-') {
        argv.push(OsString::from(format!("{flag}={value}")));
    } else {
        argv.push(OsString::from(flag));
        argv.push(OsString::from(value));
    }
}

fn push_subcommand_and_locator(subcommand: &[&str], locator_args: &[OsString]) -> Vec<OsString> {
    let mut argv: Vec<OsString> = subcommand.iter().map(OsString::from).collect();
    argv.extend(locator_args.iter().cloned());
    argv
}

fn build_tool_invocation(
    name: &str,
    args: &Map<String, Value>,
    locator_args: &[OsString],
) -> Result<ToolInvocation, RpcError> {
    const OK_ONLY: &[i32] = &[0];
    const OK_OR_STALE: &[i32] = &[0, 3];

    match name {
        "workspace_status" => {
            reject_unknown_keys(args, &[])?;
            let mut argv = push_subcommand_and_locator(&["status"], locator_args);
            argv.push(OsString::from("--json"));
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_ONLY,
            })
        }
        "workspace_history" => {
            reject_unknown_keys(args, &["path", "session", "op", "limit"])?;
            let path = opt_non_empty_str(args, "path", true)?;
            let session = opt_non_empty_str(args, "session", true)?;
            let op = opt_non_empty_str(args, "op", true)?;
            let limit = opt_positive_u64(args, "limit", DEFAULT_HISTORY_LIMIT)?;

            let mut argv = push_subcommand_and_locator(&["history"], locator_args);
            if let Some(p) = path {
                push_flag_str(&mut argv, "--path", p);
            }
            if let Some(s) = session {
                push_flag_str(&mut argv, "--session", s);
            }
            if let Some(o) = op {
                push_flag_str(&mut argv, "--op", o);
            }
            argv.push(OsString::from("--limit"));
            argv.push(OsString::from(limit.to_string()));
            argv.push(OsString::from("--json"));
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_ONLY,
            })
        }
        "workspace_diff" => {
            reject_unknown_keys(args, &["from", "to", "path"])?;
            let from = req_non_empty_str(args, "from", true)?;
            let to = opt_non_empty_str(args, "to", true)?;
            let path = opt_non_empty_str(args, "path", true)?;

            let mut argv = push_subcommand_and_locator(&["diff"], locator_args);
            if let Some(p) = path {
                push_flag_str(&mut argv, "--path", p);
            }
            argv.push(OsString::from("--json"));
            argv.push(OsString::from(from));
            if let Some(t) = to {
                argv.push(OsString::from(t));
            }
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_ONLY,
            })
        }
        "workspace_checkpoint" => {
            reject_unknown_keys(args, &["name", "note"])?;
            let cp_name = req_non_empty_str(args, "name", true)?;
            let note = opt_non_empty_str(args, "note", false)?;

            let mut argv = push_subcommand_and_locator(&["checkpoint", "create"], locator_args);
            if let Some(n) = note {
                push_flag_str(&mut argv, "--note", n);
            }
            argv.push(OsString::from("--json"));
            argv.push(OsString::from(cp_name));
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_ONLY,
            })
        }
        "workspace_readset" => {
            reject_unknown_keys(args, &["session"])?;
            let session = req_non_empty_str(args, "session", true)?;

            let mut argv = push_subcommand_and_locator(&["readset", "show"], locator_args);
            push_flag_str(&mut argv, "--session", session);
            argv.push(OsString::from("--json"));
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_ONLY,
            })
        }
        "claim_register" => {
            reject_unknown_keys(args, &["session", "kind", "summary", "paths"])?;
            let session = req_non_empty_str(args, "session", true)?;
            let kind = req_non_empty_str(args, "kind", true)?;
            validate_claim_kind(kind)?;
            let summary = req_non_empty_str(args, "summary", false)?;
            let paths = req_positional_paths(args, "paths")?;

            let mut argv = push_subcommand_and_locator(&["claim", "add"], locator_args);
            push_flag_str(&mut argv, "--session", session);
            push_flag_str(&mut argv, "--kind", kind);
            push_flag_str(&mut argv, "--summary", summary);
            argv.push(OsString::from("--json"));
            argv.push(OsString::from("--paths"));
            for p in paths {
                argv.push(OsString::from(p));
            }
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_ONLY,
            })
        }
        "claim_check" => {
            reject_unknown_keys(args, &["claim_id", "session"])?;
            let claim_id = opt_non_empty_str(args, "claim_id", true)?;
            let session = opt_non_empty_str(args, "session", true)?;

            let mut argv = push_subcommand_and_locator(&["claim", "verify"], locator_args);
            if let Some(s) = session {
                push_flag_str(&mut argv, "--session", s);
            }
            argv.push(OsString::from("--json"));
            if let Some(id) = claim_id {
                argv.push(OsString::from(id));
            }
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_OR_STALE,
            })
        }
        "handoff_verify" => {
            reject_unknown_keys(args, &["bundle_path"])?;
            let bundle_path = req_non_empty_str(args, "bundle_path", true)?;

            let mut argv = push_subcommand_and_locator(&["handoff", "verify"], locator_args);
            argv.push(OsString::from("--json"));
            argv.push(OsString::from(bundle_path));
            Ok(ToolInvocation {
                args: argv,
                allowed_exit_codes: OK_OR_STALE,
            })
        }
        _ => Err(RpcError::new(
            INVALID_PARAMS,
            format!("unknown tool: {name}"),
        )),
    }
}

struct CommandOutput {
    exit_code: i32,
    stdout: String,
    stderr: String,
}

enum ExecError {
    Spawn(io::Error),
    Timeout(Duration),
    Wait(io::Error),
}

fn spawn_pipe_reader<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut reader) = pipe {
            let _ = reader.read_to_end(&mut buf);
        }
        buf
    })
}

fn run_epochfs_command(
    epochfs_bin: &Path,
    argv: &[OsString],
    timeout: Duration,
) -> Result<CommandOutput, ExecError> {
    let mut child = Command::new(epochfs_bin)
        .args(argv)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(ExecError::Spawn)?;

    let stdout_handle = spawn_pipe_reader(child.stdout.take());
    let stderr_handle = spawn_pipe_reader(child.stderr.take());

    let deadline = Instant::now() + timeout;
    let mut poll_ms = 1u64;

    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                let now = Instant::now();
                if now >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    // Do not join reader threads on timeout in case a grandchild inherited the pipes.
                    return Err(ExecError::Timeout(timeout));
                }
                let remaining = deadline.saturating_duration_since(now);
                let sleep_dur = Duration::from_millis(poll_ms).min(remaining);
                thread::sleep(sleep_dur);
                poll_ms = (poll_ms * 2).min(25);
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(ExecError::Wait(err));
            }
        }
    };

    let stdout_bytes = stdout_handle.join().unwrap_or_default();
    let stderr_bytes = stderr_handle.join().unwrap_or_default();
    let exit_code = status.code().unwrap_or(-1);

    Ok(CommandOutput {
        exit_code,
        stdout: String::from_utf8_lossy(&stdout_bytes).into_owned(),
        stderr: String::from_utf8_lossy(&stderr_bytes).into_owned(),
    })
}

fn merge_exit_code(parsed: Value, exit_code: i32) -> Value {
    match parsed {
        Value::Object(mut map) => {
            map.insert("exit_code".to_string(), json!(exit_code));
            Value::Object(map)
        }
        other => json!({
            "data": other,
            "exit_code": exit_code,
        }),
    }
}

fn tool_error_result(message: String, structured: Value) -> Value {
    json!({
        "content": [{ "type": "text", "text": message }],
        "structuredContent": structured,
        "isError": true
    })
}

fn format_tool_result(
    output: Result<CommandOutput, ExecError>,
    allowed_exit_codes: &[i32],
) -> Value {
    let out = match output {
        Ok(o) => o,
        Err(ExecError::Spawn(err)) => {
            return tool_error_result(
                format!("failed to execute epochfs: {err}"),
                json!({ "error": format!("spawn failed: {err}") }),
            );
        }
        Err(ExecError::Timeout(dur)) => {
            return tool_error_result(
                format!("epochfs command timed out after {}s", dur.as_secs()),
                json!({ "error": "timeout", "timeout_secs": dur.as_secs() }),
            );
        }
        Err(ExecError::Wait(err)) => {
            return tool_error_result(
                format!("failed waiting for epochfs: {err}"),
                json!({ "error": format!("wait failed: {err}") }),
            );
        }
    };

    let stdout_trimmed = out.stdout.trim();
    let stderr_trimmed = out.stderr.trim();
    let is_expected_exit = allowed_exit_codes.contains(&out.exit_code);

    if is_expected_exit {
        match serde_json::from_str::<Value>(stdout_trimmed) {
            Ok(parsed) => {
                let structured = merge_exit_code(parsed, out.exit_code);
                json!({
                    "content": [{ "type": "text", "text": stdout_trimmed }],
                    "structuredContent": structured,
                    "isError": false
                })
            }
            Err(err) => tool_error_result(
                format!(
                    "epochfs returned invalid JSON (exit {}): {err}",
                    out.exit_code
                ),
                json!({
                    "error": format!("invalid json: {err}"),
                    "exit_code": out.exit_code,
                    "stdout": stdout_trimmed,
                    "stderr": stderr_trimmed,
                }),
            ),
        }
    } else {
        let msg = if !stderr_trimmed.is_empty() {
            stderr_trimmed.to_string()
        } else if !stdout_trimmed.is_empty() {
            stdout_trimmed.to_string()
        } else {
            format!("epochfs exited with code {}", out.exit_code)
        };
        let structured = match serde_json::from_str::<Value>(stdout_trimmed) {
            Ok(parsed) => merge_exit_code(parsed, out.exit_code),
            Err(_) => json!({
                "error": msg,
                "exit_code": out.exit_code,
                "stderr": stderr_trimmed,
            }),
        };
        tool_error_result(msg, structured)
    }
}
