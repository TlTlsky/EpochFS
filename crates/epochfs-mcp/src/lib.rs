//! Synchronous stdio JSON-RPC 2.0 MCP server for EpochFS.
//!
//! Each MCP tool maps directly to an `epochfs` CLI invocation via `std::process::Command`
//! (argv-only, no shell) with a bounded timeout and JSON output parsing.

use std::ffi::{OsStr, OsString};
use std::io::{self, BufRead, Read, Write};
use std::num::NonZeroU64;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value, json};

/// Supported MCP protocol versions, ordered from newest to oldest.
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] =
    &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
/// Fallback MCP protocol version when the client requests an unsupported version.
pub const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";
/// The only negotiated MCP protocol version whose spec includes JSON-RPC batching
/// (added in 2025-03-26, removed again from 2025-06-18 onward).
const BATCHING_PROTOCOL_VERSION: &str = "2025-03-26";
/// Default timeout for each `epochfs` subprocess invocation.
pub const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_secs(60);

const DEFAULT_HISTORY_LIMIT: u64 = 50;
const OK_ONLY: &[i32] = &[0];
const OK_OR_STALE: &[i32] = &[0, 3];

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

const SERVER_INSTRUCTIONS: &str = "EpochFS versioned & attributable workspace workflow: \
1) Inspect state via `workspace_status`, `workspace_stats`, `workspace_branches`, or `workspace_history`. \
2) Save rollback points before risky edits with `workspace_checkpoint` and inspect deltas with `workspace_diff`. \
3) Track read dependencies via `workspace_readset`, bind conclusions with `claim_register`, and verify freshness with `claim_check` or `claim_list`. \
4) Exchange verified cross-agent state via `handoff_export` / `handoff_verify`, and inspect or resolve concurrent write conflicts with `conflicts_list` / `conflicts_resolve`.";

/// Builds CLI locator flags from optional workspace locator fields.
pub fn build_locator_args(
    lower: Option<&Path>,
    state_dir: Option<&Path>,
    workspace: Option<&str>,
    mount: Option<&Path>,
) -> Vec<OsString> {
    let mut args = Vec::new();
    if let Some(p) = lower {
        args.extend([OsString::from("--lower"), p.as_os_str().to_os_string()]);
    }
    if let Some(p) = state_dir {
        args.extend([OsString::from("--state-dir"), p.as_os_str().to_os_string()]);
    }
    if let Some(ws) = workspace {
        args.extend([OsString::from("--workspace"), OsString::from(ws)]);
    }
    if let Some(p) = mount {
        args.extend([OsString::from("--mount"), p.as_os_str().to_os_string()]);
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
        let sibling = parent.join(if cfg!(windows) {
            "epochfs.exe"
        } else {
            "epochfs"
        });
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from("epochfs")
}

/// Runs the synchronous stdio JSON-RPC 2.0 MCP server on `stdin`/`stdout`.
pub fn serve_stdio(epochfs_bin: PathBuf, locator_args: Vec<OsString>) -> io::Result<()> {
    let (stdin, stdout) = (io::stdin(), io::stdout());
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
    let mut state = ConnState {
        protocol_version: DEFAULT_PROTOCOL_VERSION,
        client_name: None,
    };
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if !trimmed.is_empty()
            && let Some(resp) =
                process_line(trimmed, &epochfs_bin, &locator_args, timeout, &mut state)
        {
            serde_json::to_writer(&mut writer, &resp).map_err(io::Error::other)?;
            writer.write_all(b"\n")?;
            writer.flush()?;
        }
    }
    Ok(())
}

struct ConnState {
    protocol_version: &'static str,
    client_name: Option<String>,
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
    fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(INVALID_PARAMS, message)
    }
    fn into_response(self, id: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": id, "error": { "code": self.code, "message": self.message } })
    }
}

fn process_line(
    line: &str,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
    state: &mut ConnState,
) -> Option<Value> {
    let parsed: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => {
            return Some(
                RpcError::new(PARSE_ERROR, format!("parse error: {e}")).into_response(Value::Null),
            );
        }
    };
    let Value::Array(batch) = parsed else {
        return process_message(&parsed, false, epochfs_bin, locator_args, timeout, state);
    };
    if state.protocol_version != BATCHING_PROTOCOL_VERSION {
        return Some(
            RpcError::new(
                INVALID_REQUEST,
                format!(
                    "JSON-RPC batch requests are not supported in protocol version {}",
                    state.protocol_version
                ),
            )
            .into_response(Value::Null),
        );
    }
    if batch.is_empty() {
        return Some(
            RpcError::new(INVALID_REQUEST, "empty JSON-RPC batch").into_response(Value::Null),
        );
    }
    let responses: Vec<Value> = batch
        .iter()
        .filter_map(|msg| process_message(msg, true, epochfs_bin, locator_args, timeout, state))
        .collect();
    // A batch consisting solely of notifications yields no response at all.
    (!responses.is_empty()).then_some(Value::Array(responses))
}

fn process_message(
    parsed: &Value,
    in_batch: bool,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
    state: &mut ConnState,
) -> Option<Value> {
    let Some(obj) = parsed.as_object() else {
        return Some(
            RpcError::new(INVALID_REQUEST, "request must be a JSON object")
                .into_response(Value::Null),
        );
    };
    let id = match obj.get("id") {
        None => None,
        Some(v @ (Value::Null | Value::String(_) | Value::Number(_))) => Some(v.clone()),
        Some(_) => {
            return Some(
                RpcError::new(INVALID_REQUEST, "invalid request id type")
                    .into_response(Value::Null),
            );
        }
    };
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Some(
            RpcError::new(INVALID_REQUEST, "missing or invalid jsonrpc version")
                .into_response(id.unwrap_or(Value::Null)),
        );
    }
    let Some(method) = obj
        .get("method")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
    else {
        return Some(
            RpcError::new(INVALID_REQUEST, "missing or invalid method")
                .into_response(id.unwrap_or(Value::Null)),
        );
    };
    let id = id?;
    if in_batch && method == "initialize" {
        return Some(
            RpcError::new(
                INVALID_REQUEST,
                "initialize must not be part of a JSON-RPC batch",
            )
            .into_response(id),
        );
    }
    match handle_request(
        method,
        obj.get("params"),
        epochfs_bin,
        locator_args,
        timeout,
        state,
    ) {
        Ok(result) => Some(json!({ "jsonrpc": "2.0", "id": id, "result": result })),
        Err(err) => Some(err.into_response(id)),
    }
}

fn handle_request(
    method: &str,
    params: Option<&Value>,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
    state: &mut ConnState,
) -> Result<Value, RpcError> {
    match method {
        "initialize" => handle_initialize(params, state),
        "ping" | "logging/setLevel" => expect_optional_object_params(params).map(|_| json!({})),
        "prompts/list" => expect_optional_object_params(params).map(|_| json!({ "prompts": [] })),
        "tools/list" => handle_tools_list(params),
        "tools/call" => handle_tools_call(params, epochfs_bin, locator_args, timeout, state),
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
        Some(_) => Err(RpcError::invalid_params("params must be a JSON object")),
    }
}

fn handle_initialize(params: Option<&Value>, state: &mut ConnState) -> Result<Value, RpcError> {
    let mut client_name = None;
    let negotiated = if let Some(map) = expect_optional_object_params(params)? {
        client_name = map
            .get("clientInfo")
            .and_then(Value::as_object)
            .and_then(|ci| ci.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        match map.get("protocolVersion") {
            None | Some(Value::Null) => DEFAULT_PROTOCOL_VERSION,
            Some(Value::String(req)) => SUPPORTED_PROTOCOL_VERSIONS
                .iter()
                .copied()
                .find(|&v| v == req.as_str())
                .unwrap_or(DEFAULT_PROTOCOL_VERSION),
            Some(_) => return Err(RpcError::invalid_params("protocolVersion must be a string")),
        }
    } else {
        DEFAULT_PROTOCOL_VERSION
    };
    state.protocol_version = negotiated;
    state.client_name = client_name;

    Ok(json!({
        "protocolVersion": negotiated,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "epochfs", "version": env!("CARGO_PKG_VERSION") },
        "instructions": SERVER_INSTRUCTIONS,
    }))
}

#[derive(Clone, Copy)]
struct Ann(bool, bool, bool);
const READ_ONLY: Ann = Ann(true, false, true);
const ADDITIVE: Ann = Ann(false, false, false);
const IDEMPOTENT_WRITE: Ann = Ann(false, false, true);
const DESTRUCTIVE_WRITE: Ann = Ann(false, true, false);

enum Prop<'a> {
    Str(&'a str),
    Enum(&'a str, &'a [&'a str]),
    Raw(Value),
}

fn tool_entry(
    name: &str,
    desc: &str,
    Ann(ro, destr, idem): Ann,
    props: &[(&str, Prop<'_>)],
    req: &[&str],
) -> Value {
    let mut properties = Map::new();
    for (k, p) in props {
        let val = match p {
            Prop::Str(d) => json!({ "type": "string", "description": d }),
            Prop::Enum(d, vs) => json!({ "type": "string", "enum": vs, "description": d }),
            Prop::Raw(v) => v.clone(),
        };
        properties.insert((*k).to_string(), val);
    }
    properties.insert("workspace".into(), json!({ "type": "string", "description": "Optional workspace ID/name override (when server locator is unpinned)." }));
    properties.insert("mount".into(), json!({ "type": "string", "description": "Optional active mountpoint override (when server locator is unpinned)." }));

    let mut schema = Map::from_iter([
        ("type".into(), json!("object")),
        ("properties".into(), Value::Object(properties)),
        ("additionalProperties".into(), json!(false)),
    ]);
    if !req.is_empty() {
        schema.insert("required".into(), json!(req));
    }
    json!({
        "name": name,
        "description": desc,
        "inputSchema": Value::Object(schema),
        "annotations": { "readOnlyHint": ro, "destructiveHint": destr, "idempotentHint": idem, "openWorldHint": false }
    })
}

fn handle_tools_list(params: Option<&Value>) -> Result<Value, RpcError> {
    use Prop::{Enum, Raw, Str};
    expect_optional_object_params(params)?;
    const BRANCH_DESC: &str = "Optional target workspace branch.";
    Ok(json!({
        "tools": [
            tool_entry("workspace_status", "Show EpochFS workspace status, active mounts, isolated views, WAL/SQLite state, and attribution boundaries.", READ_ONLY, &[], &[]),
            tool_entry("workspace_history", "Query attributable EpochFS workspace event history.", READ_ONLY, &[
                ("branch", Str(BRANCH_DESC)),
                ("path", Str("Filter events by workspace-relative path.")),
                ("actor", Str("Filter events by actor ID (e.g. agent:claude-code).")),
                ("session", Str("Filter events by session ID.")),
                ("op", Str("Filter events by operation kind.")),
                ("since_seq", Raw(json!({ "type": "integer", "minimum": 0, "description": "Inclusive lower sequence bound." }))),
                ("until_seq", Raw(json!({ "type": "integer", "minimum": 0, "description": "Inclusive upper sequence bound." }))),
                ("limit", Raw(json!({ "type": "integer", "minimum": 1, "default": 50, "description": "Maximum events to return." }))),
            ], &[]),
            tool_entry("workspace_stats", "Show EpochFS workspace attribution, storage deduplication, and coalescing statistics.", READ_ONLY, &[("branch", Str(BRANCH_DESC))], &[]),
            tool_entry("workspace_branches", "List EpochFS workspace branches and fork lineage.", READ_ONLY, &[], &[]),
            tool_entry("workspace_diff", "Show structured content diffs between workspace revisions or checkpoints.", READ_ONLY, &[
                ("from", Str("Source revision spec (e.g. @cp:base, @seq:10, @work, @head).")),
                ("to", Str("Target revision spec (defaults to @work).")),
                ("path", Str("Optional workspace-relative path filter.")),
                ("branch", Str(BRANCH_DESC)),
            ], &["from"]),
            tool_entry("workspace_checkpoint", "Create a named EpochFS checkpoint on the target branch.", ADDITIVE, &[
                ("name", Str("Checkpoint name.")),
                ("note", Str("Optional checkpoint note.")),
                ("branch", Str(BRANCH_DESC)),
            ], &["name"]),
            tool_entry("workspace_readset", "Inspect ReadSet entries and their Fresh/Stale status (for a session, EPOCHFS_SESSION, or all sessions).", READ_ONLY, &[
                ("session", Str("Optional session ID (falls back to EPOCHFS_SESSION, or lists all sessions).")),
                ("branch", Str(BRANCH_DESC)),
            ], &[]),
            tool_entry("claim_register", "Register a derived claim bound to the session's current ReadSet dependencies.", ADDITIVE, &[
                ("session", Str("Session ID whose ReadSet binds the claim (falls back to EPOCHFS_SESSION).")),
                ("actor", Str("Optional actor ID (falls back to EPOCHFS_ACTOR or MCP clientInfo).")),
                ("branch", Str(BRANCH_DESC)),
                ("kind", Enum("Derived claim category.", &["Summary", "RiskAnalysis", "TestResult", "CodeReview"])),
                ("summary", Str("Human-readable claim summary.")),
                ("paths", Raw(json!({ "type": "array", "items": { "type": "string" }, "minItems": 1, "description": "Optional workspace-relative paths to bind (omit for full ReadSet)." }))),
            ], &["kind", "summary"]),
            tool_entry("claim_list", "List stored derived claims with optional branch, session, and Fresh/Stale status filters.", READ_ONLY, &[
                ("branch", Str(BRANCH_DESC)),
                ("session", Str("Optional session ID filter.")),
                ("status", Enum("Optional claim status filter.", &["Fresh", "Stale"])),
            ], &[]),
            tool_entry("claim_check", "Live-verify derived claims against the current workspace branch tree.", READ_ONLY, &[
                ("claim_id", Str("Optional claim ID (e.g. clm-1 or 1).")),
                ("session", Str("Optional session ID filter.")),
                ("branch", Str(BRANCH_DESC)),
            ], &[]),
            tool_entry("handoff_export", "Export a self-contained cross-agent handoff bundle bound to the session's Fresh ReadSet and claims.", IDEMPOTENT_WRITE, &[
                ("session", Str("Session ID to export (falls back to EPOCHFS_SESSION).")),
                ("bundle_path", Str("Destination path for the exported handoff bundle JSON file.")),
                ("checkpoint", Str("Optional checkpoint name to record in the handoff bundle.")),
                ("branch", Str(BRANCH_DESC)),
            ], &["bundle_path"]),
            tool_entry("handoff_verify", "Verify an exported cross-agent handoff bundle against the target workspace branch (branch resolution priority: explicit branch > active mounted branch > bundle source branch when offline/unmounted).", READ_ONLY, &[
                ("bundle_path", Str("Path to the exported handoff bundle JSON file.")),
                ("branch", Str("Optional target workspace branch override (priority: explicit branch > active mounted branch > bundle source branch when offline/unmounted).")),
            ], &["bundle_path"]),
            tool_entry("conflicts_list", "List recorded concurrent write-write conflicts in the workspace.", READ_ONLY, &[
                ("branch", Str(BRANCH_DESC)),
                ("status", Enum("Conflict status filter (defaults to open).", &["open", "resolved", "all"])),
                ("path", Str("Optional workspace-relative path filter.")),
            ], &[]),
            tool_entry("conflicts_resolve", "Resolve an open write-write conflict by keeping prev, curr, or base.", DESTRUCTIVE_WRITE, &[
                ("target", Str("Conflict identifier (e.g. cfl-1, @seq:42, or 42).")),
                ("keep", Enum("Resolution strategy to keep.", &["prev", "curr", "base"])),
                ("branch", Str(BRANCH_DESC)),
                ("force", Raw(json!({ "type": "boolean", "description": "Force resolution even if handles are open." }))),
            ], &["target", "keep"]),
        ]
    }))
}

fn check_raw_str(val: &str, reject_dash: bool, trim_empty: bool) -> Result<(), &'static str> {
    if (if trim_empty { val.trim() } else { val }).is_empty() {
        return Err("must not be empty");
    }
    if val.contains('\0') {
        return Err("must not contain NUL bytes");
    }
    if reject_dash && val.starts_with('-') {
        return Err("must not start with '-'");
    }
    Ok(())
}

struct CheckedStr<const NO_DASH: bool, const TRIM_EMPTY: bool = true>(String);
type ArgStr = CheckedStr<true>;
type TextStr = CheckedStr<false>;
/// Workspace-relative path values; leading '-' or whitespace-only filenames (e.g. `-draft.txt`,
/// `"  "`) are legal on POSIX and in `RelPath`, and they are always bound to an explicit `--flag`
/// (never positional argv) so they cannot be parsed as CLI options.
type PathStr = CheckedStr<false, false>;

impl<const NO_DASH: bool, const TRIM_EMPTY: bool> Deref for CheckedStr<NO_DASH, TRIM_EMPTY> {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl<'de, const NO_DASH: bool, const TRIM_EMPTY: bool> Deserialize<'de>
    for CheckedStr<NO_DASH, TRIM_EMPTY>
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        check_raw_str(&s, NO_DASH, TRIM_EMPTY).map_err(D::Error::custom)?;
        Ok(Self(s))
    }
}

#[derive(Deserialize)]
#[serde(
    tag = "name",
    content = "arguments",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum ToolCall {
    WorkspaceStatus {},
    WorkspaceBranches {},
    WorkspaceStats {
        branch: Option<ArgStr>,
    },
    WorkspaceHistory {
        branch: Option<ArgStr>,
        path: Option<PathStr>,
        actor: Option<ArgStr>,
        session: Option<ArgStr>,
        op: Option<ArgStr>,
        since_seq: Option<u64>,
        until_seq: Option<u64>,
        limit: Option<NonZeroU64>,
    },
    WorkspaceDiff {
        from: ArgStr,
        to: Option<ArgStr>,
        path: Option<PathStr>,
        branch: Option<ArgStr>,
    },
    WorkspaceCheckpoint {
        name: ArgStr,
        note: Option<TextStr>,
        branch: Option<ArgStr>,
    },
    WorkspaceReadset {
        session: Option<ArgStr>,
        branch: Option<ArgStr>,
    },
    ClaimRegister {
        session: Option<ArgStr>,
        actor: Option<ArgStr>,
        branch: Option<ArgStr>,
        kind: ArgStr,
        summary: TextStr,
        paths: Option<Vec<PathStr>>,
    },
    ClaimList {
        branch: Option<ArgStr>,
        session: Option<ArgStr>,
        status: Option<ArgStr>,
    },
    ClaimCheck {
        claim_id: Option<ArgStr>,
        session: Option<ArgStr>,
        branch: Option<ArgStr>,
    },
    HandoffExport {
        session: Option<ArgStr>,
        #[serde(alias = "out")]
        bundle_path: ArgStr,
        checkpoint: Option<ArgStr>,
        branch: Option<ArgStr>,
    },
    HandoffVerify {
        bundle_path: ArgStr,
        branch: Option<ArgStr>,
    },
    ConflictsList {
        branch: Option<ArgStr>,
        status: Option<ArgStr>,
        path: Option<PathStr>,
    },
    ConflictsResolve {
        target: ArgStr,
        keep: ArgStr,
        branch: Option<ArgStr>,
        force: Option<bool>,
    },
}

struct ToolInvocation {
    args: Vec<OsString>,
    allowed_exit_codes: &'static [i32],
}

struct CmdBuilder(Vec<OsString>);

impl CmdBuilder {
    fn new(sub: &[&str], locator: &[OsString]) -> Self {
        let mut argv: Vec<OsString> = sub.iter().map(OsString::from).collect();
        argv.extend(locator.iter().cloned());
        Self(argv)
    }
    /// Appends an option with its value. Values starting with '-' are glued as
    /// `--flag=value` so the CLI parser always binds them to `flag` and never
    /// reads them as a separate option.
    fn flag(mut self, flag: &str, val: &str) -> Self {
        if val.starts_with('-') {
            self.0.push(OsString::from(format!("{flag}={val}")));
        } else {
            self.0.extend([OsString::from(flag), OsString::from(val)]);
        }
        self
    }
    fn opt<S: Deref<Target = str>>(self, flag: &str, val: Option<&S>) -> Self {
        if let Some(v) = val {
            self.flag(flag, v)
        } else {
            self
        }
    }
    fn opt_u64(self, flag: &str, val: Option<u64>) -> Self {
        if let Some(n) = val {
            self.flag(flag, &n.to_string())
        } else {
            self
        }
    }
    fn switch(mut self, flag: &str, enabled: bool) -> Self {
        if enabled {
            self.0.push(OsString::from(flag));
        }
        self
    }
    fn arg(mut self, val: &str) -> Self {
        self.0.push(OsString::from(val));
        self
    }
    fn opt_arg<S: Deref<Target = str>>(self, val: Option<&S>) -> Self {
        if let Some(v) = val { self.arg(v) } else { self }
    }
    fn finish(self, allowed_exit_codes: &'static [i32]) -> Result<ToolInvocation, RpcError> {
        Ok(ToolInvocation {
            args: self.0,
            allowed_exit_codes,
        })
    }
}

fn handle_tools_call(
    params: Option<&Value>,
    epochfs_bin: &Path,
    locator_args: &[OsString],
    timeout: Duration,
    state: &ConnState,
) -> Result<Value, RpcError> {
    let Some(params_map) = params.and_then(Value::as_object) else {
        return Err(RpcError::invalid_params(
            "tools/call params must be a JSON object",
        ));
    };
    let Some(name) = params_map.get("name").and_then(Value::as_str) else {
        return Err(RpcError::invalid_params(
            "tools/call requires string 'name'",
        ));
    };
    let args_map = match params_map.get("arguments") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => {
            return Err(RpcError::invalid_params(
                "tools/call 'arguments' must be a JSON object",
            ));
        }
    };

    let inv = build_tool_invocation(name, args_map, locator_args, state.client_name.as_deref())?;
    let output = run_epochfs_command(epochfs_bin, &inv.args, timeout);
    Ok(format_tool_result(
        output,
        inv.allowed_exit_codes,
        state.protocol_version >= "2025-06-18",
    ))
}

fn non_empty_env(var: &str) -> Result<Option<ArgStr>, RpcError> {
    let Some(os_val) = std::env::var_os(var) else {
        return Ok(None);
    };
    let s = os_val
        .to_str()
        .ok_or_else(|| RpcError::invalid_params(format!("env '{var}' must be valid UTF-8")))?;
    if s.trim().is_empty() {
        return Ok(None);
    }
    check_raw_str(s, true, true)
        .map_err(|msg| RpcError::invalid_params(format!("env '{var}' {msg}")))?;
    Ok(Some(CheckedStr(s.to_string())))
}

fn take_opt_locator(args: &mut Map<String, Value>, key: &str) -> Result<Option<ArgStr>, RpcError> {
    match args.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => serde_json::from_value(v)
            .map(Some)
            .map_err(|e| RpcError::invalid_params(format!("parameter '{key}': {e}"))),
    }
}

fn resolve_locator(
    raw_args: &mut Map<String, Value>,
    startup_locator: &[OsString],
) -> Result<Vec<OsString>, RpcError> {
    let call_ws = take_opt_locator(raw_args, "workspace")?;
    let call_mnt = take_opt_locator(raw_args, "mount")?;
    if call_ws.is_some() && call_mnt.is_some() {
        return Err(RpcError::invalid_params(
            "cannot specify both 'workspace' and 'mount'",
        ));
    }
    if !startup_locator.is_empty() {
        if call_ws.is_some() || call_mnt.is_some() {
            return Err(RpcError::invalid_params(
                "cannot override 'workspace' or 'mount' when server locator is pinned",
            ));
        }
        return Ok(startup_locator.to_vec());
    }
    if let Some(ws) = call_ws {
        return Ok(vec![OsString::from("--workspace"), OsString::from(ws.0)]);
    }
    if let Some(mnt) = call_mnt {
        return Ok(vec![OsString::from("--mount"), OsString::from(mnt.0)]);
    }
    for (var, flag) in [
        ("EPOCHFS_MOUNT", "--mount"),
        ("EPOCHFS_STATE_DIR", "--state-dir"),
        ("EPOCHFS_WORKSPACE", "--workspace"),
        ("EPOCHFS_LOWER", "--lower"),
    ] {
        if let Some(val) = non_empty_env(var)? {
            return Ok(vec![OsString::from(flag), OsString::from(val.0)]);
        }
    }
    Ok(Vec::new())
}

fn sanitize_client_actor(client_name: &str) -> Option<ArgStr> {
    let raw = client_name
        .trim()
        .strip_prefix("agent:")
        .unwrap_or(client_name.trim());
    let mut slug = String::with_capacity(raw.len().min(64));
    let mut prev_sep = true;
    for ch in raw.chars() {
        if slug.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_sep = false;
        } else if matches!(ch, '.' | '_' | '-') && !prev_sep {
            slug.push(ch);
            prev_sep = ch == '-';
        } else if !prev_sep {
            slug.push('-');
            prev_sep = true;
        }
    }
    let trimmed = slug.trim_matches(['-', '_', '.']);
    (!trimmed.is_empty()).then(|| CheckedStr(format!("agent:{trimmed}")))
}

fn resolve_required_session(explicit: Option<ArgStr>) -> Result<ArgStr, RpcError> {
    match explicit {
        Some(s) => Ok(s),
        None => non_empty_env("EPOCHFS_SESSION")?.ok_or_else(|| {
            RpcError::invalid_params(
                "missing required parameter 'session' (and EPOCHFS_SESSION is not set)",
            )
        }),
    }
}

fn validate_enum(
    label: &str,
    raw: &str,
    strip_seps: bool,
    allowed: &[&str],
) -> Result<(), RpcError> {
    let norm: String = raw
        .trim()
        .chars()
        .filter(|c| !strip_seps || !matches!(c, '-' | '_'))
        .flat_map(char::to_lowercase)
        .collect();
    allowed
        .contains(&norm.as_str())
        .then_some(())
        .ok_or_else(|| RpcError::invalid_params(format!("invalid {label} '{raw}'")))
}

fn build_tool_invocation(
    name: &str,
    mut raw_args: Map<String, Value>,
    startup_locator: &[OsString],
    client_name: Option<&str>,
) -> Result<ToolInvocation, RpcError> {
    let loc = resolve_locator(&mut raw_args, startup_locator)?;
    let call: ToolCall = serde_json::from_value(json!({ "name": name, "arguments": raw_args }))
        .map_err(|err| RpcError::invalid_params(format!("invalid parameters: {err}")))?;

    match call {
        ToolCall::WorkspaceStatus {} => CmdBuilder::new(&["status"], &loc)
            .arg("--json")
            .finish(OK_ONLY),
        ToolCall::WorkspaceBranches {} => CmdBuilder::new(&["branches"], &loc)
            .arg("--json")
            .finish(OK_ONLY),
        ToolCall::WorkspaceStats { branch } => CmdBuilder::new(&["stats"], &loc)
            .opt("--branch", branch.as_ref())
            .arg("--json")
            .finish(OK_ONLY),
        ToolCall::WorkspaceHistory {
            branch,
            path,
            actor,
            session,
            op,
            since_seq,
            until_seq,
            limit,
        } => {
            let limit = limit.map_or(DEFAULT_HISTORY_LIMIT, NonZeroU64::get);
            CmdBuilder::new(&["history"], &loc)
                .opt("--branch", branch.as_ref())
                .opt("--path", path.as_ref())
                .opt("--actor", actor.as_ref())
                .opt("--session", session.as_ref())
                .opt("--op", op.as_ref())
                .opt_u64("--since-seq", since_seq)
                .opt_u64("--until-seq", until_seq)
                .flag("--limit", &limit.to_string())
                .arg("--json")
                .finish(OK_ONLY)
        }
        ToolCall::WorkspaceDiff {
            from,
            to,
            path,
            branch,
        } => CmdBuilder::new(&["diff"], &loc)
            .opt("--branch", branch.as_ref())
            .opt("--path-literal", path.as_ref())
            .arg("--json")
            .arg(&from)
            .opt_arg(to.as_ref())
            .finish(OK_ONLY),
        ToolCall::WorkspaceCheckpoint { name, note, branch } => {
            CmdBuilder::new(&["checkpoint", "create"], &loc)
                .opt("--branch", branch.as_ref())
                .opt("--note", note.as_ref())
                .arg("--json")
                .arg(&name)
                .finish(OK_ONLY)
        }
        ToolCall::WorkspaceReadset { session, branch } => {
            let session = match session {
                Some(s) => Some(s),
                None => non_empty_env("EPOCHFS_SESSION")?,
            };
            CmdBuilder::new(&["readset", "show"], &loc)
                .opt("--branch", branch.as_ref())
                .opt("--session", session.as_ref())
                .arg("--json")
                .finish(OK_ONLY)
        }
        ToolCall::ClaimRegister {
            session,
            actor,
            branch,
            kind,
            summary,
            paths,
        } => {
            validate_enum(
                "claim kind",
                &kind,
                true,
                &["summary", "riskanalysis", "testresult", "codereview"],
            )?;
            if paths.as_ref().is_some_and(Vec::is_empty) {
                return Err(RpcError::invalid_params(
                    "parameter 'paths' must contain at least one path",
                ));
            }
            let session = resolve_required_session(session)?;
            let actor = match actor {
                Some(act) => Some(act),
                None => match non_empty_env("EPOCHFS_ACTOR")? {
                    Some(env_act) => Some(env_act),
                    None => client_name.and_then(sanitize_client_actor),
                },
            };
            let mut cmd = CmdBuilder::new(&["claim", "add"], &loc)
                .opt("--branch", branch.as_ref())
                .flag("--session", &session)
                .opt("--actor", actor.as_ref())
                .flag("--kind", &kind)
                .flag("--summary", &summary)
                .arg("--json");
            if let Some(paths) = paths {
                for p in &paths {
                    cmd = cmd.flag("--path-literal", p);
                }
            }
            cmd.finish(OK_ONLY)
        }
        ToolCall::ClaimList {
            branch,
            session,
            status,
        } => {
            if let Some(ref st) = status {
                validate_enum("claim status", st, false, &["fresh", "stale"])?;
            }
            CmdBuilder::new(&["claim", "list"], &loc)
                .opt("--branch", branch.as_ref())
                .opt("--session", session.as_ref())
                .opt("--status", status.as_ref())
                .arg("--json")
                .finish(OK_ONLY)
        }
        ToolCall::ClaimCheck {
            claim_id,
            session,
            branch,
        } => CmdBuilder::new(&["claim", "verify"], &loc)
            .opt("--branch", branch.as_ref())
            .opt("--session", session.as_ref())
            .arg("--json")
            .opt_arg(claim_id.as_ref())
            .finish(OK_OR_STALE),
        ToolCall::HandoffExport {
            session,
            bundle_path,
            checkpoint,
            branch,
        } => {
            let session = resolve_required_session(session)?;
            CmdBuilder::new(&["handoff", "export"], &loc)
                .opt("--branch", branch.as_ref())
                .flag("--session", &session)
                .opt("--checkpoint", checkpoint.as_ref())
                .flag("--out", &bundle_path)
                .arg("--json")
                .finish(OK_ONLY)
        }
        ToolCall::HandoffVerify {
            bundle_path,
            branch,
        } => CmdBuilder::new(&["handoff", "verify"], &loc)
            .opt("--branch", branch.as_ref())
            .arg("--json")
            .arg(&bundle_path)
            .finish(OK_OR_STALE),
        ToolCall::ConflictsList {
            branch,
            status,
            path,
        } => {
            if let Some(ref st) = status {
                validate_enum("conflict status", st, false, &["open", "resolved", "all"])?;
            }
            CmdBuilder::new(&["conflicts", "list"], &loc)
                .opt("--branch", branch.as_ref())
                .opt("--status", status.as_ref())
                .opt("--path", path.as_ref())
                .arg("--json")
                .finish(OK_ONLY)
        }
        ToolCall::ConflictsResolve {
            target,
            keep,
            branch,
            force,
        } => {
            validate_enum(
                "keep strategy",
                &keep,
                false,
                &[
                    "curr",
                    "theirs",
                    "latest",
                    "head",
                    "prev",
                    "ours",
                    "sidecar",
                    "displaced",
                    "base",
                ],
            )?;
            CmdBuilder::new(&["conflicts", "resolve"], &loc)
                .opt("--branch", branch.as_ref())
                .arg(&target)
                .flag("--keep", &keep)
                .switch("--force", force == Some(true))
                .arg("--json")
                .finish(OK_ONLY)
        }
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
                    return Err(ExecError::Timeout(timeout));
                }
                thread::sleep(
                    Duration::from_millis(poll_ms).min(deadline.saturating_duration_since(now)),
                );
                poll_ms = (poll_ms * 2).min(25);
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(ExecError::Wait(err));
            }
        }
    };

    Ok(CommandOutput {
        exit_code: status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&stdout_handle.join().unwrap_or_default()).into_owned(),
        stderr: String::from_utf8_lossy(&stderr_handle.join().unwrap_or_default()).into_owned(),
    })
}

fn merge_exit_code_and_notices(parsed: Value, exit_code: i32, stderr: &str) -> Value {
    let mut obj = match parsed {
        Value::Object(mut map) => {
            map.insert("exit_code".to_string(), json!(exit_code));
            map
        }
        other => {
            let mut map = Map::new();
            map.insert("data".to_string(), other);
            map.insert("exit_code".to_string(), json!(exit_code));
            map
        }
    };
    if !stderr.is_empty() {
        let notices: Vec<&str> = stderr
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if !notices.is_empty() {
            obj.insert("notices".to_string(), json!(notices));
        }
    }
    Value::Object(obj)
}

fn build_tool_response(
    text: impl Into<String>,
    structured: Value,
    is_error: bool,
    include_structured: bool,
) -> Value {
    if include_structured {
        json!({ "content": [{ "type": "text", "text": text.into() }], "structuredContent": structured, "isError": is_error })
    } else {
        json!({ "content": [{ "type": "text", "text": text.into() }], "isError": is_error })
    }
}

fn format_tool_result(
    output: Result<CommandOutput, ExecError>,
    allowed_exit_codes: &[i32],
    include_structured: bool,
) -> Value {
    let out = match output {
        Ok(o) => o,
        Err(err) => {
            let (msg, payload) = match err {
                ExecError::Spawn(e) => (
                    format!("failed to execute epochfs: {e}"),
                    json!({ "error": format!("spawn failed: {e}") }),
                ),
                ExecError::Timeout(d) => (
                    format!("epochfs command timed out after {}s", d.as_secs()),
                    json!({ "error": "timeout", "timeout_secs": d.as_secs() }),
                ),
                ExecError::Wait(e) => (
                    format!("failed waiting for epochfs: {e}"),
                    json!({ "error": format!("wait failed: {e}") }),
                ),
            };
            return build_tool_response(msg, payload, true, include_structured);
        }
    };

    let (stdout, stderr) = (out.stdout.trim(), out.stderr.trim());
    if allowed_exit_codes.contains(&out.exit_code) {
        match serde_json::from_str::<Value>(stdout) {
            Ok(parsed) => build_tool_response(
                stdout,
                merge_exit_code_and_notices(parsed, out.exit_code, stderr),
                false,
                include_structured,
            ),
            Err(err) => build_tool_response(
                format!(
                    "epochfs returned invalid JSON (exit {}): {err}",
                    out.exit_code
                ),
                json!({ "error": format!("invalid json: {err}"), "exit_code": out.exit_code, "stdout": stdout, "stderr": stderr }),
                true,
                include_structured,
            ),
        }
    } else {
        let msg = if !stderr.is_empty() {
            stderr.to_string()
        } else if !stdout.is_empty() {
            stdout.to_string()
        } else {
            format!("epochfs exited with code {}", out.exit_code)
        };
        let structured = serde_json::from_str::<Value>(stdout).map_or_else(
            |_| json!({ "error": msg, "exit_code": out.exit_code, "stderr": stderr }),
            |parsed| merge_exit_code_and_notices(parsed, out.exit_code, ""),
        );
        build_tool_response(msg, structured, true, include_structured)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn cross_platform_stdio_protocol_initialize_ping_tools_list_and_locator() {
        let input = concat!(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"win-test","version":"1"}}}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":4,"method":"unknown/method"}"#,
            "\n"
        );
        let mut out = Vec::new();
        serve_stdio_with_io(
            Cursor::new(input.as_bytes()),
            &mut out,
            PathBuf::from("epochfs"),
            build_locator_args(None, Some(Path::new("state")), None, None),
            Duration::from_secs(5),
        )
        .unwrap();

        let lines: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0]["result"]["protocolVersion"], "2025-11-25");
        assert_eq!(lines[1]["result"], json!({}));
        assert_eq!(lines[2]["result"]["tools"].as_array().unwrap().len(), 14);
        assert_eq!(lines[3]["error"]["code"], METHOD_NOT_FOUND);
    }
}
