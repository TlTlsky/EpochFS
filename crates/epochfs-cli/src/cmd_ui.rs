//! Embedded zero-dependency HTTP/1.1 Chinese Web Workbench (`epochfs ui`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read, Write};
use std::net::{IpAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::Args;
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::concurrency::resolve_conflict_with_journal;
use epochfs_core::model::{
    BranchId, ConflictKeepStrategy, ConflictRecord, ConflictStatus, ConflictStatusFilter,
    ContentHash, EpochError, EvidenceSource, FileKind, FileState, OpKind, RelPath, Seq, SessionId,
    TreeItemSnapshot, TrustLevel, WorkspaceEvent,
};
use epochfs_core::readset::{
    ClaimFilter, ClaimKind, ClaimStatus, StaleCause, StaleReason, add_later_stale_reasons,
    evaluate_claims_read_only, readset_status,
};
use epochfs_core::runtime::{ActiveViewInfo, DaemonRequest, DaemonResponse};
use epochfs_core::security_gc::redact::redact_str;
use epochfs_core::version::{
    CheckpointOptions, ContentAvailability, DiffChangeKind, FileDiff, HistoryFilterExt,
    MAX_SIDE_BY_SIDE_DIFF_BYTES, RestoreOptions, RevisionSpec, RevisionTarget, TreeEntry,
    collect_workspace_stats, compute_side_by_side_diff, content_availability,
    create_checkpoint_with_journal, diff_revisions, diff_revisions_side_by_side,
    read_cas_or_tombstone_ro, restore_with_journal, validate_checkpoint_name,
};
use epochfs_core::wal_meta::{FormatVersion, MetaDb};
use epochfs_core::workspace::WorkspaceMeta;
use serde_json::{Value, json};

use crate::cmd_fsck::execute_fsck_with_options;
use crate::cmd_history::parse_op_kind;
use crate::cmd_stats::{dedup_metrics, query_branch_lock_stats};
use crate::cmd_workspace::{
    BranchDaemonCall, OfflineUse, WorkspaceLocator, branch_work_dir, parse_rel_paths,
    resolve_workspace, run_branch_daemon_or_offline, try_flush_all_reachable_daemons,
    try_send_branch_daemon_request, validate_ws_name,
};

mod merge;
mod timeline;

const EMBEDDED_INDEX_HTML: &str = include_str!("../assets/ui/index.html");
const EMBEDDED_STYLES_CSS: &str = include_str!("../assets/ui/styles.css");
const EMBEDDED_APP_JS: &str = include_str!("../assets/ui/app.js");
const EMBEDDED_FAVICON_SVG: &str = "<svg viewBox=\"0 0 24 24\" width=\"24\" height=\"24\"><rect x=\"2\" y=\"2\" width=\"20\" height=\"20\" rx=\"5\" fill=\"#0f766e\"/><path d=\"M7 8h10M7 12h7M7 16h10\" stroke=\"#ffffff\" stroke-width=\"2.2\" stroke-linecap=\"round\"/></svg>";

const WORKER_THREADS: usize = 8;
const ACCEPT_QUEUE_CAPACITY: usize = 64;
const MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 1024 * 1024;
const SOCKET_READ_TIMEOUT: Duration = Duration::from_secs(5);
const SOCKET_WRITE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Args)]
pub struct UiArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    /// Default branch displayed in the Web UI (defaults to mounted branch or "main")
    #[arg(long)]
    pub branch: Option<String>,
    /// TCP port to listen on (pass 0 to bind an ephemeral free port)
    #[arg(long, default_value_t = 7878)]
    pub port: u16,
    /// Bind host address (defaults to loopback 127.0.0.1)
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    /// Serve index.html / styles.css / app.js directly from a local directory on each request
    #[arg(long, value_name = "DIR")]
    pub dev_assets: Option<PathBuf>,
    /// Shell command that must succeed on a private copy before a merge is committed. It cannot be
    /// chosen in the browser. Needs a loopback --host
    #[arg(long, value_name = "COMMAND")]
    pub merge_test: Option<String>,
    /// Seconds after which the merge test counts as failed
    #[arg(long, value_name = "SECS", default_value_t = crate::cmd_merge::DEFAULT_TEST_TIMEOUT_SECS)]
    pub merge_test_timeout: u64,
}

struct UiAppState {
    state_dir: PathBuf,
    meta: WorkspaceMeta,
    default_branch: String,
    csrf_token: String,
    dev_assets: Option<PathBuf>,
    /// `--host` exactly as configured, accepted as a `Host` name besides loopback names.
    bind_host: String,
    merges: merge::Merges,
    lines: timeline::LineCache,
}

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Debug)]
struct HttpResponse {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(status: u16, payload: &Value) -> Self {
        let body = serde_json::to_vec(payload)
            .unwrap_or_else(|_| b"{\"ok\":false,\"error\":\"json encode error\"}".to_vec());
        Self {
            status,
            content_type: "application/json; charset=utf-8",
            body,
        }
    }

    fn json_error(status: u16, message: impl Into<String>) -> Self {
        Self::json(
            status,
            &json!({
                "ok": false,
                "error": message.into(),
            }),
        )
    }

    fn text(status: u16, content_type: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            content_type,
            body: body.into(),
        }
    }

    fn empty(status: u16) -> Self {
        Self {
            status,
            content_type: "text/plain; charset=utf-8",
            body: Vec::new(),
        }
    }
}

pub fn run_ui(args: UiArgs) -> Result<()> {
    let ws = resolve_workspace(&args.locator)?;
    let default_branch = ws.target_branch(args.branch.clone())?;

    let dev_assets = match args.dev_assets {
        Some(dir) => {
            let meta = fs::metadata(&dir)
                .with_context(|| format!("invalid --dev-assets directory '{}'", dir.display()))?;
            if !meta.is_dir() {
                bail!("--dev-assets '{}' must be a directory", dir.display());
            }
            Some(dir)
        }
        None => None,
    };

    let listener = TcpListener::bind((args.host.as_str(), args.port)).with_context(|| {
        format!(
            "failed to bind EpochFS Web UI on '{}:{}'",
            args.host, args.port
        )
    })?;
    let local_addr = listener
        .local_addr()
        .context("failed to query bound local socket address")?;

    if args.merge_test.is_some() && !local_addr.ip().is_loopback() {
        // Whoever reaches the port could otherwise run code of any branch on this machine.
        bail!("--merge-test is only allowed when the workbench listens on a loopback address");
    }
    if !local_addr.ip().is_loopback() {
        localized!(
            eprintln,
            "warning: binding EpochFS Web UI to non-loopback address {local_addr} exposes workspace metadata over the network; keep it on 127.0.0.1 unless strictly intended.",
            "安全警告：当前将 EpochFS 图形工作台绑定到非环回地址 {local_addr}，工作区状态将暴露到局域网/公网；建议仅绑定本机 127.0.0.1。"
        );
    }

    let csrf_token = generate_csrf_token();
    let app = Arc::new(UiAppState {
        state_dir: ws.state_dir,
        meta: ws.meta,
        default_branch: default_branch.clone(),
        csrf_token,
        dev_assets,
        bind_host: args.host,
        merges: merge::Merges::new(args.merge_test, args.merge_test_timeout),
        lines: timeline::LineCache::default(),
    });

    localized!(
        println,
        "EpochFS Web Workbench listening on http://{local_addr} (workspace: {}, branch: {default_branch})",
        "EpochFS 图形工作台已启动：http://{local_addr}（工作区：{}，分支：{default_branch}）",
        app.meta.ws_id
    );
    let _ = io::stdout().flush();

    let (tx, rx) = mpsc::sync_channel::<TcpStream>(ACCEPT_QUEUE_CAPACITY);
    let shared_rx: Arc<Mutex<Receiver<TcpStream>>> = Arc::new(Mutex::new(rx));

    for idx in 0..WORKER_THREADS {
        let rx_clone = Arc::clone(&shared_rx);
        let app_clone = Arc::clone(&app);
        thread::Builder::new()
            .name(format!("epochfs-ui-w{idx}"))
            .spawn(move || worker_loop(rx_clone, app_clone))
            .context("failed to spawn EpochFS UI worker thread")?;
    }

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                if tx.send(stream).is_err() {
                    break;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                localized!(
                    eprintln,
                    "warning: UI accept error: {err}",
                    "警告：UI 连接接收异常：{err}"
                );
            }
        }
    }
    Ok(())
}

fn worker_loop(rx: Arc<Mutex<Receiver<TcpStream>>>, app: Arc<UiAppState>) {
    loop {
        let stream = {
            let Ok(guard) = rx.lock() else {
                break;
            };
            match guard.recv() {
                Ok(s) => s,
                Err(_) => break,
            }
        };
        let _ = handle_connection(stream, &app);
    }
}

fn handle_connection(mut stream: TcpStream, app: &Arc<UiAppState>) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(SOCKET_READ_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SOCKET_WRITE_TIMEOUT));

    let local_ip = stream.local_addr().ok().map(|addr| addr.ip());

    let resp = match read_http_request(&mut stream) {
        Ok(Some(req)) => {
            let is_head = req.method == "HEAD";
            let mut r = dispatch_request(&req, app, local_ip);
            if is_head {
                r.body.clear();
            }
            r
        }
        Ok(None) => return Ok(()),
        Err(resp) => resp,
    };

    write_http_response(&mut stream, &resp)
}

fn read_http_request(
    stream: &mut TcpStream,
) -> std::result::Result<Option<HttpRequest>, HttpResponse> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end;

    loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                if buf.is_empty() {
                    return Ok(None);
                }
                return Err(HttpResponse::json_error(400, "不完整的 HTTP 请求头"));
            }
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = find_header_terminator(&buf) {
                    header_end = pos;
                    break;
                }
                if buf.len() > MAX_HTTP_HEADER_BYTES {
                    return Err(HttpResponse::json_error(431, "HTTP 请求头超出大小上限"));
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                if buf.is_empty() {
                    return Ok(None);
                }
                return Err(HttpResponse::json_error(408, "读取 HTTP 请求超时"));
            }
            Err(_) => return Ok(None),
        }
    }

    parse_http_request_from_buffer(buf, header_end, stream)
}

fn parse_http_request_from_buffer<R: Read>(
    mut buf: Vec<u8>,
    header_end: usize,
    reader: &mut R,
) -> std::result::Result<Option<HttpRequest>, HttpResponse> {
    let header_str = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| HttpResponse::json_error(400, "HTTP 请求头不是合法 UTF-8"))?;
    let mut lines = header_str.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| HttpResponse::json_error(400, "缺少 HTTP 请求起始行"))?;
    let mut parts = req_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| HttpResponse::json_error(400, "缺少 HTTP 方法"))?
        .to_ascii_uppercase();
    let raw_target = parts
        .next()
        .ok_or_else(|| HttpResponse::json_error(400, "缺少请求 URL 路径"))?;
    let version = parts
        .next()
        .ok_or_else(|| HttpResponse::json_error(400, "缺少 HTTP 协议版本"))?;
    if !version.starts_with("HTTP/1.") {
        return Err(HttpResponse::json_error(505, "仅支持 HTTP/1.1 或 HTTP/1.0"));
    }

    let mut headers = BTreeMap::new();
    let mut seen_content_length: Option<usize> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(HttpResponse::json_error(400, "格式错误的 HTTP 请求头字段"));
        };
        let key = name.trim().to_ascii_lowercase();
        let val = value.trim();
        if key == "transfer-encoding" {
            return Err(HttpResponse::json_error(
                400,
                "不支持 Transfer-Encoding 请求头",
            ));
        }
        if key == "host" && headers.contains_key("host") {
            return Err(HttpResponse::json_error(400, "重复的 Host 请求头"));
        }
        if key == "content-length" {
            if val.is_empty() {
                return Err(HttpResponse::json_error(400, "非法的 Content-Length"));
            }
            for part in val.split(',') {
                let p = part.trim();
                if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(HttpResponse::json_error(400, "非法的 Content-Length"));
                }
                let parsed = p
                    .parse::<usize>()
                    .map_err(|_| HttpResponse::json_error(400, "非法的 Content-Length"))?;
                if let Some(prev) = seen_content_length {
                    if prev != parsed {
                        return Err(HttpResponse::json_error(
                            400,
                            "重复且不一致的 Content-Length 请求头",
                        ));
                    }
                } else {
                    seen_content_length = Some(parsed);
                }
            }
        }
        headers.insert(key, val.to_string());
    }

    let content_length = seen_content_length.unwrap_or(0);
    if content_length > MAX_HTTP_BODY_BYTES {
        return Err(HttpResponse::json_error(413, "请求体超出 1 MiB 大小限制"));
    }

    let (raw_path, raw_query) = match raw_target.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (raw_target, None),
    };
    let path = percent_decode_path(raw_path)
        .map_err(|_| HttpResponse::json_error(400, "请求路径包含非法百分号编码"))?;
    let query = raw_query.map(parse_query_string).unwrap_or_default();

    let body_start = header_end + 4;
    let already_read = buf.len().saturating_sub(body_start);
    let mut body = Vec::with_capacity(content_length);
    if already_read > 0 {
        let take = already_read.min(content_length);
        body.extend_from_slice(&buf[body_start..body_start + take]);
    }
    buf.clear();

    while body.len() < content_length {
        let mut rest = vec![0u8; (content_length - body.len()).min(8192)];
        match reader.read(&mut rest) {
            Ok(0) => return Err(HttpResponse::json_error(400, "HTTP 请求体意外提前结束")),
            Ok(n) => body.extend_from_slice(&rest[..n]),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(HttpResponse::json_error(408, "读取 HTTP 请求体超时")),
        }
    }

    Ok(Some(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    }))
}

fn find_header_terminator(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn write_http_response(stream: &mut TcpStream, resp: &HttpResponse) -> io::Result<()> {
    let reason = match resp.status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        505 => "HTTP Version Not Supported",
        _ => "Response",
    };

    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n",
        resp.status,
        reason,
        resp.content_type,
        resp.body.len()
    );
    stream.write_all(header.as_bytes())?;
    if !resp.body.is_empty() {
        stream.write_all(&resp.body)?;
    }
    stream.flush()
}

fn percent_decode_inner(input: &str, plus_as_space: bool) -> std::result::Result<String, ()> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'+' if plus_as_space => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(());
                }
                let hi = hex_nibble(bytes[i + 1]).ok_or(())?;
                let lo = hex_nibble(bytes[i + 2]).ok_or(())?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

fn percent_decode_path(input: &str) -> std::result::Result<String, ()> {
    percent_decode_inner(input, false)
}

fn percent_decode_query(input: &str) -> std::result::Result<String, ()> {
    percent_decode_inner(input, true)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_query_string(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        if let (Ok(dk), Ok(dv)) = (percent_decode_query(k), percent_decode_query(v)) {
            map.insert(dk, dv);
        }
    }
    map
}

fn generate_csrf_token() -> String {
    let mut random_bytes = [0u8; 32];
    let filled = epochfs_core::attribution::fill_os_random_bytes(&mut random_bytes);
    if !filled {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u128, |d| d.as_nanos());
        let seed = format!(
            "epochfs-ui-csrf:{}:{}:{:p}",
            std::process::id(),
            nanos,
            &random_bytes
        );
        let digest = ContentHash::of(seed.as_bytes());
        return digest.to_hex();
    }
    let mut hex = String::with_capacity(64);
    for b in random_bytes {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn escape_html_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// Extracts the host part of a `Host` header (`name`, `name:port`, `[v6]` or `[v6]:port`).
fn host_without_port(authority: &str) -> Option<&str> {
    let (host, port) = match authority.strip_prefix('[') {
        Some(rest) => {
            let (host, tail) = rest.split_once(']')?;
            (
                host,
                if tail.is_empty() {
                    None
                } else {
                    Some(tail.strip_prefix(':')?)
                },
            )
        }
        None => match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        },
    };
    let port_ok = port.is_none_or(|p| p.parse::<u16>().is_ok());
    (port_ok && !host.is_empty()).then_some(host)
}

/// Whether `authority` names this server: a loopback name, the address the connection actually
/// arrived on, or the configured `--host`.
///
/// A page that rebinds its own domain to 127.0.0.1 still sends that domain as `Host`, so it is
/// refused. The port is deliberately not compared: port forwarding changes it, rebinding does not
/// depend on it.
fn is_own_host(authority: &str, bind_host: &str, local_ip: Option<IpAddr>) -> bool {
    let Some(host) = host_without_port(authority) else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case(bind_host) {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(|ip| {
        let ip = ip.to_canonical();
        ip.is_loopback() || local_ip.is_some_and(|local| local.to_canonical() == ip)
    })
}

/// Refuses requests addressed to a foreign `Host` (DNS rebinding) and cross-origin `POST`s.
/// Returns the response to send when the request is refused.
fn reject_foreign_request(
    req: &HttpRequest,
    bind_host: &str,
    local_ip: Option<IpAddr>,
) -> Option<HttpResponse> {
    let Some(host) = req.headers.get("host") else {
        return Some(HttpResponse::json_error(400, "缺少 Host 请求头"));
    };
    if !is_own_host(host, bind_host, local_ip) {
        return Some(HttpResponse::json_error(
            403,
            "Host 不是本工作台的地址，已拒绝访问；请使用启动时显示的地址或 localhost 打开",
        ));
    }
    if req.method == "POST"
        && let Some(origin) = req.headers.get("origin")
    {
        let same_origin = origin
            .split_once("://")
            .is_some_and(|(_, authority)| authority.eq_ignore_ascii_case(host));
        if !same_origin {
            return Some(HttpResponse::json_error(
                403,
                "请求来自其他网站（Origin 与 Host 不一致），已拦截修改操作",
            ));
        }
    }
    None
}

fn dispatch_request(
    req: &HttpRequest,
    app: &Arc<UiAppState>,
    local_ip: Option<IpAddr>,
) -> HttpResponse {
    if let Some(refused) = reject_foreign_request(req, &app.bind_host, local_ip) {
        return refused;
    }
    let method = req.method.as_str();
    if !matches!(method, "GET" | "HEAD" | "POST") {
        return HttpResponse::json_error(405, format!("不支持的 HTTP 方法：{method}"));
    }

    if req.path.starts_with("/api/") {
        if method == "POST" {
            let provided = req
                .headers
                .get("x-epochfs-ui-token")
                .map(String::as_str)
                .unwrap_or("");
            if !constant_time_eq(provided.as_bytes(), app.csrf_token.as_bytes()) {
                return HttpResponse::json_error(
                    403,
                    "CSRF 安全令牌缺失或校验失败（X-EpochFS-UI-Token 无效），已拦截修改操作",
                );
            }
        }

        return match (method, req.path.as_str()) {
            ("GET" | "HEAD", "/api/overview") => wrap_api_result(api_overview(app, &req.query)),
            ("GET" | "HEAD", "/api/pulse") => wrap_api_result(timeline::api_pulse(app, &req.query)),
            ("GET" | "HEAD", "/api/timeline") => {
                wrap_api_result(timeline::api_timeline(app, &req.query))
            }
            ("GET" | "HEAD", "/api/timeline/summary") => {
                wrap_api_result(timeline::api_summary(app, &req.query))
            }
            ("GET" | "HEAD", "/api/line-stats") => {
                wrap_api_result(timeline::api_line_stats(app, &req.query))
            }
            ("GET" | "HEAD", "/api/history") => wrap_api_result(api_history(app, &req.query)),
            ("GET" | "HEAD", "/api/diff") => wrap_api_result(api_diff(app, &req.query)),
            ("GET" | "HEAD", "/api/claims") => wrap_api_result(api_claims(app, &req.query)),
            ("GET" | "HEAD", "/api/readsets") => wrap_api_result(api_readsets(app, &req.query)),
            ("GET" | "HEAD", "/api/conflicts") => wrap_api_result(api_conflicts(app, &req.query)),
            ("GET" | "HEAD", "/api/checkpoints") => {
                wrap_api_result(api_checkpoints_get(app, &req.query))
            }
            ("GET" | "HEAD", "/api/branches") => wrap_api_result(api_branches(app)),
            ("GET" | "HEAD", "/api/merge") => wrap_api_result(merge::api_merge_get(app)),
            ("POST", "/api/merge/preview") => {
                wrap_api_result(merge::api_merge_preview_post(app, &req.body))
            }
            ("POST", "/api/merge/execute") => {
                wrap_api_result(merge::api_merge_execute_post(app, &req.body))
            }
            ("POST", "/api/checkpoints") => wrap_api_result(api_checkpoints_post(app, &req.body)),
            ("POST", "/api/restore/preview") => {
                wrap_api_result(api_restore_preview_post(app, &req.body))
            }
            ("POST", "/api/restore") => wrap_api_result(api_restore_post(app, &req.body)),
            ("POST", "/api/conflicts/resolve") => {
                wrap_api_result(api_conflicts_resolve_post(app, &req.body))
            }
            ("POST", "/api/fsck") => wrap_api_result(api_fsck_post(app, &req.body)),
            _ => HttpResponse::json_error(404, format!("未找到 API 路由：{} {}", method, req.path)),
        };
    }

    if !matches!(method, "GET" | "HEAD") {
        return HttpResponse::json_error(405, "静态资源仅支持 GET 或 HEAD 请求");
    }

    serve_static_asset(app, &req.path)
}

fn serve_static_asset(app: &UiAppState, path: &str) -> HttpResponse {
    match path {
        "/" | "/index.html" => {
            let raw_html = match &app.dev_assets {
                Some(dir) => match fs::read_to_string(dir.join("index.html")) {
                    Ok(s) => s,
                    Err(e) => {
                        return HttpResponse::json_error(
                            500,
                            format!("读取 --dev-assets index.html 失败：{e}"),
                        );
                    }
                },
                None => EMBEDDED_INDEX_HTML.to_string(),
            };
            let rendered =
                inject_ui_bootstrap_html(&raw_html, &app.csrf_token, &app.default_branch);
            HttpResponse::text(200, "text/html; charset=utf-8", rendered.into_bytes())
        }
        "/styles.css" => {
            let css = match &app.dev_assets {
                Some(dir) => match fs::read(dir.join("styles.css")) {
                    Ok(b) => b,
                    Err(e) => {
                        return HttpResponse::json_error(
                            500,
                            format!("读取 --dev-assets styles.css 失败：{e}"),
                        );
                    }
                },
                None => EMBEDDED_STYLES_CSS.as_bytes().to_vec(),
            };
            HttpResponse::text(200, "text/css; charset=utf-8", css)
        }
        "/app.js" => {
            let js = match &app.dev_assets {
                Some(dir) => match fs::read(dir.join("app.js")) {
                    Ok(b) => b,
                    Err(e) => {
                        return HttpResponse::json_error(
                            500,
                            format!("读取 --dev-assets app.js 失败：{e}"),
                        );
                    }
                },
                None => EMBEDDED_APP_JS.as_bytes().to_vec(),
            };
            HttpResponse::text(200, "application/javascript; charset=utf-8", js)
        }
        "/favicon.svg" => HttpResponse::text(
            200,
            "image/svg+xml",
            EMBEDDED_FAVICON_SVG.as_bytes().to_vec(),
        ),
        "/favicon.ico" => HttpResponse::empty(204),
        _ => HttpResponse::json_error(404, format!("未找到页面资源：{path}")),
    }
}

fn inject_ui_bootstrap_html(raw_html: &str, csrf_token: &str, default_branch: &str) -> String {
    let esc_token = escape_html_attr(csrf_token);
    let esc_branch = escape_html_attr(default_branch);
    let mut html = raw_html
        .replace("{{EPOCHFS_UI_TOKEN}}", &esc_token)
        .replace("{{EPOCHFS_DEFAULT_BRANCH}}", &esc_branch);

    if !html.contains("epochfs-ui-token")
        && let Some(pos) = html.find("</head>")
    {
        let meta_tags = format!(
            "  <meta name=\"epochfs-ui-token\" content=\"{esc_token}\">\n  <meta name=\"epochfs-default-branch\" content=\"{esc_branch}\">\n"
        );
        html.insert_str(pos, &meta_tags);
    }
    html
}

#[derive(Debug)]
struct ApiError {
    status: u16,
    message: String,
    code: Option<&'static str>,
}

impl ApiError {
    fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: 400,
            message: msg.into(),
            code: None,
        }
    }

    fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: 404,
            message: msg.into(),
            code: None,
        }
    }

    fn from_anyhow(err: anyhow::Error) -> Self {
        classify_anyhow_error(err, false)
    }

    fn from_restore_anyhow(err: anyhow::Error) -> Self {
        classify_anyhow_error(err, true)
    }
}

fn classify_anyhow_error(err: anyhow::Error, is_restore: bool) -> ApiError {
    if let Some(epoch_err) = err.downcast_ref::<EpochError>() {
        return match epoch_err {
            EpochError::NotFound(m) => ApiError::not_found(m.clone()),
            EpochError::InvalidArgument(m) | EpochError::InvalidHash(m) => {
                ApiError::bad_request(m.clone())
            }
            EpochError::InvalidPath { path, reason } => {
                ApiError::bad_request(format!("非法路径 '{path}': {reason}"))
            }
            EpochError::Conflict(m) => format_conflict_api_error(m, is_restore),
            other => ApiError {
                status: 500,
                message: other.to_string(),
                code: None,
            },
        };
    }

    let raw = err.to_string();
    let lower = raw.to_ascii_lowercase();
    if lower.starts_with("conflict:")
        || lower.contains("writable handle")
        || lower.contains("already exists")
        || lower.contains("already resolved")
        || lower.contains("git lock")
    {
        return format_conflict_api_error(&raw, is_restore);
    }
    if lower.starts_with("not found:")
        || lower.contains("not found")
        || lower.contains("does not exist")
    {
        return ApiError::not_found(raw);
    }
    if lower.starts_with("invalid ")
        || lower.contains("cannot restore working tree to @work")
        || lower.contains("must not be empty")
        || lower.contains("unknown operation kind")
    {
        return ApiError::bad_request(raw);
    }

    ApiError {
        status: 500,
        message: raw,
        code: None,
    }
}

fn format_conflict_api_error(raw_msg: &str, is_restore: bool) -> ApiError {
    let lower = raw_msg.to_ascii_lowercase();
    if is_restore && (lower.contains("writable handle") || lower.contains("--force")) {
        return ApiError {
            status: 409,
            message: format!(
                "工作区存在未关闭的写入文件句柄，为防止并发写损坏已安全拦截恢复；请先关闭占用文件的进程，或勾选强制分离句柄（--force）后重试。（详情：{raw_msg}）"
            ),
            code: Some("ACTIVE_WRITABLE_HANDLES"),
        };
    }
    ApiError {
        status: 409,
        message: raw_msg.to_string(),
        code: Some("CONFLICT"),
    }
}

fn wrap_api_result(res: std::result::Result<Value, ApiError>) -> HttpResponse {
    match res {
        Ok(payload) => HttpResponse::json(200, &payload),
        Err(err) => {
            let mut body = json!({
                "ok": false,
                "error": err.message,
            });
            if let Some(code) = err.code
                && let Some(obj) = body.as_object_mut()
            {
                obj.insert("code".to_string(), Value::String(code.to_string()));
            }
            HttpResponse::json(err.status, &body)
        }
    }
}

/// A query parameter that is present and not blank.
fn param<'a>(query: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    query.get(name).map(|s| s.trim()).filter(|s| !s.is_empty())
}

fn resolve_query_branch(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<String, ApiError> {
    match query
        .get("branch")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        Some(b) => {
            validate_ws_name(b).map_err(|e| ApiError::bad_request(e.to_string()))?;
            Ok(b.to_string())
        }
        None => Ok(app.default_branch.clone()),
    }
}

fn resolve_json_branch(app: &UiAppState, body: &Value) -> std::result::Result<String, ApiError> {
    match body
        .get("branch")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(b) => {
            validate_ws_name(b).map_err(|e| ApiError::bad_request(e.to_string()))?;
            Ok(b.to_string())
        }
        None => Ok(app.default_branch.clone()),
    }
}

fn parse_json_body(raw: &[u8]) -> std::result::Result<Value, ApiError> {
    if raw.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(raw)
        .map_err(|e| ApiError::bad_request(format!("无效的 JSON 请求体：{e}")))
}

/// Lightweight online ReadSet barrier for high-frequency polling (`GET /api/overview` and
/// `GET /api/readsets`): sends a single `DaemonRequest::FlushReadSets` so buffered ReadSet v2
/// entries hit SQLite and `daemon_online` is determined in one round-trip, WITHOUT draining
/// `WriteCoalescer` or breaking active 200 ms write-coalescing windows.
fn flush_branch_readsets_online(state_dir: &Path, branch: &str) -> Result<bool> {
    match try_send_branch_daemon_request(state_dir, branch, &DaemonRequest::FlushReadSets)? {
        BranchDaemonCall::Responded(DaemonResponse::Flushed) => Ok(true),
        BranchDaemonCall::Unreachable => Ok(false),
        BranchDaemonCall::Responded(DaemonResponse::Error { message }) => {
            bail!("daemon FlushReadSets failed on branch '{branch}': {message}")
        }
        BranchDaemonCall::Responded(other) => {
            bail!("unexpected daemon response to FlushReadSets: {other:?}")
        }
    }
}

/// Full online barrier for endpoints that inspect committed write events (`GET /api/history`,
/// `GET /api/diff`, `GET /api/claims`, `GET /api/conflicts`, `GET /api/checkpoints`): sends a
/// single `DaemonRequest::Flush`, which drains both `WriteCoalescer` and `PendingReadSetBuffer`
/// inside the daemon without redundant `Ping` or `FlushReadSets` round-trips.
fn flush_branch_online_barriers(state_dir: &Path, branch: &str) -> Result<bool> {
    match try_send_branch_daemon_request(state_dir, branch, &DaemonRequest::Flush)? {
        BranchDaemonCall::Responded(DaemonResponse::Flushed) => Ok(true),
        BranchDaemonCall::Unreachable => Ok(false),
        BranchDaemonCall::Responded(DaemonResponse::Error { message }) => {
            bail!("daemon flush failed on branch '{branch}': {message}")
        }
        BranchDaemonCall::Responded(other) => {
            bail!("unexpected daemon response to Flush: {other:?}")
        }
    }
}

fn query_branch_views(state_dir: &Path, branch: &str) -> Vec<ActiveViewInfo> {
    match try_send_branch_daemon_request(state_dir, branch, &DaemonRequest::ListViews) {
        Ok(BranchDaemonCall::Responded(DaemonResponse::Views { views })) => views,
        _ => Vec::new(),
    }
}

fn open_meta_db_ro(state_dir: &Path) -> std::result::Result<MetaDb, ApiError> {
    MetaDb::open_read_only(state_dir.join("meta.db"))
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))
}

fn op_label_zh(op: OpKind) -> &'static str {
    match op {
        OpKind::Create => "新建文件",
        OpKind::Write => "修改写入",
        OpKind::Truncate => "截断文件",
        OpKind::Unlink => "删除文件",
        OpKind::Rename => "重命名/移动",
        OpKind::Mkdir => "新建目录",
        OpKind::Rmdir => "删除目录",
        OpKind::Symlink => "符号链接",
        OpKind::Chmod => "权限变更",
        OpKind::Read => "读取访问",
        OpKind::Checkpoint => "创建检查点",
        OpKind::Restore => "版本恢复/裁决",
        OpKind::Fork => "派生新分支",
        OpKind::GitTransition => "Git 状态演进",
        OpKind::BypassWrite => "旁路直通写入",
        OpKind::RecoverySync => "崩溃自愈同步",
        OpKind::Purge => "敏感路径清洗",
        OpKind::Merge => "合并分支",
    }
}

fn trust_label_zh(level: TrustLevel) -> &'static str {
    match level {
        TrustLevel::L3 => "L3 视图级强隔离",
        TrustLevel::L2 => "L2 进程谱系级",
        TrustLevel::L1 => "L1 尽力推断级",
    }
}

fn evidence_label_zh(ev: EvidenceSource) -> &'static str {
    match ev {
        EvidenceSource::MountView => "独立挂载视图",
        EvidenceSource::CgroupScope => "Cgroup 进程组",
        EvidenceSource::ProcLineage => "进程父子谱系",
        EvidenceSource::PidCache => "PID 短时缓存",
        EvidenceSource::SessionToken => "会话环境令牌",
        EvidenceSource::UntrackedUid => "系统用户 UID",
        EvidenceSource::OpenHandle => "已打开文件句柄",
    }
}

fn claim_kind_zh(kind: ClaimKind) -> &'static str {
    match kind {
        ClaimKind::TestResult => "测试结果",
        ClaimKind::Summary => "内容摘要",
        ClaimKind::RiskAnalysis => "风险分析",
        ClaimKind::CodeReview => "代码审查",
    }
}

fn stale_cause_zh(r: &StaleReason) -> String {
    let action_zh = match r.reason {
        StaleCause::Modified => "修改",
        StaleCause::Deleted => "删除",
        StaleCause::NotAFile => "变更为非普通文件",
    };
    if let Some(seq) = r.changed_at_seq {
        let session = r.changed_by_session.as_ref().map_or("-", SessionId::as_str);
        let actor = r.changed_by_actor.as_ref().map_or("-", |a| a.as_str());
        let tool = r.changed_by_tool.as_deref().unwrap_or("-");
        format!(
            "依赖文件 {} 已被会话 {}（主体 {}，工具 {}）在事件 #{} 中{}",
            r.path, session, actor, tool, seq, action_zh
        )
    } else {
        format!(
            "依赖文件 {} 当前内容与登记结论时的绑定哈希不一致（状态：{}）",
            r.path, action_zh
        )
    }
}

fn file_state_json(st: &FileState) -> Value {
    json!({
        "exists": st.exists,
        "kind": st.kind,
        "size": st.size,
        "mode": st.mode,
        "hash": st.content_hash.map(|h| h.to_hex()),
    })
}

fn snapshot_to_file_state(snap: Option<&TreeItemSnapshot>) -> FileState {
    match snap {
        Some(s) => FileState {
            exists: true,
            kind: Some(s.kind),
            size: s.size,
            mode: s.mode,
            content_hash: s.content_hash,
        },
        None => FileState::default(),
    }
}

// ---------------------------------------------------------------------------
// JSON API endpoints
// ---------------------------------------------------------------------------

fn api_overview(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    let daemon_online =
        flush_branch_readsets_online(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let views = if daemon_online {
        query_branch_views(&app.state_dir, &branch)
    } else {
        Vec::new()
    };
    let lock_stats = if daemon_online {
        query_branch_lock_stats(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?
    } else {
        None
    };

    let branch_id = BranchId::new(&branch);
    let work_dir =
        branch_work_dir(&app.state_dir, &app.meta, &branch).map_err(ApiError::from_anyhow)?;
    let ws_stats = collect_workspace_stats(&app.state_dir, &branch_id)
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
    let dedup = dedup_metrics(&app.state_dir, ws_stats.cas_physical_bytes)
        .map_err(ApiError::from_anyhow)?;

    let dedup_total_pct = dedup["dedup_saving_total_pct"].as_f64();
    let dedup_delta_pct = dedup["dedup_saving_delta_pct"].as_f64();
    let dedup_saving_pct = dedup_total_pct.or_else(|| {
        (ws_stats.cas_logical_bytes > 0).then(|| {
            ((1.0 - ws_stats.cas_physical_bytes as f64 / ws_stats.cas_logical_bytes as f64) * 100.0)
                .max(0.0)
        })
    });

    let (open_conflicts, stale_claims, total_claims, checkpoints_count) =
        match MetaDb::open_read_only(app.state_dir.join("meta.db")) {
            Ok(db) => {
                let open_cfl = db
                    .list_conflicts(Some(&branch_id), ConflictStatusFilter::Open, None)
                    .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?
                    .len();
                let claims = evaluate_claims_read_only(
                    &db,
                    &ClaimFilter {
                        branch_id: Some(branch_id.clone()),
                        ..Default::default()
                    },
                )
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
                let total_clm = claims.len();
                let stale_clm = claims
                    .iter()
                    .filter(|c| c.status == ClaimStatus::Stale)
                    .count();
                let cps = db
                    .list_checkpoints(Some(&branch_id))
                    .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?
                    .len();
                (open_cfl, stale_clm, total_clm, cps)
            }
            Err(EpochError::NotFound(_)) => (0, 0, 0, 0),
            Err(err) => return Err(ApiError::from_anyhow(anyhow::Error::from(err))),
        };

    let server_time_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u64, |d| d.as_millis() as u64);

    Ok(json!({
        "workspace_id": app.meta.ws_id,
        "lower_dir": app.meta.lower_dir,
        "work_dir": work_dir,
        "state_dir": app.state_dir,
        "branch": branch,
        "daemon_online": daemon_online,
        "server_time_ms": server_time_ms,
        "views": views,
        "stats": {
            "total_events": ws_stats.total_events,
            "write_events": ws_stats.write_events,
            "raw_write_ops": ws_stats.raw_write_ops,
            "coalescing_ratio": ws_stats.coalescing_ratio,
            "cas_objects": ws_stats.cas_objects,
            "cas_logical_bytes": ws_stats.cas_logical_bytes,
            "cas_physical_bytes": ws_stats.cas_physical_bytes,
            "dedup_saving_pct": dedup_saving_pct,
            "dedup_saving_total_pct": dedup_total_pct,
            "dedup_saving_delta_pct": dedup_delta_pct,
            "lock_acquire_count": lock_stats.map_or(0, |m| m.acquire_count),
            "lock_contended_count": lock_stats.map_or(0, |m| m.contended_count),
            "lock_wait_avg_us": lock_stats.map(|m| m.wait_avg_us),
            "lock_wait_max_us": lock_stats.map(|m| m.wait_max_us),
            "lock_wait_avg_ms": lock_stats.map(|m| m.wait_avg_ms),
            "lock_wait_max_ms": lock_stats.map(|m| m.wait_max_ms),
        },
        "open_conflicts": open_conflicts,
        "stale_claims": stale_claims,
        "total_claims": total_claims,
        "checkpoints_count": checkpoints_count,
    }))
}

#[derive(Default)]
struct HistoryPage {
    actors: BTreeSet<String>,
    sessions: BTreeSet<String>,
    events: Vec<WorkspaceEvent>,
}

fn read_history_page(
    db: &MetaDb,
    branch: &str,
    mut filter: HistoryFilterExt,
    before_seq: Option<Seq>,
    path_sub: Option<&str>,
) -> Result<HistoryPage> {
    // Keep the filter choices and every scan batch on one snapshot while the daemon appends.
    let snapshot = db.conn().unchecked_transaction()?;
    let mut page = HistoryPage::default();
    {
        // Choices cover the latest 2,000 events on the branch, independent of pagination
        // and search. Avoid decoding their tool details, states and potentially large deltas.
        let mut stmt = snapshot.prepare(
            "SELECT actor_id, session_id FROM events WHERE branch_id = ?1 ORDER BY seq DESC LIMIT 2000",
        )?;
        let mut rows = stmt.query([branch])?;
        while let Some(row) = rows.next()? {
            let actor = row.get_ref(0)?.as_str()?;
            let session = row.get_ref(1)?.as_str()?;
            if !page.actors.contains(actor) {
                page.actors.insert(actor.to_owned());
            }
            if !page.sessions.contains(session) {
                page.sessions.insert(session.to_owned());
            }
        }
    }

    filter.branch = Some(branch.to_owned());
    filter.until_seq = before_seq.and_then(|seq| seq.checked_sub(1));
    if before_seq != Some(0) {
        page.events = match path_sub {
            Some(needle) => search_history_paths(db, filter, needle)?,
            None => db.query_history_ext(&filter)?,
        };
    }
    snapshot.commit()?;
    Ok(page)
}

fn search_history_paths(
    db: &MetaDb,
    mut filter: HistoryFilterExt,
    needle: &str,
) -> Result<Vec<WorkspaceEvent>> {
    let limit = filter.limit;
    // The core's path filter matches exact paths. The UI accepts literal substrings, including
    // rename destinations and individual paths within whole-tree restores and merges.
    filter.limit = 256;
    let mut matches = Vec::with_capacity(limit);
    loop {
        let batch = db.query_history_ext(&filter)?;
        let exhausted = batch.len() < filter.limit;
        // Advance past the last candidate, even when none of the rows matched.
        filter.until_seq = batch.last().and_then(|ev| ev.seq.checked_sub(1));
        for ev in batch {
            if ev.rel_path.as_str().contains(needle)
                || ev
                    .dst_path
                    .as_ref()
                    .is_some_and(|d| d.as_str().contains(needle))
                || ev.meta.tree_deltas(ev.op).is_some_and(|deltas| {
                    deltas.iter().any(|d| d.rel_path.as_str().contains(needle))
                })
            {
                matches.push(ev);
                if matches.len() == limit {
                    return Ok(matches);
                }
            }
        }
        if exhausted || filter.until_seq.is_none() {
            return Ok(matches);
        }
    }
}

fn api_history(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    flush_branch_online_barriers(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;

    let actor_filter = query
        .get("actor")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let session_filter = query
        .get("session")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let path_sub = query
        .get("path")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let op_filter = match query.get("op").map(String::as_str).map(str::trim) {
        Some(raw) if !raw.is_empty() => Some(parse_op_kind(raw).map_err(ApiError::bad_request)?),
        _ => None,
    };
    let before_seq = match query.get("before_seq").map(String::as_str).map(str::trim) {
        Some(raw) if !raw.is_empty() => Some(
            raw.parse::<Seq>()
                .map_err(|_| ApiError::bad_request(format!("非法的 before_seq '{raw}'")))?,
        ),
        _ => None,
    };
    let limit = match query.get("limit").map(String::as_str).map(str::trim) {
        Some(raw) if !raw.is_empty() => raw
            .parse::<usize>()
            .map_err(|_| ApiError::bad_request(format!("非法的 limit '{raw}'")))?
            .clamp(1, 2000),
        _ => 100,
    };

    let HistoryPage {
        actors,
        sessions,
        events,
    } = read_history_page(
        &db,
        &branch,
        HistoryFilterExt {
            actor: actor_filter,
            session: session_filter,
            op: op_filter,
            limit,
            ..Default::default()
        },
        before_seq,
        path_sub.as_deref(),
    )
    .map_err(ApiError::from_anyhow)?;

    let mut events_json = Vec::with_capacity(events.len());
    for ev in events {
        let has_conflict = matches!(
            ev.meta.conflict_status,
            ConflictStatus::WriteWriteConflict { .. }
        );
        let audit_reason = ev.meta.audit_reason.as_deref().map(redact_str).or_else(|| {
            ev.meta
                .checkpoint
                .as_ref()
                .and_then(|c| c.note.as_deref())
                .map(redact_str)
        });

        let mut event = json!({
            "seq": ev.seq,
            "tx_id": ev.tx_id,
            "timestamp_ns": ev.timestamp_ns,
            "branch_id": ev.branch_id,
            "op": ev.op,
            "op_label_zh": op_label_zh(ev.op),
            "rel_path": ev.rel_path,
            "dst_path": ev.dst_path,
            "actor_id": ev.actor_id,
            "session_id": ev.session_id,
            "tool_name": ev.tool.tool_name,
            "exe_basename": ev.tool.exe_basename,
            "pid": ev.tool.pid,
            "ppid": ev.tool.ppid,
            "trust_level": ev.trust_level,
            "trust_label_zh": trust_label_zh(ev.trust_level),
            "evidence": ev.evidence,
            "evidence_label_zh": evidence_label_zh(ev.evidence),
            "coalesced_count": ev.meta.coalesced_count.max(1),
            "before_hash": ev.before_state.content_hash.map(|h| h.to_hex()),
            "after_hash": ev.after_state.content_hash.map(|h| h.to_hex()),
            "before_size": ev.before_state.size,
            "after_size": ev.after_state.size,
            "has_conflict": has_conflict,
            "conflict_status": ev.meta.conflict_status,
            "audit_reason": audit_reason,
        });
        if let Some(event) = event.as_object_mut() {
            timeline::add_details(event, &ev);
        }
        events_json.push(event);
    }

    Ok(json!({
        "branch": branch,
        "events": events_json,
        "actors": actors,
        "sessions": sessions,
    }))
}

fn api_diff(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    if let Some(raw_seq) = query
        .get("seq")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let seq = raw_seq
            .parse::<Seq>()
            .map_err(|_| ApiError::bad_request(format!("非法的事件序号 seq='{raw_seq}'")))?;
        flush_branch_online_barriers(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
        let db = open_meta_db_ro(&app.state_dir)?;
        let mut found = db
            .query_history_ext(&HistoryFilterExt {
                since_seq: Some(seq),
                until_seq: Some(seq),
                limit: 1,
                ..Default::default()
            })
            .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
        let Some(ev) = found.pop() else {
            return Err(ApiError::not_found(format!("未找到事件 #{seq}")));
        };

        let requested_path = query
            .get("path")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut restore_deltas = Vec::new();
        let (selected_path, before_state, after_state) = if let Some(deltas) =
            ev.meta.tree_deltas(ev.op)
            && !deltas.is_empty()
        {
            restore_deltas = deltas
                .iter()
                .map(|d| d.rel_path.as_str().to_string())
                .collect();
            let chosen = requested_path
                .and_then(|req_p| deltas.iter().find(|d| d.rel_path.as_str() == req_p))
                .unwrap_or(&deltas[0]);
            (
                chosen.rel_path.as_str().to_string(),
                snapshot_to_file_state(chosen.before.as_ref()),
                snapshot_to_file_state(chosen.after.as_ref()),
            )
        } else {
            let p = ev
                .dst_path
                .as_ref()
                .unwrap_or(&ev.rel_path)
                .as_str()
                .to_string();
            (p, ev.before_state.clone(), ev.after_state.clone())
        };

        let old_bytes = if before_state.exists && before_state.kind != Some(FileKind::Dir) {
            read_cas_or_tombstone_ro(&app.state_dir, &db, before_state.content_hash.as_ref())
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?
        } else {
            Vec::new()
        };
        let new_bytes = if after_state.exists && after_state.kind != Some(FileKind::Dir) {
            read_cas_or_tombstone_ro(&app.state_dir, &db, after_state.content_hash.as_ref())
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?
        } else {
            Vec::new()
        };

        let sbs = compute_side_by_side_diff(&old_bytes, &new_bytes);
        let audit_reason = ev.meta.audit_reason.as_deref().map(redact_str).or_else(|| {
            ev.meta
                .checkpoint
                .as_ref()
                .and_then(|c| c.note.as_deref())
                .map(redact_str)
        });

        return Ok(json!({
            "seq": ev.seq,
            "selected_path": selected_path,
            "restore_deltas": restore_deltas,
            "is_binary": sbs.is_binary,
            "truncated": sbs.truncated,
            "left_total_lines": sbs.left_total_lines,
            "right_total_lines": sbs.right_total_lines,
            "added_lines": sbs.added_lines,
            "deleted_lines": sbs.deleted_lines,
            "modified_lines": sbs.modified_lines,
            "before_meta": file_state_json(&before_state),
            "after_meta": file_state_json(&after_state),
            "attribution": {
                "seq": ev.seq,
                "timestamp_ns": ev.timestamp_ns,
                "op": ev.op,
                "op_label_zh": op_label_zh(ev.op),
                "rel_path": ev.rel_path,
                "dst_path": ev.dst_path,
                "pid": ev.tool.pid,
                "ppid": ev.tool.ppid,
                "actor_id": ev.actor_id,
                "session_id": ev.session_id,
                "tool_name": ev.tool.tool_name,
                "exe_basename": ev.tool.exe_basename,
                "trust_level": ev.trust_level,
                "trust_label_zh": trust_label_zh(ev.trust_level),
                "evidence": ev.evidence,
                "evidence_label_zh": evidence_label_zh(ev.evidence),
                "coalesced_count": ev.meta.coalesced_count.max(1),
                "audit_reason": audit_reason,
            },
            "rows": sbs.rows,
        }));
    }

    let Some(from_rev) = query
        .get("from")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(ApiError::bad_request(
            "请提供 ?seq=<事件序号> 或 ?from=<起始版本>&to=<目标版本>",
        ));
    };
    let to_rev = query
        .get("to")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("@work");

    let current_branch_id = BranchId::new(&branch);
    let from_spec =
        RevisionSpec::parse(from_rev).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let to_spec = RevisionSpec::parse(to_rev).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let b1 = from_spec
        .branch
        .as_ref()
        .unwrap_or(&current_branch_id)
        .as_str();
    let b2 = to_spec
        .branch
        .as_ref()
        .unwrap_or(&current_branch_id)
        .as_str();
    flush_branch_online_barriers(&app.state_dir, b1).map_err(ApiError::from_anyhow)?;
    if b2 != b1 {
        flush_branch_online_barriers(&app.state_dir, b2).map_err(ApiError::from_anyhow)?;
    }

    let selected_rel = match query
        .get("path")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(RelPath::new(raw).map_err(|e| ApiError::bad_request(e.to_string()))?),
        None => None,
    };

    let rev_diff = diff_revisions_side_by_side(
        &app.state_dir,
        &app.meta.lower_dir,
        &current_branch_id,
        from_rev,
        to_rev,
        selected_rel.as_ref(),
    )
    .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;

    let changed_files: Vec<String> = rev_diff
        .changed_files
        .iter()
        .map(|f| f.rel_path.as_str().to_string())
        .collect();

    Ok(json!({
        "from_rev": rev_diff.from_rev,
        "to_rev": rev_diff.to_rev,
        "selected_path": rev_diff.selected_path,
        "changed_files": changed_files,
        "files": rev_diff.changed_files,
        "is_binary": rev_diff.diff.is_binary,
        "truncated": rev_diff.diff.truncated,
        "left_total_lines": rev_diff.diff.left_total_lines,
        "right_total_lines": rev_diff.diff.right_total_lines,
        "added_lines": rev_diff.diff.added_lines,
        "deleted_lines": rev_diff.diff.deleted_lines,
        "modified_lines": rev_diff.diff.modified_lines,
        "before_meta": file_state_json(&rev_diff.before_state),
        "after_meta": file_state_json(&rev_diff.after_state),
        "attribution": Value::Null,
        "rows": rev_diff.diff.rows,
    }))
}

fn api_claims(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    flush_branch_online_barriers(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;

    let session_id = query
        .get("session")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(SessionId::new);
    let status = match query
        .get("status")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            Some(ClaimStatus::from_str(raw).map_err(|e| ApiError::bad_request(e.to_string()))?)
        }
        None => None,
    };

    let branch_id = BranchId::new(&branch);
    let mut claims = evaluate_claims_read_only(
        &db,
        &ClaimFilter {
            branch_id: Some(branch_id),
            session_id,
            ids: Vec::new(),
            status,
        },
    )
    .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;

    add_later_stale_reasons(&db, &mut claims)
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;

    let mut claims_json = Vec::with_capacity(claims.len());
    for c in claims {
        let mut deps_json = Vec::with_capacity(c.dependencies.len());
        for dep in &c.dependencies {
            let live = db
                .get_tree_entry(&c.branch_id, &dep.rel_path)
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
            let current_hash = live.as_ref().and_then(|te| te.content_hash);
            let is_stale = !live.as_ref().is_some_and(|te| {
                te.kind == FileKind::File && te.content_hash == Some(dep.bound_hash)
            });
            deps_json.push(json!({
                "rel_path": dep.rel_path,
                "bound_hash": dep.bound_hash.to_hex(),
                "bound_seq": dep.bound_seq,
                "current_hash": current_hash.map(|h| h.to_hex()),
                "is_stale": is_stale,
            }));
        }

        let reasons_json: Vec<Value> = c
            .stale_reasons
            .iter()
            .map(|r| {
                json!({
                    "path": r.path,
                    "reason": r.reason,
                    "culprit_seq": r.changed_at_seq,
                    "culprit_actor": r.changed_by_actor,
                    "culprit_session": r.changed_by_session,
                    "culprit_tool": r.changed_by_tool,
                    "op": r.op,
                    "bound_hash": r.bound_hash.to_hex(),
                    "current_hash": r.current_hash.map(|h| h.to_hex()),
                    "cause_zh": stale_cause_zh(r),
                })
            })
            .collect();
        let primary_reason = reasons_json.first().cloned().unwrap_or(Value::Null);
        let status_zh = match c.status {
            ClaimStatus::Fresh => "有效",
            ClaimStatus::Stale => "已过期",
        };

        claims_json.push(json!({
            "claim_id": c.display_id,
            "raw_claim_id": c.claim_id,
            "kind": c.kind,
            "kind_zh": claim_kind_zh(c.kind),
            "summary": c.summary,
            "status": c.status,
            "status_zh": status_zh,
            "session_id": c.session_id,
            "actor_id": c.actor_id,
            "branch_id": c.branch_id,
            "created_seq": c.created_seq,
            "created_ns": c.created_ns,
            "stale_seq": c.stale_seq,
            "deps": deps_json,
            "stale_reason": primary_reason,
            "stale_reasons": reasons_json,
        }));
    }

    Ok(json!({
        "branch": branch,
        "claims": claims_json,
    }))
}

fn api_readsets(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    flush_branch_readsets_online(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;

    let session_id = query
        .get("session")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(SessionId::new);
    let branch_id = BranchId::new(&branch);
    let entries = readset_status(&db, session_id.as_ref(), &branch_id, false)
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;

    Ok(json!({
        "branch": branch,
        "entries": entries,
    }))
}

fn truncate_inline_conflict_utf8(present: bool, bytes: &[u8], max_bytes: usize) -> Option<String> {
    if !present || bytes.contains(&0) {
        return None;
    }
    let full = std::str::from_utf8(bytes).ok()?;
    if full.len() <= max_bytes {
        return Some(full.to_owned());
    }
    let mut end = max_bytes;
    while end > 0 && !full.is_char_boundary(end) {
        end -= 1;
    }
    Some(full[..end].to_owned())
}

fn api_conflicts(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    flush_branch_online_barriers(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;

    let status_filter = match query
        .get("status")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            ConflictStatusFilter::from_str(raw).map_err(|e| ApiError::bad_request(e.to_string()))?
        }
        None => ConflictStatusFilter::All,
    };
    let conflict_id_filter = param(query, "conflict_id");
    let with_texts = param(query, "texts") != Some("0");

    let branch_id = BranchId::new(&branch);
    let work_dir =
        branch_work_dir(&app.state_dir, &app.meta, &branch).map_err(ApiError::from_anyhow)?;
    let records = db
        .list_conflicts(Some(&branch_id), status_filter, None)
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;

    let mut out = Vec::with_capacity(records.len());
    for rec in records {
        if let Some(wanted) = conflict_id_filter
            && rec.conflict_id != wanted
        {
            continue;
        }
        let sidecar_exists_on_disk = rec
            .sidecar_path
            .as_ref()
            .is_some_and(|sp| fs::symlink_metadata(work_dir.join(sp.as_str())).is_ok());

        let read = |hash: Option<&ContentHash>| {
            read_cas_or_tombstone_ro(&app.state_dir, &db, hash.filter(|_| with_texts))
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))
        };
        let base_bytes = read(rec.base_hash.as_ref())?;
        let prev_bytes = read(rec.prev_hash.as_ref())?;
        let curr_bytes = read(rec.curr_hash.as_ref())?;

        let sbs = compute_side_by_side_diff(&prev_bytes, &curr_bytes);
        let base_text = truncate_inline_conflict_utf8(
            with_texts && rec.base_hash.is_some(),
            &base_bytes,
            MAX_SIDE_BY_SIDE_DIFF_BYTES,
        );
        let prev_text = truncate_inline_conflict_utf8(
            with_texts && rec.prev_hash.is_some(),
            &prev_bytes,
            MAX_SIDE_BY_SIDE_DIFF_BYTES,
        );
        let curr_text = truncate_inline_conflict_utf8(
            with_texts && rec.curr_hash.is_some(),
            &curr_bytes,
            MAX_SIDE_BY_SIDE_DIFF_BYTES,
        );

        let is_open = rec.status == "Open";
        let state = conflict_state(&db, &rec)?;
        let (current_is, current_text) = match &state.current {
            None => ("deleted", None),
            Some(now) if now.content_hash == rec.curr_hash => ("curr", None),
            Some(now) if now.content_hash == rec.prev_hash => ("prev", None),
            Some(now) if now.content_hash == rec.base_hash => ("base", None),
            Some(now) => {
                let hash = now.content_hash.as_ref().filter(|_| is_open && with_texts);
                let text = truncate_inline_conflict_utf8(
                    hash.is_some(),
                    &read(hash)?,
                    MAX_SIDE_BY_SIDE_DIFF_BYTES,
                );
                ("other", text)
            }
        };
        let events = conflict_events(&db, &rec)?;

        out.push(json!({
            "conflict_id": rec.conflict_id,
            "branch_id": rec.branch_id,
            "event_seq": rec.event_seq,
            "rel_path": rec.rel_path,
            "status": rec.status,
            "prev_actor": rec.prev_actor,
            "prev_session": rec.prev_session,
            "curr_actor": rec.curr_actor,
            "curr_session": rec.curr_session,
            "base_hash": rec.base_hash.map(|h| h.to_hex()),
            "prev_hash": rec.prev_hash.map(|h| h.to_hex()),
            "curr_hash": rec.curr_hash.map(|h| h.to_hex()),
            "sidecar_path": rec.sidecar_path,
            "sidecar_exists_on_disk": sidecar_exists_on_disk,
            "created_ns": rec.created_ns,
            "resolved_seq": rec.resolved_seq,
            "resolved_strategy": rec.resolved_strategy,
            "resolved_ns": rec.resolved_ns,
            "is_binary": sbs.is_binary,
            "base_text": base_text,
            "prev_text": prev_text,
            "curr_text": curr_text,
            "sidecar_diff_rows": sbs.rows,
            // What the decision replaces. Only `curr` right after the conflict; later writes to the
            // file make it something else, and a decision discards them.
            "current_is": current_is,
            "current_hash": state.current.as_ref().and_then(|c| c.content_hash).map(|h| h.to_hex()),
            "current_text": current_text,
            "outcomes": is_open.then(|| conflict_outcomes(&rec, state.current.as_ref())),
            "preview_token": is_open.then_some(state.token),
            "events": events,
        }));
    }

    Ok(json!({
        "branch": branch,
        "conflicts": out,
    }))
}

struct ConflictState {
    /// The file in the branch now.
    current: Option<TreeItemSnapshot>,
    /// Digest of everything a decision depends on; see [`ensure_conflict_is_current`].
    token: String,
}

fn conflict_state(
    db: &MetaDb,
    rec: &ConflictRecord,
) -> std::result::Result<ConflictState, ApiError> {
    let entry = |path: &RelPath| {
        db.get_tree_entry(&rec.branch_id, path)
            .map(|entry| {
                entry.map(|e| TreeItemSnapshot {
                    kind: e.kind,
                    mode: e.mode,
                    size: e.size,
                    content_hash: e.content_hash,
                })
            })
            .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))
    };
    let current = entry(&rec.rel_path)?;
    let sidecar = match &rec.sidecar_path {
        Some(path) => entry(path)?,
        None => None,
    };
    let identity = json!(["conflict", rec, current, sidecar]);
    Ok(ConflictState {
        current,
        token: ContentHash::of(identity.to_string().as_bytes()).to_hex(),
    })
}

/// What each decision would do to the file.
fn conflict_outcomes(rec: &ConflictRecord, current: Option<&TreeItemSnapshot>) -> Value {
    let outcome = |hash: Option<ContentHash>, mode: Option<u32>, size: Option<u64>| {
        let deletes = hash.is_none() && mode.is_none() && size.is_none();
        let same = match current {
            None => deletes,
            Some(now) => {
                hash.is_some()
                    && now.content_hash == hash
                    && mode.is_none_or(|mode| mode == now.mode)
            }
        };
        json!({ "deletes_file": deletes && current.is_some(), "changes_file": !same })
    };
    json!({
        "prev": outcome(rec.prev_hash, rec.prev_mode, rec.prev_size),
        "curr": outcome(rec.curr_hash, rec.curr_mode, rec.curr_size),
        "base": outcome(rec.base_hash, rec.base_mode, rec.base_size),
    })
}

/// Where the versions of a conflict come from: the events that wrote them, and when each side first
/// read the common version. `null` where the history does not say.
fn conflict_events(db: &MetaDb, rec: &ConflictRecord) -> std::result::Result<Value, ApiError> {
    let storage = |e: EpochError| ApiError::from_anyhow(anyhow::Error::from(e));
    let before = i64::try_from(rec.event_seq).unwrap_or(i64::MAX);
    let written = |hash: Option<ContentHash>| -> epochfs_core::model::Result<Value> {
        let Some(hash) = hash else {
            return Ok(Value::Null);
        };
        let mut stmt = db.conn().prepare_cached(
            "SELECT seq, timestamp_ns, session_id FROM events \
             WHERE branch_id = ?1 AND rel_path = ?2 AND seq < ?3 \
             AND json_extract(after_state, '$.content_hash') = ?4 ORDER BY seq DESC LIMIT 1",
        )?;
        let mut rows = stmt.query((
            rec.branch_id.as_str(),
            rec.rel_path.as_str(),
            before,
            hash.to_hex(),
        ))?;
        let Some(row) = rows.next()? else {
            return Ok(Value::Null);
        };
        Ok(json!({
            "seq": row.get::<_, i64>(0)?,
            "timestamp_ns": row.get::<_, i64>(1)?,
            "session_id": row.get::<_, String>(2)?,
        }))
    };
    let first_read_ns = match db.format().map_err(storage)? {
        FormatVersion::V2 => "0",
        FormatVersion::V3 => "first_read_ns",
    };
    let read_base = |session: Option<&SessionId>| -> epochfs_core::model::Result<Value> {
        let (Some(session), Some(hash)) = (session, rec.base_hash) else {
            return Ok(Value::Null);
        };
        let mut stmt = db.conn().prepare_cached(&format!(
            "SELECT first_seq, {first_read_ns} FROM readsets \
             WHERE session_id = ?1 AND branch_id = ?2 AND rel_path = ?3 AND content_hash = ?4"
        ))?;
        let mut rows = stmt.query((
            session.as_str(),
            rec.branch_id.as_str(),
            rec.rel_path.as_str(),
            hash.to_hex(),
        ))?;
        let Some(row) = rows.next()? else {
            return Ok(Value::Null);
        };
        let ns: i64 = row.get(1)?;
        Ok(json!({
            "after_seq": row.get::<_, i64>(0)?,
            "timestamp_ns": (ns != 0).then_some(ns),
        }))
    };
    Ok(json!({
        "base": written(rec.base_hash).map_err(storage)?,
        "prev": written(rec.prev_hash).map_err(storage)?,
        "prev_read_base": read_base(rec.prev_session.as_ref()).map_err(storage)?,
        "curr_read_base": read_base(Some(&rec.curr_session)).map_err(storage)?,
    }))
}

/// Refuses a decision about a conflict that no longer looks like it did on the screen: the file was
/// written again, or somebody else has decided.
fn ensure_conflict_is_current(
    app: &UiAppState,
    branch: &str,
    selector: &str,
    token: &str,
) -> std::result::Result<(), ApiError> {
    flush_branch_online_barriers(&app.state_dir, branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;
    let rec = db
        .get_conflict_by_id_or_seq(&BranchId::new(branch), selector)
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?
        .ok_or_else(|| {
            ApiError::not_found(format!("未找到冲突 '{selector}'（分支 '{branch}'）"))
        })?;
    if conflict_state(&db, &rec)?.token != token {
        return Err(ApiError {
            status: 409,
            message: format!(
                "冲突 '{}' 或文件 '{}' 在你查看之后发生了变化，未执行裁决；请重新核对后再确认",
                rec.conflict_id, rec.rel_path
            ),
            code: Some("PREVIEW_STALE"),
        });
    }
    Ok(())
}

struct RestorePreview {
    files: Vec<FileDiff>,
    /// Digest of everything the preview depends on; see [`ensure_preview_is_current`].
    token: String,
}

/// Computes what restoring `paths` (everything if empty) of `branch_id` to `rev` would change right
/// now.
///
/// While the branch is mounted its history is up to date after a flush, and a restore starts from
/// there. So a preview of a few files does not have to read the whole work directory.
fn compute_restore_preview(
    app: &UiAppState,
    db: &MetaDb,
    branch_id: &BranchId,
    rev: &str,
    paths: &[RelPath],
    mounted: bool,
) -> std::result::Result<RestorePreview, ApiError> {
    let failed = |e: EpochError| ApiError::from_anyhow(anyhow::Error::from(e));
    let spec = RevisionSpec::parse(rev).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let on_branch = spec.branch.as_ref().unwrap_or(branch_id);
    // The name of a target, and what it stands for at the moment.
    let target = match &spec.target {
        RevisionTarget::Work => {
            return Err(ApiError::bad_request("不能将工作目录恢复到 @work 自身"));
        }
        RevisionTarget::Checkpoint(name) => {
            let cp = db
                .resolve_checkpoint_with_ancestors(on_branch, name)
                .map_err(failed)?
                .ok_or_else(|| {
                    ApiError::not_found(format!("未找到检查点 '{name}'（分支 '{on_branch}'）"))
                })?;
            json!(["cp", name, cp.branch_id, cp.seq])
        }
        RevisionTarget::Seq(seq) => json!(["seq", on_branch, seq]),
        RevisionTarget::Head => {
            json!([
                "head",
                on_branch,
                db.max_seq_for_branch(on_branch).map_err(failed)?
            ])
        }
    };
    let from = if mounted && !paths.is_empty() {
        "@head"
    } else {
        "@work"
    };
    let files = diff_revisions(
        &app.state_dir,
        &app.meta.lower_dir,
        branch_id,
        from,
        rev,
        paths,
    )
    .map_err(failed)?
    .files;

    let changes: Vec<Value> = files
        .iter()
        .map(|f| {
            json!([
                f.rel_path, f.old_kind, f.new_kind, f.old_mode, f.new_mode, f.old_size, f.new_size,
                f.old_hash, f.new_hash
            ])
        })
        .collect();
    let chosen: BTreeSet<&RelPath> = paths.iter().collect();
    let identity = json!(["restore", branch_id, target, chosen, changes]);
    Ok(RestorePreview {
        token: ContentHash::of(identity.to_string().as_bytes()).to_hex(),
        files,
    })
}

fn affected_files_json(
    app: &UiAppState,
    db: &MetaDb,
    branch_id: &BranchId,
    files: Vec<FileDiff>,
) -> std::result::Result<Vec<Value>, ApiError> {
    let cas = CasStore::open_read_only(&app.state_dir, CasConfig::default());
    let tombstones = db
        .tombstoned_hash_set()
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
    let mut out = Vec::with_capacity(files.len());
    for f in files {
        let (delta_kind, delta_kind_zh) = match f.change {
            DiffChangeKind::Added => ("RestoreDeleted", "还原已删文件"),
            DiffChangeKind::Deleted => ("DeleteExtra", "删除新增多余文件"),
            DiffChangeKind::Modified => ("Modified", "内容回退至检查点版本"),
            DiffChangeKind::ModeChanged => ("ModeChanged", "权限回退至检查点版本"),
            DiffChangeKind::TypeChanged => ("TypeChanged", "文件类型还原"),
        };
        let content = match f.new_kind {
            None => ContentAvailability::NotNeeded,
            Some(kind) => content_availability(
                &cas,
                &tombstones,
                &TreeEntry {
                    branch_id: branch_id.clone(),
                    rel_path: f.rel_path.clone(),
                    kind,
                    mode: f.new_mode.unwrap_or(0),
                    size: f.new_size.unwrap_or(0),
                    content_hash: f.new_hash,
                    updated_seq: 0,
                },
            ),
        };
        out.push(json!({
            "rel_path": f.rel_path,
            "delta_kind": delta_kind,
            "delta_kind_zh": delta_kind_zh,
            "before_kind": f.old_kind,
            "after_kind": f.new_kind,
            "before_mode": f.old_mode,
            "after_mode": f.new_mode,
            "before_size": f.old_size,
            "after_size": f.new_size,
            "before_hash": f.old_hash.map(|h| h.to_hex()),
            "after_hash": f.new_hash.map(|h| h.to_hex()),
            // A restore leaves out `purged` files, and is refused as a whole if one is `missing`.
            "content": match content {
                ContentAvailability::NotNeeded | ContentAvailability::Stored => "ok",
                ContentAvailability::Tombstoned => "purged",
                _ => "missing",
            },
        }));
    }
    Ok(out)
}

/// The paths of a restore. Anything but a list of paths is refused: to ignore it would restore
/// everything.
fn restore_paths(body: &Value) -> std::result::Result<Vec<RelPath>, ApiError> {
    let invalid = || ApiError::bad_request("paths 必须是非空路径组成的数组；整体恢复请省略或传 []");
    let raw: Vec<String> = match body.get("paths") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
                    .ok_or_else(invalid)
            })
            .collect::<std::result::Result<_, _>>()?,
        Some(_) => return Err(invalid()),
    };
    parse_rel_paths(&raw).map_err(|e| ApiError::bad_request(e.to_string()))
}

fn restore_rev(body: &Value) -> std::result::Result<String, ApiError> {
    body.get("rev")
        .or_else(|| body.get("target"))
        .or_else(|| body.get("checkpoint"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ApiError::bad_request("缺少恢复目标版本字段 'rev'"))
}

fn optional_token(body: &Value) -> std::result::Result<Option<&str>, ApiError> {
    match body.get("preview_token") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(token)) => Ok(Some(token)),
        Some(_) => Err(ApiError::bad_request("preview_token 必须是字符串")),
    }
}

/// `POST /api/restore/preview`: what a restore of some files, or to any revision, would change.
/// Never changes anything.
fn api_restore_preview_post(
    app: &UiAppState,
    raw_body: &[u8],
) -> std::result::Result<Value, ApiError> {
    let body = parse_json_body(raw_body)?;
    let branch = resolve_json_branch(app, &body)?;
    let rev = restore_rev(&body)?;
    let paths = restore_paths(&body)?;
    let mounted =
        flush_branch_online_barriers(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;
    let branch_id = BranchId::new(&branch);
    let preview = compute_restore_preview(app, &db, &branch_id, &rev, &paths, mounted)?;
    Ok(json!({
        "ok": true,
        "branch": branch,
        "rev": rev,
        "paths": paths,
        "preview_token": preview.token,
        "affected_files": affected_files_json(app, &db, &branch_id, preview.files)?,
    }))
}

/// Refuses a restore whose confirmed preview no longer describes what the restore would do:
/// the checkpoint name resolves elsewhere, or the affected files changed since.
fn ensure_preview_is_current(
    app: &UiAppState,
    branch: &str,
    rev: &str,
    paths: &[RelPath],
    token: &str,
) -> std::result::Result<(), ApiError> {
    let mounted =
        flush_branch_online_barriers(&app.state_dir, branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;
    let current = compute_restore_preview(app, &db, &BranchId::new(branch), rev, paths, mounted)?;
    if current.token != token {
        return Err(ApiError {
            status: 409,
            message: format!(
                "预览之后，'{rev}' 的恢复内容已发生变化，未执行恢复；请重新预览并核对后再确认"
            ),
            code: Some("PREVIEW_STALE"),
        });
    }
    Ok(())
}

fn api_checkpoints_get(
    app: &UiAppState,
    query: &BTreeMap<String, String>,
) -> std::result::Result<Value, ApiError> {
    let branch = resolve_query_branch(app, query)?;
    flush_branch_online_barriers(&app.state_dir, &branch).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;
    let branch_id = BranchId::new(&branch);

    let mut checkpoints = db
        .list_checkpoints(Some(&branch_id))
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
    for cp in &mut checkpoints {
        if let Some(ref mut note) = cp.note {
            *note = redact_str(note);
        }
    }

    let preview_cp = query
        .get("preview_cp")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let mut affected_files = Vec::new();
    let mut preview_token = None;
    if let Some(cp_name) = preview_cp {
        validate_checkpoint_name(cp_name).map_err(|e| ApiError::bad_request(e.to_string()))?;
        let rev = format!("@cp:{cp_name}");
        let preview = compute_restore_preview(app, &db, &branch_id, &rev, &[], false)?;
        preview_token = Some(preview.token);
        affected_files = affected_files_json(app, &db, &branch_id, preview.files)?;
    }

    Ok(json!({
        "branch": branch,
        "checkpoints": checkpoints,
        "preview_cp": preview_cp,
        "preview_token": preview_token,
        "affected_files": affected_files,
    }))
}

fn api_branches(app: &UiAppState) -> std::result::Result<Value, ApiError> {
    try_flush_all_reachable_daemons(&app.state_dir).map_err(ApiError::from_anyhow)?;
    let db = open_meta_db_ro(&app.state_dir)?;
    let branches = db
        .list_branches()
        .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;

    let mut out = Vec::with_capacity(branches.len());
    for b in branches {
        let b_name = b.branch_id.as_str();
        let is_mounted = matches!(
            try_send_branch_daemon_request(&app.state_dir, b_name, &DaemonRequest::Ping),
            Ok(BranchDaemonCall::Responded(DaemonResponse::Pong { .. }))
        );
        let active_views_count = if is_mounted {
            query_branch_views(&app.state_dir, b_name).len()
        } else {
            0
        };
        out.push(json!({
            "branch_id": b.branch_id,
            "parent_branch": b.parent_branch,
            "parent_seq": b.parent_seq,
            "fork_event_seq": b.fork_event_seq,
            "head_tree_root": b.head_tree_root.to_hex(),
            "created_ns": b.created_ns,
            "is_mounted": is_mounted,
            "active_views_count": active_views_count,
        }));
    }

    Ok(json!({ "branches": out }))
}

fn api_checkpoints_post(app: &UiAppState, raw_body: &[u8]) -> std::result::Result<Value, ApiError> {
    let body = parse_json_body(raw_body)?;
    let branch = resolve_json_branch(app, &body)?;
    let name = body
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("缺少检查点名称字段 'name'"))?
        .to_string();
    validate_checkpoint_name(&name).map_err(|e| ApiError::bad_request(e.to_string()))?;

    let note = body
        .get("note")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let branch_id = BranchId::new(&branch);
    let req = DaemonRequest::CheckpointCreate {
        name: name.clone(),
        note: note.clone(),
        actor_id: None,
        session_id: None,
    };
    let work_dir =
        branch_work_dir(&app.state_dir, &app.meta, &branch).map_err(ApiError::from_anyhow)?;
    let cp = run_branch_daemon_or_offline(
        &app.state_dir,
        &branch_id,
        &req,
        &work_dir,
        OfflineUse::RecordFiles,
        |resp| match resp {
            DaemonResponse::CheckpointCreated { checkpoint } => Ok(checkpoint),
            other => bail!("unexpected daemon response to CheckpointCreate: {other:?}"),
        },
        |journal| {
            let opts = CheckpointOptions {
                name,
                note,
                ..Default::default()
            };
            Ok(create_checkpoint_with_journal(journal, &branch_id, &opts)?)
        },
    )
    .map_err(ApiError::from_anyhow)?;

    Ok(json!({
        "ok": true,
        "checkpoint": cp,
    }))
}

fn api_restore_post(app: &UiAppState, raw_body: &[u8]) -> std::result::Result<Value, ApiError> {
    let body = parse_json_body(raw_body)?;
    let branch = resolve_json_branch(app, &body)?;
    let rev = restore_rev(&body)?;
    let parsed_paths = restore_paths(&body)?;
    let force = body.get("force").and_then(Value::as_bool).unwrap_or(false);
    let preview_token = optional_token(&body)?.ok_or_else(|| ApiError {
        status: 400,
        message: "缺少字段 'preview_token'：只能执行预览过的恢复，请先预览".into(),
        code: Some("PREVIEW_REQUIRED"),
    })?;

    let branch_id = BranchId::new(&branch);
    let work_dir = branch_work_dir(&app.state_dir, &app.meta, &branch)
        .map_err(ApiError::from_restore_anyhow)?;
    ensure_preview_is_current(app, &branch, &rev, &parsed_paths, preview_token)?;

    let req = DaemonRequest::Restore {
        rev: rev.clone(),
        paths: parsed_paths.clone(),
        force,
        is_rollback: false,
        actor_id: None,
        session_id: None,
    };

    let mut stale_preview = None;
    let report = run_branch_daemon_or_offline(
        &app.state_dir,
        &branch_id,
        &req,
        &work_dir,
        OfflineUse::ReplaceFiles,
        |resp| match resp {
            DaemonResponse::Restored { report } => Ok(report),
            other => bail!("unexpected daemon response to Restore: {other:?}"),
        },
        |journal| {
            // Changes made without a mount were only just recorded, after the check above.
            if let Err(err) =
                ensure_preview_is_current(app, &branch, &rev, &parsed_paths, preview_token)
            {
                stale_preview = Some(err);
                bail!("preview is stale");
            }
            let cas = CasStore::open(&app.state_dir, CasConfig::default())?;
            let router = PathRouter::load(&work_dir)?;
            let opts = RestoreOptions {
                rev,
                paths: parsed_paths,
                force,
                is_rollback: false,
                actor_id: None,
                session_id: None,
                ..Default::default()
            };
            Ok(restore_with_journal(
                journal, &work_dir, &branch_id, &cas, &router, &opts,
            )?)
        },
    );
    if let Some(err) = stale_preview {
        return Err(err);
    }
    let report = report.map_err(ApiError::from_restore_anyhow)?;

    let mut payload =
        serde_json::to_value(&report).map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("ok".to_string(), Value::Bool(true));
        obj.insert("restore_event_seq".to_string(), json!(report.audit_seq));
    }
    Ok(payload)
}

fn api_conflicts_resolve_post(
    app: &UiAppState,
    raw_body: &[u8],
) -> std::result::Result<Value, ApiError> {
    let body = parse_json_body(raw_body)?;
    let branch = resolve_json_branch(app, &body)?;
    let target = body
        .get("target")
        .or_else(|| body.get("conflict_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("缺少冲突标识字段 'target' 或 'conflict_id'"))?
        .to_string();
    let keep_raw = body
        .get("keep")
        .or_else(|| body.get("strategy"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("缺少裁决策略字段 'keep'（prev / curr / base）"))?;
    let keep = ConflictKeepStrategy::from_str(keep_raw)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let force = body.get("force").and_then(Value::as_bool).unwrap_or(false);
    // Pages from before the token existed do not send one.
    let preview_token = optional_token(&body)?;

    let branch_id = BranchId::new(&branch);
    let work_dir = branch_work_dir(&app.state_dir, &app.meta, &branch)
        .map_err(ApiError::from_restore_anyhow)?;
    if let Some(token) = preview_token {
        ensure_conflict_is_current(app, &branch, &target, token)?;
    }
    let req = DaemonRequest::ResolveConflict {
        conflict: target.clone(),
        strategy: keep,
        force,
        actor_id: None,
        session_id: None,
    };

    let mut stale_preview = None;
    let report = run_branch_daemon_or_offline(
        &app.state_dir,
        &branch_id,
        &req,
        &work_dir,
        OfflineUse::ReplaceFiles,
        |resp| match resp {
            DaemonResponse::ConflictResolved { report } => Ok(report),
            other => bail!("unexpected daemon response to ResolveConflict: {other:?}"),
        },
        |journal| {
            // Changes made without a mount were only just recorded, after the check above.
            if let Some(token) = preview_token
                && let Err(err) = ensure_conflict_is_current(app, &branch, &target, token)
            {
                stale_preview = Some(err);
                bail!("preview is stale");
            }
            let cas = CasStore::open(&app.state_dir, CasConfig::default())?;
            Ok(resolve_conflict_with_journal(
                journal, &work_dir, &branch_id, &cas, &target, keep, None,
            )?)
        },
    );
    if let Some(err) = stale_preview {
        return Err(err);
    }
    let report = report.map_err(ApiError::from_restore_anyhow)?;

    let mut payload =
        serde_json::to_value(&report).map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("ok".to_string(), Value::Bool(true));
    }
    Ok(payload)
}

fn api_fsck_post(app: &UiAppState, raw_body: &[u8]) -> std::result::Result<Value, ApiError> {
    let body = parse_json_body(raw_body)?;
    let branch = resolve_json_branch(app, &body)?;
    let incremental = body
        .get("incremental")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let verify_content = body
        .get("verify_content")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let check_only = body
        .get("check_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let branch_id = BranchId::new(&branch);
    let work_dir =
        branch_work_dir(&app.state_dir, &app.meta, &branch).map_err(ApiError::from_anyhow)?;
    let (mut report, online_mounted) = execute_fsck_with_options(
        &app.state_dir,
        &work_dir,
        &branch_id,
        check_only,
        verify_content,
        incremental,
    )
    .map_err(ApiError::from_anyhow)?;

    if report.ws_id.is_none() {
        report.ws_id = Some(app.meta.ws_id.clone());
    }

    let mut payload =
        serde_json::to_value(&report).map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("online_mounted".to_string(), Value::Bool(online_mounted));
        obj.insert("elapsed_ms".to_string(), json!(report.duration_ms));
        obj.insert(
            "wal_report".to_string(),
            serde_json::to_value(&report.wal)
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?,
        );
        obj.insert(
            "cas_report".to_string(),
            serde_json::to_value(&report.cas)
                .map_err(|e| ApiError::from_anyhow(anyhow::Error::from(e)))?,
        );
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn percent_decode_path_and_query_distinguish_plus_handling() {
        let q =
            parse_query_string("branch=main&path=src%2F%E4%B8%AD%E6%96%87+file%2B1.rs&limit=50");
        assert_eq!(q.get("branch").map(String::as_str), Some("main"));
        assert_eq!(
            q.get("path").map(String::as_str),
            Some("src/中文 file+1.rs")
        );
        assert_eq!(q.get("limit").map(String::as_str), Some("50"));
        assert_eq!(
            percent_decode_path("/api/files/c++20%20guide").unwrap(),
            "/api/files/c++20 guide"
        );
        assert_eq!(
            percent_decode_query("c++20%20guide").unwrap(),
            "c  20 guide"
        );
        assert!(percent_decode_path("%ZZ").is_err());
        assert!(percent_decode_query("%ZZ").is_err());
    }

    #[test]
    fn http_parser_rejects_transfer_encoding_inconsistent_content_length_and_retries_eintr() {
        let smuggle_te =
            b"POST /api/checkpoints HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\n\r\n{}";
        let end_te = find_header_terminator(smuggle_te).unwrap();
        let mut empty = Cursor::new(Vec::<u8>::new());
        let err_te =
            parse_http_request_from_buffer(smuggle_te.to_vec(), end_te, &mut empty).unwrap_err();
        assert_eq!(err_te.status, 400);

        let dup_cl =
            b"POST /api/checkpoints HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2\r\nContent-Length: 10\r\n\r\n{}";
        let end_cl = find_header_terminator(dup_cl).unwrap();
        let err_cl =
            parse_http_request_from_buffer(dup_cl.to_vec(), end_cl, &mut empty).unwrap_err();
        assert_eq!(err_cl.status, 400);

        let comma_cl =
            b"POST /api/checkpoints HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2, 5\r\n\r\n{}";
        let end_c = find_header_terminator(comma_cl).unwrap();
        let err_c =
            parse_http_request_from_buffer(comma_cl.to_vec(), end_c, &mut empty).unwrap_err();
        assert_eq!(err_c.status, 400);

        // Reader that yields EINTR once before returning the remaining body bytes.
        struct EintrOnceReader {
            interrupted: bool,
            payload: Vec<u8>,
            pos: usize,
        }
        impl Read for EintrOnceReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if !self.interrupted {
                    self.interrupted = true;
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "simulated EINTR",
                    ));
                }
                let rem = &self.payload[self.pos..];
                let n = rem.len().min(buf.len());
                buf[..n].copy_from_slice(&rem[..n]);
                self.pos += n;
                Ok(n)
            }
        }

        let hdr = b"POST /api/c++path?q=a+b HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 15\r\n\r\n{\"name\":";
        let end_hdr = find_header_terminator(hdr).unwrap();
        let mut reader = EintrOnceReader {
            interrupted: false,
            payload: b"\"cp-1\"}".to_vec(),
            pos: 0,
        };
        let parsed = parse_http_request_from_buffer(hdr.to_vec(), end_hdr, &mut reader)
            .unwrap()
            .unwrap();
        assert_eq!(parsed.path, "/api/c++path");
        assert_eq!(parsed.query.get("q").map(String::as_str), Some("a b"));
        assert_eq!(parsed.body, b"{\"name\":\"cp-1\"}");
    }

    #[test]
    fn conflict_inline_text_truncates_on_utf8_char_boundary_at_max_limit() {
        // Each '中' is 3 UTF-8 bytes; 2 MiB (2,097,152) is not divisible by 3 (2097152 % 3 == 2).
        let repeated_zh = "中".repeat((MAX_SIDE_BY_SIDE_DIFF_BYTES / 3) + 32);
        assert!(repeated_zh.len() > MAX_SIDE_BY_SIDE_DIFF_BYTES);
        let truncated = truncate_inline_conflict_utf8(
            true,
            repeated_zh.as_bytes(),
            MAX_SIDE_BY_SIDE_DIFF_BYTES,
        )
        .expect("valid UTF-8 text");
        assert!(truncated.len() <= MAX_SIDE_BY_SIDE_DIFF_BYTES);
        assert_eq!(truncated.len() % 3, 0);
        assert_eq!(truncated.len(), (MAX_SIDE_BY_SIDE_DIFF_BYTES / 3) * 3);
        assert!(truncate_inline_conflict_utf8(false, b"abc", 10).is_none());
        assert!(truncate_inline_conflict_utf8(true, b"ab\0cd", 10).is_none());
    }

    #[test]
    fn constant_time_eq_and_csrf_token_generation_are_well_formed() {
        let t1 = generate_csrf_token();
        let t2 = generate_csrf_token();
        assert_eq!(t1.len(), 64);
        assert!(t1.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(t1, t2);
        assert!(constant_time_eq(t1.as_bytes(), t1.as_bytes()));
        assert!(!constant_time_eq(t1.as_bytes(), t2.as_bytes()));
        assert!(!constant_time_eq(b"short", b"longer"));
    }

    #[test]
    fn http_request_parser_extracts_headers_query_and_post_body() {
        let raw = b"POST /api/checkpoints?branch=main HTTP/1.1\r\nHost: 127.0.0.1:7878\r\nX-EpochFS-UI-Token: abc123\r\nContent-Length: 17\r\n\r\n{\"name\":\"cp-one\"}";
        let end = find_header_terminator(raw).unwrap();
        let mut rest = Cursor::new(Vec::<u8>::new());
        let req = parse_http_request_from_buffer(raw.to_vec(), end, &mut rest)
            .unwrap()
            .unwrap();
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/api/checkpoints");
        assert_eq!(req.query.get("branch").map(String::as_str), Some("main"));
        assert_eq!(
            req.headers.get("x-epochfs-ui-token").map(String::as_str),
            Some("abc123")
        );
        assert_eq!(req.body, b"{\"name\":\"cp-one\"}");
    }

    #[test]
    fn host_check_accepts_only_this_servers_own_names() {
        let lan: IpAddr = "192.168.1.5".parse().unwrap();
        let own = |host: &str, bind: &str, local: IpAddr| is_own_host(host, bind, Some(local));
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();

        for host in [
            "127.0.0.1:7878",
            "127.0.0.1",
            "localhost:7878",
            "LOCALHOST",
            "localhost:9000", // through a port forward
            "[::1]:7878",
            "[::1]",
        ] {
            assert!(own(host, "127.0.0.1", loopback), "{host}");
        }
        for host in [
            "evil.example",
            "evil.example:7878",
            "localhost.evil.example",
            "127.0.0.1.evil.example:7878",
            "127.0.0.1@evil.example",
            "192.168.1.5:7878", // not the address this connection arrived on
            "",
            ":7878",
            "localhost:port",
            "[::1",
            "[::1]evil",
        ] {
            assert!(!own(host, "127.0.0.1", loopback), "{host}");
        }

        // Bound to every interface: the address the connection arrived on is legitimate.
        assert!(own("192.168.1.5:7878", "0.0.0.0", lan));
        let mapped: IpAddr = "::ffff:192.168.1.5".parse().unwrap();
        assert!(own("192.168.1.5:7878", "::", mapped));
        assert!(!own("evil.example:7878", "0.0.0.0", lan));
        // Bound by name.
        assert!(own("devbox:7878", "devbox", lan));
    }

    #[test]
    fn http_parser_rejects_duplicate_host() {
        let raw = b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nHost: evil.example\r\n\r\n";
        let end = find_header_terminator(raw).unwrap();
        let mut rest = Cursor::new(Vec::<u8>::new());
        let err = parse_http_request_from_buffer(raw.to_vec(), end, &mut rest).unwrap_err();
        assert_eq!(err.status, 400);
    }

    #[test]
    fn embedded_static_assets_contain_zero_external_http_urls() {
        for (name, content) in [
            ("index.html", EMBEDDED_INDEX_HTML),
            ("styles.css", EMBEDDED_STYLES_CSS),
            ("app.js", EMBEDDED_APP_JS),
            ("favicon.svg", EMBEDDED_FAVICON_SVG),
        ] {
            assert!(
                !content.contains("http://") && !content.contains("https://"),
                "embedded asset '{name}' must not contain any external http(s) URL"
            );
        }
    }

    #[test]
    fn restore_writable_handle_conflict_maps_to_409_with_chinese_prompt() {
        let err = anyhow::anyhow!(
            "conflict: cannot restore while 1 active in-flight writable handle(s) exist; close writers or pass --force"
        );
        let api_err = ApiError::from_restore_anyhow(err);
        assert_eq!(api_err.status, 409);
        assert_eq!(api_err.code, Some("ACTIVE_WRITABLE_HANDLES"));
        assert!(api_err.message.contains("未关闭的写入文件句柄"));
    }
}
