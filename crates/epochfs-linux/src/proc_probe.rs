//! Day 3–4 (§5.1, §5.9, §5.10, §7.1): Linux `/proc` caller attribution probe, controlled
//! session registry, 5-second bounded PID LRU cache, and `epochfs run` session launcher.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Mutex, Once, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use epochfs_core::ensure_private_dir;
use epochfs_core::model::{
    ActorId, EpochError, EvidenceSource, Result as CoreResult, SessionId, ToolContext, TrustLevel,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe, LaunchSpec, LauncherRuntime};

/// Capacity of the bounded short-lived PID attribution LRU cache (§5.1.1).
pub const PID_CACHE_CAPACITY: usize = 4096;

/// Default time-to-live for cached PID attribution entries (§5.1.1).
pub const PID_CACHE_TTL: Duration = Duration::from_secs(5);

const ENDED_GRACE_WINDOW_NS: i64 = 30_000_000_000;
const ENDED_GC_THRESHOLD_NS: i64 = 60_000_000_000;
const STALE_UNENDED_GC_NS: i64 = 24 * 3600 * 1_000_000_000;
const MAX_LINEAGE_DEPTH: usize = 64;
const MAX_PROC_FILE_BYTES: u64 = 64 * 1024;
const ENV_SESSION_TOKEN_PREFIX: &[u8] = b"EPOCHFS_SESSION_TOKEN=";

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);
static FOREGROUND_CHILD_PID: AtomicI32 = AtomicI32::new(0);
static SIGNAL_FORWARDER_INIT: Once = Once::new();
static ACTIVE_LAUNCHER_PIDS: Mutex<Option<HashSet<u32>>> = Mutex::new(None);

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

/// Returns the current UTC wall-clock timestamp in nanoseconds since `UNIX_EPOCH`.
#[must_use]
pub fn now_unix_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Parsed fields from `/proc/<pid>/stat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcStatInfo {
    pub comm: String,
    pub ppid: u32,
    pub starttime: u64,
}

/// Parses `(comm, ppid, starttime)` from the contents of `/proc/<pid>/stat`.
///
/// Uses the **last** `')'` in the line so `comm` values containing spaces or parentheses
/// (e.g. `"opt (test) 1"`) are extracted accurately. `starttime` is the 20th whitespace-separated
/// field after `')'` (0-based index 19); synthetic short strings with fewer than 20 trailing
/// fields default `starttime` to `0`.
#[must_use]
pub fn parse_proc_stat(raw: &str) -> Option<ProcStatInfo> {
    let open = raw.find('(')?;
    let close = raw.rfind(')')?;
    if close <= open {
        return None;
    }
    let comm = raw[open + 1..close].to_string();
    let rest = raw[close + 1..].trim_start();
    let mut fields = rest.split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    let starttime = match fields.nth(17) {
        Some(raw_st) => raw_st.parse::<u64>().ok()?,
        None => 0,
    };
    Some(ProcStatInfo {
        comm,
        ppid,
        starttime,
    })
}

fn strip_deleted_suffix(raw: &str) -> &str {
    raw.strip_suffix(" (deleted)").unwrap_or(raw)
}

fn exe_basename_from_path(exe_path: &Path) -> Option<String> {
    let name = exe_path.file_name()?.to_string_lossy();
    let cleaned = strip_deleted_suffix(&name);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned.to_string())
    }
}

/// Probes `/proc/<pid>/stat` and `/proc/<pid>/exe` to attribute a caller process.
///
/// Day 3 baseline returns `("user:local", "local", ToolContext, TrustLevel::L1, EvidenceSource::UntrackedUid)`.
#[must_use]
pub fn probe_caller(
    pid: u32,
    _uid: u32,
) -> (ActorId, SessionId, ToolContext, TrustLevel, EvidenceSource) {
    let mut ppid = 0u32;
    let mut comm: Option<String> = None;
    let mut exe_basename: Option<String> = None;

    if pid != 0 {
        if let Ok(raw) = fs::read_to_string(format!("/proc/{pid}/stat"))
            && let Some(parsed) = parse_proc_stat(&raw)
        {
            ppid = parsed.ppid;
            if !parsed.comm.is_empty() {
                comm = Some(parsed.comm);
            }
        }
        if let Ok(exe_path) = fs::read_link(format!("/proc/{pid}/exe")) {
            exe_basename = exe_basename_from_path(&exe_path);
        }
    }

    let resolved_name = exe_basename
        .or(comm)
        .unwrap_or_else(|| "unknown".to_string());

    let tool = ToolContext {
        tool_name: resolved_name.clone(),
        pid,
        ppid,
        exe_basename: resolved_name,
    };

    (
        ActorId::new("user:local"),
        SessionId::new("local"),
        tool,
        TrustLevel::L1,
        EvidenceSource::UntrackedUid,
    )
}

/// Resolves the default runtime directory for controlled session records:
/// 1. `$EPOCHFS_RUNTIME_DIR` (if set and non-empty),
/// 2. `$XDG_STATE_HOME/epochfs/runtime` (if set and non-empty),
/// 3. `$HOME/.local/state/epochfs/runtime`.
pub fn default_runtime_dir() -> CoreResult<PathBuf> {
    if let Some(val) = std::env::var_os("EPOCHFS_RUNTIME_DIR")
        && !val.is_empty()
    {
        return Ok(PathBuf::from(val));
    }
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME")
        && !xdg.is_empty()
    {
        return Ok(PathBuf::from(xdg).join("epochfs/runtime"));
    }
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
    {
        return Ok(PathBuf::from(home).join(".local/state/epochfs/runtime"));
    }
    Err(EpochError::Platform(
        "cannot determine runtime_dir: EPOCHFS_RUNTIME_DIR, XDG_STATE_HOME, and HOME are unset"
            .to_string(),
    ))
}

/// Returns `true` iff `token` is strictly 16–64 lowercase hexadecimal ASCII characters `[0-9a-f]`.
#[must_use]
pub fn is_valid_token(token: &str) -> bool {
    (16..=64).contains(&token.len())
        && token
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn validate_token(token: &str) -> CoreResult<()> {
    if is_valid_token(token) {
        Ok(())
    } else {
        Err(EpochError::InvalidArgument(format!(
            "invalid session token '{token}': must be 16..=64 lowercase hex chars [0-9a-f]"
        )))
    }
}

/// Generates a fresh 32-character (128-bit) lowercase hexadecimal session token.
#[must_use]
pub fn generate_token() -> String {
    let mut bytes = [0u8; 16];
    let mut filled = 0usize;
    while filled < bytes.len() {
        // SAFETY: `bytes[filled..]` is a valid mutable byte slice in stack memory.
        let rc = unsafe {
            libc::getrandom(
                bytes[filled..].as_mut_ptr().cast::<libc::c_void>(),
                bytes.len() - filled,
                0,
            )
        };
        if rc > 0 {
            filled += rc as usize;
        } else {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            // Fallback to `/dev/urandom` or mixed timestamp/pid/seq if `getrandom` is unavailable.
            if let Ok(mut urandom) = File::open("/dev/urandom")
                && urandom.read_exact(&mut bytes[filled..]).is_ok()
            {
                break;
            }
            let seed_a = (now_unix_ns() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ u64::from(std::process::id());
            let seed_b = TMP_SEQ
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_mul(0xBF58_476D_1CE4_E5B9);
            bytes[..8].copy_from_slice(&seed_a.to_le_bytes());
            bytes[8..].copy_from_slice(&seed_b.to_le_bytes());
            break;
        }
    }

    let mut out = String::with_capacity(32);
    for b in bytes {
        out.push(HEX_LOWER[(b >> 4) as usize] as char);
        out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
    }
    out
}

/// Persisted metadata for a controlled session launched via `epochfs run` (§5.1.1, §5.10).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlledSessionRecord {
    pub token: String,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub root_pid: u32,
    pub root_starttime: u64,
    pub cgroup_scope: Option<String>,
    pub created_ns: i64,
    pub ended_ns: Option<i64>,
}

/// Filesystem-backed registry of controlled sessions stored at `<runtime_dir>/sessions/<token>.json`.
#[derive(Debug, Clone)]
pub struct SessionRegistry {
    runtime_dir: PathBuf,
    proc_root: PathBuf,
}

impl SessionRegistry {
    /// Creates a `SessionRegistry` rooted at `runtime_dir` using `/proc` for stale-PID liveness checks.
    #[must_use]
    pub fn new(runtime_dir: PathBuf) -> Self {
        Self {
            runtime_dir,
            proc_root: PathBuf::from("/proc"),
        }
    }

    /// Creates a `SessionRegistry` using [`default_runtime_dir`].
    pub fn with_default_runtime() -> CoreResult<Self> {
        Ok(Self::new(default_runtime_dir()?))
    }

    /// Creates a `SessionRegistry` with a custom `proc_root` (used by deterministic fake-`/proc` tests).
    #[must_use]
    pub fn with_proc_root(runtime_dir: PathBuf, proc_root: PathBuf) -> Self {
        Self {
            runtime_dir,
            proc_root,
        }
    }

    /// Generates a 32-character lowercase hexadecimal session token.
    #[must_use]
    pub fn generate_token() -> String {
        generate_token()
    }

    /// Returns the base runtime directory.
    #[must_use]
    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }

    /// Returns `<runtime_dir>/sessions`.
    #[must_use]
    pub fn sessions_dir(&self) -> PathBuf {
        self.runtime_dir.join("sessions")
    }

    fn ensure_sessions_dir(&self) -> CoreResult<PathBuf> {
        ensure_private_dir(&self.runtime_dir, 0o700)?;
        let sessions = self.sessions_dir();
        ensure_private_dir(&sessions, 0o700)?;
        Ok(sessions)
    }

    fn record_path(&self, token: &str) -> PathBuf {
        self.sessions_dir().join(format!("{token}.json"))
    }

    /// Atomically persists `rec` to `<runtime_dir>/sessions/<token>.json` (`0700` dir, `0600` file,
    /// `O_NOFOLLOW`, `.tmp.<pid> -> sync_all -> rename`).
    pub fn register(&self, rec: &ControlledSessionRecord) -> CoreResult<()> {
        validate_token(&rec.token)?;
        if rec.actor_id.as_str().is_empty() || rec.session_id.as_str().is_empty() {
            return Err(EpochError::InvalidArgument(
                "actor_id and session_id must not be empty".to_string(),
            ));
        }

        let sessions_dir = self.ensure_sessions_dir()?;
        let dst_path = sessions_dir.join(format!("{}.json", rec.token));

        match fs::symlink_metadata(&dst_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || meta.is_dir() {
                    return Err(EpochError::Storage(format!(
                        "refusing non-regular file or symlink at '{}'",
                        dst_path.display()
                    )));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }

        let pid = std::process::id();
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = if seq == 1 {
            format!(".{}.json.tmp.{pid}", rec.token)
        } else {
            format!(".{}.json.tmp.{pid}.{seq}", rec.token)
        };
        let tmp_path = sessions_dir.join(tmp_name);
        let payload = encode_session_record_json(rec);

        let write_res = (|| -> CoreResult<()> {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(&tmp_path)?;
            f.set_permissions(fs::Permissions::from_mode(0o600))?;
            f.write_all(payload.as_bytes())?;
            f.sync_all()?;
            drop(f);

            if let Ok(meta) = fs::symlink_metadata(&dst_path)
                && (meta.file_type().is_symlink() || meta.is_dir())
            {
                return Err(EpochError::Storage(format!(
                    "refusing symlink or directory target '{}'",
                    dst_path.display()
                )));
            }

            fs::rename(&tmp_path, &dst_path)?;
            fsync_dir_nofollow(&sessions_dir)?;
            Ok(())
        })();

        if write_res.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        write_res
    }

    /// Marks an existing session record as ended at `ended_ns` via atomic rewrite.
    pub fn mark_ended(&self, token: &str, ended_ns: i64) -> CoreResult<()> {
        validate_token(token)?;
        let mut rec = self.load_by_token(token).ok_or_else(|| {
            EpochError::NotFound(format!("controlled session token '{token}' not found"))
        })?;
        rec.ended_ns = Some(ended_ns);
        self.register(&rec)
    }

    /// Loads a persisted `ControlledSessionRecord` by `token`, refusing invalid tokens and symlinks.
    #[must_use]
    pub fn load_by_token(&self, token: &str) -> Option<ControlledSessionRecord> {
        if !is_valid_token(token) {
            return None;
        }
        let rt_meta = fs::symlink_metadata(&self.runtime_dir).ok()?;
        if rt_meta.file_type().is_symlink() || !rt_meta.is_dir() {
            return None;
        }
        let sessions_dir = self.sessions_dir();
        let dir_meta = fs::symlink_metadata(&sessions_dir).ok()?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return None;
        }
        let path = self.record_path(token);
        let rec = read_session_file_nofollow(&path)?;
        if rec.token != token {
            return None;
        }
        Some(rec)
    }

    fn classify_record_state(&self, rec: &ControlledSessionRecord, now_ns: i64) -> RecordLifecycle {
        if let Some(ended) = rec.ended_ns {
            let elapsed = now_ns.saturating_sub(ended);
            if elapsed <= ENDED_GRACE_WINDOW_NS {
                RecordLifecycle::ActiveOrGrace
            } else if elapsed > ENDED_GC_THRESHOLD_NS {
                RecordLifecycle::GarbageCollect
            } else {
                RecordLifecycle::ExpiredKeepFile
            }
        } else if rec.created_ns > 0
            && now_ns.saturating_sub(rec.created_ns) > STALE_UNENDED_GC_NS
            && !is_pid_alive_in_proc(&self.proc_root, rec.root_pid, rec.root_starttime)
        {
            RecordLifecycle::GarbageCollect
        } else {
            RecordLifecycle::ActiveOrGrace
        }
    }

    pub(crate) fn load_valid_by_token(
        &self,
        token: &str,
        now_ns: i64,
    ) -> Option<ControlledSessionRecord> {
        let rec = self.load_by_token(token)?;
        match self.classify_record_state(&rec, now_ns) {
            RecordLifecycle::ActiveOrGrace => Some(rec),
            RecordLifecycle::ExpiredKeepFile => None,
            RecordLifecycle::GarbageCollect => {
                remove_file_if_regular(&self.record_path(token));
                None
            }
        }
    }

    /// Returns all active sessions plus ended sessions still within the 30-second grace window,
    /// opportunistically removing ended files older than 60 seconds and unended stale files older
    /// than 24 hours whose `root_pid` no longer exists.
    #[must_use]
    pub fn active_or_recent_sessions(&self) -> Vec<ControlledSessionRecord> {
        let Ok(rt_meta) = fs::symlink_metadata(&self.runtime_dir) else {
            return Vec::new();
        };
        if rt_meta.file_type().is_symlink() || !rt_meta.is_dir() {
            return Vec::new();
        }
        let sessions_dir = self.sessions_dir();
        let Ok(dir_meta) = fs::symlink_metadata(&sessions_dir) else {
            return Vec::new();
        };
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return Vec::new();
        }
        let Ok(entries) = fs::read_dir(&sessions_dir) else {
            return Vec::new();
        };

        let now_ns = now_unix_ns();
        let mut valid = Vec::new();

        for entry in entries.flatten() {
            let file_name = entry.file_name();
            let Some(name_str) = file_name.to_str() else {
                continue;
            };
            if name_str.starts_with('.') {
                continue;
            }
            let Some(token) = name_str.strip_suffix(".json") else {
                continue;
            };
            if !is_valid_token(token) {
                continue;
            }
            let path = entry.path();
            let Some(rec) = read_session_file_nofollow(&path) else {
                continue;
            };
            if rec.token != token {
                continue;
            }
            match self.classify_record_state(&rec, now_ns) {
                RecordLifecycle::ActiveOrGrace => valid.push(rec),
                RecordLifecycle::ExpiredKeepFile => {}
                RecordLifecycle::GarbageCollect => {
                    remove_file_if_regular(&path);
                }
            }
        }

        // Prefer active sessions (`ended_ns.is_none()`) over ended grace-window sessions, and
        // newer `created_ns` first when multiple records exist.
        valid.sort_by(|a, b| {
            a.ended_ns
                .is_some()
                .cmp(&b.ended_ns.is_some())
                .then_with(|| b.created_ns.cmp(&a.created_ns))
                .then_with(|| a.token.cmp(&b.token))
        });
        valid
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordLifecycle {
    ActiveOrGrace,
    ExpiredKeepFile,
    GarbageCollect,
}

fn fsync_dir_nofollow(dir: &Path) -> CoreResult<()> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(dir)?;
    f.sync_all()?;
    Ok(())
}

fn remove_file_if_regular(path: &Path) {
    if let Ok(meta) = fs::symlink_metadata(path)
        && !meta.file_type().is_symlink()
        && meta.is_file()
    {
        let _ = fs::remove_file(path);
    }
}

fn read_session_file_nofollow(path: &Path) -> Option<ControlledSessionRecord> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .ok()?;
    let meta = f.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_PROC_FILE_BYTES {
        return None;
    }
    let mut raw = String::new();
    f.take(MAX_PROC_FILE_BYTES).read_to_string(&mut raw).ok()?;
    decode_session_record_json(&raw)
}

fn is_pid_alive_in_proc(proc_root: &Path, pid: u32, expected_starttime: u64) -> bool {
    if pid == 0 {
        return false;
    }
    let proc_dir = proc_root.join(pid.to_string());
    if let Some(raw) = read_bounded_utf8(&proc_dir.join("stat"))
        && let Some(stat) = parse_proc_stat(&raw)
    {
        if expected_starttime != 0 && stat.starttime != 0 {
            return stat.starttime == expected_starttime;
        }
        return true;
    }
    fs::symlink_metadata(&proc_dir)
        .map(|m| m.is_dir())
        .unwrap_or(false)
}

/// Mount view isolation mode (§5.1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ViewKind {
    /// Primary shared workspace mountpoint (resolves via cgroup -> lineage -> token -> fallback).
    PrimaryShared,
    /// Per-session dedicated mount view (`L3` + `MountView` structural isolation).
    IsolatedSession,
}

/// Dynamic registration entry for a mounted workspace VFS view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewRegistration {
    pub view_id: String,
    pub mount_point: PathBuf,
    pub kind: ViewKind,
    pub default_actor: ActorId,
    pub default_session: SessionId,
}

/// Cached caller attribution entry stored in [`LinuxAttributionProbe`]'s bounded 5-second LRU.
#[derive(Debug, Clone)]
pub struct CachedPidEntry {
    pub starttime: u64,
    pub tool: ToolContext,
    pub actor_session: Option<(ActorId, SessionId)>,
    pub cached_at: Instant,
}

#[derive(Debug)]
struct LruNode {
    pid: u32,
    entry: CachedPidEntry,
    prev: Option<usize>,
    next: Option<usize>,
}

#[derive(Debug)]
struct PidLruCache {
    capacity: usize,
    ttl: Duration,
    index: HashMap<u32, usize>,
    nodes: Vec<Option<LruNode>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl PidLruCache {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity: capacity.max(1),
            ttl,
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
        }
    }

    fn get(&mut self, pid: u32, now: Instant) -> Option<CachedPidEntry> {
        let idx = *self.index.get(&pid)?;
        let expired = {
            let node = self.nodes[idx].as_ref()?;
            now.saturating_duration_since(node.entry.cached_at) > self.ttl
        };
        if expired {
            self.remove_idx(idx);
            return None;
        }
        self.move_to_front(idx);
        self.nodes[idx].as_ref().map(|n| n.entry.clone())
    }

    fn remove(&mut self, pid: u32) {
        if let Some(&idx) = self.index.get(&pid) {
            self.remove_idx(idx);
        }
    }

    fn put(&mut self, pid: u32, entry: CachedPidEntry) {
        if let Some(&idx) = self.index.get(&pid) {
            if let Some(node) = self.nodes[idx].as_mut() {
                node.entry = entry;
            }
            self.move_to_front(idx);
            return;
        }

        if self.index.len() >= self.capacity
            && let Some(tail_idx) = self.tail
        {
            self.remove_idx(tail_idx);
        }

        let node = LruNode {
            pid,
            entry,
            prev: None,
            next: self.head,
        };
        let idx = if let Some(free_idx) = self.free.pop() {
            self.nodes[free_idx] = Some(node);
            free_idx
        } else {
            let new_idx = self.nodes.len();
            self.nodes.push(Some(node));
            new_idx
        };

        if let Some(old_head) = self.head
            && let Some(h) = self.nodes[old_head].as_mut()
        {
            h.prev = Some(idx);
        }
        self.head = Some(idx);
        if self.tail.is_none() {
            self.tail = Some(idx);
        }
        self.index.insert(pid, idx);
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = None;
            node.next = self.head;
        }
        if let Some(old_head) = self.head
            && let Some(h) = self.nodes[old_head].as_mut()
        {
            h.prev = Some(idx);
        }
        self.head = Some(idx);
        if self.tail.is_none() {
            self.tail = Some(idx);
        }
    }

    fn unlink(&mut self, idx: usize) {
        let Some(node) = self.nodes[idx].as_ref() else {
            return;
        };
        let prev = node.prev;
        let next = node.next;
        if let Some(p) = prev {
            if let Some(pn) = self.nodes[p].as_mut() {
                pn.next = next;
            }
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            if let Some(nn) = self.nodes[n].as_mut() {
                nn.prev = prev;
            }
        } else {
            self.tail = prev;
        }
    }

    fn remove_idx(&mut self, idx: usize) {
        self.unlink(idx);
        if let Some(removed) = self.nodes[idx].take() {
            self.index.remove(&removed.pid);
            self.free.push(idx);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.index.len()
    }
}

/// Layered Linux `/proc` + mount-view + cgroup + subreaper attribution resolver (§5.1.1).
#[derive(Debug)]
pub struct LinuxAttributionProbe {
    proc_root: PathBuf,
    registry: SessionRegistry,
    views: RwLock<HashMap<String, ViewRegistration>>,
    cache: Mutex<PidLruCache>,
}

impl LinuxAttributionProbe {
    /// Creates a `LinuxAttributionProbe` reading live `/proc` and session records in `runtime_dir`.
    #[must_use]
    pub fn new(runtime_dir: PathBuf) -> Self {
        Self::with_roots(PathBuf::from("/proc"), runtime_dir)
    }

    /// Creates a `LinuxAttributionProbe` using [`default_runtime_dir`].
    pub fn with_default_runtime() -> CoreResult<Self> {
        Ok(Self::new(default_runtime_dir()?))
    }

    /// Creates a `LinuxAttributionProbe` with custom `proc_root` and `runtime_dir` (for deterministic tests).
    #[must_use]
    pub fn with_roots(proc_root: PathBuf, runtime_dir: PathBuf) -> Self {
        Self::with_roots_and_ttl(proc_root, runtime_dir, PID_CACHE_TTL)
    }

    /// Creates a `LinuxAttributionProbe` with custom `proc_root`, `runtime_dir`, and PID cache TTL.
    #[must_use]
    pub fn with_roots_and_ttl(proc_root: PathBuf, runtime_dir: PathBuf, ttl: Duration) -> Self {
        let registry = SessionRegistry::with_proc_root(runtime_dir, proc_root.clone());
        Self {
            proc_root,
            registry,
            views: RwLock::new(HashMap::new()),
            cache: Mutex::new(PidLruCache::new(PID_CACHE_CAPACITY, ttl)),
        }
    }

    /// Returns the underlying [`SessionRegistry`].
    #[must_use]
    pub fn registry(&self) -> &SessionRegistry {
        &self.registry
    }

    /// Dynamically registers or updates a workspace mount view.
    pub fn register_view(&self, reg: ViewRegistration) {
        let mut guard = self
            .views
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(reg.view_id.clone(), reg);
    }

    /// Removes a workspace mount view registration by `view_id`.
    pub fn unregister_view(&self, view_id: &str) {
        let mut guard = self
            .views
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.remove(view_id);
    }

    /// Queries a registered view by `view_id`.
    #[must_use]
    pub fn get_view(&self, view_id: &str) -> Option<ViewRegistration> {
        let guard = self
            .views
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.get(view_id).cloned()
    }

    /// Lists all currently registered workspace views sorted by `view_id`.
    #[must_use]
    pub fn list_views(&self) -> Vec<ViewRegistration> {
        let guard = self
            .views
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut out: Vec<ViewRegistration> = guard.values().cloned().collect();
        out.sort_by(|a, b| a.view_id.cmp(&b.view_id));
        out
    }

    fn probe_live_pid(&self, pid: u32) -> Option<LiveProcessSnapshot> {
        if pid == 0 {
            return None;
        }
        let proc_dir = self.proc_root.join(pid.to_string());
        let stat_opt = read_bounded_utf8(&proc_dir.join("stat")).and_then(|s| parse_proc_stat(&s));

        if stat_opt.is_none() {
            let dir_alive = fs::symlink_metadata(&proc_dir)
                .map(|m| m.is_dir())
                .unwrap_or(false);
            if !dir_alive {
                return None;
            }
        }

        let (ppid, starttime, stat_comm) = match stat_opt {
            Some(st) => (
                st.ppid,
                st.starttime,
                (!st.comm.is_empty()).then_some(st.comm),
            ),
            None => (0, 0, None),
        };

        let comm = stat_comm.or_else(|| {
            read_bounded_utf8(&proc_dir.join("comm"))
                .map(|s| s.trim_end_matches(['\r', '\n']).to_string())
                .filter(|s| !s.is_empty())
        });

        let exe_cleaned = read_exe_path_string(&self.proc_root, &proc_dir);
        let exe_from_link = exe_cleaned
            .as_deref()
            .and_then(|s| exe_basename_from_path(Path::new(s)));

        let exe_basename = exe_from_link
            .or_else(|| comm.clone())
            .unwrap_or_else(|| "unknown".to_string());

        let is_agy_ls =
            is_antigravity_language_server(exe_cleaned.as_deref(), &exe_basename, comm.as_deref());

        let tool_name = if is_agy_ls {
            "antigravity-builtin".to_string()
        } else if exe_basename.starts_with("python") {
            let args = read_cmdline_args(&proc_dir.join("cmdline"));
            if cmdline_invokes_pytest(&args) {
                "pytest".to_string()
            } else {
                exe_basename.clone()
            }
        } else {
            exe_basename.clone()
        };

        Some(LiveProcessSnapshot {
            proc_dir,
            starttime,
            is_agy_ls,
            tool: ToolContext {
                tool_name,
                pid,
                ppid,
                exe_basename,
            },
        })
    }

    fn resolve_cgroup_scope(
        &self,
        proc_dir: &Path,
        now_ns: i64,
        sessions_cache: &mut Option<Vec<ControlledSessionRecord>>,
    ) -> Option<ControlledSessionRecord> {
        let raw = read_bounded_utf8(&proc_dir.join("cgroup"))?;
        let scope_unit = extract_cgroup_v2_scope_unit(&raw)?;

        if let Some(tok) = scope_unit
            .strip_prefix("epochfs-run-")
            .and_then(|s| s.strip_suffix(".scope"))
            && let Some(rec) = self.registry.load_valid_by_token(tok, now_ns)
            && rec
                .cgroup_scope
                .as_deref()
                .is_none_or(|configured| configured == scope_unit)
        {
            return Some(rec);
        }

        let sessions =
            sessions_cache.get_or_insert_with(|| self.registry.active_or_recent_sessions());
        sessions
            .iter()
            .find(|rec| rec.cgroup_scope.as_deref() == Some(scope_unit))
            .cloned()
    }

    fn resolve_proc_lineage(
        &self,
        pid: u32,
        live: &LiveProcessSnapshot,
        sessions_cache: &mut Option<Vec<ControlledSessionRecord>>,
    ) -> Option<(ActorId, SessionId)> {
        let sessions =
            sessions_cache.get_or_insert_with(|| self.registry.active_or_recent_sessions());

        let mut visited = HashSet::with_capacity(MAX_LINEAGE_DEPTH);
        let mut cur = pid;
        let mut saw_antigravity_ls = live.is_agy_ls;

        for depth in 0..MAX_LINEAGE_DEPTH {
            if cur <= 1 || !visited.insert(cur) {
                break;
            }

            let (cur_ppid, cur_starttime, cur_comm, cur_dir) = if depth == 0 {
                (live.tool.ppid, live.starttime, None, live.proc_dir.clone())
            } else {
                let cdir = self.proc_root.join(cur.to_string());
                let Some(raw_stat) = read_bounded_utf8(&cdir.join("stat")) else {
                    break;
                };
                let Some(parsed) = parse_proc_stat(&raw_stat) else {
                    break;
                };
                (parsed.ppid, parsed.starttime, Some(parsed.comm), cdir)
            };

            if let Some(rec) = sessions.iter().find(|rec| {
                rec.root_pid == cur
                    && (cur_starttime == 0
                        || rec.root_starttime == 0
                        || cur_starttime == rec.root_starttime)
            }) {
                return Some((rec.actor_id.clone(), rec.session_id.clone()));
            }

            if depth > 0 && !saw_antigravity_ls {
                let exe_cleaned = read_exe_path_string(&self.proc_root, &cur_dir);
                let exe_base = exe_cleaned
                    .as_deref()
                    .and_then(|s| exe_basename_from_path(Path::new(s)))
                    .or_else(|| cur_comm.clone())
                    .unwrap_or_default();
                if is_antigravity_language_server(
                    exe_cleaned.as_deref(),
                    &exe_base,
                    cur_comm.as_deref(),
                ) {
                    saw_antigravity_ls = true;
                }
            }

            cur = cur_ppid;
        }

        if saw_antigravity_ls {
            Some((
                ActorId::new("agent:antigravity"),
                SessionId::new("antigravity-shared"),
            ))
        } else {
            None
        }
    }

    fn resolve_session_token_env(
        &self,
        proc_dir: &Path,
        now_ns: i64,
    ) -> Option<ControlledSessionRecord> {
        let token = read_whitelisted_session_token(&proc_dir.join("environ"))?;
        self.registry.load_valid_by_token(&token, now_ns)
    }

    fn update_cache_live(
        &self,
        pid: u32,
        starttime: u64,
        tool: ToolContext,
        actor_session: Option<(ActorId, SessionId)>,
        preserve_same_process_session: bool,
    ) {
        let now = Instant::now();
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let merged_session = if preserve_same_process_session && actor_session.is_none() {
            if let Some(existing) = cache.get(pid, now) {
                if existing.starttime == starttime {
                    existing.actor_session
                } else {
                    cache.remove(pid);
                    None
                }
            } else {
                None
            }
        } else {
            if let Some(existing) = cache.get(pid, now)
                && existing.starttime != starttime
            {
                cache.remove(pid);
            }
            actor_session
        };

        cache.put(
            pid,
            CachedPidEntry {
                starttime,
                tool,
                actor_session: merged_session,
                cached_at: now,
            },
        );
    }

    fn lookup_cached(&self, pid: u32) -> Option<CachedPidEntry> {
        let now = Instant::now();
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.get(pid, now)
    }
}

impl AttributionProbe for LinuxAttributionProbe {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        let view = self.get_view(view_id);

        // 1) Isolated per-session mount view (`L3` + `MountView`).
        if let Some(ref reg) = view
            && reg.kind == ViewKind::IsolatedSession
        {
            let tool = if pid == 0 {
                unknown_tool(0)
            } else if let Some(live) = self.probe_live_pid(pid) {
                let t = live.tool.clone();
                self.update_cache_live(pid, live.starttime, live.tool, None, true);
                t
            } else if let Some(cached) = self.lookup_cached(pid) {
                cached.tool
            } else {
                unknown_tool(pid)
            };

            return Ok(AttributedIdentity {
                actor_id: reg.default_actor.clone(),
                session_id: reg.default_session.clone(),
                tool,
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            });
        }

        let (default_actor, default_session) = match view {
            Some(reg) => (reg.default_actor, reg.default_session),
            None => (ActorId::new("user:local"), SessionId::new("local")),
        };

        if pid == 0 {
            return Ok(AttributedIdentity {
                actor_id: default_actor,
                session_id: default_session,
                tool: unknown_tool(0),
                trust_level: TrustLevel::L1,
                evidence: EvidenceSource::UntrackedUid,
            });
        }

        // 2) Shared mount view with live `/proc/<pid>`.
        if let Some(live) = self.probe_live_pid(pid) {
            let now_ns = now_unix_ns();
            let mut sessions_cache: Option<Vec<ControlledSessionRecord>> = None;

            // 2a) L3 `CgroupScope`
            if let Some(rec) =
                self.resolve_cgroup_scope(&live.proc_dir, now_ns, &mut sessions_cache)
            {
                let pair = (rec.actor_id.clone(), rec.session_id.clone());
                self.update_cache_live(pid, live.starttime, live.tool.clone(), Some(pair), false);
                return Ok(AttributedIdentity {
                    actor_id: rec.actor_id,
                    session_id: rec.session_id,
                    tool: live.tool,
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::CgroupScope,
                });
            }

            // 2b) L2 `ProcLineage`
            if let Some((actor_id, session_id)) =
                self.resolve_proc_lineage(pid, &live, &mut sessions_cache)
            {
                let pair = (actor_id.clone(), session_id.clone());
                self.update_cache_live(pid, live.starttime, live.tool.clone(), Some(pair), false);
                return Ok(AttributedIdentity {
                    actor_id,
                    session_id,
                    tool: live.tool,
                    trust_level: TrustLevel::L2,
                    evidence: EvidenceSource::ProcLineage,
                });
            }

            // 2c) L1 `SessionToken`
            if let Some(rec) = self.resolve_session_token_env(&live.proc_dir, now_ns) {
                let pair = (rec.actor_id.clone(), rec.session_id.clone());
                self.update_cache_live(pid, live.starttime, live.tool.clone(), Some(pair), false);
                return Ok(AttributedIdentity {
                    actor_id: rec.actor_id,
                    session_id: rec.session_id,
                    tool: live.tool,
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::SessionToken,
                });
            }

            // 2d) L1 `UntrackedUid` (overwrites any stale reused-PID cache entry with `None`)
            self.update_cache_live(pid, live.starttime, live.tool.clone(), None, false);
            return Ok(AttributedIdentity {
                actor_id: default_actor,
                session_id: default_session,
                tool: live.tool,
                trust_level: TrustLevel::L1,
                evidence: EvidenceSource::UntrackedUid,
            });
        }

        // 3) Shared mount view where `/proc/<pid>` has already exited (`ENOENT`).
        if let Some(cached) = self.lookup_cached(pid)
            && let Some((actor_id, session_id)) = cached.actor_session
        {
            return Ok(AttributedIdentity {
                actor_id,
                session_id,
                tool: cached.tool,
                trust_level: TrustLevel::L1,
                evidence: EvidenceSource::PidCache,
            });
        }

        Ok(AttributedIdentity {
            actor_id: default_actor,
            session_id: default_session,
            tool: unknown_tool(pid),
            trust_level: TrustLevel::L1,
            evidence: EvidenceSource::UntrackedUid,
        })
    }
}

#[derive(Debug)]
struct LiveProcessSnapshot {
    proc_dir: PathBuf,
    starttime: u64,
    is_agy_ls: bool,
    tool: ToolContext,
}

fn unknown_tool(pid: u32) -> ToolContext {
    ToolContext {
        tool_name: "unknown".to_string(),
        pid,
        ppid: 0,
        exe_basename: "unknown".to_string(),
    }
}

fn read_bounded_utf8(path: &Path) -> Option<String> {
    let f = File::open(path).ok()?;
    let mut buf = Vec::new();
    f.take(MAX_PROC_FILE_BYTES).read_to_end(&mut buf).ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn read_exe_path_string(proc_root: &Path, proc_dir: &Path) -> Option<String> {
    let exe_link = proc_dir.join("exe");
    if let Ok(target) = fs::read_link(&exe_link) {
        let raw = target.to_string_lossy();
        let cleaned = strip_deleted_suffix(&raw);
        if !cleaned.is_empty() {
            return Some(cleaned.to_string());
        }
    }
    if proc_root != Path::new("/proc")
        && let Some(raw) = read_bounded_utf8(&exe_link)
    {
        let trimmed = raw.trim_end_matches(['\r', '\n']);
        let cleaned = strip_deleted_suffix(trimmed);
        if !cleaned.is_empty() {
            return Some(cleaned.to_string());
        }
    }
    None
}

fn is_antigravity_language_server(
    exe_cleaned: Option<&str>,
    exe_basename: &str,
    comm: Option<&str>,
) -> bool {
    exe_basename.starts_with("language_server")
        || exe_cleaned.is_some_and(|p| p.contains(".antigravity-server"))
        || comm.is_some_and(|c| c.starts_with("language_server"))
}

fn read_cmdline_args(cmdline_path: &Path) -> Vec<String> {
    let Ok(f) = File::open(cmdline_path) else {
        return Vec::new();
    };
    let mut buf = Vec::new();
    if f.take(MAX_PROC_FILE_BYTES).read_to_end(&mut buf).is_err() || buf.is_empty() {
        return Vec::new();
    }
    buf.split(|&b| b == 0)
        .filter(|seg| !seg.is_empty())
        .map(|seg| String::from_utf8_lossy(seg).into_owned())
        .collect()
}

fn cmdline_invokes_pytest(args: &[String]) -> bool {
    if args
        .iter()
        .any(|arg| Path::new(arg).file_name().and_then(|n| n.to_str()) == Some("pytest"))
    {
        return true;
    }
    args.windows(2).any(|pair| {
        pair[0] == "-m"
            && (pair[1] == "pytest"
                || Path::new(&pair[1]).file_name().and_then(|n| n.to_str()) == Some("pytest"))
    })
}

fn extract_cgroup_v2_scope_unit(raw: &str) -> Option<&str> {
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("0::") {
            let cg_path = rest.trim();
            if let Some(seg) = cg_path.rsplit('/').find(|seg| seg.ends_with(".scope")) {
                return Some(seg);
            }
        }
    }
    None
}

/// Streams `<proc_root>/<pid>/environ` up to 64 KiB and extracts ONLY `EPOCHFS_SESSION_TOKEN=<hex>`.
///
/// Privacy invariant (§5.9): non-matching environment variables are skipped byte-by-byte in place
/// and are never copied into a `String`, `Vec`, log, or error payload.
fn read_whitelisted_session_token(environ_path: &Path) -> Option<String> {
    #[derive(Clone, Copy)]
    enum ScanState {
        MatchPrefix(usize),
        ReadToken { len: usize, valid: bool },
        SkipEntry,
    }

    let f = File::open(environ_path).ok()?;
    let mut reader = f.take(MAX_PROC_FILE_BYTES);
    let mut chunk = [0u8; 4096];
    let mut token_buf = [0u8; 64];
    let mut state = ScanState::MatchPrefix(0);
    let mut matched_token: Option<String> = None;

    loop {
        let n = match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        };

        for &b in &chunk[..n] {
            if b == 0 {
                if let ScanState::ReadToken { len, valid: true } = state
                    && (16..=64).contains(&len)
                    && let Ok(s) = std::str::from_utf8(&token_buf[..len])
                {
                    matched_token = Some(s.to_string());
                }
                state = ScanState::MatchPrefix(0);
                continue;
            }

            state = match state {
                ScanState::MatchPrefix(idx) => {
                    if b == ENV_SESSION_TOKEN_PREFIX[idx] {
                        let next_idx = idx + 1;
                        if next_idx == ENV_SESSION_TOKEN_PREFIX.len() {
                            ScanState::ReadToken {
                                len: 0,
                                valid: true,
                            }
                        } else {
                            ScanState::MatchPrefix(next_idx)
                        }
                    } else {
                        ScanState::SkipEntry
                    }
                }
                ScanState::ReadToken { len, valid } => {
                    if valid && len < token_buf.len() && matches!(b, b'0'..=b'9' | b'a'..=b'f') {
                        token_buf[len] = b;
                        ScanState::ReadToken {
                            len: len + 1,
                            valid: true,
                        }
                    } else {
                        ScanState::ReadToken { len, valid: false }
                    }
                }
                ScanState::SkipEntry => ScanState::SkipEntry,
            };
        }
    }

    // Handle trailing entry without terminating NUL byte.
    if let ScanState::ReadToken { len, valid: true } = state
        && (16..=64).contains(&len)
        && let Ok(s) = std::str::from_utf8(&token_buf[..len])
    {
        matched_token = Some(s.to_string());
    }

    chunk.fill(0);
    matched_token
}

/// Options for launching a controlled session via [`LinuxSessionLauncher`] (§5.10).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchOptions {
    pub spec: LaunchSpec,
    pub allow_cgroup: bool,
    pub runtime_dir: Option<PathBuf>,
}

/// Probes whether user-level `systemd` scopes can be launched on the current host.
#[must_use]
pub fn systemd_user_usable() -> bool {
    let systemctl_ok = with_tracked_probe_child(|| {
        Command::new("systemctl")
            .args(["--user", "show-environment"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    });
    if !systemctl_ok {
        return false;
    }
    with_tracked_probe_child(|| {
        Command::new("systemd-run")
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    })
}

fn with_tracked_probe_child(spawn_fn: impl FnOnce() -> io::Result<std::process::Child>) -> bool {
    let Ok(mut child) = spawn_fn() else {
        return false;
    };
    let pid = child.id();
    register_active_launcher_pid(pid);
    let ok = child.wait().map(|st| st.success()).unwrap_or(false);
    unregister_active_launcher_pid(pid);
    ok
}

fn register_active_launcher_pid(pid: u32) {
    let mut guard = ACTIVE_LAUNCHER_PIDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.get_or_insert_with(HashSet::new).insert(pid);
}

fn unregister_active_launcher_pid(pid: u32) {
    let mut guard = ACTIVE_LAUNCHER_PIDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(set) = guard.as_mut() {
        set.remove(&pid);
    }
}

extern "C" fn forward_signal_to_child(sig: libc::c_int) {
    let pid = FOREGROUND_CHILD_PID.load(Ordering::SeqCst);
    if pid > 0 {
        // SAFETY: `libc::kill` and atomic load are async-signal-safe per POSIX.
        unsafe {
            let _ = libc::kill(pid, sig);
        }
    }
}

fn install_signal_forwarder_once() {
    SIGNAL_FORWARDER_INIT.call_once(|| {
        for sig in [libc::SIGINT, libc::SIGTERM] {
            // SAFETY: Querying existing disposition and installing an async-signal-safe handler
            // only when currently `SIG_DFL` preserves custom handlers installed by embedders.
            unsafe {
                let mut old_act: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(sig, std::ptr::null(), &mut old_act) == 0
                    && old_act.sa_sigaction == libc::SIG_DFL
                {
                    let mut act: libc::sigaction = std::mem::zeroed();
                    act.sa_sigaction = forward_signal_to_child as *const () as usize;
                    libc::sigemptyset(&mut act.sa_mask);
                    act.sa_flags = libc::SA_RESTART;
                    let _ = libc::sigaction(sig, &act, std::ptr::null_mut());
                }
            }
        }
    });
}

fn reap_reparented_orphans() {
    let other_active: HashSet<u32> = {
        let guard = ACTIVE_LAUNCHER_PIDS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone().unwrap_or_default()
    };

    if other_active.is_empty() {
        loop {
            let mut status: libc::c_int = 0;
            // SAFETY: Non-blocking `waitpid(-1, ..., WNOHANG)` reaps exited reparented zombies.
            let pid = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
            if pid <= 0 {
                break;
            }
        }
        return;
    }

    // Multi-threaded safety: only reap children not currently owned by another active launcher call.
    let self_pid = std::process::id();
    if let Ok(tasks) = fs::read_dir("/proc/self/task") {
        for task in tasks.flatten() {
            if let Ok(children_raw) = fs::read_to_string(task.path().join("children")) {
                for tok in children_raw.split_whitespace() {
                    if let Ok(cpid) = tok.parse::<u32>()
                        && cpid != self_pid
                        && !other_active.contains(&cpid)
                    {
                        let mut status: libc::c_int = 0;
                        // SAFETY: `cpid > 0` is a non-tracked child of this process.
                        unsafe {
                            let _ = libc::waitpid(cpid as libc::pid_t, &mut status, libc::WNOHANG);
                        }
                    }
                }
            }
        }
    }
}

fn validate_launch_identifier(name: &str, value: &str) -> CoreResult<()> {
    if value.is_empty() {
        return Err(EpochError::InvalidArgument(format!(
            "{name} must not be empty"
        )));
    }
    if value.chars().any(char::is_control) {
        return Err(EpochError::InvalidArgument(format!(
            "{name} must not contain NUL or control characters"
        )));
    }
    Ok(())
}

/// Controlled session launcher implementing `epochfs run` (`cgroup` scope + `subreaper` + token).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LinuxSessionLauncher;

impl LinuxSessionLauncher {
    /// Creates a [`LinuxSessionLauncher`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Runs `opts.spec` inside a controlled attribution session and returns its exact exit code
    /// (`128 + signal` when terminated by a signal).
    pub fn run_with_options(&self, opts: &LaunchOptions) -> CoreResult<i32> {
        let spec = &opts.spec;
        validate_launch_identifier("actor_id", spec.actor_id.as_str())?;
        validate_launch_identifier("session_id", spec.session_id.as_str())?;

        if spec.command.is_empty() || spec.command[0].is_empty() {
            return Err(EpochError::InvalidArgument(
                "launch command must not be empty".to_string(),
            ));
        }
        if spec.command.iter().any(|arg| arg.contains('\0')) {
            return Err(EpochError::InvalidArgument(
                "launch command arguments must not contain NUL bytes".to_string(),
            ));
        }

        let workdir_meta = fs::metadata(&spec.workdir).map_err(|e| {
            EpochError::InvalidArgument(format!(
                "workdir '{}' does not exist or is inaccessible: {e}",
                spec.workdir.display()
            ))
        })?;
        if !workdir_meta.is_dir() {
            return Err(EpochError::InvalidArgument(format!(
                "workdir '{}' is not a directory",
                spec.workdir.display()
            )));
        }

        // SAFETY: `PR_SET_CHILD_SUBREAPER` takes integer `1` to mark this process as a subreaper.
        let prctl_rc = unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
        if prctl_rc != 0 {
            return Err(EpochError::Platform(format!(
                "prctl(PR_SET_CHILD_SUBREAPER) failed: {}",
                io::Error::last_os_error()
            )));
        }

        let root_pid = std::process::id();
        let root_starttime = fs::read_to_string("/proc/self/stat")
            .ok()
            .and_then(|raw| parse_proc_stat(&raw))
            .map(|st| st.starttime)
            .unwrap_or(0);

        let runtime_dir = match &opts.runtime_dir {
            Some(dir) => dir.clone(),
            None => default_runtime_dir()?,
        };
        let registry = SessionRegistry::new(runtime_dir);

        let use_cgroup = opts.allow_cgroup && systemd_user_usable();
        let token = SessionRegistry::generate_token();
        let unit = format!("epochfs-run-{token}.scope");

        let rec = ControlledSessionRecord {
            token: token.clone(),
            actor_id: spec.actor_id.clone(),
            session_id: spec.session_id.clone(),
            root_pid,
            root_starttime,
            cgroup_scope: use_cgroup.then(|| unit.clone()),
            created_ns: now_unix_ns(),
            ended_ns: None,
        };
        registry.register(&rec)?;

        install_signal_forwarder_once();

        let mut cmd = if use_cgroup {
            let mut c = Command::new("systemd-run");
            c.args([
                "--user",
                "--scope",
                &format!("--unit={unit}"),
                "--collect",
                "--quiet",
                "--",
            ]);
            c.args(&spec.command);
            c
        } else {
            let mut c = Command::new(&spec.command[0]);
            c.args(&spec.command[1..]);
            c
        };

        cmd.current_dir(&spec.workdir)
            .env("EPOCHFS_SESSION_TOKEN", &token)
            .env("EPOCHFS_ACTOR", spec.actor_id.as_str())
            .env("EPOCHFS_SESSION", spec.session_id.as_str());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let _ = registry.mark_ended(&token, now_unix_ns());
                return Err(EpochError::Io(err));
            }
        };

        let child_pid = child.id();
        register_active_launcher_pid(child_pid);
        FOREGROUND_CHILD_PID.store(child_pid as i32, Ordering::SeqCst);

        let wait_res = child.wait();

        let _ = FOREGROUND_CHILD_PID.compare_exchange(
            child_pid as i32,
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        unregister_active_launcher_pid(child_pid);
        reap_reparented_orphans();

        let ended_res = registry.mark_ended(&token, now_unix_ns());
        let status = wait_res?;
        ended_res?;

        let code = if let Some(code) = status.code() {
            code
        } else if let Some(sig) = status.signal() {
            128 + sig
        } else {
            1
        };
        Ok(code)
    }
}

impl LauncherRuntime for LinuxSessionLauncher {
    fn spawn_session(&self, spec: &LaunchSpec) -> CoreResult<i32> {
        self.run_with_options(&LaunchOptions {
            spec: spec.clone(),
            allow_cgroup: true,
            runtime_dir: None,
        })
    }
}

// ---------------------------------------------------------------------------
// Minimal RFC 8259 JSON encoder/decoder for `ControlledSessionRecord`
// ---------------------------------------------------------------------------

fn write_json_escaped_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let b = c as u8;
                out.push_str("\\u00");
                out.push(HEX_LOWER[(b >> 4) as usize] as char);
                out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn encode_session_record_json(rec: &ControlledSessionRecord) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(256);
    out.push_str("{\n  \"token\": ");
    write_json_escaped_str(&mut out, &rec.token);
    out.push_str(",\n  \"actor_id\": ");
    write_json_escaped_str(&mut out, rec.actor_id.as_str());
    out.push_str(",\n  \"session_id\": ");
    write_json_escaped_str(&mut out, rec.session_id.as_str());
    let _ = write!(
        out,
        ",\n  \"root_pid\": {},\n  \"root_starttime\": {},\n  \"cgroup_scope\": ",
        rec.root_pid, rec.root_starttime
    );
    match &rec.cgroup_scope {
        Some(scope) => write_json_escaped_str(&mut out, scope),
        None => out.push_str("null"),
    }
    let _ = write!(
        out,
        ",\n  \"created_ns\": {},\n  \"ended_ns\": ",
        rec.created_ns
    );
    match rec.ended_ns {
        Some(ns) => {
            let _ = write!(out, "{ns}");
        }
        None => out.push_str("null"),
    }
    out.push_str("\n}\n");
    out
}

fn decode_session_record_json(raw: &str) -> Option<ControlledSessionRecord> {
    let mut p = JsonCursor::new(raw);
    p.skip_ws();
    p.consume_byte(b'{')?;
    p.skip_ws();

    let mut token: Option<String> = None;
    let mut actor_id: Option<String> = None;
    let mut session_id: Option<String> = None;
    let mut root_pid: Option<u32> = None;
    let mut root_starttime: Option<u64> = None;
    let mut cgroup_scope: Option<String> = None;
    let mut created_ns: Option<i64> = None;
    let mut ended_ns: Option<i64> = None;

    if p.peek() == Some(b'}') {
        p.pos += 1;
    } else {
        loop {
            p.skip_ws();
            let key = p.parse_string()?;
            p.skip_ws();
            p.consume_byte(b':')?;
            p.skip_ws();

            match key.as_str() {
                "token" => token = Some(p.parse_string()?),
                "actor_id" => actor_id = Some(p.parse_string()?),
                "session_id" => session_id = Some(p.parse_string()?),
                "root_pid" => root_pid = Some(p.parse_u64()?.try_into().ok()?),
                "root_starttime" => root_starttime = Some(p.parse_u64()?),
                "cgroup_scope" => cgroup_scope = p.parse_opt_string()?,
                "created_ns" => created_ns = Some(p.parse_i64()?),
                "ended_ns" => ended_ns = p.parse_opt_i64()?,
                _ => p.skip_value()?,
            }

            p.skip_ws();
            match p.peek()? {
                b',' => {
                    p.pos += 1;
                }
                b'}' => {
                    p.pos += 1;
                    break;
                }
                _ => return None,
            }
        }
    }

    p.skip_ws();
    if p.pos != p.bytes.len() {
        return None;
    }

    let tok = token?;
    if !is_valid_token(&tok) {
        return None;
    }
    let actor = actor_id?;
    let session = session_id?;
    if actor.is_empty() || session.is_empty() {
        return None;
    }

    Some(ControlledSessionRecord {
        token: tok,
        actor_id: ActorId::new(actor),
        session_id: SessionId::new(session),
        root_pid: root_pid?,
        root_starttime: root_starttime?,
        cgroup_scope,
        created_ns: created_ns?,
        ended_ns,
    })
}

struct JsonCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(s: &'a str) -> Self {
        Self {
            bytes: s.as_bytes(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn consume_byte(&mut self, expected: u8) -> Option<()> {
        if self.peek() == Some(expected) {
            self.pos += 1;
            Some(())
        } else {
            None
        }
    }

    fn consume_literal(&mut self, lit: &[u8]) -> Option<()> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Some(())
        } else {
            None
        }
    }

    fn parse_hex4(&mut self) -> Option<u16> {
        let slice = self.bytes.get(self.pos..self.pos + 4)?;
        let mut val = 0u16;
        for &b in slice {
            let digit = match b {
                b'0'..=b'9' => u16::from(b - b'0'),
                b'a'..=b'f' => u16::from(b - b'a' + 10),
                b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return None,
            };
            val = (val << 4) | digit;
        }
        self.pos += 4;
        Some(val)
    }

    fn parse_string(&mut self) -> Option<String> {
        self.consume_byte(b'"')?;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Some(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.bytes.get(self.pos)?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\x08'),
                    b'f' => out.push('\x0c'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let u = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&u) {
                            self.consume_literal(b"\\u")?;
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return None;
                            }
                            let cp = 0x10000
                                + (((u32::from(u) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
                            out.push(char::from_u32(cp)?);
                        } else {
                            out.push(char::from_u32(u32::from(u))?);
                        }
                    }
                    _ => return None,
                }
            } else if b < 0x20 {
                return None;
            } else {
                let rest = std::str::from_utf8(&self.bytes[self.pos..]).ok()?;
                let ch = rest.chars().next()?;
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        None
    }

    fn parse_opt_string(&mut self) -> Option<Option<String>> {
        if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
            self.pos += 4;
            Some(None)
        } else {
            Some(Some(self.parse_string()?))
        }
    }

    fn read_int_token(&mut self) -> Option<&'a str> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digit_start = self.pos;
        while let Some(b'0'..=b'9') = self.peek() {
            self.pos += 1;
        }
        if self.pos == digit_start {
            return None;
        }
        std::str::from_utf8(&self.bytes[start..self.pos]).ok()
    }

    fn parse_u64(&mut self) -> Option<u64> {
        self.read_int_token()?.parse::<u64>().ok()
    }

    fn parse_i64(&mut self) -> Option<i64> {
        self.read_int_token()?.parse::<i64>().ok()
    }

    fn parse_opt_i64(&mut self) -> Option<Option<i64>> {
        if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
            self.pos += 4;
            Some(None)
        } else {
            Some(Some(self.parse_i64()?))
        }
    }

    fn skip_value(&mut self) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'"' => {
                let _ = self.parse_string()?;
                Some(())
            }
            b'{' => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Some(());
                }
                loop {
                    self.skip_ws();
                    let _ = self.parse_string()?;
                    self.skip_ws();
                    self.consume_byte(b':')?;
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.pos += 1,
                        b'}' => {
                            self.pos += 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Some(());
                }
                loop {
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.pos += 1,
                        b']' => {
                            self.pos += 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            b't' => self.consume_literal(b"true"),
            b'f' => self.consume_literal(b"false"),
            b'n' => self.consume_literal(b"null"),
            b'-' | b'0'..=b'9' => {
                while let Some(b) = self.peek() {
                    if matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
                Some(())
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_stat_handles_spaces_and_parens_in_comm() {
        let line = "4242 (opt (test) 1) R 1234 4242 1234 0 -1 4194304 10 0 0 0 1 0 0 0 20 0 1 0 100 1000 50";
        let info = parse_proc_stat(line).expect("should parse tricky comm");
        assert_eq!(info.comm, "opt (test) 1");
        assert_eq!(info.ppid, 1234);
        assert_eq!(info.starttime, 100);
    }

    #[test]
    fn parse_proc_stat_short_synthetic_line_defaults_starttime_to_zero() {
        let short = "42 (bash) S 1 42 42";
        let info = parse_proc_stat(short).expect("short synthetic stat should parse");
        assert_eq!(info.comm, "bash");
        assert_eq!(info.ppid, 1);
        assert_eq!(info.starttime, 0);
    }

    #[test]
    fn parse_proc_stat_rejects_malformed_lines() {
        assert!(parse_proc_stat("").is_none());
        assert!(parse_proc_stat("42 no_parens R 1").is_none());
        assert!(parse_proc_stat("42 )backwards( R 1").is_none());
        assert!(parse_proc_stat("42 (app) R not_a_pid").is_none());
    }

    #[test]
    fn probe_caller_handles_zero_and_current_process() {
        let (actor, session, tool, trust, evidence) = probe_caller(0, 1000);
        assert_eq!(actor.as_str(), "user:local");
        assert_eq!(session.as_str(), "local");
        assert_eq!(tool.pid, 0);
        assert_eq!(tool.ppid, 0);
        assert_eq!(tool.tool_name, "unknown");
        assert_eq!(tool.exe_basename, "unknown");
        assert_eq!(trust, TrustLevel::L1);
        assert_eq!(evidence, EvidenceSource::UntrackedUid);

        let pid = std::process::id();
        let (_, _, cur_tool, cur_trust, cur_evidence) = probe_caller(pid, 1000);
        assert_eq!(cur_tool.pid, pid);
        assert_ne!(cur_tool.ppid, 0);
        assert_ne!(cur_tool.exe_basename, "unknown");
        assert_eq!(cur_tool.tool_name, cur_tool.exe_basename);
        assert_eq!(cur_trust, TrustLevel::L1);
        assert_eq!(cur_evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn probe_caller_handles_missing_pid_gracefully() {
        let (_, _, tool, trust, evidence) = probe_caller(u32::MAX, 1000);
        assert_eq!(tool.pid, u32::MAX);
        assert_eq!(tool.ppid, 0);
        assert_eq!(tool.tool_name, "unknown");
        assert_eq!(tool.exe_basename, "unknown");
        assert_eq!(trust, TrustLevel::L1);
        assert_eq!(evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn exe_basename_strips_deleted_suffix() {
        assert_eq!(
            exe_basename_from_path(Path::new("/usr/bin/static_patcher (deleted)")).as_deref(),
            Some("static_patcher")
        );
        assert_eq!(
            exe_basename_from_path(Path::new("/tmp/mytool")).as_deref(),
            Some("mytool")
        );
    }

    #[test]
    fn pid_lru_cache_enforces_capacity_and_lru_order() {
        let mut cache = PidLruCache::new(3, Duration::from_secs(5));
        let now = Instant::now();
        for pid in 1..=3 {
            cache.put(
                pid,
                CachedPidEntry {
                    starttime: u64::from(pid),
                    tool: unknown_tool(pid),
                    actor_session: None,
                    cached_at: now,
                },
            );
        }
        assert_eq!(cache.len(), 3);
        // Touch PID 1 so PID 2 becomes the least-recently-used entry.
        assert!(cache.get(1, now).is_some());
        cache.put(
            4,
            CachedPidEntry {
                starttime: 4,
                tool: unknown_tool(4),
                actor_session: None,
                cached_at: now,
            },
        );
        assert_eq!(cache.len(), 3);
        assert!(cache.get(2, now).is_none());
        assert!(cache.get(1, now).is_some());
        assert!(cache.get(3, now).is_some());
        assert!(cache.get(4, now).is_some());
    }

    #[test]
    fn json_codec_roundtrips_escaped_and_reordered_fields() {
        let rec = ControlledSessionRecord {
            token: "0123456789abcdef0123456789abcdef".to_string(),
            actor_id: ActorId::new("agent:antigravity/\"quote\"\\slash"),
            session_id: SessionId::new("agy-s1"),
            root_pid: 4242,
            root_starttime: 987_654_321,
            cgroup_scope: Some("epochfs-run-0123456789abcdef0123456789abcdef.scope".to_string()),
            created_ns: 1_700_000_000_000_000_000,
            ended_ns: Some(1_700_000_005_000_000_000),
        };
        let encoded = encode_session_record_json(&rec);
        let decoded = decode_session_record_json(&encoded).expect("roundtrip decode");
        assert_eq!(decoded, rec);

        let reordered = r#"{
            "ended_ns": null,
            "extra_ignored": [1, true, {"nested": "ok"}],
            "created_ns": 12345,
            "cgroup_scope": null,
            "root_starttime": 77,
            "root_pid": 99,
            "session_id": "s\u002d1",
            "actor_id": "user:local",
            "token": "abcdef0123456789"
        }"#;
        let parsed = decode_session_record_json(reordered).expect("reordered decode");
        assert_eq!(parsed.token, "abcdef0123456789");
        assert_eq!(parsed.session_id.as_str(), "s-1");
        assert_eq!(parsed.cgroup_scope, None);
        assert_eq!(parsed.ended_ns, None);
    }
}
