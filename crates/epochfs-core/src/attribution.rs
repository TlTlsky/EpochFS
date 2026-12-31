//! Platform-independent controlled session registry, tool normalization, and 5-tier caller
//! attribution state machine decoupled from OS process tables via [`ProcessInspector`].

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::fsutil;
use crate::model::{
    ActorId, EpochError, EvidenceSource, ReadSources, Result, SessionId, ToolContext, TrustLevel,
};
use crate::platform::{AttributedIdentity, AttributionProbe};
use crate::read_source::ReadSourceClassifier;
use crate::runtime::{
    CachedPidEntry, CachedPidResolution, ControlledSessionRecord, DEFAULT_PID_CACHE_CAPACITY,
    DEFAULT_PID_CACHE_TTL, PidLruCache, ViewKind, ViewRegistration, is_valid_session_token,
};

/// Grace window (`30s`) after `ended_ns` during which orphaned/closing handles still match a session.
pub const ENDED_GRACE_WINDOW_NS: i64 = 30_000_000_000;

/// Garbage-collection threshold (`60s`) after `ended_ns` for removing finished session files.
pub const ENDED_GC_THRESHOLD_NS: i64 = 60_000_000_000;

/// Garbage-collection threshold (`24h`) for unended session records whose `root_pid` has exited.
pub const STALE_UNENDED_GC_NS: i64 = 24 * 3600 * 1_000_000_000;

/// Maximum parent-chain hops inspected during lineage resolution.
pub const MAX_LINEAGE_DEPTH: usize = 64;

/// Maximum bytes read from a session record or process metadata file (`64 KiB`).
pub const MAX_PROC_FILE_BYTES: u64 = 64 * 1024;

/// Maximum bytes scanned from `/proc/<pid>/environ` when searching for `EPOCHFS_SESSION_TOKEN` (`2 MiB`).
const MAX_ENVIRON_SCAN_BYTES: usize = 2 * 1024 * 1024;

/// Short-lived directory scan cache TTL (`250ms`) eliminating per-`open()` JSON directory rescans.
pub const SESSION_SCAN_CACHE_TTL: Duration = Duration::from_millis(250);

/// Git-style racy-`mtime` safety window (`25ms`) guarding against coarse filesystem clock ticks.
const RACY_MTIME_WINDOW: Duration = Duration::from_millis(25);

const ENV_SESSION_TOKEN_PREFIX: &[u8] = b"EPOCHFS_SESSION_TOKEN=";
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Returns the current UTC wall-clock timestamp in nanoseconds since `UNIX_EPOCH`.
#[must_use]
pub fn now_unix_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Resolves the default runtime directory for controlled session records:
/// 1. `$EPOCHFS_RUNTIME_DIR` (if set and non-empty),
/// 2. `$XDG_STATE_HOME/epochfs/runtime` (if set and non-empty),
/// 3. `$HOME/.local/state/epochfs/runtime`.
pub fn default_runtime_dir() -> Result<PathBuf> {
    if let Some(val) = std::env::var_os("EPOCHFS_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(val));
    }
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(xdg).join("epochfs/runtime"));
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(home).join(".local/state/epochfs/runtime"));
    }
    #[cfg(windows)]
    if let Some(app_data) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(app_data).join("epochfs/runtime"));
    }
    Err(EpochError::Platform(
        "cannot determine runtime_dir: EPOCHFS_RUNTIME_DIR, XDG_STATE_HOME, and HOME are unset"
            .to_string(),
    ))
}

fn validate_token(token: &str) -> Result<()> {
    if is_valid_session_token(token) {
        Ok(())
    } else {
        Err(EpochError::InvalidArgument(format!(
            "invalid session token '{token}': must be 16..=64 lowercase hex chars [0-9a-f]"
        )))
    }
}

/// Generates a fresh 32-character (128-bit) lowercase hexadecimal session token.
#[must_use]
pub fn generate_session_token() -> String {
    let mut bytes = [0u8; 16];
    if !fill_os_random_bytes(&mut bytes) {
        let mut hasher = blake3::Hasher::new();
        for _ in 0..2 {
            let mut h = RandomState::new().build_hasher();
            h.write_u64(TMP_SEQ.fetch_add(1, Ordering::Relaxed));
            hasher.update(&h.finish().to_le_bytes());
        }
        hasher.update(&now_unix_ns().to_le_bytes());
        hasher.update(&std::process::id().to_le_bytes());
        bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    }

    let mut out = String::with_capacity(32);
    for b in bytes {
        out.push(HEX_LOWER[(b >> 4) as usize] as char);
        out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
    }
    out
}

/// Fills `bytes` from the operating system's cryptographic random number generator
/// (`getrandom` / `/dev/urandom` on Unix, `BCryptGenRandom` on Windows).
///
/// Returns `true` when all bytes were filled from the OS CSPRNG.
pub fn fill_os_random_bytes(bytes: &mut [u8]) -> bool {
    #[cfg(target_os = "linux")]
    {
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
            } else if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            } else {
                break;
            }
        }
        if filled == bytes.len() {
            return true;
        }
    }
    #[cfg(unix)]
    {
        if let Ok(mut urandom) = std::fs::File::open("/dev/urandom")
            && urandom.read_exact(bytes).is_ok()
        {
            return true;
        }
        false
    }
    #[cfg(windows)]
    {
        const BCRYPT_USE_SYSTEM_PREFERRED_RNG: u32 = 0x0000_0002;
        #[link(name = "bcrypt")]
        unsafe extern "system" {
            fn BCryptGenRandom(
                h_algorithm: *mut std::ffi::c_void,
                pb_buffer: *mut u8,
                cb_buffer: u32,
                dw_flags: u32,
            ) -> i32;
        }
        let Ok(len) = u32::try_from(bytes.len()) else {
            return false;
        };
        // SAFETY: `bytes` is a valid writable buffer of `len` bytes; passing NULL algorithm handle
        // with `BCRYPT_USE_SYSTEM_PREFERRED_RNG` queries the OS system-preferred CSPRNG.
        let status = unsafe {
            BCryptGenRandom(
                std::ptr::null_mut(),
                bytes.as_mut_ptr(),
                len,
                BCRYPT_USE_SYSTEM_PREFERRED_RNG,
            )
        };
        return status >= 0;
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = bytes;
        false
    }
}

// ---------------------------------------------------------------------------
// 1. Controlled session registry with 250ms + `mtime` hot-path scan cache
// ---------------------------------------------------------------------------

type PidLivenessFn = Arc<dyn Fn(u32, u64) -> bool + Send + Sync>;

#[derive(Debug, Clone)]
struct CachedSessionScan {
    scanned_at: Instant,
    dir_mtime: Option<SystemTime>,
    records: Vec<ControlledSessionRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordLifecycle {
    ActiveOrGrace,
    ExpiredKeepFile,
    GarbageCollect,
}

/// Filesystem-backed registry of controlled sessions stored at `<runtime_dir>/sessions/<token>.json`.
///
/// Maintains a short-lived (`250ms` + `sessions_dir` `mtime`) in-memory scan cache so hot-path VFS
/// `open()` calls avoid re-reading and re-parsing session JSON files on every request.
#[derive(Clone)]
pub struct SessionRegistry {
    runtime_dir: PathBuf,
    liveness_check: Option<PidLivenessFn>,
    scan_cache: Arc<Mutex<Option<CachedSessionScan>>>,
    mutation_gen: Arc<AtomicU64>,
}

impl fmt::Debug for SessionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionRegistry")
            .field("runtime_dir", &self.runtime_dir)
            .field("has_liveness_check", &self.liveness_check.is_some())
            .finish()
    }
}

impl SessionRegistry {
    /// Creates a `SessionRegistry` rooted at `runtime_dir`.
    #[must_use]
    pub fn new(runtime_dir: PathBuf) -> Self {
        Self {
            runtime_dir,
            liveness_check: None,
            scan_cache: Arc::new(Mutex::new(None)),
            mutation_gen: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Creates a `SessionRegistry` using [`default_runtime_dir`].
    pub fn with_default_runtime() -> Result<Self> {
        Ok(Self::new(default_runtime_dir()?))
    }

    /// Creates a `SessionRegistry` delegating 24h stale-PID liveness checks to `inspector`.
    #[must_use]
    pub fn with_inspector<I: ProcessInspector + 'static>(
        runtime_dir: PathBuf,
        inspector: Arc<I>,
    ) -> Self {
        Self::with_liveness_check(
            runtime_dir,
            Arc::new(move |pid, starttime| inspector.is_pid_alive_with_starttime(pid, starttime)),
        )
    }

    /// Creates a `SessionRegistry` with a custom `(pid, expected_starttime) -> bool` liveness callback.
    #[must_use]
    pub fn with_liveness_check(runtime_dir: PathBuf, check: PidLivenessFn) -> Self {
        Self {
            runtime_dir,
            liveness_check: Some(check),
            scan_cache: Arc::new(Mutex::new(None)),
            mutation_gen: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Generates a 32-character lowercase hexadecimal session token.
    #[must_use]
    pub fn generate_token() -> String {
        generate_session_token()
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

    /// Returns a monotonic counter incremented whenever local session mutations or external misses invalidate the cache.
    #[must_use]
    pub fn mutation_gen(&self) -> u64 {
        self.mutation_gen.load(Ordering::Acquire)
    }

    /// Immediately invalidates the cached `sessions_dir` scan.
    pub fn invalidate_cache(&self) {
        let mut guard = self.scan_cache.lock().unwrap_or_else(|p| p.into_inner());
        *guard = None;
        self.mutation_gen.fetch_add(1, Ordering::Release);
    }

    fn ensure_sessions_dir(&self) -> Result<PathBuf> {
        fsutil::ensure_private_dir(&self.runtime_dir, 0o700)?;
        let sessions = self.sessions_dir();
        fsutil::ensure_private_dir(&sessions, 0o700)?;
        Ok(sessions)
    }

    fn record_path(&self, token: &str) -> PathBuf {
        self.sessions_dir().join(format!("{token}.json"))
    }

    /// Atomically persists `rec` to `<runtime_dir>/sessions/<token>.json` (`0700` dir, `0600` file,
    /// symlink-safe `.tmp` `create_new` + `sync_all` + `rename` + dir `fsync`) and invalidates the scan cache.
    pub fn register(&self, rec: &ControlledSessionRecord) -> Result<()> {
        rec.validate()?;

        let sessions_dir = self.ensure_sessions_dir()?;
        let dst_path = sessions_dir.join(format!("{}.json", rec.token));

        let reject_non_regular = |p: &Path| -> Result<()> {
            match fs::symlink_metadata(p) {
                Ok(m) if m.file_type().is_symlink() || m.is_dir() => Err(EpochError::Storage(
                    format!("refusing non-regular file or symlink at '{}'", p.display()),
                )),
                Ok(_) => Ok(()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(EpochError::Io(e)),
            }
        };
        reject_non_regular(&dst_path)?;

        let pid = std::process::id();
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = sessions_dir.join(format!(".{}.json.tmp.{pid}.{seq}", rec.token));
        let mut payload = serde_json::to_vec_pretty(rec)?;
        payload.push(b'\n');

        let write_res = (|| -> Result<()> {
            let mut opts = OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            fsutil::open_nofollow(&mut opts);
            let mut file = opts.open(&tmp_path)?;
            fsutil::set_file_mode(&file, 0o600)?;
            file.write_all(&payload)?;
            file.sync_all()?;
            drop(file);

            reject_non_regular(&dst_path)?;
            fs::rename(&tmp_path, &dst_path)?;
            fsutil::fsync_dir(&sessions_dir)?;
            Ok(())
        })();

        if write_res.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        self.invalidate_cache();
        write_res
    }

    /// Marks an existing session record as ended at `ended_ns` via atomic rewrite and invalidates the scan cache.
    pub fn mark_ended(&self, token: &str, ended_ns: i64) -> Result<()> {
        validate_token(token)?;
        let mut rec = self.load_by_token(token).ok_or_else(|| {
            EpochError::NotFound(format!("controlled session token '{token}' not found"))
        })?;
        rec.ended_ns = Some(ended_ns);
        self.register(&rec)
    }

    fn verified_sessions_dir(&self) -> Option<(PathBuf, fs::Metadata)> {
        let verify = |p: &Path| {
            fs::symlink_metadata(p).ok().filter(|m| {
                !m.file_type().is_symlink() && m.is_dir() && has_secure_owner_and_mode(m)
            })
        };
        if verify(&self.runtime_dir).is_none() {
            self.clear_scan_cache_quiet();
            return None;
        }
        let sessions_dir = self.sessions_dir();
        let Some(dir_meta) = verify(&sessions_dir) else {
            self.clear_scan_cache_quiet();
            return None;
        };
        Some((sessions_dir, dir_meta))
    }

    /// Loads a persisted `ControlledSessionRecord` by `token`, refusing invalid tokens, symlinks,
    /// foreign-UID paths, and group/world-accessible directories or files.
    ///
    /// If `rec` was newly written externally within the same filesystem `mtime` tick (absent from
    /// or newer than the in-memory scan cache), invalidates the scan cache so the next scan refreshes.
    #[must_use]
    pub fn load_by_token(&self, token: &str) -> Option<ControlledSessionRecord> {
        if !is_valid_session_token(token) {
            return None;
        }
        let _ = self.verified_sessions_dir()?;
        let path = self.record_path(token);
        let Some(rec) = read_session_file_nofollow(&path) else {
            let mut cache_guard = self.scan_cache.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(ref cached) = *cache_guard
                && cached.records.iter().any(|r| r.token == token)
            {
                *cache_guard = None;
                self.mutation_gen.fetch_add(1, Ordering::Release);
            }
            return None;
        };
        if rec.token != token {
            return None;
        }

        let mut cache_guard = self.scan_cache.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(ref cached) = *cache_guard
            && !cached
                .records
                .iter()
                .any(|r| r.token == rec.token && r.ended_ns == rec.ended_ns)
        {
            *cache_guard = None;
            self.mutation_gen.fetch_add(1, Ordering::Release);
        }
        drop(cache_guard);

        Some(rec)
    }

    fn is_root_pid_alive(&self, pid: u32, expected_starttime: u64) -> bool {
        match &self.liveness_check {
            Some(check) => check(pid, expected_starttime),
            None => false,
        }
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
            && !self.is_root_pid_alive(rec.root_pid, rec.root_starttime)
        {
            RecordLifecycle::GarbageCollect
        } else {
            RecordLifecycle::ActiveOrGrace
        }
    }

    /// Loads `token` and returns `Some(rec)` iff it is currently active or within the 30s grace window,
    /// opportunistically removing stale records eligible for garbage collection.
    #[must_use]
    pub fn load_valid_by_token(&self, token: &str, now_ns: i64) -> Option<ControlledSessionRecord> {
        let rec = self.load_by_token(token)?;
        match self.classify_record_state(&rec, now_ns) {
            RecordLifecycle::ActiveOrGrace => Some(rec),
            RecordLifecycle::ExpiredKeepFile => None,
            RecordLifecycle::GarbageCollect => {
                remove_file_if_regular(&self.record_path(token));
                self.invalidate_cache();
                None
            }
        }
    }

    /// Returns all active sessions plus ended sessions still within the 30-second grace window,
    /// served from the `250ms` + non-racy `sessions_dir` `mtime` cache when valid and otherwise
    /// rescanning `<runtime_dir>/sessions` while opportunistically garbage-collecting expired records.
    #[must_use]
    pub fn active_or_recent_sessions(&self) -> Vec<ControlledSessionRecord> {
        let Some((sessions_dir, dir_meta)) = self.verified_sessions_dir() else {
            return Vec::new();
        };

        let cur_mtime = dir_meta.modified().ok();
        let mtime_non_racy = cur_mtime.is_some_and(|m| {
            SystemTime::now()
                .duration_since(m)
                .is_ok_and(|age| age >= RACY_MTIME_WINDOW)
        });
        let now_inst = Instant::now();
        let now_ns = now_unix_ns();

        {
            let cache_guard = self.scan_cache.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(ref cached) = *cache_guard
                && now_inst.saturating_duration_since(cached.scanned_at) <= SESSION_SCAN_CACHE_TTL
                && mtime_non_racy
                && cached.dir_mtime == cur_mtime
            {
                return cached
                    .records
                    .iter()
                    .filter(|r| {
                        self.classify_record_state(r, now_ns) == RecordLifecycle::ActiveOrGrace
                    })
                    .cloned()
                    .collect();
            }
        }

        let Ok(entries) = fs::read_dir(&sessions_dir) else {
            return Vec::new();
        };

        let mut valid = Vec::new();
        let mut removed_any = false;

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
            if !is_valid_session_token(token) {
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
                    removed_any = true;
                }
            }
        }

        valid.sort_by(|a, b| {
            a.ended_ns
                .is_some()
                .cmp(&b.ended_ns.is_some())
                .then_with(|| b.created_ns.cmp(&a.created_ns))
                .then_with(|| a.token.cmp(&b.token))
        });

        let final_mtime = if removed_any {
            fs::symlink_metadata(&sessions_dir)
                .ok()
                .and_then(|m| m.modified().ok())
        } else {
            cur_mtime
        };

        let mut cache_guard = self.scan_cache.lock().unwrap_or_else(|p| p.into_inner());
        *cache_guard = Some(CachedSessionScan {
            scanned_at: Instant::now(),
            dir_mtime: final_mtime,
            records: valid.clone(),
        });
        valid
    }

    fn clear_scan_cache_quiet(&self) {
        let mut guard = self.scan_cache.lock().unwrap_or_else(|p| p.into_inner());
        *guard = None;
    }
}

fn has_secure_owner_and_mode(meta: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: `libc::geteuid` has no preconditions and is thread-safe.
        let euid = unsafe { libc::geteuid() };
        meta.uid() == euid && (meta.mode() & 0o077) == 0
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        true
    }
}

fn remove_file_if_regular(path: &Path) {
    if fsutil::is_regular_file(path).unwrap_or(false) {
        let _ = fs::remove_file(path);
    }
}

fn read_session_file_nofollow(path: &Path) -> Option<ControlledSessionRecord> {
    if !fsutil::is_regular_file(path).unwrap_or(false) {
        return None;
    }
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_PROC_FILE_BYTES || !has_secure_owner_and_mode(&meta) {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(MAX_PROC_FILE_BYTES)
        .read_to_end(&mut bytes)
        .ok()?;
    let rec = serde_json::from_slice::<ControlledSessionRecord>(&bytes).ok()?;
    rec.validate().ok()?;
    Some(rec)
}

// ---------------------------------------------------------------------------
// 2. Platform-independent tool normalization & `/proc` format helpers
// ---------------------------------------------------------------------------

/// Strips a trailing Linux `" (deleted)"` suffix from an executable symlink target, if present.
#[must_use]
pub fn strip_deleted_suffix(raw: &str) -> &str {
    raw.strip_suffix(" (deleted)").unwrap_or(raw)
}

/// Extracts the cleaned executable basename from `exe_path` (stripping any `" (deleted)"` suffix).
#[must_use]
pub fn exe_basename_from_path(exe_path: &Path) -> Option<String> {
    let raw = exe_path.to_string_lossy();
    let cleaned_full = strip_deleted_suffix(&raw);
    let leaf = cleaned_full.rsplit(['/', '\\']).next()?;
    let cleaned = strip_deleted_suffix(leaf);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned.to_string())
    }
}

/// Declarative process/cmdline/environment signature for mainstream coding agents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentSignature {
    pub actor: &'static str,
    pub shared_session: &'static str,
    pub tool: &'static str,
    pub default_cmd: &'static str,
    pub path_markers: &'static [&'static str],
    pub exe_names: &'static [&'static str],
    pub exe_prefixes: &'static [&'static str],
    pub js_packages: &'static [&'static str],
    pub py_modules: &'static [&'static str],
    pub script_leaves: &'static [&'static str],
    pub gh_subcommands: &'static [&'static str],
    pub env_markers: &'static [&'static str],
}

const EMPTY_SIG: AgentSignature = AgentSignature {
    actor: "",
    shared_session: "",
    tool: "",
    default_cmd: "",
    path_markers: &[],
    exe_names: &[],
    exe_prefixes: &[],
    js_packages: &[],
    py_modules: &[],
    script_leaves: &[],
    gh_subcommands: &[],
    env_markers: &[],
};

/// Ordered mainstream coding-agent signature table.
///
/// Precedence invariants:
/// - Windsurf precedes Antigravity so `.codeium/windsurf/.../language_server*` never false-matches Antigravity.
/// - CLI coding agents precede outer IDE hosts (Cursor, VS Code, Zed) so running a CLI agent inside an
///   IDE integrated terminal or via an IDE-bundled runtime attributes to the inner CLI agent.
pub const AGENT_SIGNATURES: &[AgentSignature] = &[
    AgentSignature {
        actor: "agent:windsurf",
        shared_session: "windsurf-shared",
        tool: "windsurf-builtin",
        default_cmd: "windsurf",
        path_markers: &[".codeium/windsurf", ".windsurf-server"],
        exe_names: &["windsurf"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:antigravity",
        shared_session: "antigravity-shared",
        tool: "antigravity-builtin",
        default_cmd: "antigravity",
        path_markers: &[".antigravity-server"],
        exe_prefixes: &["language_server"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:claude-code",
        shared_session: "claude-code-shared",
        tool: "claude-code",
        default_cmd: "claude",
        exe_names: &["claude", "claude-code"],
        js_packages: &["@anthropic-ai/claude-code", "claude-code"],
        script_leaves: &["claude", "claude-code"],
        env_markers: &["CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:codex",
        shared_session: "codex-shared",
        tool: "codex",
        default_cmd: "codex",
        exe_names: &["codex"],
        js_packages: &["@openai/codex"],
        script_leaves: &["codex"],
        env_markers: &["CODEX_THREAD_ID", "CODEX_SANDBOX"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:gemini-cli",
        shared_session: "gemini-cli-shared",
        tool: "gemini-cli",
        default_cmd: "gemini",
        exe_names: &["gemini", "gemini-cli"],
        js_packages: &["@google/gemini-cli", "gemini-cli"],
        script_leaves: &["gemini", "gemini-cli"],
        env_markers: &["GEMINI_CLI"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:opencode",
        shared_session: "opencode-shared",
        tool: "opencode",
        default_cmd: "opencode",
        exe_names: &["opencode"],
        js_packages: &["opencode-ai", "opencode"],
        script_leaves: &["opencode"],
        env_markers: &["OPENCODE"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:aider",
        shared_session: "aider-shared",
        tool: "aider",
        default_cmd: "aider",
        exe_names: &["aider"],
        py_modules: &["aider"],
        script_leaves: &["aider"],
        env_markers: &["AIDER_MODEL"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:copilot-cli",
        shared_session: "copilot-cli-shared",
        tool: "copilot-cli",
        default_cmd: "copilot",
        exe_names: &["copilot"],
        js_packages: &["@github/copilot"],
        script_leaves: &["copilot"],
        gh_subcommands: &["copilot"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:cursor",
        shared_session: "cursor-shared",
        tool: "cursor",
        default_cmd: "cursor",
        path_markers: &[".cursor-server"],
        exe_names: &["cursor", "cursor-agent"],
        env_markers: &["CURSOR_AGENT", "CURSOR_TRACE_ID"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:vscode",
        shared_session: "vscode-shared",
        tool: "vscode",
        default_cmd: "code",
        path_markers: &[".vscode-server"],
        exe_names: &["code", "code-insiders"],
        ..EMPTY_SIG
    },
    AgentSignature {
        actor: "agent:zed",
        shared_session: "zed-shared",
        tool: "zed",
        default_cmd: "zed",
        path_markers: &[".zed_server"],
        exe_names: &["zed", "zed-editor", "zed-remote-server"],
        env_markers: &["ZED_TERM"],
        ..EMPTY_SIG
    },
];

const FOREIGN_IDE_SERVER_MARKERS: &[&str] = &[
    ".codeium/windsurf",
    ".windsurf-server",
    ".cursor-server",
    ".vscode-server",
];

fn path_leaf(raw: &str) -> &str {
    raw.rsplit(['/', '\\']).next().unwrap_or(raw)
}

fn strip_ext_case_insensitive<'a>(name: &'a str, exts: &[&str]) -> &'a str {
    for ext in exts {
        if name.len() > ext.len()
            && name.as_bytes()[name.len() - ext.len()..].eq_ignore_ascii_case(ext.as_bytes())
        {
            return &name[..name.len() - ext.len()];
        }
    }
    name
}

fn strip_win_exe_ext(name: &str) -> &str {
    strip_ext_case_insensitive(name, &[".exe", ".cmd", ".bat", ".com"])
}

fn strip_script_ext(name: &str) -> &str {
    strip_ext_case_insensitive(
        name,
        &[
            ".mjs", ".cjs", ".js", ".ts", ".py", ".exe", ".cmd", ".bat", ".com",
        ],
    )
}

fn path_contains_norm(haystack: &str, needle: &str) -> bool {
    let hb = haystack.as_bytes();
    let nb = needle.as_bytes();
    if nb.is_empty() || nb.len() > hb.len() {
        return false;
    }
    hb.windows(nb.len()).any(|win| {
        win.iter().zip(nb).all(|(&h, &n)| {
            if n == b'/' {
                h == b'/' || h == b'\\'
            } else {
                h.eq_ignore_ascii_case(&n)
            }
        })
    })
}

fn is_foreign_ide_server_path(raw_path: &str) -> bool {
    FOREIGN_IDE_SERVER_MARKERS
        .iter()
        .any(|m| path_contains_norm(raw_path, m))
}

fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

fn is_python_runtime_stem(stem: &str) -> bool {
    stem.eq_ignore_ascii_case("py")
        || starts_with_ignore_ascii_case(stem, "python")
        || starts_with_ignore_ascii_case(stem, "pypy")
}

fn is_js_runtime_stem(stem: &str) -> bool {
    ["node", "nodejs", "bun", "deno"]
        .iter()
        .any(|s| stem.eq_ignore_ascii_case(s))
}

fn is_gh_stem(stem: &str) -> bool {
    stem.eq_ignore_ascii_case("gh")
}

fn needs_cmdline_probe(exe_basename: &str) -> bool {
    let stem = strip_win_exe_ext(exe_basename);
    is_python_runtime_stem(stem) || is_js_runtime_stem(stem) || is_gh_stem(stem)
}

/// Returns `true` if `exe_full_path`, `exe_basename`, or `comm` identifies the Antigravity built-in
/// language server while excluding Windsurf, Cursor, and VS Code server directories.
#[must_use]
pub fn is_antigravity_language_server(
    exe_full_path: Option<&Path>,
    exe_basename: &str,
    comm: Option<&str>,
) -> bool {
    if let Some(p) = exe_full_path {
        let raw = p.to_string_lossy();
        if is_foreign_ide_server_path(&raw) {
            return false;
        }
        if path_contains_norm(&raw, ".antigravity-server") {
            return true;
        }
    }
    strip_win_exe_ext(exe_basename).starts_with("language_server")
        || comm.is_some_and(|c| c.starts_with("language_server"))
}

#[derive(Clone, Copy)]
enum PythonTarget<'a> {
    Module(&'a str),
    Script(&'a str),
}

fn extract_python_target(args: &[String]) -> Option<PythonTarget<'_>> {
    let arg0 = args.first()?.as_str();
    let arg0_stem = strip_win_exe_ext(path_leaf(arg0));
    if !is_python_runtime_stem(arg0_stem) {
        return Some(PythonTarget::Script(arg0));
    }

    let mut idx = 1usize;
    while idx < args.len() {
        let arg = args[idx].as_str();
        if arg == "-m" {
            return args.get(idx + 1).map(|m| PythonTarget::Module(m.as_str()));
        }
        if arg == "-c" || arg == "-" {
            return None;
        }
        if arg == "--" {
            return args.get(idx + 1).map(|s| PythonTarget::Script(s.as_str()));
        }
        if matches!(arg, "-W" | "-X" | "--check-hash-based-pycs") {
            idx += 2;
            continue;
        }
        if arg.starts_with("--") {
            idx += 1;
            continue;
        }
        if let Some(cluster) = arg.strip_prefix('-') {
            let mut step = 1usize;
            for (byte_pos, ch) in cluster.char_indices() {
                let tail = &cluster[byte_pos + ch.len_utf8()..];
                match ch {
                    'm' => {
                        return if tail.is_empty() {
                            args.get(idx + 1).map(|m| PythonTarget::Module(m.as_str()))
                        } else {
                            Some(PythonTarget::Module(tail))
                        };
                    }
                    'c' => return None,
                    'W' | 'X' => {
                        if tail.is_empty() {
                            step = 2;
                        }
                        break;
                    }
                    _ => {}
                }
            }
            idx += step;
            continue;
        }
        // First non-`-` positional script path argument: inspect ONLY this entrypoint and stop.
        return Some(PythonTarget::Script(arg));
    }
    None
}

fn extract_js_target<'a>(runtime_stem: &str, args: &'a [String]) -> Option<&'a str> {
    let arg0 = args.first()?.as_str();
    let arg0_stem = strip_win_exe_ext(path_leaf(arg0));
    let arg0_is_npx =
        arg0_stem.eq_ignore_ascii_case("npx") || arg0_stem.eq_ignore_ascii_case("bunx");
    if !is_js_runtime_stem(arg0_stem) && !arg0_is_npx {
        return Some(arg0);
    }
    let is_bun = runtime_stem.eq_ignore_ascii_case("bun") || arg0_stem.eq_ignore_ascii_case("bun");
    let is_deno =
        runtime_stem.eq_ignore_ascii_case("deno") || arg0_stem.eq_ignore_ascii_case("deno");
    let mut saw_subcmd = false;
    let mut idx = 1usize;
    while idx < args.len() {
        let arg = args[idx].as_str();
        if arg == "--" {
            return args.get(idx + 1).map(String::as_str);
        }
        if !arg0_is_npx && matches!(arg, "-e" | "--eval" | "-p" | "--print") {
            return None;
        }
        if !arg0_is_npx
            && matches!(
                arg,
                "-r" | "--require"
                    | "--import"
                    | "--loader"
                    | "--experimental-loader"
                    | "-C"
                    | "--conditions"
                    | "--input-type"
                    | "--env-file"
                    | "--env-file-if-exists"
                    | "-c"
                    | "--config"
            )
        {
            idx += 2;
            continue;
        }
        if arg0_is_npx && matches!(arg, "-p" | "--package" | "-c" | "--call") {
            idx += 2;
            continue;
        }
        if arg.starts_with('-') {
            idx += 1;
            continue;
        }
        if !saw_subcmd && ((is_bun && matches!(arg, "run" | "x")) || (is_deno && arg == "run")) {
            saw_subcmd = true;
            idx += 1;
            continue;
        }
        return Some(arg);
    }
    None
}

fn extract_gh_subcommand(args: &[String]) -> Option<&str> {
    let arg0 = args.first()?.as_str();
    if !is_gh_stem(strip_win_exe_ext(path_leaf(arg0))) {
        return None;
    }
    let mut idx = 1usize;
    while idx < args.len() {
        let arg = args[idx].as_str();
        if arg == "--" {
            return None;
        }
        if matches!(arg, "-R" | "--repo" | "--hostname") {
            idx += 2;
            continue;
        }
        if arg.starts_with('-') {
            idx += 1;
            continue;
        }
        return Some(arg);
    }
    None
}

fn clean_pkg_segment(seg: &str) -> &str {
    if seg.starts_with('@') {
        seg
    } else {
        seg.split('@').next().unwrap_or(seg)
    }
}

fn js_entry_matches(entry: &str, sig: &AgentSignature) -> bool {
    if sig.js_packages.is_empty() {
        return false;
    }
    let trimmed = entry.strip_prefix("npm:").unwrap_or(entry);
    let leaf_stem = strip_script_ext(clean_pkg_segment(path_leaf(trimmed)));
    if sig
        .script_leaves
        .iter()
        .any(|sl| leaf_stem.eq_ignore_ascii_case(sl))
    {
        return true;
    }
    let segs: Vec<&str> = trimmed
        .split(['/', '\\'])
        .filter(|s| !s.is_empty())
        .collect();
    sig.js_packages.iter().any(|pkg| {
        if let Some((scope, name)) = pkg.split_once('/') {
            segs.windows(2).any(|w| {
                w[0].eq_ignore_ascii_case(scope)
                    && clean_pkg_segment(w[1]).eq_ignore_ascii_case(name)
            })
        } else {
            segs.iter()
                .any(|s| clean_pkg_segment(s).eq_ignore_ascii_case(pkg))
        }
    })
}

fn py_target_matches(target: PythonTarget<'_>, sig: &AgentSignature) -> bool {
    if sig.py_modules.is_empty() {
        return false;
    }
    match target {
        PythonTarget::Module(m) => sig
            .py_modules
            .iter()
            .any(|pm| m == *pm || m.strip_prefix(pm).is_some_and(|rest| rest.starts_with('.'))),
        PythonTarget::Script(s) => {
            let leaf_stem = strip_script_ext(path_leaf(s));
            sig.script_leaves
                .iter()
                .any(|sl| leaf_stem.eq_ignore_ascii_case(sl))
        }
    }
}

/// Classifies a live process against [`AGENT_SIGNATURES`] using executable path, basename,
/// optional `comm`, and optional `cmdline_args` (inspecting ONLY entrypoint module/script tokens).
#[must_use]
pub fn classify_agent_process(
    exe_full_path: Option<&Path>,
    exe_basename: &str,
    comm: Option<&str>,
    cmdline_args: &[String],
) -> Option<&'static AgentSignature> {
    let stem = strip_win_exe_ext(exe_basename);
    let path_cow = exe_full_path.map(Path::to_string_lossy);
    let path_str = path_cow.as_deref();
    let foreign_ide = path_str.is_some_and(is_foreign_ide_server_path);

    let arg0_stem = cmdline_args
        .first()
        .map(|a| strip_win_exe_ext(path_leaf(a)));
    let is_js_or_npx = |s: &str| {
        is_js_runtime_stem(s) || s.eq_ignore_ascii_case("npx") || s.eq_ignore_ascii_case("bunx")
    };
    let js_entry = (is_js_or_npx(stem) || arg0_stem.is_some_and(is_js_or_npx))
        .then(|| extract_js_target(stem, cmdline_args))
        .flatten();
    let py_target = (is_python_runtime_stem(stem) || arg0_stem.is_some_and(is_python_runtime_stem))
        .then(|| extract_python_target(cmdline_args))
        .flatten();
    let gh_subcmd = (is_gh_stem(stem) || arg0_stem.is_some_and(is_gh_stem))
        .then(|| extract_gh_subcommand(cmdline_args))
        .flatten();

    AGENT_SIGNATURES.iter().find(|sig| {
        (path_str.is_some_and(|p| sig.path_markers.iter().any(|m| path_contains_norm(p, m))))
            || sig.exe_names.iter().any(|n| stem.eq_ignore_ascii_case(n))
            || (!foreign_ide
                && sig.exe_prefixes.iter().any(|pref| {
                    stem.starts_with(pref) || comm.is_some_and(|c| c.starts_with(pref))
                }))
            || js_entry.is_some_and(|e| js_entry_matches(e, sig))
            || py_target.is_some_and(|t| py_target_matches(t, sig))
            || gh_subcmd.is_some_and(|sub| {
                sig.gh_subcommands
                    .iter()
                    .any(|gs| sub.eq_ignore_ascii_case(gs))
            })
    })
}

/// Infers `(actor_id, command_slug)` from a command string or executable path
/// (e.g. `"claude"` -> `Some(("agent:claude-code", "claude"))`, `"codex"` -> `Some(("agent:codex", "codex"))`).
#[must_use]
pub fn infer_agent_actor_from_command(cmd: &str) -> Option<(&'static str, &'static str)> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return None;
    }

    let match_single = |raw_exe: &str, args: &[String]| -> Option<(&'static str, &'static str)> {
        let leaf = path_leaf(raw_exe);
        let stem = strip_win_exe_ext(leaf);
        let sig = classify_agent_process(Some(Path::new(raw_exe)), leaf, None, args)?;
        let cmd_slug = sig
            .exe_names
            .iter()
            .copied()
            .find(|n| stem.eq_ignore_ascii_case(n))
            .unwrap_or(sig.default_cmd);
        Some((sig.actor, cmd_slug))
    };

    if !path_leaf(trimmed).contains(char::is_whitespace)
        && let Some(hit) = match_single(trimmed, &[])
    {
        return Some(hit);
    }

    let tokens: Vec<String> = trimmed.split_whitespace().map(str::to_string).collect();
    let first = tokens.first()?;
    match_single(first, &tokens)
}

fn is_pytest_entrypoint_name(name: &str) -> bool {
    matches!(name, "pytest" | "pytest-3" | "py.test")
        || name
            .strip_prefix("pytest-3.")
            .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

fn path_basename_is_pytest(arg: &str) -> bool {
    is_pytest_entrypoint_name(strip_win_exe_ext(path_leaf(arg)))
}

fn is_python3_versioned(name: &str) -> bool {
    name == "python3"
        || name
            .strip_prefix("python3.")
            .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

/// Returns `true` iff `args` directly invokes `pytest` (`pytest`, `pytest-3`, `py.test`) or
/// passes `-m pytest` to a Python interpreter, stopping at the first positional script argument
/// so script business arguments (e.g. `python3 bench.py --suite pytest`) are never misclassified.
#[must_use]
pub fn cmdline_invokes_pytest(args: &[String]) -> bool {
    match extract_python_target(args) {
        Some(PythonTarget::Module(m)) => m == "pytest",
        Some(PythonTarget::Script(s)) => path_basename_is_pytest(s),
        None => false,
    }
}

/// Normalizes a raw `exe_basename` (and optional full path / `cmdline_args`) into a canonical `tool_name`:
/// - Mainstream coding agents ([`AGENT_SIGNATURES`]) -> canonical agent tool name
/// - `pytest`, `pytest-3`, `py.test`, or `python* -m pytest` -> `"pytest"`
/// - Versioned CPython 3 binaries `python3.<digits>` (e.g. `"python3.10"`) -> `"python3"`
/// - All other tools preserve `exe_basename`.
#[must_use]
pub fn normalize_tool_name(
    exe_basename: &str,
    exe_full_path: Option<&Path>,
    cmdline_args: &[String],
) -> String {
    if let Some(sig) = classify_agent_process(exe_full_path, exe_basename, None, cmdline_args) {
        return sig.tool.to_string();
    }
    let stem = strip_win_exe_ext(exe_basename);
    if is_pytest_entrypoint_name(stem) {
        return "pytest".to_string();
    }
    if is_python_runtime_stem(stem) {
        if cmdline_invokes_pytest(cmdline_args) {
            return "pytest".to_string();
        }
        if is_python3_versioned(stem) {
            return "python3".to_string();
        }
    }
    exe_basename.to_string()
}

/// Extracts the innermost `.scope` unit segment from cgroup v2 `0::<path>` text.
#[must_use]
pub fn extract_cgroup_v2_scope_unit(raw: &str) -> Option<&str> {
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

/// Splits NUL-delimited `cmdline` bytes into UTF-8 arguments.
#[must_use]
pub fn parse_cmdline_bytes(buf: &[u8]) -> Vec<String> {
    buf.split(|&b| b == 0)
        .filter(|seg| !seg.is_empty())
        .map(|seg| String::from_utf8_lossy(seg).into_owned())
        .collect()
}

fn scrub_bytes(buf: &mut [u8]) {
    buf.fill(0);
    std::hint::black_box(buf);
}

/// Streams a NUL-separated environment byte stream (bounded to 2 MiB) and extracts ONLY
/// `EPOCHFS_SESSION_TOKEN=<hex>`.
///
/// Privacy invariant: non-matching environment variables are skipped byte-by-byte in place
/// and are never copied into any `String`, `Vec`, log, or error payload; stack buffers are
/// zero-scrubbed via [`std::hint::black_box`] before returning on every path.
pub fn scan_whitelisted_session_token<R: Read>(reader: R) -> Option<String> {
    #[derive(Clone, Copy)]
    enum ScanState {
        MatchPrefix(usize),
        ReadToken { len: usize, valid: bool },
        SkipEntry,
    }

    let mut bounded = reader.take(MAX_ENVIRON_SCAN_BYTES as u64);
    let mut chunk = [0u8; 4096];
    let mut token_buf = [0u8; 64];

    let matched_token = (|| -> Option<String> {
        let mut state = ScanState::MatchPrefix(0);
        let mut matched: Option<String> = None;
        let mut total_read = 0usize;

        loop {
            let n = match bounded.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return None,
            };
            total_read = total_read.saturating_add(n);

            for &b in &chunk[..n] {
                if b == 0 {
                    if let ScanState::ReadToken { len, valid: true } = state
                        && (16..=64).contains(&len)
                        && let Ok(s) = std::str::from_utf8(&token_buf[..len])
                    {
                        matched = Some(s.to_string());
                    }
                    scrub_bytes(&mut token_buf);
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
                        if valid && len < token_buf.len() && matches!(b, b'0'..=b'9' | b'a'..=b'f')
                        {
                            token_buf[len] = b;
                            ScanState::ReadToken {
                                len: len + 1,
                                valid: true,
                            }
                        } else {
                            scrub_bytes(&mut token_buf);
                            ScanState::ReadToken { len, valid: false }
                        }
                    }
                    ScanState::SkipEntry => ScanState::SkipEntry,
                };
            }
        }

        if total_read < MAX_ENVIRON_SCAN_BYTES
            && let ScanState::ReadToken { len, valid: true } = state
            && (16..=64).contains(&len)
            && let Ok(s) = std::str::from_utf8(&token_buf[..len])
        {
            matched = Some(s.to_string());
        }

        matched
    })();

    scrub_bytes(&mut chunk);
    scrub_bytes(&mut token_buf);
    matched_token
}

fn match_whitelisted_env_key(key: &[u8]) -> Option<usize> {
    AGENT_SIGNATURES.iter().position(|sig| {
        sig.env_markers
            .iter()
            .any(|marker| marker.as_bytes() == key)
    })
}

fn agent_signature_from_env_hint(hint: &str) -> Option<&'static AgentSignature> {
    AGENT_SIGNATURES
        .iter()
        .find(|sig| sig.actor == hint || sig.env_markers.contains(&hint))
}

/// Streams a NUL-separated environment byte stream (bounded to 2 MiB) and checks ONLY
/// whitelisted non-secret coding-agent presence markers defined in [`AGENT_SIGNATURES`],
/// returning the highest-precedence matched static `actor` identifier.
///
/// Privacy invariant: environment values are never copied to the heap or logged; only a 6-byte
/// stack sample is inspected to reject empty/`"0"`/`"false"` values, and all stack buffers are
/// zero-scrubbed via [`std::hint::black_box`] before returning on every path.
pub fn scan_whitelisted_agent_env<R: Read>(reader: R) -> Option<&'static str> {
    #[derive(Clone, Copy)]
    enum EnvState {
        ReadKey(usize),
        CheckValue { sig_idx: usize, len: usize },
        SkipEntry,
    }

    let mut bounded = reader.take(MAX_ENVIRON_SCAN_BYTES as u64);
    let mut chunk = [0u8; 4096];
    let mut key_buf = [0u8; 32];
    let mut val_sample = [0u8; 6];

    let best_idx = (|| -> Option<usize> {
        let mut state = EnvState::ReadKey(0);
        let mut best: Option<usize> = None;
        let mut total_read = 0usize;

        let commit_val =
            |sig_idx: usize, len: usize, sample: &mut [u8; 6], best: &mut Option<usize>| {
                let active = len > 0
                    && !(len == 1 && sample[0] == b'0')
                    && !(len == 5 && sample[..5].eq_ignore_ascii_case(b"false"));
                scrub_bytes(sample);
                if active {
                    *best = Some(best.map_or(sig_idx, |cur| cur.min(sig_idx)));
                }
            };

        loop {
            let n = match bounded.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return None,
            };
            total_read = total_read.saturating_add(n);

            for &b in &chunk[..n] {
                if b == 0 {
                    if let EnvState::CheckValue { sig_idx, len } = state {
                        commit_val(sig_idx, len, &mut val_sample, &mut best);
                    }
                    scrub_bytes(&mut key_buf);
                    state = EnvState::ReadKey(0);
                    continue;
                }

                state = match state {
                    EnvState::ReadKey(klen) => {
                        if b == b'=' {
                            let hit = match_whitelisted_env_key(&key_buf[..klen]);
                            scrub_bytes(&mut key_buf);
                            match hit {
                                Some(sig_idx) => EnvState::CheckValue { sig_idx, len: 0 },
                                None => EnvState::SkipEntry,
                            }
                        } else if klen < key_buf.len()
                            && (b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                        {
                            key_buf[klen] = b;
                            EnvState::ReadKey(klen + 1)
                        } else {
                            scrub_bytes(&mut key_buf);
                            EnvState::SkipEntry
                        }
                    }
                    EnvState::CheckValue { sig_idx, len } => {
                        if len < val_sample.len() {
                            val_sample[len] = b;
                        }
                        EnvState::CheckValue {
                            sig_idx,
                            len: len.saturating_add(1),
                        }
                    }
                    EnvState::SkipEntry => EnvState::SkipEntry,
                };
            }
        }

        if total_read < MAX_ENVIRON_SCAN_BYTES
            && let EnvState::CheckValue { sig_idx, len } = state
        {
            commit_val(sig_idx, len, &mut val_sample, &mut best);
        }

        best
    })();

    scrub_bytes(&mut chunk);
    scrub_bytes(&mut key_buf);
    scrub_bytes(&mut val_sample);
    best_idx.map(|idx| AGENT_SIGNATURES[idx].actor)
}

/// Fallback [`ToolContext`] used when `pid == 0` or the process exited without a cached entry.
#[must_use]
pub fn unknown_tool(pid: u32) -> ToolContext {
    ToolContext {
        tool_name: "unknown".to_string(),
        pid,
        ppid: 0,
        exe_basename: "unknown".to_string(),
    }
}

/// Fallback [`AttributedIdentity`] (`user:local`, `local`, `unknown` tool, `L1`, `UntrackedUid`)
/// returned when `AttributionProbe::resolve` fails or no view/process context is available.
#[must_use]
pub fn fallback_identity(pid: u32) -> AttributedIdentity {
    AttributedIdentity {
        actor_id: ActorId::new("user:local"),
        session_id: SessionId::new("local"),
        tool: unknown_tool(pid),
        trust_level: TrustLevel::L1,
        evidence: EvidenceSource::UntrackedUid,
    }
}

/// Resolves caller identity via `probe`, falling back to [`fallback_identity`] on probe error.
#[must_use]
pub fn resolve_with_probe(
    probe: &dyn AttributionProbe,
    view_id: &str,
    pid: u32,
    uid: u32,
) -> AttributedIdentity {
    probe
        .resolve(view_id, pid, uid)
        .unwrap_or_else(|_| fallback_identity(pid))
}

/// Resolves caller identity for VFS handle operations (`write`/`flush`/`fsync`/`release`),
/// combining live `probe` resolution with the opener's `open_identity` captured at `open()`/`create()`.
///
/// - On `IsolatedSession` views (`EvidenceSource::MountView`): preserves `MountView` (`TrustLevel::L3`,
///   view `actor_id` & `session_id`) and backfills `ident.tool` from `open_identity` only when the
///   current caller tool is unusable (`pid == 0`, exited `unknown`, `pid == 2`, `ppid == 2`, or `kworker/*`).
/// - On `Shared` views: falls back to `EvidenceSource::OpenHandle` when `pid == 0` (if `open_identity`
///   is present) or when live probing returns `EvidenceSource::UntrackedUid` and `open_identity`
///   has tracked evidence (`!= EvidenceSource::UntrackedUid`).
#[must_use]
pub fn resolve_with_probe_and_handle(
    probe: &dyn AttributionProbe,
    view_id: &str,
    pid: u32,
    uid: u32,
    open_identity: Option<&AttributedIdentity>,
) -> AttributedIdentity {
    if pid == 0 {
        if let Ok(mut ident) = probe.resolve(view_id, 0, uid) {
            if ident.evidence == EvidenceSource::MountView {
                ident.trust_level = TrustLevel::L3;
                if let Some(open_id) = open_identity.filter(|o| o.tool.tool_name != "unknown") {
                    ident.tool = open_id.tool.clone();
                }
                return ident;
            }
            if open_identity.is_none() {
                return ident;
            }
        }
        return open_identity.map_or_else(
            || fallback_identity(0),
            |open_id| AttributedIdentity {
                evidence: EvidenceSource::OpenHandle,
                ..open_id.clone()
            },
        );
    }

    let mut ident = resolve_with_probe(probe, view_id, pid, uid);
    if ident.evidence == EvidenceSource::MountView {
        ident.trust_level = TrustLevel::L3;
        let caller_tool_unusable = ident.tool.tool_name == "unknown"
            || ident.tool.pid == 2
            || ident.tool.ppid == 2
            || ident.tool.tool_name.starts_with("kworker/");
        if caller_tool_unusable
            && let Some(open_id) = open_identity
            && open_id.tool.tool_name != "unknown"
        {
            ident.tool = open_id.tool.clone();
        }
        return ident;
    }

    if ident.evidence == EvidenceSource::UntrackedUid
        && let Some(open_id) = open_identity
        && open_id.evidence != EvidenceSource::UntrackedUid
    {
        return AttributedIdentity {
            evidence: EvidenceSource::OpenHandle,
            ..open_id.clone()
        };
    }

    ident
}

// ---------------------------------------------------------------------------
// 3. `ProcessInspector` trait & `CoreAttributionResolver` 5-tier state machine
// ---------------------------------------------------------------------------

/// Lightweight basic snapshot of a live OS process returned by [`ProcessInspector::inspect_process`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessBasicInfo {
    pub comm: Option<String>,
    pub ppid: u32,
    pub starttime: u64,
    pub exe_path: Option<PathBuf>,
}

/// Platform-abstracted OS process inspector used by [`CoreAttributionResolver`].
pub trait ProcessInspector: Send + Sync {
    /// Reads `(comm, ppid, starttime, exe_path)` for `pid`, returning `None` if `pid == 0`
    /// or the process has exited (`ENOENT`).
    fn inspect_process(&self, pid: u32) -> Option<ProcessBasicInfo>;

    /// Reads argv tokens for `pid` on demand (only invoked for script runtimes & `gh`).
    fn read_cmdline(&self, pid: u32) -> Vec<String>;

    /// Reads the active cgroup v2 `.scope` unit name for `pid`, if any.
    fn read_cgroup_v2_scope(&self, pid: u32) -> Option<String>;

    /// Reads ONLY the whitelisted `EPOCHFS_SESSION_TOKEN` environment value for `pid`.
    fn read_session_token(&self, pid: u32) -> Option<String>;

    /// Checks ONLY whitelisted non-secret coding-agent environment markers for `pid`.
    fn read_agent_env_hint(&self, pid: u32) -> Option<&'static str> {
        let _ = pid;
        None
    }

    /// Returns `true` if `pid` is alive and matches `expected_starttime` (when both are non-zero).
    fn is_pid_alive_with_starttime(&self, pid: u32, expected_starttime: u64) -> bool {
        if pid == 0 {
            return false;
        }
        let Some(info) = self.inspect_process(pid) else {
            return false;
        };
        if expected_starttime != 0 && info.starttime != 0 {
            info.starttime == expected_starttime
        } else {
            true
        }
    }
}

struct ResolverCacheState {
    lru: PidLruCache,
    last_registry_gen: u64,
}

/// Platform-independent 5-tier caller attribution resolver (`MountView` -> `CgroupScope` ->
/// `ProcLineage` -> `SessionToken` -> `PidCache` / `UntrackedUid`) with live-PID `PidLruCache`
/// acceleration.
pub struct CoreAttributionResolver<I: ProcessInspector> {
    inspector: Arc<I>,
    registry: SessionRegistry,
    views: RwLock<HashMap<String, ViewRegistration>>,
    cache: Mutex<ResolverCacheState>,
    read_sources: ReadSourceClassifier,
}

impl<I: ProcessInspector> fmt::Debug for CoreAttributionResolver<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreAttributionResolver")
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}

impl<I: ProcessInspector + 'static> CoreAttributionResolver<I> {
    /// Creates a new `CoreAttributionResolver` with default PID cache capacity (`4096`) and TTL (`5s`).
    #[must_use]
    pub fn new(runtime_dir: PathBuf, inspector: I) -> Self {
        Self::with_capacity_and_ttl(
            runtime_dir,
            inspector,
            DEFAULT_PID_CACHE_CAPACITY,
            DEFAULT_PID_CACHE_TTL,
        )
    }

    /// Creates a new `CoreAttributionResolver` using [`default_runtime_dir`].
    pub fn with_default_runtime(inspector: I) -> Result<Self> {
        Ok(Self::new(default_runtime_dir()?, inspector))
    }

    /// Creates a new `CoreAttributionResolver` with custom PID cache `ttl`.
    #[must_use]
    pub fn with_ttl(runtime_dir: PathBuf, inspector: I, ttl: Duration) -> Self {
        Self::with_capacity_and_ttl(runtime_dir, inspector, DEFAULT_PID_CACHE_CAPACITY, ttl)
    }

    /// Creates a new `CoreAttributionResolver` with custom PID cache `capacity` and `ttl`.
    #[must_use]
    pub fn with_capacity_and_ttl(
        runtime_dir: PathBuf,
        inspector: I,
        capacity: usize,
        ttl: Duration,
    ) -> Self {
        let inspector = Arc::new(inspector);
        let registry = SessionRegistry::with_inspector(runtime_dir, Arc::clone(&inspector));
        let initial_gen = registry.mutation_gen();
        Self {
            inspector,
            registry,
            views: RwLock::new(HashMap::new()),
            cache: Mutex::new(ResolverCacheState {
                lru: PidLruCache::new(capacity, ttl),
                last_registry_gen: initial_gen,
            }),
            read_sources: ReadSourceClassifier::default(),
        }
    }
}

impl<I: ProcessInspector> CoreAttributionResolver<I> {
    /// Returns a reference to the underlying [`ProcessInspector`].
    #[must_use]
    pub fn inspector(&self) -> &I {
        &self.inspector
    }

    /// Returns a reference to the underlying [`SessionRegistry`].
    #[must_use]
    pub fn registry(&self) -> &SessionRegistry {
        &self.registry
    }

    /// Dynamically registers or updates a workspace mount view.
    pub fn register_view(&self, reg: ViewRegistration) {
        let mut guard = self.views.write().unwrap_or_else(|p| p.into_inner());
        guard.insert(reg.view_id.clone(), reg);
    }

    /// Removes a workspace mount view registration by `view_id`.
    pub fn unregister_view(&self, view_id: &str) {
        let mut guard = self.views.write().unwrap_or_else(|p| p.into_inner());
        guard.remove(view_id);
    }

    /// Queries a registered view by `view_id`.
    #[must_use]
    pub fn get_view(&self, view_id: &str) -> Option<ViewRegistration> {
        let guard = self.views.read().unwrap_or_else(|p| p.into_inner());
        guard.get(view_id).cloned()
    }

    /// Lists all currently registered workspace views sorted by `view_id`.
    #[must_use]
    pub fn list_views(&self) -> Vec<ViewRegistration> {
        let guard = self.views.read().unwrap_or_else(|p| p.into_inner());
        let mut out: Vec<ViewRegistration> = guard.values().cloned().collect();
        out.sort_by(|a, b| a.view_id.cmp(&b.view_id));
        out
    }

    fn resolve_exe_basename(basic: &ProcessBasicInfo) -> String {
        basic
            .exe_path
            .as_deref()
            .and_then(exe_basename_from_path)
            .or_else(|| basic.comm.clone().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| "unknown".to_string())
    }

    fn build_live_tool(
        &self,
        pid: u32,
        basic: &ProcessBasicInfo,
        exe_basename: String,
    ) -> (ToolContext, Option<&'static AgentSignature>) {
        let args = if needs_cmdline_probe(&exe_basename) {
            self.inspector.read_cmdline(pid)
        } else {
            Vec::new()
        };
        let live_agent = classify_agent_process(
            basic.exe_path.as_deref(),
            &exe_basename,
            basic.comm.as_deref(),
            &args,
        );
        let tool_name = match live_agent {
            Some(sig) => sig.tool.to_string(),
            None => normalize_tool_name(&exe_basename, basic.exe_path.as_deref(), &args),
        };
        (
            ToolContext {
                tool_name,
                pid,
                ppid: basic.ppid,
                exe_basename,
            },
            live_agent,
        )
    }

    fn lookup_live_hit(
        &self,
        pid: u32,
        starttime: u64,
        exe_basename: &str,
    ) -> Option<CachedPidResolution> {
        let now = Instant::now();
        let cur_gen = self.registry.mutation_gen();
        let mut state = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        let reg_changed = state.last_registry_gen != cur_gen;
        if reg_changed {
            state.last_registry_gen = cur_gen;
        }

        let hit = state.lru.get_if_starttime_with_trust(pid, starttime, now)?;
        if hit.tool.exe_basename != exe_basename {
            return None;
        }
        // If local `SessionRegistry` just mutated, force previously-untracked live PIDs to re-probe once.
        if reg_changed && hit.actor_session.is_none() {
            state.lru.put_with_trust(
                pid,
                CachedPidEntry {
                    starttime: hit.starttime,
                    tool: hit.tool,
                    actor_session: None,
                    cached_at: hit.cached_at,
                },
                None,
            );
            return None;
        }
        Some(hit)
    }

    fn update_cache_isolated(&self, pid: u32, starttime: u64, tool: ToolContext) {
        let now = Instant::now();
        let mut state = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        let (actor_session, resolved_trust) =
            if let Some(existing) = state.lru.get_if_starttime_with_trust(pid, starttime, now) {
                if existing.tool.exe_basename == tool.exe_basename {
                    (existing.actor_session, existing.resolved_trust)
                } else {
                    (existing.actor_session, None)
                }
            } else {
                (None, None)
            };
        state.lru.put_with_trust(
            pid,
            CachedPidEntry {
                starttime,
                tool,
                actor_session,
                cached_at: now,
            },
            resolved_trust,
        );
    }

    fn update_cache_shared(
        &self,
        pid: u32,
        starttime: u64,
        tool: ToolContext,
        actor_session: Option<(ActorId, SessionId)>,
        resolved_trust: (TrustLevel, EvidenceSource),
    ) {
        let now = Instant::now();
        let cur_gen = self.registry.mutation_gen();
        let mut state = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        state.last_registry_gen = cur_gen;
        state.lru.put_with_trust(
            pid,
            CachedPidEntry {
                starttime,
                tool,
                actor_session,
                cached_at: now,
            },
            Some(resolved_trust),
        );
    }

    fn lookup_exited_cached(&self, pid: u32) -> Option<CachedPidEntry> {
        let now = Instant::now();
        let mut state = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        state.lru.get(pid, now)
    }

    fn resolve_cgroup_scope(
        &self,
        pid: u32,
        now_ns: i64,
        sessions_cache: &mut Option<Vec<ControlledSessionRecord>>,
    ) -> Option<ControlledSessionRecord> {
        let scope_unit = self.inspector.read_cgroup_v2_scope(pid)?;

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
            .find(|rec| rec.cgroup_scope.as_deref() == Some(scope_unit.as_str()))
            .cloned()
    }

    fn resolve_proc_lineage(
        &self,
        pid: u32,
        live_basic: &ProcessBasicInfo,
        live_agent: Option<&'static AgentSignature>,
        sessions_cache: &mut Option<Vec<ControlledSessionRecord>>,
    ) -> Option<(ActorId, SessionId)> {
        let sessions =
            sessions_cache.get_or_insert_with(|| self.registry.active_or_recent_sessions());

        let mut visited = HashSet::with_capacity(MAX_LINEAGE_DEPTH);
        let mut cur = pid;
        let mut matched_agent = live_agent;

        for depth in 0..MAX_LINEAGE_DEPTH {
            if cur <= 1 || !visited.insert(cur) {
                break;
            }

            let (cur_ppid, cur_starttime, anc_opt) = if depth == 0 {
                (live_basic.ppid, live_basic.starttime, None)
            } else {
                let Some(anc) = self.inspector.inspect_process(cur) else {
                    break;
                };
                if anc.ppid == 0 && anc.starttime == 0 && anc.comm.is_none() {
                    break;
                }
                (anc.ppid, anc.starttime, Some(anc))
            };

            if let Some(rec) = sessions.iter().find(|rec| {
                rec.root_pid == cur
                    && (cur_starttime == 0
                        || rec.root_starttime == 0
                        || cur_starttime == rec.root_starttime)
            }) {
                return Some((rec.actor_id.clone(), rec.session_id.clone()));
            }

            if let Some(ref anc) = anc_opt
                && matched_agent.is_none()
            {
                let exe_base = Self::resolve_exe_basename(anc);
                let args = if needs_cmdline_probe(&exe_base) {
                    self.inspector.read_cmdline(cur)
                } else {
                    Vec::new()
                };
                matched_agent = classify_agent_process(
                    anc.exe_path.as_deref(),
                    &exe_base,
                    anc.comm.as_deref(),
                    &args,
                );
            }

            cur = cur_ppid;
        }

        matched_agent.map(|sig| (ActorId::new(sig.actor), SessionId::new(sig.shared_session)))
    }

    fn resolve_env_attribution(&self, pid: u32, now_ns: i64) -> Option<(ActorId, SessionId)> {
        if let Some(token) = self.inspector.read_session_token(pid)
            && let Some(rec) = self.registry.load_valid_by_token(&token, now_ns)
        {
            return Some((rec.actor_id, rec.session_id));
        }
        let hint = self.inspector.read_agent_env_hint(pid)?;
        let sig = agent_signature_from_env_hint(hint)?;
        Some((ActorId::new(sig.actor), SessionId::new(sig.shared_session)))
    }
}

impl<I: ProcessInspector> AttributionProbe for CoreAttributionResolver<I> {
    fn read_sources(&self, caller: &AttributedIdentity) -> ReadSources {
        // `resolve` has just checked this start time against the live process.
        let live = self
            .lookup_exited_cached(caller.tool.pid)
            .map(|hit| hit.starttime);
        self.read_sources
            .classify(self.inspector.as_ref(), &caller.tool, live)
    }

    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> Result<AttributedIdentity> {
        let view = self.get_view(view_id);

        // 1) Isolated per-session mount view (`L3` + `MountView`).
        if let Some(ref reg) = view
            && reg.kind == ViewKind::IsolatedSession
        {
            let tool = if pid == 0 {
                unknown_tool(0)
            } else if let Some(basic) = self.inspector.inspect_process(pid) {
                let exe_basename = Self::resolve_exe_basename(&basic);
                if let Some(hit) = self.lookup_live_hit(pid, basic.starttime, &exe_basename) {
                    let mut t = hit.tool;
                    t.ppid = basic.ppid;
                    t
                } else {
                    let (t, _) = self.build_live_tool(pid, &basic, exe_basename);
                    self.update_cache_isolated(pid, basic.starttime, t.clone());
                    t
                }
            } else if let Some(cached) = self.lookup_exited_cached(pid) {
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

        // 2) Shared mount view with live process (`PrimaryShared`).
        if let Some(basic) = self.inspector.inspect_process(pid) {
            let exe_basename = Self::resolve_exe_basename(&basic);

            // Fast-path: live `(pid, starttime)` hit with unchanged `exe_basename` and cached `resolved_trust`!
            if let Some(hit) = self.lookup_live_hit(pid, basic.starttime, &exe_basename)
                && let Some((trust_level, evidence)) = hit.resolved_trust
            {
                let mut current_tool = hit.tool;
                current_tool.ppid = basic.ppid;
                let (actor_id, session_id) = match hit.actor_session {
                    Some(pair) => pair,
                    None => (default_actor, default_session),
                };
                return Ok(AttributedIdentity {
                    actor_id,
                    session_id,
                    tool: current_tool,
                    trust_level,
                    evidence,
                });
            }

            let (tool, live_agent) = self.build_live_tool(pid, &basic, exe_basename);
            let now_ns = now_unix_ns();
            let mut sessions_cache: Option<Vec<ControlledSessionRecord>> = None;

            let (actor_session, trust_level, evidence) =
                if let Some(rec) = self.resolve_cgroup_scope(pid, now_ns, &mut sessions_cache) {
                    (
                        Some((rec.actor_id, rec.session_id)),
                        TrustLevel::L3,
                        EvidenceSource::CgroupScope,
                    )
                } else if let Some(pair) =
                    self.resolve_proc_lineage(pid, &basic, live_agent, &mut sessions_cache)
                {
                    (Some(pair), TrustLevel::L2, EvidenceSource::ProcLineage)
                } else if let Some(pair) = self.resolve_env_attribution(pid, now_ns) {
                    (Some(pair), TrustLevel::L1, EvidenceSource::SessionToken)
                } else {
                    (None, TrustLevel::L1, EvidenceSource::UntrackedUid)
                };

            self.update_cache_shared(
                pid,
                basic.starttime,
                tool.clone(),
                actor_session.clone(),
                (trust_level, evidence),
            );
            let (actor_id, session_id) = actor_session.unwrap_or((default_actor, default_session));
            return Ok(AttributedIdentity {
                actor_id,
                session_id,
                tool,
                trust_level,
                evidence,
            });
        }

        // 3) Exited process (`ENOENT` on `PrimaryShared`): degrade tracked hit to `(L1, PidCache)`.
        if let Some(cached) = self.lookup_exited_cached(pid)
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use tempfile::TempDir;

    use super::*;

    #[derive(Debug, Clone)]
    struct MockProc {
        comm: Option<String>,
        ppid: u32,
        starttime: u64,
        exe_path: Option<PathBuf>,
        cmdline: Vec<String>,
        cgroup_scope: Option<String>,
        session_token: Option<String>,
    }

    #[derive(Default)]
    struct MockInspector {
        procs: Mutex<HashMap<u32, MockProc>>,
        inspect_calls: AtomicUsize,
        cmdline_calls: AtomicUsize,
        cgroup_calls: AtomicUsize,
        environ_calls: AtomicUsize,
    }

    impl MockInspector {
        fn insert(&self, pid: u32, proc: MockProc) {
            self.procs.lock().unwrap().insert(pid, proc);
        }

        fn remove(&self, pid: u32) {
            self.procs.lock().unwrap().remove(&pid);
        }
    }

    impl ProcessInspector for MockInspector {
        fn inspect_process(&self, pid: u32) -> Option<ProcessBasicInfo> {
            self.inspect_calls.fetch_add(1, Ordering::Relaxed);
            let map = self.procs.lock().unwrap();
            let p = map.get(&pid)?;
            Some(ProcessBasicInfo {
                comm: p.comm.clone(),
                ppid: p.ppid,
                starttime: p.starttime,
                exe_path: p.exe_path.clone(),
            })
        }

        fn read_cmdline(&self, pid: u32) -> Vec<String> {
            self.cmdline_calls.fetch_add(1, Ordering::Relaxed);
            self.procs
                .lock()
                .unwrap()
                .get(&pid)
                .map(|p| p.cmdline.clone())
                .unwrap_or_default()
        }

        fn read_cgroup_v2_scope(&self, pid: u32) -> Option<String> {
            self.cgroup_calls.fetch_add(1, Ordering::Relaxed);
            self.procs
                .lock()
                .unwrap()
                .get(&pid)
                .and_then(|p| p.cgroup_scope.clone())
        }

        fn read_session_token(&self, pid: u32) -> Option<String> {
            self.environ_calls.fetch_add(1, Ordering::Relaxed);
            self.procs
                .lock()
                .unwrap()
                .get(&pid)
                .and_then(|p| p.session_token.clone())
        }
    }

    #[test]
    fn tool_normalization_handles_python3_minor_versions_pytest_variants_and_antigravity() {
        let to_args =
            |xs: &[&str]| -> Vec<String> { xs.iter().map(|s| (*s).to_string()).collect() };

        // Minor #7: `python3.10` / `python3.12` running regular script -> `tool_name = "python3"`
        assert_eq!(
            normalize_tool_name(
                "python3.10",
                Some(Path::new("/usr/bin/python3.10")),
                &to_args(&["python3.10", "scripts/patch.py", "--suite", "pytest"]),
            ),
            "python3"
        );
        assert_eq!(
            normalize_tool_name("python3.12", None, &to_args(&["python3.12", "-c", "pass"])),
            "python3"
        );
        assert_eq!(
            normalize_tool_name("python2.7", None, &to_args(&["python2.7", "legacy.py"])),
            "python2.7"
        );

        // `pytest`, `pytest-3`, `py.test`, and `-m pytest` -> `"pytest"`
        for entry in ["pytest", "pytest-3", "py.test", "pytest-3.11"] {
            assert!(cmdline_invokes_pytest(&to_args(&[entry, "-q"])));
            assert!(cmdline_invokes_pytest(&to_args(&[
                "python3.10",
                &format!("/usr/bin/{entry}"),
                "tests/"
            ])));
            assert_eq!(normalize_tool_name(entry, None, &[]), "pytest");
        }
        assert_eq!(
            normalize_tool_name(
                "python3.10",
                Some(Path::new("/usr/bin/python3.10")),
                &to_args(&["python3.10", "-B", "-m", "pytest", "-q"]),
            ),
            "pytest"
        );

        // Antigravity language server
        assert_eq!(
            normalize_tool_name(
                "language_server_linux_x64",
                Some(Path::new(
                    "/home/user/.antigravity-server/bin/language_server_linux_x64"
                )),
                &[],
            ),
            "antigravity-builtin"
        );
    }

    #[test]
    fn core_resolver_live_pid_cache_hit_execve_invalidation_exit_degradation_and_python3_norm() {
        let dir = TempDir::new().unwrap();
        let rt_dir = dir.path().join("runtime");
        let resolver = CoreAttributionResolver::new(rt_dir, MockInspector::default());

        resolver.register_view(ViewRegistration {
            view_id: "primary".to_string(),
            mount_point: PathBuf::from("/mnt/ws"),
            kind: ViewKind::PrimaryShared,
            default_actor: ActorId::new("user:local"),
            default_session: SessionId::new("human-main"),
        });

        let tok = generate_session_token();
        let scope = format!("epochfs-run-{tok}.scope");
        resolver
            .registry()
            .register(&ControlledSessionRecord {
                token: tok,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s1"),
                root_pid: 1000,
                root_starttime: 500,
                cgroup_scope: Some(scope.clone()),
                created_ns: now_unix_ns(),
                ended_ns: None,
            })
            .unwrap();

        // 1. Live `python3.10` in cgroup scope: `tool_name = "python3"`, `exe_basename = "python3.10"`, `L3(CgroupScope)`.
        resolver.inspector().insert(
            2001,
            MockProc {
                comm: Some("python3.10".to_string()),
                ppid: 1000,
                starttime: 600,
                exe_path: Some(PathBuf::from("/usr/bin/python3.10")),
                cmdline: vec!["python3.10".to_string(), "edit.py".to_string()],
                cgroup_scope: Some(scope.clone()),
                session_token: None,
            },
        );

        let r1 = resolver.resolve("primary", 2001, 1000).unwrap();
        assert_eq!(r1.actor_id.as_str(), "agent:antigravity");
        assert_eq!(r1.session_id.as_str(), "agy-s1");
        assert_eq!(r1.tool.tool_name, "python3");
        assert_eq!(r1.tool.exe_basename, "python3.10");
        assert_eq!(r1.trust_level, TrustLevel::L3);
        assert_eq!(r1.evidence, EvidenceSource::CgroupScope);
        assert_eq!(resolver.inspector().cgroup_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            resolver.inspector().cmdline_calls.load(Ordering::Relaxed),
            1
        );

        // 2. Repeated `resolve` for the SAME live `(pid, starttime, exe_basename)` hits `PidLruCache`:
        // preserves `L3(CgroupScope)` with ZERO additional `cgroup`, `cmdline`, or `environ` reads!
        let r2 = resolver.resolve("primary", 2001, 1000).unwrap();
        assert_eq!(r2, r1);
        assert_eq!(resolver.inspector().cgroup_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            resolver.inspector().cmdline_calls.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            resolver.inspector().environ_calls.load(Ordering::Relaxed),
            0
        );

        // 3. Same process calls `execve("/usr/bin/git", ...)` (same `pid` & `starttime`, new `exe_basename`):
        // invalidates cached tool/trust and re-probes!
        resolver.inspector().insert(
            2001,
            MockProc {
                comm: Some("git".to_string()),
                ppid: 1000,
                starttime: 600,
                exe_path: Some(PathBuf::from("/usr/bin/git")),
                cmdline: vec!["git".to_string(), "commit".to_string()],
                cgroup_scope: Some(scope),
                session_token: None,
            },
        );
        let r3 = resolver.resolve("primary", 2001, 1000).unwrap();
        assert_eq!(r3.tool.tool_name, "git");
        assert_eq!(r3.tool.exe_basename, "git");
        assert_eq!(r3.trust_level, TrustLevel::L3);
        assert_eq!(r3.evidence, EvidenceSource::CgroupScope);
        assert_eq!(resolver.inspector().cgroup_calls.load(Ordering::Relaxed), 2);

        // 4. Process 2001 exits (`ENOENT`): degrades to `(TrustLevel::L1, EvidenceSource::PidCache)`.
        resolver.inspector().remove(2001);
        let r4 = resolver.resolve("primary", 2001, 1000).unwrap();
        assert_eq!(r4.actor_id.as_str(), "agent:antigravity");
        assert_eq!(r4.session_id.as_str(), "agy-s1");
        assert_eq!(r4.tool.tool_name, "git");
        assert_eq!(r4.trust_level, TrustLevel::L1);
        assert_eq!(r4.evidence, EvidenceSource::PidCache);

        // 5. Untracked live PID caches `(L1, UntrackedUid)` across repeated live calls,
        // and falls back to `unknown` `UntrackedUid` once exited.
        resolver.inspector().insert(
            3001,
            MockProc {
                comm: Some("vim".to_string()),
                ppid: 1,
                starttime: 900,
                exe_path: Some(PathBuf::from("/usr/bin/vim")),
                cmdline: vec!["vim".to_string()],
                cgroup_scope: None,
                session_token: None,
            },
        );
        let u1 = resolver.resolve("primary", 3001, 1000).unwrap();
        assert_eq!(u1.actor_id.as_str(), "user:local");
        assert_eq!(u1.session_id.as_str(), "human-main");
        assert_eq!(u1.tool.tool_name, "vim");
        assert_eq!(u1.evidence, EvidenceSource::UntrackedUid);
        let env_before = resolver.inspector().environ_calls.load(Ordering::Relaxed);

        let u2 = resolver.resolve("primary", 3001, 1000).unwrap();
        assert_eq!(u2, u1);
        assert_eq!(
            resolver.inspector().environ_calls.load(Ordering::Relaxed),
            env_before,
            "untracked live PID must hit PidLruCache without re-scanning environ"
        );

        resolver.inspector().remove(3001);
        let u3 = resolver.resolve("primary", 3001, 1000).unwrap();
        assert_eq!(u3.session_id.as_str(), "human-main");
        assert_eq!(u3.tool.tool_name, "unknown");
        assert_eq!(u3.evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn core_resolver_isolated_view_lineage_antigravity_shared_and_session_token_tiers() {
        let dir = TempDir::new().unwrap();
        let resolver =
            CoreAttributionResolver::new(dir.path().join("rt"), MockInspector::default());

        resolver.register_view(ViewRegistration {
            view_id: "iso-a".to_string(),
            mount_point: PathBuf::from("/mnt/iso_a"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:antigravity"),
            default_session: SessionId::new("iso-s1"),
        });

        // Shared language_server daemon PID 5000 + child bash PID 5001.
        resolver.inspector().insert(
            5000,
            MockProc {
                comm: Some("language_server".to_string()),
                ppid: 1,
                starttime: 50,
                exe_path: Some(PathBuf::from(
                    "/home/user/.antigravity-server/bin/language_server_linux_x64",
                )),
                cmdline: Vec::new(),
                cgroup_scope: None,
                session_token: None,
            },
        );
        resolver.inspector().insert(
            5001,
            MockProc {
                comm: Some("bash".to_string()),
                ppid: 5000,
                starttime: 55,
                exe_path: Some(PathBuf::from("/usr/bin/bash")),
                cmdline: Vec::new(),
                cgroup_scope: None,
                session_token: None,
            },
        );

        // First access on `IsolatedSession` does not pollute `PrimaryShared` with `MountView`.
        let iso = resolver.resolve("iso-a", 5001, 1000).unwrap();
        assert_eq!(iso.session_id.as_str(), "iso-s1");
        assert_eq!(iso.trust_level, TrustLevel::L3);
        assert_eq!(iso.evidence, EvidenceSource::MountView);

        let shared = resolver.resolve("primary", 5001, 1000).unwrap();
        assert_eq!(shared.actor_id.as_str(), "agent:antigravity");
        assert_eq!(shared.session_id.as_str(), "antigravity-shared");
        assert_eq!(shared.tool.tool_name, "bash");
        assert_eq!(shared.trust_level, TrustLevel::L2);
        assert_eq!(shared.evidence, EvidenceSource::ProcLineage);
    }

    #[test]
    fn session_registry_scan_cache_refreshes_on_register_mark_ended_and_external_token_write() {
        let dir = TempDir::new().unwrap();
        let reg = SessionRegistry::new(dir.path().join("runtime"));

        let tok1 = generate_session_token();
        let now = now_unix_ns();
        let rec1 = ControlledSessionRecord {
            token: tok1.clone(),
            actor_id: ActorId::new("agent:codex"),
            session_id: SessionId::new("c1"),
            root_pid: 100,
            root_starttime: 10,
            cgroup_scope: None,
            created_ns: now,
            ended_ns: None,
        };
        reg.register(&rec1).unwrap();

        // First call populates scan cache; second immediate call hits cache seamlessly.
        assert_eq!(reg.active_or_recent_sessions().len(), 1);
        assert_eq!(reg.active_or_recent_sessions().len(), 1);

        // External process writes `<tok2>.json` directly into `sessions_dir`:
        // `load_by_token` detects unknown record and invalidates cache even if `mtime` was coarse!
        let tok2 = generate_session_token();
        let rec2 = ControlledSessionRecord {
            token: tok2.clone(),
            session_id: SessionId::new("c2"),
            created_ns: now + 1,
            ..rec1.clone()
        };
        SessionRegistry::new(reg.runtime_dir().to_path_buf())
            .register(&rec2)
            .unwrap();
        assert_eq!(reg.load_by_token(&tok2), Some(rec2));
        assert_eq!(reg.active_or_recent_sessions().len(), 2);

        // `mark_ended` past 30s grace window invalidates scan cache immediately.
        reg.mark_ended(&tok1, now - 45_000_000_000).unwrap();
        let active = reg.active_or_recent_sessions();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session_id.as_str(), "c2");
    }

    #[test]
    fn scan_whitelisted_session_token_extracts_valid_hex_without_retaining_secrets() {
        let tok = generate_session_token();
        let raw = format!(
            "OPENAI_API_KEY=sk-secret-value\0EPOCHFS_SESSION_TOKEN={tok}\0GITHUB_TOKEN=ghp_1234\0"
        );
        assert_eq!(scan_whitelisted_session_token(raw.as_bytes()), Some(tok));
        assert_eq!(
            scan_whitelisted_session_token(&b"EPOCHFS_SESSION_TOKEN=UPPERCASE12345678\0"[..]),
            None
        );
    }

    #[test]
    fn session_registry_24h_stale_gc_respects_inspector_liveness_and_starttime() {
        let dir = TempDir::new().unwrap();
        let inspector = Arc::new(MockInspector::default());
        inspector.insert(
            777,
            MockProc {
                comm: Some("epochfs".to_string()),
                ppid: 1,
                starttime: 4242,
                exe_path: Some(PathBuf::from("/usr/bin/epochfs")),
                cmdline: Vec::new(),
                cgroup_scope: None,
                session_token: None,
            },
        );
        let reg = SessionRegistry::with_inspector(dir.path().join("rt"), Arc::clone(&inspector));
        let now = now_unix_ns();

        let tok_alive = generate_session_token();
        let tok_reused = generate_session_token();
        let tok_dead = generate_session_token();

        for (tok, sid, pid, st) in [
            (&tok_alive, "alive-25h", 777u32, 4242u64),
            (&tok_reused, "reused-pid-25h", 777u32, 9999u64),
            (&tok_dead, "dead-25h", 888u32, 1111u64),
        ] {
            reg.register(&ControlledSessionRecord {
                token: tok.clone(),
                actor_id: ActorId::new("agent:agy"),
                session_id: SessionId::new(sid),
                root_pid: pid,
                root_starttime: st,
                cgroup_scope: None,
                created_ns: now - 25 * 3600 * 1_000_000_000,
                ended_ns: None,
            })
            .unwrap();
        }

        let sessions = reg.active_or_recent_sessions();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session_id.as_str(), "alive-25h");
        assert!(
            reg.sessions_dir()
                .join(format!("{tok_alive}.json"))
                .exists()
        );
        assert!(
            !reg.sessions_dir()
                .join(format!("{tok_reused}.json"))
                .exists()
        );
        assert!(!reg.sessions_dir().join(format!("{tok_dead}.json")).exists());
    }

    struct FailingProbe;

    impl AttributionProbe for FailingProbe {
        fn resolve(&self, _view_id: &str, _pid: u32, _uid: u32) -> Result<AttributedIdentity> {
            Err(EpochError::Platform("probe failed".to_string()))
        }
    }

    #[test]
    fn resolve_with_probe_and_handle_isolated_mount_view_and_shared_open_handle_matrix() {
        // 0) `fallback_identity` and `resolve_with_probe` error fallback.
        let fb = fallback_identity(42);
        assert_eq!(fb.actor_id.as_str(), "user:local");
        assert_eq!(fb.session_id.as_str(), "local");
        assert_eq!(fb.tool.tool_name, "unknown");
        assert_eq!(fb.tool.exe_basename, "unknown");
        assert_eq!(fb.tool.pid, 42);
        assert_eq!(fb.tool.ppid, 0);
        assert_eq!(fb.trust_level, TrustLevel::L1);
        assert_eq!(fb.evidence, EvidenceSource::UntrackedUid);
        assert_eq!(resolve_with_probe(&FailingProbe, "any", 42, 1000), fb);

        let dir = TempDir::new().unwrap();
        // Zero TTL forces exited PIDs to behave as post-TTL `unknown` immediately without sleeping.
        let resolver = CoreAttributionResolver::with_ttl(
            dir.path().join("rt"),
            MockInspector::default(),
            Duration::ZERO,
        );
        resolver.register_view(ViewRegistration {
            view_id: "iso-s1".to_string(),
            mount_point: PathBuf::from("/mnt/iso_s1"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:codex"),
            default_session: SessionId::new("codex-iso-1"),
        });
        resolver.register_view(ViewRegistration {
            view_id: "primary".to_string(),
            mount_point: PathBuf::from("/mnt/primary"),
            kind: ViewKind::PrimaryShared,
            default_actor: ActorId::new("user:local"),
            default_session: SessionId::new("human-main"),
        });

        let tok = generate_session_token();
        let scope = format!("epochfs-run-{tok}.scope");
        resolver
            .registry()
            .register(&ControlledSessionRecord {
                token: tok,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("shared-run-1"),
                root_pid: 4000,
                root_starttime: 100,
                cgroup_scope: Some(scope.clone()),
                created_ns: now_unix_ns(),
                ended_ns: None,
            })
            .unwrap();

        // Opener on `IsolatedSession`: live `pytest` (PID 6001).
        resolver.inspector().insert(
            6001,
            MockProc {
                comm: Some("pytest".to_string()),
                ppid: 6000,
                starttime: 201,
                exe_path: Some(PathBuf::from("/usr/bin/pytest")),
                cmdline: vec!["pytest".to_string(), "-q".to_string()],
                cgroup_scope: None,
                session_token: None,
            },
        );
        let iso_open = resolve_with_probe(&resolver, "iso-s1", 6001, 1000);
        assert_eq!(iso_open.actor_id.as_str(), "agent:codex");
        assert_eq!(iso_open.session_id.as_str(), "codex-iso-1");
        assert_eq!(iso_open.tool.tool_name, "pytest");
        assert_eq!(iso_open.trust_level, TrustLevel::L3);
        assert_eq!(iso_open.evidence, EvidenceSource::MountView);

        // 1a) `IsolatedSession` (`MountView`) with `pid == 0`: preserves `L3` + `MountView` + view
        // actor/session, and backfills opener's `pytest` tool!
        let iso_pid0 = resolve_with_probe_and_handle(&resolver, "iso-s1", 0, 1000, Some(&iso_open));
        assert_eq!(iso_pid0.actor_id.as_str(), "agent:codex");
        assert_eq!(iso_pid0.session_id.as_str(), "codex-iso-1");
        assert_eq!(iso_pid0.tool, iso_open.tool);
        assert_eq!(iso_pid0.trust_level, TrustLevel::L3);
        assert_eq!(iso_pid0.evidence, EvidenceSource::MountView);

        // If `open_identity` has `unknown` tool or is `None`, `MountView` still preserves `L3`.
        let unknown_open = AttributedIdentity {
            tool: unknown_tool(0),
            ..iso_open.clone()
        };
        let iso_pid0_unk =
            resolve_with_probe_and_handle(&resolver, "iso-s1", 0, 1000, Some(&unknown_open));
        assert_eq!(iso_pid0_unk.evidence, EvidenceSource::MountView);
        assert_eq!(iso_pid0_unk.trust_level, TrustLevel::L3);
        assert_eq!(iso_pid0_unk.tool.tool_name, "unknown");
        let iso_pid0_none = resolve_with_probe_and_handle(&resolver, "iso-s1", 0, 1000, None);
        assert_eq!(iso_pid0_none.evidence, EvidenceSource::MountView);
        assert_eq!(iso_pid0_none.trust_level, TrustLevel::L3);

        // 1b) `IsolatedSession` (`MountView`) with post-TTL exited `pid` (`tool_name == "unknown"`):
        // backfills `iso_open.tool` while preserving `MountView` + `L3`.
        resolver.inspector().remove(6001);
        let iso_exited =
            resolve_with_probe_and_handle(&resolver, "iso-s1", 6001, 1000, Some(&iso_open));
        assert_eq!(iso_exited.actor_id.as_str(), "agent:codex");
        assert_eq!(iso_exited.session_id.as_str(), "codex-iso-1");
        assert_eq!(iso_exited.tool, iso_open.tool);
        assert_eq!(iso_exited.trust_level, TrustLevel::L3);
        assert_eq!(iso_exited.evidence, EvidenceSource::MountView);

        // 1c) `IsolatedSession` (`MountView`) with live `kworker/u16:2` (`ppid == 2`) and `kthreadd` (`pid == 2`):
        // backfills `iso_open.tool` while preserving `MountView` + `L3`.
        resolver.inspector().insert(
            78,
            MockProc {
                comm: Some("kworker/u16:2".to_string()),
                ppid: 2,
                starttime: 5,
                exe_path: None,
                cmdline: Vec::new(),
                cgroup_scope: None,
                session_token: None,
            },
        );
        let iso_kworker =
            resolve_with_probe_and_handle(&resolver, "iso-s1", 78, 0, Some(&iso_open));
        assert_eq!(iso_kworker.tool, iso_open.tool);
        assert_eq!(iso_kworker.trust_level, TrustLevel::L3);
        assert_eq!(iso_kworker.evidence, EvidenceSource::MountView);

        resolver.inspector().insert(
            2,
            MockProc {
                comm: Some("kthreadd".to_string()),
                ppid: 0,
                starttime: 1,
                exe_path: None,
                cmdline: Vec::new(),
                cgroup_scope: None,
                session_token: None,
            },
        );
        let iso_pid2 = resolve_with_probe_and_handle(&resolver, "iso-s1", 2, 0, Some(&iso_open));
        assert_eq!(iso_pid2.tool, iso_open.tool);
        assert_eq!(iso_pid2.trust_level, TrustLevel::L3);
        assert_eq!(iso_pid2.evidence, EvidenceSource::MountView);

        // 1d) `IsolatedSession` (`MountView`) with a live normal child tool (`git`, PID 6002):
        // live child's own tool MUST NOT be overwritten by `iso_open.tool`!
        resolver.inspector().insert(
            6002,
            MockProc {
                comm: Some("git".to_string()),
                ppid: 6001,
                starttime: 210,
                exe_path: Some(PathBuf::from("/usr/bin/git")),
                cmdline: vec!["git".to_string(), "apply".to_string()],
                cgroup_scope: None,
                session_token: None,
            },
        );
        let iso_child =
            resolve_with_probe_and_handle(&resolver, "iso-s1", 6002, 1000, Some(&iso_open));
        assert_eq!(iso_child.actor_id.as_str(), "agent:codex");
        assert_eq!(iso_child.session_id.as_str(), "codex-iso-1");
        assert_eq!(iso_child.tool.tool_name, "git");
        assert_eq!(iso_child.tool.pid, 6002);
        assert_eq!(iso_child.trust_level, TrustLevel::L3);
        assert_eq!(iso_child.evidence, EvidenceSource::MountView);

        // 2) `Shared` (`PrimaryShared`) view fallback to `EvidenceSource::OpenHandle`:
        resolver.inspector().insert(
            4010,
            MockProc {
                comm: Some("cargo".to_string()),
                ppid: 4000,
                starttime: 300,
                exe_path: Some(PathBuf::from("/usr/bin/cargo")),
                cmdline: vec!["cargo".to_string(), "build".to_string()],
                cgroup_scope: Some(scope),
                session_token: None,
            },
        );
        let shared_open = resolve_with_probe(&resolver, "primary", 4010, 1000);
        assert_eq!(shared_open.evidence, EvidenceSource::CgroupScope);
        assert_eq!(shared_open.trust_level, TrustLevel::L3);

        // `pid == 0` on `Shared` view -> `OpenHandle` preserving opener's session, tool, and trust.
        let shared_pid0 =
            resolve_with_probe_and_handle(&resolver, "primary", 0, 1000, Some(&shared_open));
        assert_eq!(shared_pid0.actor_id.as_str(), "agent:antigravity");
        assert_eq!(shared_pid0.session_id.as_str(), "shared-run-1");
        assert_eq!(shared_pid0.tool.tool_name, "cargo");
        assert_eq!(shared_pid0.trust_level, TrustLevel::L3);
        assert_eq!(shared_pid0.evidence, EvidenceSource::OpenHandle);

        // Post-TTL exited `pid` (`UntrackedUid`) on `Shared` view -> `OpenHandle`.
        resolver.inspector().remove(4010);
        let shared_exited =
            resolve_with_probe_and_handle(&resolver, "primary", 4010, 1000, Some(&shared_open));
        assert_eq!(shared_exited.actor_id.as_str(), "agent:antigravity");
        assert_eq!(shared_exited.session_id.as_str(), "shared-run-1");
        assert_eq!(shared_exited.tool.tool_name, "cargo");
        assert_eq!(shared_exited.trust_level, TrustLevel::L3);
        assert_eq!(shared_exited.evidence, EvidenceSource::OpenHandle);

        // Untracked `open_identity` on `Shared` view does NOT promote `pid != 0` to `OpenHandle`.
        let untracked_open = resolve_with_probe(&resolver, "primary", 6002, 1000);
        assert_eq!(untracked_open.evidence, EvidenceSource::UntrackedUid);
        let shared_untracked =
            resolve_with_probe_and_handle(&resolver, "primary", 99999, 1000, Some(&untracked_open));
        assert_eq!(shared_untracked.evidence, EvidenceSource::UntrackedUid);
    }

    #[cfg(unix)]
    fn set_dir_mtime(dir: &Path, mtime: SystemTime) {
        let f = fs::File::open(dir).unwrap();
        f.set_times(fs::FileTimes::new().set_modified(mtime))
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn session_registry_racy_mtime_guard_rescans_same_tick_and_caches_quiescent_dir() {
        let dir = TempDir::new().unwrap();
        let rt_dir = dir.path().join("runtime");
        let writer = SessionRegistry::new(rt_dir.clone());
        let reader = SessionRegistry::new(rt_dir);
        let now_ns = now_unix_ns();

        let tok1 = generate_session_token();
        let tok2 = generate_session_token();
        let rec1 = ControlledSessionRecord {
            token: tok1.clone(),
            actor_id: ActorId::new("agent:codex"),
            session_id: SessionId::new("racy-1"),
            root_pid: 101,
            root_starttime: 11,
            cgroup_scope: None,
            created_ns: now_ns,
            ended_ns: None,
        };
        let rec2 = ControlledSessionRecord {
            token: tok2.clone(),
            session_id: SessionId::new("racy-2"),
            created_ns: now_ns + 1,
            ..rec1.clone()
        };

        // 1) Racy same-`mtime` window (`mtime == now`, age < 25ms):
        // Register `tok1`, scan via `reader`, then externally register `tok2` while freezing
        // `sessions_dir` `mtime` to the exact same `now` timestamp. `reader` MUST immediately
        // return BOTH `tok1` and `tok2` without waiting 250ms!
        writer.register(&rec1).unwrap();
        let sessions_dir = reader.sessions_dir();
        let tok2_path = sessions_dir.join(format!("{tok2}.json"));

        let mut verified_racy = false;
        for _ in 0..8 {
            let _ = fs::remove_file(&tok2_path);
            reader.invalidate_cache();

            let frozen_now = SystemTime::now();
            set_dir_mtime(&sessions_dir, frozen_now);
            let exact_mtime = fs::symlink_metadata(&sessions_dir)
                .unwrap()
                .modified()
                .unwrap();

            let first = reader.active_or_recent_sessions();
            assert_eq!(first.len(), 1);
            assert_eq!(first[0].token, tok1);

            writer.register(&rec2).unwrap();
            set_dir_mtime(&sessions_dir, exact_mtime);
            assert_eq!(
                fs::symlink_metadata(&sessions_dir)
                    .unwrap()
                    .modified()
                    .unwrap(),
                exact_mtime
            );

            // Guard against rare VM scheduler stalls >= 25ms mid-iteration.
            if SystemTime::now()
                .duration_since(exact_mtime)
                .is_ok_and(|age| age >= RACY_MTIME_WINDOW)
            {
                continue;
            }

            let second = reader.active_or_recent_sessions();
            let got_tokens: Vec<&str> = second.iter().map(|r| r.token.as_str()).collect();
            assert_eq!(second.len(), 2, "expected both tokens, got: {got_tokens:?}");
            assert!(got_tokens.contains(&tok1.as_str()));
            assert!(got_tokens.contains(&tok2.as_str()));
            verified_racy = true;
            break;
        }
        assert!(
            verified_racy,
            "failed to complete racy-mtime assertion within window"
        );

        // 2) Quiescent `mtime` backdated by 1s (`age >= 25ms`):
        // Populate `reader`'s 250ms cache with `sessions_dir` `mtime = now - 1s`, then write `tok3`
        // while keeping `sessions_dir` `mtime` frozen at `now - 1s` -> 250ms cache MUST hit!
        let tok3 = generate_session_token();
        let rec3 = ControlledSessionRecord {
            token: tok3.clone(),
            session_id: SessionId::new("quiescent-3"),
            created_ns: now_ns + 2,
            ..rec1
        };
        let tok3_path = sessions_dir.join(format!("{tok3}.json"));

        let mut verified_cache_hit = false;
        for _ in 0..8 {
            let _ = fs::remove_file(&tok3_path);
            reader.invalidate_cache();

            let backdated = SystemTime::now() - Duration::from_secs(1);
            set_dir_mtime(&sessions_dir, backdated);
            let exact_backdated = fs::symlink_metadata(&sessions_dir)
                .unwrap()
                .modified()
                .unwrap();

            let scan_started = Instant::now();
            let warm = reader.active_or_recent_sessions();
            assert_eq!(warm.len(), 2);

            writer.register(&rec3).unwrap();
            set_dir_mtime(&sessions_dir, exact_backdated);

            if scan_started.elapsed() > SESSION_SCAN_CACHE_TTL / 2 {
                continue;
            }

            let cached_hit = reader.active_or_recent_sessions();
            assert_eq!(
                cached_hit.len(),
                2,
                "expected 250ms scan cache hit when sessions_dir mtime is 1s old and unchanged"
            );
            verified_cache_hit = true;
            break;
        }
        assert!(
            verified_cache_hit,
            "failed to verify 250ms cache hit within TTL"
        );

        // Advancing `mtime` invalidates the quiescent cache entry and surfaces `tok3`.
        set_dir_mtime(
            &sessions_dir,
            SystemTime::now() - Duration::from_millis(500),
        );
        assert_eq!(reader.active_or_recent_sessions().len(), 3);
    }

    #[test]
    fn scan_whitelisted_session_token_handles_over_100kib_environ_and_scrubs_paths() {
        let mut payload = Vec::with_capacity(160 * 1024);
        for idx in 0..1600usize {
            payload.extend_from_slice(
                format!(
                    "DUMMY_SECRET_ENV_{idx:04}=super_secret_payload_value_{idx:04}_{}\0",
                    "x".repeat(48)
                )
                .as_bytes(),
            );
        }
        assert!(
            payload.len() > 128 * 1024,
            "expected >100 KiB prefix, got {} bytes",
            payload.len()
        );

        let tok64 = format!("{}{}", generate_session_token(), generate_session_token());
        assert_eq!(tok64.len(), 64);
        payload.extend_from_slice(format!("EPOCHFS_SESSION_TOKEN={tok64}\0").as_bytes());
        payload.extend_from_slice(b"TRAILING_VAR=done\0");

        assert_eq!(
            scan_whitelisted_session_token(payload.as_slice()),
            Some(tok64)
        );

        // Overlong (>64 hex) and too-short (<16 hex) tokens are rejected cleanly.
        let tok65 = "a".repeat(65);
        assert_eq!(
            scan_whitelisted_session_token(format!("EPOCHFS_SESSION_TOKEN={tok65}\0").as_bytes()),
            None
        );
        assert_eq!(
            scan_whitelisted_session_token(&b"EPOCHFS_SESSION_TOKEN=0123456789abcde\0"[..]),
            None
        );

        // Read error path returns `None` cleanly after scrubbing stack buffers.
        struct ErrorReader;
        impl Read for ErrorReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let prefix = b"EPOCHFS_SESSION_TOKEN=0123456789abcdef";
                let n = prefix.len().min(buf.len());
                buf[..n].copy_from_slice(&prefix[..n]);
                Err(io::Error::other("simulated proc environ read error"))
            }
        }
        assert_eq!(scan_whitelisted_session_token(ErrorReader), None);
    }

    #[cfg(unix)]
    #[test]
    fn session_registry_rejects_insecure_modes_on_files_and_directories() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let rt_dir = dir.path().join("runtime");
        let reg = SessionRegistry::new(rt_dir.clone());
        let now_ns = now_unix_ns();

        let tok1 = generate_session_token();
        let tok2 = generate_session_token();
        let rec1 = ControlledSessionRecord {
            token: tok1.clone(),
            actor_id: ActorId::new("agent:agy"),
            session_id: SessionId::new("sec-1"),
            root_pid: 301,
            root_starttime: 31,
            cgroup_scope: None,
            created_ns: now_ns,
            ended_ns: None,
        };
        let rec2 = ControlledSessionRecord {
            token: tok2.clone(),
            session_id: SessionId::new("sec-2"),
            created_ns: now_ns + 1,
            ..rec1.clone()
        };
        reg.register(&rec1).unwrap();
        reg.register(&rec2).unwrap();

        // 1) Session file changed to `0644` -> rejected by `load_by_token` and ignored by `active_or_recent_sessions`.
        let file1 = reg.sessions_dir().join(format!("{tok1}.json"));
        fs::set_permissions(&file1, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(reg.load_by_token(&tok1), None);
        let active = reg.active_or_recent_sessions();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].token, tok2);

        // Restore `file1` to `0600` -> accepted again once cache refreshes.
        fs::set_permissions(&file1, fs::Permissions::from_mode(0o600)).unwrap();
        reg.invalidate_cache();
        assert_eq!(reg.load_by_token(&tok1), Some(rec1));
        assert_eq!(reg.active_or_recent_sessions().len(), 2);

        // 2) `sessions_dir` changed to `0755` -> rejected by both `load_by_token` and `active_or_recent_sessions`.
        let sessions_dir = reg.sessions_dir();
        fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(reg.load_by_token(&tok2), None);
        assert!(reg.active_or_recent_sessions().is_empty());
        fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o700)).unwrap();

        // 3) `runtime_dir` changed to `0750` -> rejected by both `load_by_token` and `active_or_recent_sessions`.
        fs::set_permissions(&rt_dir, fs::Permissions::from_mode(0o750)).unwrap();
        assert_eq!(reg.load_by_token(&tok2), None);
        assert!(reg.active_or_recent_sessions().is_empty());
        fs::set_permissions(&rt_dir, fs::Permissions::from_mode(0o700)).unwrap();

        assert_eq!(reg.load_by_token(&tok2), Some(rec2));
        assert_eq!(reg.active_or_recent_sessions().len(), 2);
    }

    #[test]
    fn mainstream_agent_signatures_windsurf_disambiguation_and_no_script_false_positives() {
        let to_args =
            |xs: &[&str]| -> Vec<String> { xs.iter().map(|s| (*s).to_string()).collect() };

        // 1) Windsurf vs Antigravity vs Cursor vs VS Code `language_server*` disambiguation.
        let ws_ls = Path::new("/home/dev/.codeium/windsurf/bin/language_server_linux_x64");
        assert!(!is_antigravity_language_server(
            Some(ws_ls),
            "language_server_linux_x64",
            Some("language_server")
        ));
        let ws_sig = classify_agent_process(
            Some(ws_ls),
            "language_server_linux_x64",
            Some("language_server"),
            &[],
        )
        .unwrap();
        assert_eq!(ws_sig.actor, "agent:windsurf");
        assert_eq!(ws_sig.shared_session, "windsurf-shared");
        assert_eq!(ws_sig.tool, "windsurf-builtin");
        assert_eq!(
            normalize_tool_name("language_server_linux_x64", Some(ws_ls), &[]),
            "windsurf-builtin"
        );

        let ws_srv = Path::new("/home/dev/.windsurf-server/bin/abc/language_server_linux_x64");
        assert!(!is_antigravity_language_server(
            Some(ws_srv),
            "language_server_linux_x64",
            Some("language_server")
        ));
        assert_eq!(
            normalize_tool_name("language_server_linux_x64", Some(ws_srv), &[]),
            "windsurf-builtin"
        );

        let cur_ls = Path::new("/home/dev/.cursor-server/extensions/ext/language_server_x64");
        assert!(!is_antigravity_language_server(
            Some(cur_ls),
            "language_server_x64",
            Some("language_server")
        ));
        assert_eq!(
            classify_agent_process(Some(cur_ls), "language_server_x64", None, &[])
                .unwrap()
                .actor,
            "agent:cursor"
        );

        let vsc_ls = Path::new("/home/dev/.vscode-server/extensions/ext/language_server_x64");
        assert!(!is_antigravity_language_server(
            Some(vsc_ls),
            "language_server_x64",
            Some("language_server")
        ));
        assert_eq!(
            classify_agent_process(Some(vsc_ls), "language_server_x64", None, &[])
                .unwrap()
                .actor,
            "agent:vscode"
        );

        // Vendor-neutral & `.antigravity-server` `language_server*` remain Antigravity.
        assert!(is_antigravity_language_server(
            None,
            "language_server_linux_x64",
            None
        ));
        assert!(is_antigravity_language_server(
            Some(Path::new("/home/dev/.antigravity-server/bin/node")),
            "node",
            Some("node")
        ));

        // 2) All 11 mainstream coding agents via direct binaries & JS/Python/gh entrypoints.
        type PositiveCase<'a> = (
            &'a str,
            Option<&'a str>,
            &'a [&'a str],
            &'a str,
            &'a str,
            &'a str,
        );
        let positive_cases: &[PositiveCase<'_>] = &[
            (
                "windsurf",
                None,
                &[],
                "agent:windsurf",
                "windsurf-shared",
                "windsurf-builtin",
            ),
            (
                "language_server",
                Some("/opt/.antigravity-server/language_server"),
                &[],
                "agent:antigravity",
                "antigravity-shared",
                "antigravity-builtin",
            ),
            (
                "claude",
                None,
                &[],
                "agent:claude-code",
                "claude-code-shared",
                "claude-code",
            ),
            (
                "node",
                Some("/usr/bin/node"),
                &[
                    "node",
                    "--no-warnings",
                    "/usr/lib/node_modules/@anthropic-ai/claude-code/cli.js",
                    "-p",
                    "hi",
                ],
                "agent:claude-code",
                "claude-code-shared",
                "claude-code",
            ),
            (
                "node.exe",
                Some(r"C:\Program Files\nodejs\node.exe"),
                &[
                    "node.exe",
                    r"C:\Users\dev\AppData\Roaming\npm\node_modules\claude-code\cli.js",
                ],
                "agent:claude-code",
                "claude-code-shared",
                "claude-code",
            ),
            ("codex", None, &[], "agent:codex", "codex-shared", "codex"),
            (
                "bun",
                Some("/usr/local/bin/bun"),
                &["bun", "x", "@openai/codex@latest", "exec"],
                "agent:codex",
                "codex-shared",
                "codex",
            ),
            (
                "gemini",
                None,
                &[],
                "agent:gemini-cli",
                "gemini-cli-shared",
                "gemini-cli",
            ),
            (
                "deno",
                Some("/usr/local/bin/deno"),
                &["deno", "run", "-A", "npm:@google/gemini-cli"],
                "agent:gemini-cli",
                "gemini-cli-shared",
                "gemini-cli",
            ),
            (
                "opencode",
                None,
                &[],
                "agent:opencode",
                "opencode-shared",
                "opencode",
            ),
            (
                "node",
                None,
                &["node", "/usr/lib/node_modules/opencode/dist/index.js"],
                "agent:opencode",
                "opencode-shared",
                "opencode",
            ),
            ("aider", None, &[], "agent:aider", "aider-shared", "aider"),
            (
                "python3.11",
                Some("/usr/bin/python3.11"),
                &["python3.11", "-m", "aider", "--yes"],
                "agent:aider",
                "aider-shared",
                "aider",
            ),
            (
                "python3",
                Some("/usr/bin/python3"),
                &["python3", "/home/dev/.local/bin/aider"],
                "agent:aider",
                "aider-shared",
                "aider",
            ),
            (
                "copilot",
                None,
                &[],
                "agent:copilot-cli",
                "copilot-cli-shared",
                "copilot-cli",
            ),
            (
                "gh",
                Some("/usr/bin/gh"),
                &["gh", "-R", "org/repo", "copilot", "suggest"],
                "agent:copilot-cli",
                "copilot-cli-shared",
                "copilot-cli",
            ),
            (
                "node",
                None,
                &["node", "/usr/lib/node_modules/@github/copilot/index.js"],
                "agent:copilot-cli",
                "copilot-cli-shared",
                "copilot-cli",
            ),
            (
                "Cursor",
                None,
                &[],
                "agent:cursor",
                "cursor-shared",
                "cursor",
            ),
            (
                "code-insiders",
                None,
                &[],
                "agent:vscode",
                "vscode-shared",
                "vscode",
            ),
            ("zed-editor", None, &[], "agent:zed", "zed-shared", "zed"),
        ];

        for &(exe, full_path, cmdline, exp_actor, exp_sess, exp_tool) in positive_cases {
            let args = to_args(cmdline);
            let p = full_path.map(Path::new);
            let sig = classify_agent_process(p, exe, None, &args)
                .unwrap_or_else(|| panic!("expected agent match for exe={exe} args={cmdline:?}"));
            assert_eq!(sig.actor, exp_actor);
            assert_eq!(sig.shared_session, exp_sess);
            assert_eq!(sig.tool, exp_tool);
            assert_eq!(normalize_tool_name(exe, p, &args), exp_tool);
        }

        // 3) Zero false positives on user scripts passing agent names as flags/arguments.
        let negative_cases: &[(&str, &[&str], &str)] = &[
            ("node", &["node", "script.js"], "node"),
            (
                "node",
                &["node", "test.js", "--claude", "@anthropic-ai/claude-code"],
                "node",
            ),
            (
                "node",
                &["node", "-e", "console.log('@openai/codex')"],
                "node",
            ),
            ("node", &["node", "my_opencode_helper.js"], "node"),
            ("bun", &["bun", "run", "test.js", "--opencode"], "bun"),
            (
                "deno",
                &["deno", "run", "-A", "server.ts", "claude"],
                "deno",
            ),
            (
                "python3.11",
                &["python3.11", "app.py", "--model", "aider"],
                "python3",
            ),
            ("gh", &["gh", "pr", "list"], "gh"),
            ("gh", &["gh", "repo", "view", "github/copilot"], "gh"),
        ];
        for &(exe, cmdline, exp_tool) in negative_cases {
            let args = to_args(cmdline);
            assert!(
                classify_agent_process(None, exe, None, &args).is_none(),
                "unexpected false positive for exe={exe} args={cmdline:?}"
            );
            assert_eq!(normalize_tool_name(exe, None, &args), exp_tool);
        }
    }

    #[test]
    fn infer_agent_actor_from_command_maps_paths_binaries_and_wrappers() {
        assert_eq!(
            infer_agent_actor_from_command("claude"),
            Some(("agent:claude-code", "claude"))
        );
        assert_eq!(
            infer_agent_actor_from_command("/usr/local/bin/claude"),
            Some(("agent:claude-code", "claude"))
        );
        assert_eq!(
            infer_agent_actor_from_command(r"C:\Users\dev\.local\bin\codex.exe"),
            Some(("agent:codex", "codex"))
        );
        assert_eq!(
            infer_agent_actor_from_command("gemini"),
            Some(("agent:gemini-cli", "gemini"))
        );
        assert_eq!(
            infer_agent_actor_from_command("opencode"),
            Some(("agent:opencode", "opencode"))
        );
        assert_eq!(
            infer_agent_actor_from_command("python3 -m aider"),
            Some(("agent:aider", "aider"))
        );
        assert_eq!(
            infer_agent_actor_from_command("gh copilot suggest"),
            Some(("agent:copilot-cli", "copilot"))
        );
        assert_eq!(
            infer_agent_actor_from_command(r"C:\Program Files\Cursor\Cursor.exe"),
            Some(("agent:cursor", "cursor"))
        );
        assert_eq!(
            infer_agent_actor_from_command("windsurf"),
            Some(("agent:windsurf", "windsurf"))
        );
        assert_eq!(
            infer_agent_actor_from_command("code-insiders"),
            Some(("agent:vscode", "code-insiders"))
        );
        assert_eq!(
            infer_agent_actor_from_command("zed"),
            Some(("agent:zed", "zed"))
        );
        assert_eq!(infer_agent_actor_from_command("cargo test"), None);
        assert_eq!(infer_agent_actor_from_command("   "), None);
    }

    #[test]
    fn scan_whitelisted_agent_env_precedence_falsy_rejection_and_zero_leak_scrubbing() {
        for (kv, expected_actor) in [
            ("CLAUDECODE=1\0", "agent:claude-code"),
            ("CLAUDE_CODE_ENTRYPOINT=cli\0", "agent:claude-code"),
            ("CODEX_THREAD_ID=thread-123\0", "agent:codex"),
            ("CODEX_SANDBOX=seatbelt\0", "agent:codex"),
            ("GEMINI_CLI=1\0", "agent:gemini-cli"),
            ("OPENCODE=1\0", "agent:opencode"),
            ("AIDER_MODEL=claude-3-7-sonnet\0", "agent:aider"),
            ("CURSOR_AGENT=1\0", "agent:cursor"),
            ("CURSOR_TRACE_ID=trace-abc\0", "agent:cursor"),
            ("ZED_TERM=true\0", "agent:zed"),
        ] {
            assert_eq!(
                scan_whitelisted_agent_env(kv.as_bytes()),
                Some(expected_actor),
                "failed for {kv:?}"
            );
        }

        // Inner CLI agent (`CLAUDECODE=1`) beats outer terminal host (`ZED_TERM=true` / `CURSOR_TRACE_ID=...`)
        // regardless of variable order in `/proc/<pid>/environ`.
        let nested_env =
            b"ZED_TERM=true\0CURSOR_TRACE_ID=outer\0OPENAI_API_KEY=sk-secret\0CLAUDECODE=1\0";
        assert_eq!(
            scan_whitelisted_agent_env(&nested_env[..]),
            Some("agent:claude-code")
        );

        // Reject empty, `0`, `false`/`FALSE`, and non-exact prefix/suffix names.
        let falsy_env = concat!(
            "CLAUDECODE=\0",
            "CLAUDECODE=0\0",
            "ZED_TERM=false\0",
            "GEMINI_CLI=FALSE\0",
            "MY_CLAUDECODE=1\0",
            "CLAUDECODE_EXTRA=1\0",
            "GOOGLE_API_KEY=AIzaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGewQe\0"
        );
        assert_eq!(scan_whitelisted_agent_env(falsy_env.as_bytes()), None);

        // Error path returns `None` cleanly after scrubbing buffers.
        struct EnvErrorReader;
        impl Read for EnvErrorReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let s = b"CLAUDECODE=1";
                let n = s.len().min(buf.len());
                buf[..n].copy_from_slice(&s[..n]);
                Err(io::Error::other("simulated environ read error"))
            }
        }
        assert_eq!(scan_whitelisted_agent_env(EnvErrorReader), None);
    }

    #[test]
    fn core_resolver_nested_cli_agent_inside_vscode_terminal_and_lazy_js_cmdline_probe() {
        let dir = TempDir::new().unwrap();
        let resolver =
            CoreAttributionResolver::new(dir.path().join("rt"), MockInspector::default());

        // Outer VS Code remote server (PID 100) -> bash (PID 200) -> node claude-code (PID 300) -> git (PID 400).
        resolver.inspector().insert(
            100,
            MockProc {
                comm: Some("node".to_string()),
                ppid: 1,
                starttime: 10,
                exe_path: Some(PathBuf::from("/home/dev/.vscode-server/bin/commit/node")),
                cmdline: vec!["node".to_string(), "server-main.js".to_string()],
                cgroup_scope: None,
                session_token: None,
            },
        );
        resolver.inspector().insert(
            200,
            MockProc {
                comm: Some("bash".to_string()),
                ppid: 100,
                starttime: 20,
                exe_path: Some(PathBuf::from("/usr/bin/bash")),
                cmdline: vec!["bash".to_string()],
                cgroup_scope: None,
                session_token: None,
            },
        );
        resolver.inspector().insert(
            300,
            MockProc {
                comm: Some("node".to_string()),
                ppid: 200,
                starttime: 30,
                exe_path: Some(PathBuf::from("/usr/bin/node")),
                cmdline: vec![
                    "node".to_string(),
                    "/usr/lib/node_modules/@anthropic-ai/claude-code/cli.js".to_string(),
                ],
                cgroup_scope: None,
                session_token: None,
            },
        );
        resolver.inspector().insert(
            400,
            MockProc {
                comm: Some("git".to_string()),
                ppid: 300,
                starttime: 40,
                exe_path: Some(PathBuf::from("/usr/bin/git")),
                cmdline: vec!["git".to_string(), "status".to_string()],
                cgroup_scope: None,
                session_token: None,
            },
        );

        // Resolving `git` (PID 400) attributes to nearest inner agent `agent:claude-code` (NOT outer `agent:vscode`)
        // while preserving `tool_name == "git"` and reading cmdline ONLY for `node` PID 300 (never for `git` or `bash`).
        let ident = resolver.resolve("primary", 400, 1000).unwrap();
        assert_eq!(ident.actor_id.as_str(), "agent:claude-code");
        assert_eq!(ident.session_id.as_str(), "claude-code-shared");
        assert_eq!(ident.tool.tool_name, "git");
        assert_eq!(ident.trust_level, TrustLevel::L2);
        assert_eq!(ident.evidence, EvidenceSource::ProcLineage);
        assert_eq!(
            resolver.inspector().cmdline_calls.load(Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn classify_agent_process_handles_multibyte_utf8_executable_names() {
        for exe in ["C 程序", "Rust 程序", "编辑器.EXE", "课设脚本.py"] {
            let p = PathBuf::from(format!("/tmp/试装 目录/{exe}"));
            assert_eq!(
                classify_agent_process(Some(p.as_path()), exe, Some(exe), &[]),
                None
            );
        }
        assert_eq!(strip_win_exe_ext("编辑器.EXE"), "编辑器");
        assert_eq!(strip_win_exe_ext("C 程序"), "C 程序");
    }

    #[test]
    fn fill_os_random_bytes_returns_true_with_non_repeating_entropy() {
        let mut a = [0u8; 32];
        let mut b = [0u8; 32];
        assert!(fill_os_random_bytes(&mut a));
        assert!(fill_os_random_bytes(&mut b));
        assert_ne!(a, [0u8; 32]);
        assert_ne!(a, b);
    }
}
