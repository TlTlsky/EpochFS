//! Platform-independent controlled session registry, tool normalization, and 5-tier caller
//! attribution state machine decoupled from OS process tables via [`ProcessInspector`] (§5.1, §5.9, §5.10).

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
    ActorId, EpochError, EvidenceSource, Result, SessionId, ToolContext, TrustLevel,
};
use crate::platform::{AttributedIdentity, AttributionProbe};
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

fn fill_os_random_bytes(bytes: &mut [u8]) -> bool {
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
    }
    #[cfg(not(unix))]
    let _ = bytes;
    false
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

            if let Ok(meta) = fs::symlink_metadata(&dst_path)
                && (meta.file_type().is_symlink() || meta.is_dir())
            {
                return Err(EpochError::Storage(format!(
                    "refusing symlink or directory target '{}'",
                    dst_path.display()
                )));
            }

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
        let rt_meta = fs::symlink_metadata(&self.runtime_dir).ok()?;
        if rt_meta.file_type().is_symlink()
            || !rt_meta.is_dir()
            || !has_secure_owner_and_mode(&rt_meta)
        {
            self.clear_scan_cache_quiet();
            return None;
        }
        let sessions_dir = self.sessions_dir();
        let dir_meta = fs::symlink_metadata(&sessions_dir).ok()?;
        if dir_meta.file_type().is_symlink()
            || !dir_meta.is_dir()
            || !has_secure_owner_and_mode(&dir_meta)
        {
            self.clear_scan_cache_quiet();
            return None;
        }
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
        let Ok(rt_meta) = fs::symlink_metadata(&self.runtime_dir) else {
            self.clear_scan_cache_quiet();
            return Vec::new();
        };
        if rt_meta.file_type().is_symlink()
            || !rt_meta.is_dir()
            || !has_secure_owner_and_mode(&rt_meta)
        {
            self.clear_scan_cache_quiet();
            return Vec::new();
        }
        let sessions_dir = self.sessions_dir();
        let Ok(dir_meta) = fs::symlink_metadata(&sessions_dir) else {
            self.clear_scan_cache_quiet();
            return Vec::new();
        };
        if dir_meta.file_type().is_symlink()
            || !dir_meta.is_dir()
            || !has_secure_owner_and_mode(&dir_meta)
        {
            self.clear_scan_cache_quiet();
            return Vec::new();
        }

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

/// Returns `true` if `exe_full_path`, `exe_basename`, or `comm` identifies the Antigravity built-in language server.
#[must_use]
pub fn is_antigravity_language_server(
    exe_full_path: Option<&Path>,
    exe_basename: &str,
    comm: Option<&str>,
) -> bool {
    exe_basename.starts_with("language_server")
        || exe_full_path.is_some_and(|p| p.to_string_lossy().contains(".antigravity-server"))
        || comm.is_some_and(|c| c.starts_with("language_server"))
}

fn is_pytest_entrypoint_name(name: &str) -> bool {
    matches!(name, "pytest" | "pytest-3" | "py.test")
        || name
            .strip_prefix("pytest-3.")
            .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

fn path_basename_is_pytest(arg: &str) -> bool {
    let leaf = arg.rsplit(['/', '\\']).next().unwrap_or(arg);
    is_pytest_entrypoint_name(leaf)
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
    let Some(arg0) = args.first() else {
        return false;
    };
    if path_basename_is_pytest(arg0) {
        return true;
    }

    let mut idx = 1usize;
    while idx < args.len() {
        let arg = args[idx].as_str();
        if arg == "-m" {
            return args.get(idx + 1).is_some_and(|m| m == "pytest");
        }
        if arg == "-c" || arg == "-" {
            return false;
        }
        if arg == "--" {
            return args
                .get(idx + 1)
                .is_some_and(|s| path_basename_is_pytest(s));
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
                            args.get(idx + 1).is_some_and(|m| m == "pytest")
                        } else {
                            tail == "pytest"
                        };
                    }
                    'c' => return false,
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
        // First non-`-` positional script path argument: inspect ONLY its basename and stop!
        return path_basename_is_pytest(arg);
    }
    false
}

/// Normalizes a raw `exe_basename` (and optional full path / `cmdline_args`) into a canonical `tool_name`:
/// - Antigravity `language_server` / `.antigravity-server` -> `"antigravity-builtin"`
/// - `pytest`, `pytest-3`, `py.test`, or `python* -m pytest` -> `"pytest"`
/// - Versioned CPython 3 binaries `python3.<digits>` (e.g. `"python3.10"`) -> `"python3"`
/// - All other tools preserve `exe_basename`.
#[must_use]
pub fn normalize_tool_name(
    exe_basename: &str,
    exe_full_path: Option<&Path>,
    cmdline_args: &[String],
) -> String {
    if is_antigravity_language_server(exe_full_path, exe_basename, None) {
        return "antigravity-builtin".to_string();
    }
    if is_pytest_entrypoint_name(exe_basename) {
        return "pytest".to_string();
    }
    if exe_basename.starts_with("python") || exe_basename.starts_with("pypy") {
        if cmdline_invokes_pytest(cmdline_args) {
            return "pytest".to_string();
        }
        if is_python3_versioned(exe_basename) {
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
/// Privacy invariant (§5.9): non-matching environment variables are skipped byte-by-byte in place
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
        match probe.resolve(view_id, 0, uid) {
            Ok(mut ident) if ident.evidence == EvidenceSource::MountView => {
                ident.trust_level = TrustLevel::L3;
                if let Some(open_id) = open_identity
                    && open_id.tool.tool_name != "unknown"
                {
                    ident.tool = open_id.tool.clone();
                }
                return ident;
            }
            Ok(ident) => {
                if let Some(open_id) = open_identity {
                    return AttributedIdentity {
                        evidence: EvidenceSource::OpenHandle,
                        ..open_id.clone()
                    };
                }
                return ident;
            }
            Err(_) => {
                if let Some(open_id) = open_identity {
                    return AttributedIdentity {
                        evidence: EvidenceSource::OpenHandle,
                        ..open_id.clone()
                    };
                }
                return fallback_identity(0);
            }
        }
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

    /// Reads argv tokens for `pid` on demand (only invoked for Python interpreter invocations).
    fn read_cmdline(&self, pid: u32) -> Vec<String>;

    /// Reads the active cgroup v2 `.scope` unit name for `pid`, if any.
    fn read_cgroup_v2_scope(&self, pid: u32) -> Option<String>;

    /// Reads ONLY the whitelisted `EPOCHFS_SESSION_TOKEN` environment value for `pid`.
    fn read_session_token(&self, pid: u32) -> Option<String>;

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
/// acceleration (§5.1.1).
pub struct CoreAttributionResolver<I: ProcessInspector> {
    inspector: Arc<I>,
    registry: SessionRegistry,
    views: RwLock<HashMap<String, ViewRegistration>>,
    cache: Mutex<ResolverCacheState>,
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
    ) -> (ToolContext, bool) {
        let is_agy_ls = is_antigravity_language_server(
            basic.exe_path.as_deref(),
            &exe_basename,
            basic.comm.as_deref(),
        );
        let tool_name = if is_agy_ls {
            "antigravity-builtin".to_string()
        } else if is_pytest_entrypoint_name(&exe_basename) {
            "pytest".to_string()
        } else if exe_basename.starts_with("python") || exe_basename.starts_with("pypy") {
            let args = self.inspector.read_cmdline(pid);
            normalize_tool_name(&exe_basename, basic.exe_path.as_deref(), &args)
        } else {
            normalize_tool_name(&exe_basename, basic.exe_path.as_deref(), &[])
        };
        (
            ToolContext {
                tool_name,
                pid,
                ppid: basic.ppid,
                exe_basename,
            },
            is_agy_ls,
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
        live_is_agy_ls: bool,
        sessions_cache: &mut Option<Vec<ControlledSessionRecord>>,
    ) -> Option<(ActorId, SessionId)> {
        let sessions =
            sessions_cache.get_or_insert_with(|| self.registry.active_or_recent_sessions());

        let mut visited = HashSet::with_capacity(MAX_LINEAGE_DEPTH);
        let mut cur = pid;
        let mut saw_antigravity_ls = live_is_agy_ls;

        for depth in 0..MAX_LINEAGE_DEPTH {
            if cur <= 1 || !visited.insert(cur) {
                break;
            }

            let (cur_ppid, cur_starttime, anc_opt) = if depth == 0 {
                (live_basic.ppid, live_basic.starttime, None)
            } else {
                let anc = self.inspector.inspect_process(cur)?;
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
                && !saw_antigravity_ls
            {
                let exe_base = Self::resolve_exe_basename(anc);
                if is_antigravity_language_server(
                    anc.exe_path.as_deref(),
                    &exe_base,
                    anc.comm.as_deref(),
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

    fn resolve_session_token_env(&self, pid: u32, now_ns: i64) -> Option<ControlledSessionRecord> {
        let token = self.inspector.read_session_token(pid)?;
        self.registry.load_valid_by_token(&token, now_ns)
    }
}

impl<I: ProcessInspector> AttributionProbe for CoreAttributionResolver<I> {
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

            let (tool, is_agy_ls) = self.build_live_tool(pid, &basic, exe_basename);
            let now_ns = now_unix_ns();
            let mut sessions_cache: Option<Vec<ControlledSessionRecord>> = None;

            // 2a) L3 `CgroupScope`
            if let Some(rec) = self.resolve_cgroup_scope(pid, now_ns, &mut sessions_cache) {
                let pair = (rec.actor_id.clone(), rec.session_id.clone());
                self.update_cache_shared(
                    pid,
                    basic.starttime,
                    tool.clone(),
                    Some(pair),
                    (TrustLevel::L3, EvidenceSource::CgroupScope),
                );
                return Ok(AttributedIdentity {
                    actor_id: rec.actor_id,
                    session_id: rec.session_id,
                    tool,
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::CgroupScope,
                });
            }

            // 2b) L2 `ProcLineage`
            if let Some((actor_id, session_id)) =
                self.resolve_proc_lineage(pid, &basic, is_agy_ls, &mut sessions_cache)
            {
                let pair = (actor_id.clone(), session_id.clone());
                self.update_cache_shared(
                    pid,
                    basic.starttime,
                    tool.clone(),
                    Some(pair),
                    (TrustLevel::L2, EvidenceSource::ProcLineage),
                );
                return Ok(AttributedIdentity {
                    actor_id,
                    session_id,
                    tool,
                    trust_level: TrustLevel::L2,
                    evidence: EvidenceSource::ProcLineage,
                });
            }

            // 2c) L1 `SessionToken`
            if let Some(rec) = self.resolve_session_token_env(pid, now_ns) {
                let pair = (rec.actor_id.clone(), rec.session_id.clone());
                self.update_cache_shared(
                    pid,
                    basic.starttime,
                    tool.clone(),
                    Some(pair),
                    (TrustLevel::L1, EvidenceSource::SessionToken),
                );
                return Ok(AttributedIdentity {
                    actor_id: rec.actor_id,
                    session_id: rec.session_id,
                    tool,
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::SessionToken,
                });
            }

            // 2d) L1 `UntrackedUid` (caches `actor_session: None` + `resolved_trust: Some((L1, UntrackedUid))`)
            self.update_cache_shared(
                pid,
                basic.starttime,
                tool.clone(),
                None,
                (TrustLevel::L1, EvidenceSource::UntrackedUid),
            );
            return Ok(AttributedIdentity {
                actor_id: default_actor,
                session_id: default_session,
                tool,
                trust_level: TrustLevel::L1,
                evidence: EvidenceSource::UntrackedUid,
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
}
