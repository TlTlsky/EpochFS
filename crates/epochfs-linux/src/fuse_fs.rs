//! Day 2–4 (§7.1, §4.2, §5.1.1): Pure-Rust `fuser::Filesystem` synchronous VFS callback bridge
//! with multi-view `SharedInterceptRuntime` and `OpenHandle` attribution fallback.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{
    DirBuilderExt, FileExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt,
};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use epochfs_core::cas::CasStore;
use epochfs_core::coalesce::{DraftEvent, PathRoute, PathRouter, WriteCoalescer};
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EpochError, EventMeta, EvidenceSource, FileKind, FileState,
    InodeId, OpKind, RelPath, Result as CoreResult, SessionId, ToolContext, TrustLevel,
    WorkspaceEvent,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::wal_meta::Journal;
use fuser::{
    FUSE_ROOT_ID, FileAttr, FileType, Filesystem, KernelConfig, MountOption, ReplyAttr,
    ReplyCreate, ReplyData, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request,
    TimeOrNow,
};
use nix::fcntl::{RenameFlags, renameat2};
use nix::sys::stat::{UtimensatFlags, futimens, utimensat};
use nix::sys::statvfs::statvfs;
use nix::sys::time::TimeSpec;

use crate::proc_probe::probe_caller;
use crate::staging::{StagedFile, StagingManager, is_internal_promote_name};

const TTL: Duration = Duration::ZERO;

macro_rules! or_err {
    ($expr:expr, $reply:expr) => {
        match $expr {
            Ok(val) => val,
            Err(err) => return $reply.error(err),
        }
    };
}

macro_rules! or_io {
    ($expr:expr, $reply:expr) => {
        match $expr {
            Ok(val) => val,
            Err(err) => return $reply.error(io_errno(&err)),
        }
    };
}

/// Returns the standard mount options for an EpochFS workspace view.
#[must_use]
pub fn mount_options(ws_id: &str) -> Vec<MountOption> {
    vec![
        MountOption::FSName(format!("epochfs:{ws_id}")),
        MountOption::Subtype("epochfs".to_string()),
        MountOption::DefaultPermissions,
        MountOption::RW,
    ]
}

/// Configuration for write-intercepted EpochFS FUSE sessions.
#[derive(Debug, Clone)]
pub struct InterceptConfig {
    pub state_dir: PathBuf,
    pub branch_id: BranchId,
    pub coalesce_window: Duration,
}

#[derive(Debug)]
struct InodeTable {
    ino_to_rel: HashMap<u64, PathBuf>,
    rel_to_ino: HashMap<PathBuf, u64>,
    next_ino: u64,
}

impl InodeTable {
    fn new() -> Self {
        Self {
            ino_to_rel: HashMap::from([(FUSE_ROOT_ID, PathBuf::new())]),
            rel_to_ino: HashMap::from([(PathBuf::new(), FUSE_ROOT_ID)]),
            next_ino: FUSE_ROOT_ID + 1,
        }
    }

    fn get_rel(&self, ino: u64) -> Option<&PathBuf> {
        self.ino_to_rel.get(&ino)
    }

    fn get_or_alloc(&mut self, rel: PathBuf) -> u64 {
        if let Some(&ino) = self.rel_to_ino.get(&rel) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.ino_to_rel.insert(ino, rel.clone());
        self.rel_to_ino.insert(rel, ino);
        ino
    }

    fn peek_or_alloc_ephemeral(&mut self, rel: &Path) -> u64 {
        if let Some(&ino) = self.rel_to_ino.get(rel) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        ino
    }

    fn remove_path(&mut self, rel: &Path) -> Option<u64> {
        if let Some(ino) = self.rel_to_ino.remove(rel) {
            self.ino_to_rel.remove(&ino);
            return Some(ino);
        }
        None
    }

    fn remove_ino(&mut self, ino: u64) {
        if ino == FUSE_ROOT_ID {
            return;
        }
        if let Some(path) = self.ino_to_rel.remove(&ino)
            && self.rel_to_ino.get(&path) == Some(&ino)
        {
            self.rel_to_ino.remove(&path);
        }
    }

    fn collect_prefix(&self, prefix: &Path) -> Vec<(u64, PathBuf)> {
        self.ino_to_rel
            .iter()
            .filter(|(_, p)| p.starts_with(prefix))
            .map(|(&ino, p)| (ino, p.clone()))
            .collect()
    }

    fn remap_entries(&mut self, entries: Vec<(u64, PathBuf)>, from: &Path, to: &Path) {
        for (ino, p) in entries {
            let updated = match p.strip_prefix(from) {
                Ok(suffix) if !suffix.as_os_str().is_empty() => to.join(suffix),
                _ => to.to_path_buf(),
            };
            self.ino_to_rel.insert(ino, updated.clone());
            self.rel_to_ino.insert(updated, ino);
        }
    }

    fn rename(&mut self, old_rel: &Path, new_rel: &Path, exchange: bool) -> Vec<u64> {
        if old_rel == new_rel {
            return Vec::new();
        }
        let old_entries = self.collect_prefix(old_rel);
        if !exchange {
            let mut overwritten = Vec::new();
            for (ino, p) in self.collect_prefix(new_rel) {
                self.ino_to_rel.remove(&ino);
                if self.rel_to_ino.get(&p) == Some(&ino) {
                    self.rel_to_ino.remove(&p);
                }
                overwritten.push(ino);
            }
            for (_, p) in &old_entries {
                self.rel_to_ino.remove(p);
            }
            self.remap_entries(old_entries, old_rel, new_rel);
            return overwritten;
        }
        let new_entries = self.collect_prefix(new_rel);
        for (_, p) in old_entries.iter().chain(new_entries.iter()) {
            self.rel_to_ino.remove(p);
        }
        self.remap_entries(old_entries, old_rel, new_rel);
        self.remap_entries(new_entries, new_rel, old_rel);
        Vec::new()
    }
}

struct EngineInner {
    journal: Journal,
    coalescer: WriteCoalescer,
    stop: bool,
    last_error: Option<String>,
}

impl EngineInner {
    fn commit_checked(&mut self, events: Vec<WorkspaceEvent>) -> Result<(), libc::c_int> {
        if self.last_error.is_some() {
            return Err(libc::EIO);
        }
        if events.is_empty() {
            return Ok(());
        }
        if let Err(e) = self.journal.commit(events) {
            eprintln!("epochfs: background WAL/SQLite commit error: {e}");
            self.last_error = Some(e.to_string());
            return Err(libc::EIO);
        }
        Ok(())
    }
}

/// Shared mutex/condvar state coordinating synchronous FUSE commits and background coalescer flushes.
pub struct EngineState {
    inner: Mutex<EngineInner>,
    cv: Condvar,
}

impl EngineState {
    fn new(journal: Journal, coalesce_window: Duration) -> Self {
        Self {
            inner: Mutex::new(EngineInner {
                journal,
                coalescer: WriteCoalescer::new(coalesce_window),
                stop: false,
                last_error: None,
            }),
            cv: Condvar::new(),
        }
    }

    fn has_error(&self) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.last_error.is_some()
    }

    fn commit_events(&self, events: Vec<WorkspaceEvent>) -> Result<(), libc::c_int> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.commit_checked(events)
    }

    fn submit_write(&self, draft: DraftEvent) -> Result<(), libc::c_int> {
        self.submit_write_with_create_flag(draft, false)
    }

    fn submit_write_with_create_flag(
        &self,
        draft: DraftEvent,
        absorb_create_unit: bool,
    ) -> Result<(), libc::c_int> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.last_error.is_some() {
            return Err(libc::EIO);
        }
        let now = Instant::now();
        let immediate = if absorb_create_unit {
            guard.coalescer.submit_write_after_create(draft, now)
        } else {
            guard.coalescer.submit_write(draft, now)
        };
        guard.commit_checked(immediate)?;
        self.cv.notify_one();
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_bypass_write(
        &self,
        branch_id: BranchId,
        group_prefix: RelPath,
        probe: &dyn AttributionProbe,
        view_id: &str,
        caller_pid: u32,
        caller_uid: u32,
        open_identity: Option<&AttributedIdentity>,
        matched_rule: &str,
    ) -> Result<(), libc::c_int> {
        let ident =
            resolve_with_probe_and_handle(probe, view_id, caller_pid, caller_uid, open_identity);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.last_error.is_some() {
            return Err(libc::EIO);
        }
        let immediate = guard.coalescer.record_bypass_write(
            branch_id,
            group_prefix,
            ident.actor_id,
            ident.session_id,
            ident.tool,
            ident.trust_level,
            ident.evidence,
            now_timestamp_ns(),
            matched_rule,
            Instant::now(),
        );
        guard.commit_checked(immediate)?;
        self.cv.notify_one();
        Ok(())
    }

    fn on_external_access(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
        probe: &dyn AttributionProbe,
        view_id: &str,
        caller_pid: u32,
        caller_uid: u32,
    ) -> Result<(), libc::c_int> {
        let ident = resolve_with_probe(probe, view_id, caller_pid, caller_uid);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.last_error.is_some() {
            return Err(libc::EIO);
        }
        let flushed = guard.coalescer.on_external_access(
            branch_id,
            rel_path,
            &ident.actor_id,
            &ident.session_id,
        );
        guard.commit_checked(flushed)
    }

    fn flush_all(&self) -> Result<(), libc::c_int> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.last_error.is_some() {
            return Err(libc::EIO);
        }
        let remaining = guard.coalescer.drain_all();
        guard.commit_checked(remaining)
    }

    fn flush_path_or_prefix(
        &self,
        branch_id: &BranchId,
        prefix: &RelPath,
    ) -> Result<(), libc::c_int> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.last_error.is_some() {
            return Err(libc::EIO);
        }
        let flushed = guard.coalescer.flush_path_or_prefix(branch_id, prefix);
        guard.commit_checked(flushed)
    }

    fn flush_and_commit(&self, events: Vec<WorkspaceEvent>) -> Result<(), libc::c_int> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.commit_checked(events)
    }

    fn lookup_tree_hash(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
        expected_size: u64,
    ) -> Option<ContentHash> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Ok(Some(entry)) = guard.journal.db().get_tree_entry(branch_id, rel_path)
            && entry.size == expected_size
        {
            return entry.content_hash;
        }
        let flushed = guard.coalescer.flush_path_or_prefix(branch_id, rel_path);
        if !flushed.is_empty()
            && guard.commit_checked(flushed).is_ok()
            && let Ok(Some(entry)) = guard.journal.db().get_tree_entry(branch_id, rel_path)
            && entry.size == expected_size
        {
            return entry.content_hash;
        }
        None
    }
}

fn flusher_loop(engine: Arc<EngineState>) {
    let mut guard = engine.inner.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if guard.stop {
            break;
        }
        match guard.coalescer.next_deadline() {
            None => {
                guard = engine.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            Some(deadline) => {
                let now = Instant::now();
                if deadline <= now {
                    let expired = guard.coalescer.drain_expired(now);
                    let _ = guard.commit_checked(expired);
                } else {
                    let dur = deadline.saturating_duration_since(now);
                    let (next_guard, _) = engine
                        .cv
                        .wait_timeout(guard, dur)
                        .unwrap_or_else(|e| e.into_inner());
                    guard = next_guard;
                }
            }
        }
    }
}

/// Default [`AttributionProbe`] adapter wrapping [`crate::proc_probe::probe_caller`].
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultProcProbe;

impl AttributionProbe for DefaultProcProbe {
    fn resolve(&self, _view_id: &str, pid: u32, uid: u32) -> CoreResult<AttributedIdentity> {
        let (actor_id, session_id, tool, trust_level, evidence) = probe_caller(pid, uid);
        Ok(AttributedIdentity {
            actor_id,
            session_id,
            tool,
            trust_level,
            evidence,
        })
    }
}

fn fallback_identity(pid: u32) -> AttributedIdentity {
    AttributedIdentity {
        actor_id: ActorId::new("user:local"),
        session_id: SessionId::new("local"),
        tool: ToolContext {
            tool_name: "unknown".to_string(),
            pid,
            ppid: 0,
            exe_basename: "unknown".to_string(),
        },
        trust_level: TrustLevel::L1,
        evidence: EvidenceSource::UntrackedUid,
    }
}

fn resolve_with_probe(
    probe: &dyn AttributionProbe,
    view_id: &str,
    pid: u32,
    uid: u32,
) -> AttributedIdentity {
    probe
        .resolve(view_id, pid, uid)
        .unwrap_or_else(|_| fallback_identity(pid))
}

fn resolve_with_probe_and_handle(
    probe: &dyn AttributionProbe,
    view_id: &str,
    pid: u32,
    uid: u32,
    open_identity: Option<&AttributedIdentity>,
) -> AttributedIdentity {
    if pid == 0
        && let Some(open_id) = open_identity
    {
        return AttributedIdentity {
            actor_id: open_id.actor_id.clone(),
            session_id: open_id.session_id.clone(),
            tool: open_id.tool.clone(),
            trust_level: open_id.trust_level,
            evidence: EvidenceSource::OpenHandle,
        };
    }
    resolve_with_probe(probe, view_id, pid, uid)
}

/// Shared multi-view interception runtime hosting CAS, staging, router, WAL/SQLite engine, and attribution probe (§4.2).
pub struct SharedInterceptRuntime {
    branch_id: BranchId,
    lower_dir: PathBuf,
    cas: CasStore,
    staging: Arc<StagingManager>,
    router: RwLock<PathRouter>,
    engine: Arc<EngineState>,
    probe: Arc<dyn AttributionProbe>,
    flusher: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for SharedInterceptRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedInterceptRuntime")
            .field("branch_id", &self.branch_id)
            .field("lower_dir", &self.lower_dir)
            .field("staging", &self.staging)
            .finish_non_exhaustive()
    }
}

impl SharedInterceptRuntime {
    /// Creates a shared multi-view interception runtime and starts its background coalescer flusher.
    pub fn new(
        lower_dir: PathBuf,
        journal: Journal,
        cas: CasStore,
        cfg: InterceptConfig,
        probe: Arc<dyn AttributionProbe>,
    ) -> CoreResult<Arc<Self>> {
        let staging = Arc::new(StagingManager::open(&cfg.state_dir)?);
        let router = RwLock::new(PathRouter::load(&lower_dir)?);
        let engine = Arc::new(EngineState::new(journal, cfg.coalesce_window));
        let bg_engine = Arc::clone(&engine);
        let flusher = thread::Builder::new()
            .name("epochfs-coalesce".to_string())
            .spawn(move || flusher_loop(bg_engine))
            .map_err(|e| EpochError::Platform(format!("failed to spawn coalescer thread: {e}")))?;

        Ok(Arc::new(Self {
            branch_id: cfg.branch_id,
            lower_dir,
            cas,
            staging,
            router,
            engine,
            probe,
            flusher: Mutex::new(Some(flusher)),
        }))
    }

    /// Returns the workspace branch bound to this runtime.
    #[must_use]
    pub fn branch_id(&self) -> &BranchId {
        &self.branch_id
    }

    /// Returns the backing `lower_dir` path.
    #[must_use]
    pub fn lower_dir(&self) -> &Path {
        &self.lower_dir
    }

    /// Returns the shared [`StagingManager`].
    #[must_use]
    pub fn staging(&self) -> &Arc<StagingManager> {
        &self.staging
    }

    /// Returns the shared [`EngineState`].
    #[must_use]
    pub fn engine(&self) -> &Arc<EngineState> {
        &self.engine
    }

    /// Returns the shared [`AttributionProbe`].
    #[must_use]
    pub fn probe(&self) -> &Arc<dyn AttributionProbe> {
        &self.probe
    }

    /// Evaluates the current routing policy for `rel_path`.
    #[must_use]
    pub fn route(&self, rel_path: &RelPath) -> PathRoute {
        let guard = self.router.read().unwrap_or_else(|e| e.into_inner());
        guard.route(rel_path)
    }

    /// Reloads `.epochfsignore` across all views sharing this runtime.
    pub fn reload_router(&self) {
        let mut guard = self.router.write().unwrap_or_else(|e| e.into_inner());
        if let Err(err) = guard.reload(&self.lower_dir) {
            eprintln!("epochfs: failed to reload .epochfsignore: {err}");
        }
    }

    /// Resolves caller attribution for `(view_id, pid, uid)`, falling back safely on probe errors.
    #[must_use]
    pub fn resolve_caller(&self, view_id: &str, pid: u32, uid: u32) -> AttributedIdentity {
        resolve_with_probe(self.probe.as_ref(), view_id, pid, uid)
    }

    /// Idempotently stops the background coalescer flusher and commits all buffered events to WAL/SQLite.
    pub fn shutdown(&self) {
        let handle = {
            let mut flusher_guard = self.flusher.lock().unwrap_or_else(|e| e.into_inner());
            flusher_guard.take()
        };
        {
            let mut guard = self.engine.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.stop = true;
            let remaining = guard.coalescer.drain_all();
            let _ = guard.commit_checked(remaining);
            self.engine.cv.notify_all();
        }
        if let Some(h) = handle {
            let _ = h.join();
        }
    }
}

impl Drop for SharedInterceptRuntime {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Per-view interception binding attaching a `view_id` to a [`SharedInterceptRuntime`].
#[derive(Debug, Clone)]
pub struct ViewInterceptContext {
    pub view_id: String,
    pub shared: Arc<SharedInterceptRuntime>,
}

impl ViewInterceptContext {
    fn resolve_caller(&self, pid: u32, uid: u32) -> AttributedIdentity {
        self.shared.resolve_caller(&self.view_id, pid, uid)
    }

    fn resolve_with_handle(
        &self,
        pid: u32,
        uid: u32,
        open_identity: Option<&AttributedIdentity>,
    ) -> AttributedIdentity {
        resolve_with_probe_and_handle(
            self.shared.probe.as_ref(),
            &self.view_id,
            pid,
            uid,
            open_identity,
        )
    }

    fn record_bypass_write(
        &self,
        group_prefix: RelPath,
        caller_pid: u32,
        caller_uid: u32,
        open_identity: Option<&AttributedIdentity>,
        matched_rule: &str,
    ) -> Result<(), libc::c_int> {
        self.shared.engine.record_bypass_write(
            self.shared.branch_id.clone(),
            group_prefix,
            self.shared.probe.as_ref(),
            &self.view_id,
            caller_pid,
            caller_uid,
            open_identity,
            matched_rule,
        )
    }

    fn on_external_access(
        &self,
        rel_path: &RelPath,
        caller_pid: u32,
        caller_uid: u32,
    ) -> Result<(), libc::c_int> {
        self.shared.engine.on_external_access(
            &self.shared.branch_id,
            rel_path,
            self.shared.probe.as_ref(),
            &self.view_id,
            caller_pid,
            caller_uid,
        )
    }
}

#[derive(Debug)]
enum HandleKind {
    Passthrough {
        file: File,
    },
    Bypassed {
        file: File,
        matched_rule: String,
        group_prefix: RelPath,
        dirty: bool,
        owner_pid: u32,
        writer_pids: Vec<u32>,
        open_identity: AttributedIdentity,
    },
    TrackedReadOnly {
        file: File,
    },
    TrackedWritable {
        lower_file: Option<File>,
        staged: Option<StagedFile>,
        append_mode: bool,
        had_trunc: bool,
        is_new_file: bool,
        create_count_pending: bool,
        dirty: bool,
        write_ops: u32,
        before_state: FileState,
        pending_mode: u32,
        pending_atime: Option<TimeSpec>,
        pending_mtime: Option<TimeSpec>,
        unlinked: bool,
        owner_pid: u32,
        writer_pids: Vec<u32>,
        open_identity: AttributedIdentity,
    },
}

impl HandleKind {
    fn should_flush(&self, pid: u32) -> bool {
        match self {
            HandleKind::TrackedWritable {
                owner_pid,
                writer_pids,
                ..
            }
            | HandleKind::Bypassed {
                owner_pid,
                writer_pids,
                ..
            } => pid == *owner_pid || writer_pids.contains(&pid),
            HandleKind::Passthrough { .. } | HandleKind::TrackedReadOnly { .. } => true,
        }
    }
}

fn record_writer_pid(writer_pids: &mut Vec<u32>, pid: u32) {
    if !writer_pids.contains(&pid) {
        writer_pids.push(pid);
    }
}

#[derive(Debug)]
struct OpenHandle {
    ino: u64,
    kind: HandleKind,
}

impl OpenHandle {
    fn raw_lower_file(&self) -> Option<&File> {
        match &self.kind {
            HandleKind::Passthrough { file }
            | HandleKind::Bypassed { file, .. }
            | HandleKind::TrackedReadOnly { file } => Some(file),
            HandleKind::TrackedWritable { lower_file, .. } => lower_file.as_ref(),
        }
    }
}

#[derive(Debug)]
struct DirEntryInfo {
    ino: u64,
    kind: FileType,
    name: OsString,
}

enum SetattrTarget<'a> {
    Handle(&'a File),
    Path(PathBuf),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackedOpenMode {
    Existing,
    CreatedEmpty,
}

/// FUSE filesystem adapter backed by `lower_dir` (pass-through via `new`, write-intercepted via `with_interception` or `with_shared_runtime`).
#[derive(Debug)]
pub struct EpochFuseFs {
    view_id: String,
    lower_dir: PathBuf,
    inodes: InodeTable,
    nlookup: HashMap<u64, u64>,
    handles: HashMap<u64, OpenHandle>,
    dir_handles: HashMap<u64, Vec<DirEntryInfo>>,
    next_fh: u64,
    intercept: Option<ViewInterceptContext>,
}

impl Drop for EpochFuseFs {
    fn drop(&mut self) {
        if let Some(ctx) = &self.intercept {
            if Arc::strong_count(&ctx.shared) == 1 {
                ctx.shared.shutdown();
            } else {
                let _ = ctx.shared.engine.flush_all();
            }
        }
    }
}

impl EpochFuseFs {
    /// Creates a new pure pass-through `EpochFuseFs` backed by `lower_dir` (`Control-Passthrough`).
    #[must_use]
    pub fn new(lower_dir: PathBuf) -> Self {
        Self {
            view_id: "primary".to_string(),
            lower_dir,
            inodes: InodeTable::new(),
            nlookup: HashMap::new(),
            handles: HashMap::new(),
            dir_handles: HashMap::new(),
            next_fh: 1,
            intercept: None,
        }
    }

    /// Creates a write-intercepted `EpochFuseFs` view bound to a shared [`SharedInterceptRuntime`].
    #[must_use]
    pub fn with_shared_runtime(
        shared: Arc<SharedInterceptRuntime>,
        view_id: impl Into<String>,
    ) -> Self {
        let view_id = view_id.into();
        let lower_dir = shared.lower_dir.clone();
        Self {
            view_id: view_id.clone(),
            lower_dir,
            inodes: InodeTable::new(),
            nlookup: HashMap::new(),
            handles: HashMap::new(),
            dir_handles: HashMap::new(),
            next_fh: 1,
            intercept: Some(ViewInterceptContext { view_id, shared }),
        }
    }

    /// Creates a single-view write-intercepted `EpochFuseFs` (`view_id = "primary"`) using [`DefaultProcProbe`].
    pub fn with_interception(
        lower_dir: PathBuf,
        journal: Journal,
        cas: CasStore,
        cfg: InterceptConfig,
    ) -> CoreResult<Self> {
        let shared =
            SharedInterceptRuntime::new(lower_dir, journal, cas, cfg, Arc::new(DefaultProcProbe))?;
        Ok(Self::with_shared_runtime(shared, "primary"))
    }

    /// Returns this view's identifier (`"primary"` by default).
    #[must_use]
    pub fn view_id(&self) -> &str {
        &self.view_id
    }

    fn alloc_fh(&mut self) -> u64 {
        if let Some(ctx) = &self.intercept {
            ctx.shared.staging.alloc_fh()
        } else {
            let fh = self.next_fh;
            self.next_fh += 1;
            fh
        }
    }

    fn bump_nlookup(&mut self, ino: u64) {
        *self.nlookup.entry(ino).or_insert(0) += 1;
    }

    fn has_open_handle(&self, ino: u64) -> bool {
        self.handles.values().any(|h| h.ino == ino)
    }

    fn find_open_handle(&self, ino: u64) -> Option<&OpenHandle> {
        let mut fallback = None;
        for h in self.handles.values() {
            if h.ino == ino {
                if matches!(h.kind, HandleKind::TrackedWritable { .. }) {
                    return Some(h);
                }
                if fallback.is_none() {
                    fallback = Some(h);
                }
            }
        }
        fallback
    }

    fn find_open_handle_id(&self, ino: u64) -> Option<u64> {
        let mut fallback = None;
        for (&id, h) in &self.handles {
            if h.ino == ino {
                if matches!(h.kind, HandleKind::TrackedWritable { .. }) {
                    return Some(id);
                }
                if fallback.is_none() {
                    fallback = Some(id);
                }
            }
        }
        fallback
    }

    fn find_open_staged_handle_for_pid(&self, ino: u64, pid: u32) -> Option<&OpenHandle> {
        self.handles.values().find(|h| {
            h.ino == ino
                && matches!(
                    &h.kind,
                    HandleKind::TrackedWritable {
                        staged: Some(_),
                        dirty: true,
                        ..
                    }
                )
                && h.kind.should_flush(pid)
        })
    }

    fn maybe_evict_inode(&mut self, ino: u64) {
        if ino != FUSE_ROOT_ID
            && self.nlookup.get(&ino).copied().unwrap_or(0) == 0
            && !self.has_open_handle(ino)
        {
            self.inodes.remove_ino(ino);
        }
    }

    fn undo_lookup(&mut self, ino: u64) {
        if let Some(count) = self.nlookup.get_mut(&ino) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.nlookup.remove(&ino);
            }
        }
        self.maybe_evict_inode(ino);
    }

    fn resolve_abs(&self, ino: u64) -> Result<(PathBuf, PathBuf), libc::c_int> {
        let rel = self.inodes.get_rel(ino).ok_or(libc::ENOENT)?.clone();
        Ok((rel.clone(), self.lower_dir.join(&rel)))
    }

    fn resolve_child(&self, parent: u64, name: &OsStr) -> Result<(PathBuf, PathBuf), libc::c_int> {
        let b = name.as_bytes();
        if b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0) {
            return Err(libc::EINVAL);
        }
        let rel = self.inodes.get_rel(parent).ok_or(libc::ENOENT)?.join(name);
        Ok((rel.clone(), self.lower_dir.join(&rel)))
    }

    fn route_for(&self, rel: &Path) -> Result<(RelPath, PathRoute), libc::c_int> {
        let rel_path = path_to_relpath(rel)?;
        let route = match &self.intercept {
            Some(ctx) => ctx.shared.route(&rel_path),
            None => PathRoute::GitProtected,
        };
        Ok((rel_path, route))
    }

    fn reply_entry_meta(&mut self, rel: PathBuf, meta: &fs::Metadata, reply: ReplyEntry) {
        let ino = self.inodes.get_or_alloc(rel);
        self.bump_nlookup(ino);
        reply.entry(&TTL, &metadata_to_attr(ino, meta), 0);
    }

    fn reply_entry_path(&mut self, rel: PathBuf, abs: &Path, reply: ReplyEntry) {
        let meta = or_io!(fs::symlink_metadata(abs), reply);
        self.reply_entry_meta(rel, &meta, reply);
    }

    fn stat_handle(&self, ino: u64, handle: &OpenHandle) -> Result<FileAttr, libc::c_int> {
        match &handle.kind {
            HandleKind::Passthrough { file }
            | HandleKind::Bypassed { file, .. }
            | HandleKind::TrackedReadOnly { file } => {
                let meta = file.metadata().map_err(|e| io_errno(&e))?;
                Ok(metadata_to_attr(ino, &meta))
            }
            HandleKind::TrackedWritable {
                lower_file,
                staged,
                dirty,
                pending_mode,
                ..
            } => {
                let base_meta = match (lower_file, staged) {
                    (Some(lf), _) => lf.metadata().map_err(|e| io_errno(&e))?,
                    (None, Some(st)) => self
                        .resolve_abs(ino)
                        .ok()
                        .and_then(|(_, abs)| fs::symlink_metadata(&abs).ok())
                        .map_or_else(|| st.file().metadata().map_err(|e| io_errno(&e)), Ok)?,
                    (None, None) => return Err(libc::EBADF),
                };
                let mut attr = metadata_to_attr(ino, &base_meta);
                if *dirty && let Some(st) = staged {
                    attr.size = st.len();
                    attr.blocks = st.len().div_ceil(512);
                    attr.perm = st.mode() as u16;
                    if let Ok(st_meta) = st.file().metadata() {
                        attr.atime = system_time(st_meta.atime(), st_meta.atime_nsec());
                        attr.mtime = system_time(st_meta.mtime(), st_meta.mtime_nsec());
                    }
                } else {
                    attr.perm = (*pending_mode & 0o7777) as u16;
                }
                Ok(attr)
            }
        }
    }

    fn stat_ino_or_fh(&self, ino: u64, fh: Option<u64>) -> Result<FileAttr, libc::c_int> {
        if let Some(id) = fh {
            let handle = self.handles.get(&id).ok_or(libc::EBADF)?;
            return self.stat_handle(ino, handle);
        }
        match self.resolve_abs(ino) {
            Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                Ok(meta) => Ok(metadata_to_attr(ino, &meta)),
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                    let handle = self.find_open_handle(ino).ok_or(libc::ENOENT)?;
                    self.stat_handle(ino, handle)
                }
                Err(e) => Err(io_errno(&e)),
            },
            Err(libc::ENOENT) => {
                let handle = self.find_open_handle(ino).ok_or(libc::ENOENT)?;
                self.stat_handle(ino, handle)
            }
            Err(err) => Err(err),
        }
    }

    fn resolve_setattr_target(
        &self,
        ino: u64,
        fh: Option<u64>,
    ) -> Result<SetattrTarget<'_>, libc::c_int> {
        if let Some(id) = fh {
            let handle = self.handles.get(&id).ok_or(libc::EBADF)?;
            let file = handle.raw_lower_file().ok_or(libc::EBADF)?;
            return Ok(SetattrTarget::Handle(file));
        }
        match self.resolve_abs(ino) {
            Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                Ok(_) => Ok(SetattrTarget::Path(abs)),
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => self
                    .find_open_handle(ino)
                    .and_then(OpenHandle::raw_lower_file)
                    .map(SetattrTarget::Handle)
                    .ok_or(libc::ENOENT),
                Err(e) => Err(io_errno(&e)),
            },
            Err(libc::ENOENT) => self
                .find_open_handle(ino)
                .and_then(OpenHandle::raw_lower_file)
                .map(SetattrTarget::Handle)
                .ok_or(libc::ENOENT),
            Err(err) => Err(err),
        }
    }

    fn mark_unlinked_handles(&mut self, ino: u64) {
        for handle in self.handles.values_mut() {
            if handle.ino == ino
                && let HandleKind::TrackedWritable { unlinked, .. } = &mut handle.kind
            {
                *unlinked = true;
            }
        }
    }

    fn seal_handle(
        &mut self,
        req: &Request<'_>,
        fh: u64,
        fsync_requested: bool,
    ) -> Result<(), libc::c_int> {
        self.seal_handle_caller(req.pid(), req.uid(), fh, fsync_requested)
    }

    fn seal_handle_caller(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
    ) -> Result<(), libc::c_int> {
        let Some(ctx) = self.intercept.as_ref() else {
            return if self.handles.contains_key(&fh) {
                Ok(())
            } else {
                Err(libc::EBADF)
            };
        };
        let shared = &ctx.shared;
        let Some(handle) = self.handles.get_mut(&fh) else {
            return Err(libc::EBADF);
        };
        let ino = handle.ino;
        let rel_opt = self.inodes.get_rel(ino).cloned();

        enum SealAction {
            None,
            SyncLowerAndFlushTracked(RelPath),
            BypassSeal {
                matched_rule: String,
                group_prefix: RelPath,
                open_identity: AttributedIdentity,
            },
            TrackedSeal {
                draft: Box<DraftEvent>,
                rel_path: RelPath,
                absorb_create_unit: bool,
            },
        }

        let action = match &mut handle.kind {
            HandleKind::Passthrough { .. } => SealAction::None,
            HandleKind::TrackedReadOnly { file } => {
                if fsync_requested {
                    file.sync_all().map_err(|e| io_errno(&e))?;
                    if let Some(rel) = rel_opt
                        && let Ok(rel_path) = path_to_relpath(&rel)
                    {
                        SealAction::SyncLowerAndFlushTracked(rel_path)
                    } else {
                        SealAction::None
                    }
                } else {
                    SealAction::None
                }
            }
            HandleKind::Bypassed {
                file,
                matched_rule,
                group_prefix,
                dirty,
                open_identity,
                ..
            } => {
                if fsync_requested {
                    file.sync_all().map_err(|e| io_errno(&e))?;
                }
                if *dirty {
                    *dirty = false;
                    SealAction::BypassSeal {
                        matched_rule: matched_rule.clone(),
                        group_prefix: group_prefix.clone(),
                        open_identity: open_identity.clone(),
                    }
                } else {
                    SealAction::None
                }
            }
            HandleKind::TrackedWritable {
                lower_file,
                staged,
                append_mode,
                had_trunc,
                is_new_file,
                create_count_pending,
                dirty,
                write_ops,
                before_state,
                pending_mode,
                pending_atime,
                pending_mtime,
                unlinked,
                open_identity,
                ..
            } => {
                if !*dirty && !*is_new_file {
                    if fsync_requested
                        && !*unlinked
                        && let Some(rel) = rel_opt
                        && let Ok(rel_path) = path_to_relpath(&rel)
                        && matches!(shared.route(&rel_path), PathRoute::Tracked)
                    {
                        SealAction::SyncLowerAndFlushTracked(rel_path)
                    } else {
                        SealAction::None
                    }
                } else if *unlinked {
                    *dirty = false;
                    *is_new_file = false;
                    *create_count_pending = false;
                    *had_trunc = false;
                    *write_ops = 0;
                    *pending_atime = None;
                    *pending_mtime = None;
                    SealAction::None
                } else {
                    if shared.engine.has_error() {
                        return Err(libc::EIO);
                    }
                    let Some(rel) = rel_opt else {
                        return Err(libc::ENOENT);
                    };
                    let rel_path = path_to_relpath(&rel)?;
                    let route = shared.route(&rel_path);
                    let abs = self.lower_dir.join(&rel);

                    if staged.is_none() {
                        let mut st = if let Some(lf) = lower_file.as_ref() {
                            shared
                                .staging
                                .materialize_from_file(fh, lf, *append_mode)
                                .map_err(|e| io_errno(&e))?
                        } else {
                            shared
                                .staging
                                .create_empty(fh, *append_mode, *pending_mode)
                                .map_err(|e| io_errno(&e))?
                        };
                        apply_pending_times(st.file(), *pending_atime, *pending_mtime)
                            .map_err(|e| io_errno(&e))?;
                        st.set_mode(*pending_mode);
                        *staged = Some(st);
                    }
                    let st = staged.as_mut().expect("staged initialized above");
                    st.set_mode(*pending_mode);

                    match route {
                        PathRoute::Tracked => {
                            let outcome = st.store_in_cas(&shared.cas).map_err(|_| libc::EIO)?;
                            st.promote_to_lower(
                                &shared.staging,
                                &abs,
                                Some(st.mode()),
                                fsync_requested,
                                *pending_atime,
                                *pending_mtime,
                            )
                            .map_err(|e| io_errno(&e))?;
                            *pending_atime = None;
                            *pending_mtime = None;

                            // Refresh lower_file snapshot after promotion so subsequent fstat/read reflects promoted metadata.
                            *lower_file =
                                open_with_raw_flags(&abs, libc::O_RDONLY, None, libc::O_NOFOLLOW)
                                    .ok();

                            let after_state = FileState {
                                exists: true,
                                kind: Some(FileKind::File),
                                size: outcome.size,
                                mode: st.mode(),
                                content_hash: Some(outcome.hash),
                            };
                            let op = if *is_new_file {
                                OpKind::Create
                            } else if *had_trunc && *write_ops == 0 {
                                OpKind::Truncate
                            } else {
                                OpKind::Write
                            };
                            let coalesced_count = (*write_ops).max(1);
                            let absorb_create_unit = *create_count_pending;
                            let prev_before = std::mem::replace(before_state, after_state.clone());

                            *dirty = false;
                            *is_new_file = false;
                            *create_count_pending = false;
                            *had_trunc = false;
                            *write_ops = 0;

                            let ident = ctx.resolve_with_handle(
                                caller_pid,
                                caller_uid,
                                Some(open_identity),
                            );
                            let draft = DraftEvent {
                                timestamp_ns: now_timestamp_ns(),
                                actor_id: ident.actor_id,
                                session_id: ident.session_id,
                                tool: ident.tool,
                                trust_level: ident.trust_level,
                                evidence: ident.evidence,
                                op,
                                branch_id: shared.branch_id.clone(),
                                rel_path: rel_path.clone(),
                                dst_path: None,
                                inode_id: InodeId(ino),
                                before_state: prev_before,
                                after_state,
                                meta: EventMeta {
                                    coalesced_count,
                                    ..EventMeta::default()
                                },
                            };
                            SealAction::TrackedSeal {
                                draft: Box::new(draft),
                                rel_path,
                                absorb_create_unit,
                            }
                        }
                        PathRoute::Bypassed {
                            matched_rule,
                            group_prefix,
                        } => {
                            st.promote_to_lower(
                                &shared.staging,
                                &abs,
                                Some(st.mode()),
                                fsync_requested,
                                *pending_atime,
                                *pending_mtime,
                            )
                            .map_err(|e| io_errno(&e))?;
                            *pending_atime = None;
                            *pending_mtime = None;
                            *lower_file =
                                open_with_raw_flags(&abs, libc::O_RDONLY, None, libc::O_NOFOLLOW)
                                    .ok();
                            *dirty = false;
                            *is_new_file = false;
                            *create_count_pending = false;
                            *had_trunc = false;
                            *write_ops = 0;
                            SealAction::BypassSeal {
                                matched_rule,
                                group_prefix,
                                open_identity: open_identity.clone(),
                            }
                        }
                        PathRoute::GitProtected => {
                            st.promote_to_lower(
                                &shared.staging,
                                &abs,
                                Some(st.mode()),
                                fsync_requested,
                                *pending_atime,
                                *pending_mtime,
                            )
                            .map_err(|e| io_errno(&e))?;
                            *pending_atime = None;
                            *pending_mtime = None;
                            *lower_file =
                                open_with_raw_flags(&abs, libc::O_RDONLY, None, libc::O_NOFOLLOW)
                                    .ok();
                            *dirty = false;
                            *is_new_file = false;
                            *create_count_pending = false;
                            *had_trunc = false;
                            *write_ops = 0;
                            SealAction::None
                        }
                    }
                }
            }
        };

        match action {
            SealAction::None => Ok(()),
            SealAction::SyncLowerAndFlushTracked(rel_path) => shared
                .engine
                .flush_path_or_prefix(&shared.branch_id, &rel_path),
            SealAction::BypassSeal {
                matched_rule,
                group_prefix,
                open_identity,
            } => ctx.record_bypass_write(
                group_prefix,
                caller_pid,
                caller_uid,
                Some(&open_identity),
                &matched_rule,
            ),
            SealAction::TrackedSeal {
                draft,
                rel_path,
                absorb_create_unit,
            } => {
                shared
                    .engine
                    .submit_write_with_create_flag(*draft, absorb_create_unit)?;
                if fsync_requested {
                    shared
                        .engine
                        .flush_path_or_prefix(&shared.branch_id, &rel_path)?;
                }
                if rel_path.as_str() == ".epochfsignore" {
                    shared.reload_router();
                }
                Ok(())
            }
        }
    }

    fn remove_entry(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        is_dir: bool,
        reply: ReplyEmpty,
    ) {
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        if self.intercept.is_none() {
            let res = if is_dir {
                fs::remove_dir(&abs)
            } else {
                fs::remove_file(&abs)
            };
            or_io!(res, reply);
            self.inodes.remove_path(&rel);
            return reply.ok();
        }

        let (rel_path, route) = or_err!(self.route_for(&rel), reply);
        match route {
            PathRoute::GitProtected => {
                let res = if is_dir {
                    fs::remove_dir(&abs)
                } else {
                    fs::remove_file(&abs)
                };
                or_io!(res, reply);
                self.inodes.remove_path(&rel);
                reply.ok();
            }
            PathRoute::Bypassed {
                matched_rule,
                group_prefix,
            } => {
                let res = if is_dir {
                    fs::remove_dir(&abs)
                } else {
                    fs::remove_file(&abs)
                };
                or_io!(res, reply);
                self.inodes.remove_path(&rel);
                if let Some(ctx) = self.intercept.as_ref() {
                    or_err!(
                        ctx.record_bypass_write(
                            group_prefix,
                            req.pid(),
                            req.uid(),
                            None,
                            &matched_rule,
                        ),
                        reply
                    );
                }
                reply.ok();
            }
            PathRoute::Tracked => {
                let (before_state, branch_id) = {
                    let ctx = self.intercept.as_ref().expect("intercept checked");
                    or_err!(
                        ctx.shared
                            .engine
                            .flush_path_or_prefix(&ctx.shared.branch_id, &rel_path),
                        reply
                    );
                    let before_state = match capture_tracked_state(&abs, &rel_path, &ctx.shared) {
                        Ok(s) => s,
                        Err(e) => return reply.error(io_errno(&e)),
                    };
                    (before_state, ctx.shared.branch_id.clone())
                };

                let res = if is_dir {
                    fs::remove_dir(&abs)
                } else {
                    fs::remove_file(&abs)
                };
                or_io!(res, reply);

                let removed_ino = self.inodes.remove_path(&rel).unwrap_or(0);
                if !is_dir && removed_ino != 0 {
                    self.mark_unlinked_handles(removed_ino);
                }

                if let Some(ctx) = self.intercept.as_ref() {
                    let ident = ctx.resolve_caller(req.pid(), req.uid());
                    let draft = DraftEvent {
                        timestamp_ns: now_timestamp_ns(),
                        actor_id: ident.actor_id,
                        session_id: ident.session_id,
                        tool: ident.tool,
                        trust_level: ident.trust_level,
                        evidence: ident.evidence,
                        op: if is_dir {
                            OpKind::Rmdir
                        } else {
                            OpKind::Unlink
                        },
                        branch_id,
                        rel_path: rel_path.clone(),
                        dst_path: None,
                        inode_id: InodeId(removed_ino),
                        before_state,
                        after_state: FileState::default(),
                        meta: EventMeta {
                            coalesced_count: 1,
                            ..EventMeta::default()
                        },
                    };
                    or_err!(
                        ctx.shared
                            .engine
                            .commit_events(vec![draft.into_workspace_event()]),
                        reply
                    );
                    if !is_dir && rel_path.as_str() == ".epochfsignore" {
                        ctx.shared.reload_router();
                    }
                }
                reply.ok();
            }
        }
    }

    fn read_dir_entries(&mut self, ino: u64) -> Result<Vec<DirEntryInfo>, libc::c_int> {
        let (rel, abs) = self.resolve_abs(ino)?;
        let parent_ino = rel
            .parent()
            .and_then(|p| self.inodes.rel_to_ino.get(p).copied())
            .unwrap_or(FUSE_ROOT_ID);
        let mut entries = vec![
            DirEntryInfo {
                ino,
                kind: FileType::Directory,
                name: OsString::from("."),
            },
            DirEntryInfo {
                ino: parent_ino,
                kind: FileType::Directory,
                name: OsString::from(".."),
            },
        ];
        for item in fs::read_dir(&abs).map_err(|e| io_errno(&e))? {
            let entry = item.map_err(|e| io_errno(&e))?;
            let name = entry.file_name();
            if is_internal_promote_name(&name.to_string_lossy()) {
                continue;
            }
            let ft = entry.file_type().map_err(|e| io_errno(&e))?;
            let child_ino = self.inodes.peek_or_alloc_ephemeral(&rel.join(&name));
            entries.push(DirEntryInfo {
                ino: child_ino,
                kind: map_file_type(ft),
                name,
            });
        }
        Ok(entries)
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_metadata_event(
        &self,
        req: &Request<'_>,
        ino: u64,
        op: OpKind,
        branch_id: BranchId,
        rel_path: RelPath,
        before_state: FileState,
        after_state: FileState,
    ) -> Result<(), libc::c_int> {
        let Some(ctx) = self.intercept.as_ref() else {
            return Ok(());
        };
        let ident = ctx.resolve_caller(req.pid(), req.uid());
        let draft = DraftEvent {
            timestamp_ns: now_timestamp_ns(),
            actor_id: ident.actor_id,
            session_id: ident.session_id,
            tool: ident.tool,
            trust_level: ident.trust_level,
            evidence: ident.evidence,
            op,
            branch_id,
            rel_path,
            dst_path: None,
            inode_id: InodeId(ino),
            before_state,
            after_state,
            meta: EventMeta {
                coalesced_count: 1,
                ..EventMeta::default()
            },
        };
        ctx.shared
            .engine
            .commit_events(vec![draft.into_workspace_event()])
    }

    #[allow(clippy::too_many_arguments)]
    fn open_tracked_writable(
        &mut self,
        ino: u64,
        abs: &Path,
        flags: i32,
        open_mode: TrackedOpenMode,
        before_state: FileState,
        owner_pid: u32,
        open_identity: AttributedIdentity,
    ) -> Result<(u64, u32), libc::c_int> {
        let fh = self.alloc_fh();
        let ctx = self.intercept.as_ref().expect("intercept checked");
        let shared = &ctx.shared;
        let acc = flags & libc::O_ACCMODE;
        let append_mode = (flags & libc::O_APPEND) != 0;
        let mode = before_state.mode;

        let (lower_file, staged, had_trunc, dirty, pending_mode) = match open_mode {
            TrackedOpenMode::CreatedEmpty => {
                let lower_file =
                    open_with_raw_flags(abs, libc::O_RDONLY, None, libc::O_NOFOLLOW).ok();
                let st = shared
                    .staging
                    .create_empty(fh, append_mode, mode)
                    .map_err(|e| io_errno(&e))?;
                (lower_file, Some(st), false, false, mode)
            }
            TrackedOpenMode::Existing => {
                let had_trunc = (flags & libc::O_TRUNC) != 0;
                match open_with_raw_flags(abs, libc::O_RDONLY, None, libc::O_NOFOLLOW) {
                    Ok(lf) => {
                        if had_trunc {
                            let st = shared
                                .staging
                                .create_empty(fh, append_mode, mode)
                                .map_err(|e| io_errno(&e))?;
                            (Some(lf), Some(st), true, true, mode)
                        } else {
                            (Some(lf), None, false, false, mode)
                        }
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::PermissionDenied && acc == libc::O_WRONLY =>
                    {
                        if had_trunc || before_state.size == 0 {
                            let st = shared
                                .staging
                                .create_empty(fh, append_mode, mode)
                                .map_err(|e| io_errno(&e))?;
                            (None, Some(st), had_trunc, had_trunc, mode)
                        } else if let Some(hash) = before_state.content_hash
                            && let Ok(cas_f) = shared.cas.open_object(&hash)
                        {
                            let mut st = shared
                                .staging
                                .materialize_from_file(fh, &cas_f, append_mode)
                                .map_err(|e| io_errno(&e))?;
                            st.set_mode(mode);
                            (None, Some(st), false, false, mode)
                        } else {
                            return Err(libc::EACCES);
                        }
                    }
                    Err(e) => return Err(io_errno(&e)),
                }
            }
        };

        self.handles.insert(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::TrackedWritable {
                    lower_file,
                    staged,
                    append_mode,
                    had_trunc,
                    is_new_file: false,
                    create_count_pending: false,
                    dirty,
                    write_ops: 0,
                    before_state,
                    pending_mode,
                    pending_atime: None,
                    pending_mtime: None,
                    unlinked: false,
                    owner_pid,
                    writer_pids: Vec::new(),
                    open_identity,
                },
            },
        );
        let reply_flags = if acc == libc::O_RDWR {
            0
        } else {
            fuser::consts::FOPEN_DIRECT_IO
        };
        Ok((fh, reply_flags))
    }
}

fn set_non_symlink_permissions(abs: &Path, mode: u32) -> io::Result<()> {
    let meta = fs::symlink_metadata(abs)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
    }
    fs::set_permissions(abs, fs::Permissions::from_mode(mode & 0o7777))
}

fn apply_pending_times(
    file: &File,
    pending_atime: Option<TimeSpec>,
    pending_mtime: Option<TimeSpec>,
) -> io::Result<()> {
    if pending_atime.is_some() || pending_mtime.is_some() {
        let at = pending_atime.unwrap_or(TimeSpec::UTIME_OMIT);
        let mt = pending_mtime.unwrap_or(TimeSpec::UTIME_OMIT);
        futimens(file.as_raw_fd(), &at, &mt).map_err(|e| io::Error::from_raw_os_error(e as i32))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn collect_moved_dir_children(
    inodes: &InodeTable,
    shared: &SharedInterceptRuntime,
    dir_rel: &Path,
    dir_abs: &Path,
    ts: i64,
    actor_id: &epochfs_core::model::ActorId,
    session_id: &epochfs_core::model::SessionId,
    tool: &epochfs_core::model::ToolContext,
    trust_level: epochfs_core::model::TrustLevel,
    evidence: epochfs_core::model::EvidenceSource,
    events_to_commit: &mut Vec<WorkspaceEvent>,
    bypass_ops: &mut Vec<(String, RelPath)>,
) -> Result<(), libc::c_int> {
    let mut entries = Vec::new();
    for item in fs::read_dir(dir_abs).map_err(|e| io_errno(&e))? {
        let entry = item.map_err(|e| io_errno(&e))?;
        entries.push(entry.file_name());
    }
    entries.sort();

    for name in entries {
        if is_internal_promote_name(&name.to_string_lossy()) {
            continue;
        }
        let child_rel = dir_rel.join(&name);
        let child_abs = dir_abs.join(&name);
        let meta = fs::symlink_metadata(&child_abs).map_err(|e| io_errno(&e))?;
        let child_rel_path = path_to_relpath(&child_rel)?;
        match shared.route(&child_rel_path) {
            PathRoute::GitProtected => continue,
            PathRoute::Bypassed {
                matched_rule,
                group_prefix,
            } => {
                bypass_ops.push((matched_rule, group_prefix));
                if meta.file_type().is_dir() {
                    collect_moved_dir_children(
                        inodes,
                        shared,
                        &child_rel,
                        &child_abs,
                        ts,
                        actor_id,
                        session_id,
                        tool,
                        trust_level,
                        evidence,
                        events_to_commit,
                        bypass_ops,
                    )?;
                }
            }
            PathRoute::Tracked => {
                let child_state = capture_tracked_state(&child_abs, &child_rel_path, shared)
                    .map_err(|e| io_errno(&e))?;
                let child_op = match child_state.kind {
                    Some(FileKind::Dir) => OpKind::Mkdir,
                    Some(FileKind::Symlink) => OpKind::Symlink,
                    _ => OpKind::Create,
                };
                let child_ino = inodes.rel_to_ino.get(&child_rel).copied().unwrap_or(0);
                events_to_commit.push(
                    DraftEvent {
                        timestamp_ns: ts,
                        actor_id: actor_id.clone(),
                        session_id: session_id.clone(),
                        tool: tool.clone(),
                        trust_level,
                        evidence,
                        op: child_op,
                        branch_id: shared.branch_id.clone(),
                        rel_path: child_rel_path,
                        dst_path: None,
                        inode_id: InodeId(child_ino),
                        before_state: FileState::default(),
                        after_state: child_state,
                        meta: EventMeta {
                            coalesced_count: 1,
                            ..EventMeta::default()
                        },
                    }
                    .into_workspace_event(),
                );
                if meta.file_type().is_dir() {
                    collect_moved_dir_children(
                        inodes,
                        shared,
                        &child_rel,
                        &child_abs,
                        ts,
                        actor_id,
                        session_id,
                        tool,
                        trust_level,
                        evidence,
                        events_to_commit,
                        bypass_ops,
                    )?;
                }
            }
        }
    }
    Ok(())
}

fn path_to_relpath(rel: &Path) -> Result<RelPath, libc::c_int> {
    if rel.as_os_str().is_empty() {
        return Ok(RelPath::root());
    }
    let s = rel.to_str().ok_or(libc::EINVAL)?;
    RelPath::new(s).map_err(|_| libc::EINVAL)
}

fn now_timestamp_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}

fn capture_tracked_state(
    abs: &Path,
    rel_path: &RelPath,
    shared: &SharedInterceptRuntime,
) -> io::Result<FileState> {
    capture_state_inner(
        abs,
        Some(&shared.cas),
        Some((&shared.engine, &shared.branch_id, rel_path)),
    )
}

fn capture_state_from_path(abs: &Path, cas: Option<&CasStore>) -> io::Result<FileState> {
    capture_state_inner(abs, cas, None)
}

fn capture_state_inner(
    abs: &Path,
    cas: Option<&CasStore>,
    tree_lookup: Option<(&EngineState, &BranchId, &RelPath)>,
) -> io::Result<FileState> {
    let meta = match fs::symlink_metadata(abs) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(FileState::default()),
        Err(e) => return Err(e),
    };
    let mode = meta.mode() & 0o7777;
    let ft = meta.file_type();
    if ft.is_symlink() {
        let target = fs::read_link(abs)?;
        let bytes = target.as_os_str().as_encoded_bytes();
        Ok(FileState {
            exists: true,
            kind: Some(FileKind::Symlink),
            size: bytes.len() as u64,
            mode,
            content_hash: Some(ContentHash::of(bytes)),
        })
    } else if ft.is_dir() {
        Ok(FileState {
            exists: true,
            kind: Some(FileKind::Dir),
            size: 0,
            mode,
            content_hash: None,
        })
    } else if ft.is_file() {
        let (size, content_hash) = if let Some(cas) = cas {
            if meta.len() == 0 {
                let outcome = cas
                    .put_bytes(b"")
                    .map_err(crate::staging::epoch_error_to_io)?;
                (outcome.size, Some(outcome.hash))
            } else {
                match cas.put_file(abs) {
                    Ok(outcome) => (outcome.size, Some(outcome.hash)),
                    Err(EpochError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied => {
                        let hash = tree_lookup.and_then(|(engine, branch_id, rel_path)| {
                            engine.lookup_tree_hash(branch_id, rel_path, meta.len())
                        });
                        (meta.len(), hash)
                    }
                    Err(err) => return Err(crate::staging::epoch_error_to_io(err)),
                }
            }
        } else {
            (meta.len(), None)
        };
        Ok(FileState {
            exists: true,
            kind: Some(FileKind::File),
            size,
            mode,
            content_hash,
        })
    } else {
        Ok(FileState {
            exists: true,
            kind: None,
            size: meta.len(),
            mode,
            content_hash: None,
        })
    }
}

fn io_errno(err: &io::Error) -> libc::c_int {
    if let Some(raw) = err.raw_os_error() {
        return raw;
    }
    match err.kind() {
        io::ErrorKind::InvalidInput => libc::EINVAL,
        io::ErrorKind::AlreadyExists => libc::EEXIST,
        io::ErrorKind::NotFound => libc::ENOENT,
        io::ErrorKind::PermissionDenied => libc::EACCES,
        _ => libc::EIO,
    }
}

fn map_file_type(ft: fs::FileType) -> FileType {
    if ft.is_dir() {
        return FileType::Directory;
    }
    if ft.is_file() {
        return FileType::RegularFile;
    }
    if ft.is_symlink() {
        return FileType::Symlink;
    }
    if ft.is_block_device() {
        return FileType::BlockDevice;
    }
    if ft.is_char_device() {
        return FileType::CharDevice;
    }
    if ft.is_fifo() {
        return FileType::NamedPipe;
    }
    if ft.is_socket() {
        return FileType::Socket;
    }
    FileType::RegularFile
}

fn system_time(secs: i64, nsecs: i64) -> SystemTime {
    let nsec = nsecs.clamp(0, 999_999_999) as u32;
    if secs >= 0 {
        UNIX_EPOCH + Duration::new(secs as u64, nsec)
    } else {
        UNIX_EPOCH - Duration::new(secs.unsigned_abs(), 0) + Duration::new(0, nsec)
    }
}

fn metadata_to_attr(ino: u64, meta: &fs::Metadata) -> FileAttr {
    FileAttr {
        ino,
        size: meta.len(),
        blocks: meta.blocks(),
        atime: system_time(meta.atime(), meta.atime_nsec()),
        mtime: system_time(meta.mtime(), meta.mtime_nsec()),
        ctime: system_time(meta.ctime(), meta.ctime_nsec()),
        crtime: UNIX_EPOCH,
        kind: map_file_type(meta.file_type()),
        perm: (meta.mode() & 0o7777) as u16,
        nlink: u32::try_from(meta.nlink()).unwrap_or(u32::MAX),
        uid: meta.uid(),
        gid: meta.gid(),
        rdev: u32::try_from(meta.rdev()).unwrap_or(u32::MAX),
        blksize: u32::try_from(meta.blksize()).unwrap_or(u32::MAX),
        flags: 0,
    }
}

fn to_timespec(ts: Option<TimeOrNow>) -> TimeSpec {
    match ts {
        None => TimeSpec::UTIME_OMIT,
        Some(TimeOrNow::Now) => TimeSpec::UTIME_NOW,
        Some(TimeOrNow::SpecificTime(st)) => match st.duration_since(UNIX_EPOCH) {
            Ok(d) => TimeSpec::new(
                d.as_secs() as libc::time_t,
                d.subsec_nanos() as libc::c_long,
            ),
            Err(e) => {
                let d = e.duration();
                let (s, ns) = (
                    d.as_secs() as libc::time_t,
                    d.subsec_nanos() as libc::c_long,
                );
                if ns == 0 {
                    TimeSpec::new(-s, 0)
                } else {
                    TimeSpec::new(-s - 1, 1_000_000_000 - ns)
                }
            }
        },
    }
}

fn open_with_raw_flags(path: &Path, flags: i32, mode: Option<u32>, extra: i32) -> io::Result<File> {
    let acc = flags & libc::O_ACCMODE;
    let raw_extra = extra
        | (flags
            & (libc::O_APPEND | libc::O_TRUNC | libc::O_SYNC | libc::O_DSYNC | libc::O_NOATIME));
    let mut opts = OpenOptions::new();
    opts.read(acc == libc::O_RDONLY || acc == libc::O_RDWR)
        .write(acc == libc::O_WRONLY || acc == libc::O_RDWR)
        .custom_flags(libc::O_CLOEXEC | raw_extra);
    if let Some(m) = mode {
        opts.mode(m);
    }
    opts.open(path)
}

impl Filesystem for EpochFuseFs {
    fn init(
        &mut self,
        _req: &Request<'_>,
        config: &mut KernelConfig,
    ) -> std::result::Result<(), libc::c_int> {
        let _ = config.add_capabilities(fuser::consts::FUSE_ATOMIC_O_TRUNC);
        let _ = config.add_capabilities(fuser::consts::FUSE_FILE_OPS);
        Ok(())
    }

    fn destroy(&mut self) {
        if let Some(ctx) = &self.intercept {
            if Arc::strong_count(&ctx.shared) == 1 {
                ctx.shared.shutdown();
            } else {
                let _ = ctx.shared.engine.flush_all();
            }
        }
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        if is_internal_promote_name(&name.to_string_lossy()) {
            return reply.error(libc::ENOENT);
        }
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        self.reply_entry_path(rel, &abs, reply);
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        if let Some(count) = self.nlookup.get_mut(&ino) {
            *count = count.saturating_sub(nlookup);
            if *count == 0 {
                self.nlookup.remove(&ino);
            }
        }
        self.maybe_evict_inode(ino);
    }

    fn getattr(&mut self, req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        let attr = if fh.is_none()
            && let Some(handle) = self.find_open_staged_handle_for_pid(ino, req.pid())
        {
            or_err!(self.stat_handle(ino, handle), reply)
        } else {
            or_err!(self.stat_ino_or_fh(ino, fh), reply)
        };
        reply.attr(&TTL, &attr);
    }

    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        if self.intercept.is_none() {
            let target = or_err!(self.resolve_setattr_target(ino, fh), reply);
            if uid.is_some() || gid.is_some() {
                let cur = match &target {
                    SetattrTarget::Handle(file) => or_io!(file.metadata(), reply),
                    SetattrTarget::Path(abs) => or_io!(fs::symlink_metadata(abs), reply),
                };
                if uid.is_some_and(|u| u != cur.uid()) || gid.is_some_and(|g| g != cur.gid()) {
                    return reply.error(libc::EPERM);
                }
            }
            if let Some(m) = mode {
                match &target {
                    SetattrTarget::Handle(file) => or_io!(
                        file.set_permissions(fs::Permissions::from_mode(m & 0o7777)),
                        reply
                    ),
                    SetattrTarget::Path(abs) => {
                        or_io!(set_non_symlink_permissions(abs, m), reply)
                    }
                }
            }
            if let Some(new_size) = size {
                let res = match &target {
                    SetattrTarget::Handle(file) => file.set_len(new_size),
                    SetattrTarget::Path(abs) => OpenOptions::new()
                        .write(true)
                        .open(abs)
                        .and_then(|f| f.set_len(new_size)),
                };
                or_io!(res, reply);
            }
            if atime.is_some() || mtime.is_some() {
                let res = match &target {
                    SetattrTarget::Handle(file) => {
                        futimens(file.as_raw_fd(), &to_timespec(atime), &to_timespec(mtime))
                    }
                    SetattrTarget::Path(abs) => utimensat(
                        None,
                        abs,
                        &to_timespec(atime),
                        &to_timespec(mtime),
                        UtimensatFlags::NoFollowSymlink,
                    ),
                };
                if let Err(e) = res {
                    return reply.error(e as libc::c_int);
                }
            }
            let meta = match &target {
                SetattrTarget::Handle(file) => or_io!(file.metadata(), reply),
                SetattrTarget::Path(abs) => or_io!(fs::symlink_metadata(abs), reply),
            };
            return reply.attr(&TTL, &metadata_to_attr(ino, &meta));
        }

        // Intercepted setattr
        let effective_fh = if fh.is_some() {
            fh
        } else {
            let path_exists = match self.resolve_abs(ino) {
                Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                    Ok(_) => true,
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => false,
                    Err(e) => return reply.error(io_errno(&e)),
                },
                Err(libc::ENOENT) => false,
                Err(err) => return reply.error(err),
            };
            if path_exists {
                None
            } else {
                let Some(id) = self.find_open_handle_id(ino) else {
                    return reply.error(libc::ENOENT);
                };
                Some(id)
            }
        };

        if let Some(id) = effective_fh {
            let cur_attr = or_err!(self.stat_ino_or_fh(ino, Some(id)), reply);
            if uid.is_some_and(|u| u != cur_attr.uid) || gid.is_some_and(|g| g != cur_attr.gid) {
                return reply.error(libc::EPERM);
            }
            let rel_route_abs = self.inodes.get_rel(ino).cloned().and_then(|rel| {
                self.route_for(&rel)
                    .ok()
                    .map(|(rel_path, route)| (rel_path, route, self.lower_dir.join(&rel)))
            });
            let mut bypass_record: Option<(String, RelPath, Option<AttributedIdentity>)> = None;
            let mut tracked_chmod: Option<(RelPath, FileState, FileState, BranchId)> = None;
            {
                let ctx = self.intercept.as_ref().expect("intercept checked");
                let shared = &ctx.shared;
                let Some(handle) = self.handles.get_mut(&id) else {
                    return reply.error(libc::EBADF);
                };
                match &mut handle.kind {
                    HandleKind::Passthrough { file } => {
                        if let Some(m) = mode {
                            or_io!(
                                file.set_permissions(fs::Permissions::from_mode(m & 0o7777)),
                                reply
                            );
                        }
                        if let Some(new_size) = size {
                            or_io!(file.set_len(new_size), reply);
                        }
                        if (atime.is_some() || mtime.is_some())
                            && let Err(e) =
                                futimens(file.as_raw_fd(), &to_timespec(atime), &to_timespec(mtime))
                        {
                            return reply.error(e as libc::c_int);
                        }
                    }
                    HandleKind::Bypassed {
                        file,
                        matched_rule,
                        group_prefix,
                        writer_pids,
                        open_identity,
                        ..
                    } => {
                        if let Some(m) = mode {
                            or_io!(
                                file.set_permissions(fs::Permissions::from_mode(m & 0o7777)),
                                reply
                            );
                        }
                        if let Some(new_size) = size {
                            or_io!(file.set_len(new_size), reply);
                        }
                        if (atime.is_some() || mtime.is_some())
                            && let Err(e) =
                                futimens(file.as_raw_fd(), &to_timespec(atime), &to_timespec(mtime))
                        {
                            return reply.error(e as libc::c_int);
                        }
                        if mode.is_some() || size.is_some() || atime.is_some() || mtime.is_some() {
                            record_writer_pid(writer_pids, req.pid());
                        }
                        if mode.is_some() || size.is_some() {
                            bypass_record = Some((
                                matched_rule.clone(),
                                group_prefix.clone(),
                                Some(open_identity.clone()),
                            ));
                        }
                    }
                    HandleKind::TrackedReadOnly { file } => {
                        if size.is_some() {
                            return reply.error(libc::EBADF);
                        }
                        if let Some(m) = mode {
                            let tracked_before =
                                if let Some((rel_path, PathRoute::Tracked, abs)) = &rel_route_abs {
                                    or_err!(
                                        shared
                                            .engine
                                            .flush_path_or_prefix(&shared.branch_id, rel_path),
                                        reply
                                    );
                                    let before =
                                        or_io!(capture_tracked_state(abs, rel_path, shared), reply);
                                    Some((rel_path.clone(), abs.clone(), before))
                                } else {
                                    None
                                };
                            or_io!(
                                file.set_permissions(fs::Permissions::from_mode(m & 0o7777)),
                                reply
                            );
                            if (atime.is_some() || mtime.is_some())
                                && let Err(e) = futimens(
                                    file.as_raw_fd(),
                                    &to_timespec(atime),
                                    &to_timespec(mtime),
                                )
                            {
                                return reply.error(e as libc::c_int);
                            }
                            if let Some((rel_path, abs, before_state)) = tracked_before {
                                if before_state.exists {
                                    let after_state = or_io!(
                                        capture_tracked_state(&abs, &rel_path, shared),
                                        reply
                                    );
                                    tracked_chmod = Some((
                                        rel_path,
                                        before_state,
                                        after_state,
                                        shared.branch_id.clone(),
                                    ));
                                }
                            } else if let Some((
                                _,
                                PathRoute::Bypassed {
                                    matched_rule,
                                    group_prefix,
                                },
                                _,
                            )) = &rel_route_abs
                            {
                                bypass_record =
                                    Some((matched_rule.clone(), group_prefix.clone(), None));
                            }
                        } else if (atime.is_some() || mtime.is_some())
                            && let Err(e) =
                                futimens(file.as_raw_fd(), &to_timespec(atime), &to_timespec(mtime))
                        {
                            return reply.error(e as libc::c_int);
                        }
                    }
                    HandleKind::TrackedWritable {
                        lower_file,
                        staged,
                        append_mode,
                        dirty,
                        write_ops,
                        pending_mode,
                        pending_atime,
                        pending_mtime,
                        writer_pids,
                        ..
                    } => {
                        if mode.is_some() || size.is_some() {
                            if staged.is_none() {
                                let st = if size == Some(0) {
                                    or_io!(
                                        shared.staging.create_empty(
                                            id,
                                            *append_mode,
                                            *pending_mode
                                        ),
                                        reply
                                    )
                                } else if let Some(lf) = lower_file.as_ref() {
                                    or_io!(
                                        shared.staging.materialize_from_file(id, lf, *append_mode),
                                        reply
                                    )
                                } else {
                                    or_io!(
                                        shared.staging.create_empty(
                                            id,
                                            *append_mode,
                                            *pending_mode
                                        ),
                                        reply
                                    )
                                };
                                or_io!(
                                    apply_pending_times(st.file(), *pending_atime, *pending_mtime),
                                    reply
                                );
                                *staged = Some(st);
                            }
                            let st = staged.as_mut().expect("staged initialized");
                            if let Some(m) = mode {
                                *pending_mode = m & 0o7777;
                                st.set_mode(*pending_mode);
                                *dirty = true;
                            }
                            if let Some(new_size) = size {
                                or_io!(st.set_len(new_size), reply);
                                *dirty = true;
                                *write_ops = write_ops.saturating_add(1);
                                *pending_mtime = None;
                            }
                        }
                        if atime.is_some() || mtime.is_some() {
                            if let Some(a) = atime {
                                *pending_atime = Some(to_timespec(Some(a)));
                            }
                            if let Some(m) = mtime {
                                *pending_mtime = Some(to_timespec(Some(m)));
                            }
                            if let Some(st) = staged.as_ref() {
                                if let Err(e) = futimens(
                                    st.file().as_raw_fd(),
                                    &to_timespec(atime),
                                    &to_timespec(mtime),
                                ) {
                                    return reply.error(e as libc::c_int);
                                }
                            } else if let Some(lf) = lower_file.as_ref()
                                && let Err(e) = futimens(
                                    lf.as_raw_fd(),
                                    &to_timespec(atime),
                                    &to_timespec(mtime),
                                )
                            {
                                return reply.error(e as libc::c_int);
                            }
                        }
                        if mode.is_some() || size.is_some() || atime.is_some() || mtime.is_some() {
                            record_writer_pid(writer_pids, req.pid());
                        }
                    }
                }
            }
            if let Some((rel_path, before_state, after_state, branch_id)) = tracked_chmod {
                or_err!(
                    self.commit_metadata_event(
                        req,
                        ino,
                        OpKind::Chmod,
                        branch_id,
                        rel_path,
                        before_state,
                        after_state,
                    ),
                    reply
                );
            }
            if let Some((matched_rule, group_prefix, open_id)) = bypass_record
                && let Some(ctx) = self.intercept.as_ref()
            {
                or_err!(
                    ctx.record_bypass_write(
                        group_prefix,
                        req.pid(),
                        req.uid(),
                        open_id.as_ref(),
                        &matched_rule,
                    ),
                    reply
                );
            }
            let attr = or_err!(self.stat_ino_or_fh(ino, Some(id)), reply);
            return reply.attr(&TTL, &attr);
        }

        // Path-based setattr (fh = None)
        let target = or_err!(self.resolve_setattr_target(ino, None), reply);
        match target {
            SetattrTarget::Handle(file) => {
                if uid.is_some() || gid.is_some() {
                    let cur = or_io!(file.metadata(), reply);
                    if uid.is_some_and(|u| u != cur.uid()) || gid.is_some_and(|g| g != cur.gid()) {
                        return reply.error(libc::EPERM);
                    }
                }
                if let Some(m) = mode {
                    or_io!(
                        file.set_permissions(fs::Permissions::from_mode(m & 0o7777)),
                        reply
                    );
                }
                if let Some(new_size) = size {
                    or_io!(file.set_len(new_size), reply);
                }
                if (atime.is_some() || mtime.is_some())
                    && let Err(e) =
                        futimens(file.as_raw_fd(), &to_timespec(atime), &to_timespec(mtime))
                {
                    return reply.error(e as libc::c_int);
                }
                let meta = or_io!(file.metadata(), reply);
                reply.attr(&TTL, &metadata_to_attr(ino, &meta));
            }
            SetattrTarget::Path(abs) => {
                let rel = self.inodes.get_rel(ino).cloned().unwrap_or_default();
                let (rel_path, route) = or_err!(self.route_for(&rel), reply);
                let cur = or_io!(fs::symlink_metadata(&abs), reply);
                if uid.is_some_and(|u| u != cur.uid()) || gid.is_some_and(|g| g != cur.gid()) {
                    return reply.error(libc::EPERM);
                }

                match route {
                    PathRoute::GitProtected => {
                        if let Some(m) = mode {
                            or_io!(set_non_symlink_permissions(&abs, m), reply);
                        }
                        if let Some(new_size) = size {
                            or_io!(
                                OpenOptions::new()
                                    .write(true)
                                    .open(&abs)
                                    .and_then(|f| f.set_len(new_size)),
                                reply
                            );
                        }
                        if (atime.is_some() || mtime.is_some())
                            && let Err(e) = utimensat(
                                None,
                                &abs,
                                &to_timespec(atime),
                                &to_timespec(mtime),
                                UtimensatFlags::NoFollowSymlink,
                            )
                        {
                            return reply.error(e as libc::c_int);
                        }
                    }
                    PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } => {
                        if let Some(m) = mode {
                            or_io!(set_non_symlink_permissions(&abs, m), reply);
                        }
                        if let Some(new_size) = size {
                            or_io!(
                                OpenOptions::new()
                                    .write(true)
                                    .open(&abs)
                                    .and_then(|f| f.set_len(new_size)),
                                reply
                            );
                        }
                        if (atime.is_some() || mtime.is_some())
                            && let Err(e) = utimensat(
                                None,
                                &abs,
                                &to_timespec(atime),
                                &to_timespec(mtime),
                                UtimensatFlags::NoFollowSymlink,
                            )
                        {
                            return reply.error(e as libc::c_int);
                        }
                        if (mode.is_some() || size.is_some())
                            && let Some(ctx) = self.intercept.as_ref()
                        {
                            or_err!(
                                ctx.record_bypass_write(
                                    group_prefix,
                                    req.pid(),
                                    req.uid(),
                                    None,
                                    &matched_rule,
                                ),
                                reply
                            );
                        }
                    }
                    PathRoute::Tracked => {
                        if mode.is_some() || size.is_some() || atime.is_some() || mtime.is_some() {
                            let dirty_fhs: Vec<u64> = self
                                .handles
                                .iter()
                                .filter_map(|(&open_fh, h)| {
                                    (h.ino == ino
                                        && matches!(
                                            h.kind,
                                            HandleKind::TrackedWritable { dirty: true, .. }
                                        ))
                                    .then_some(open_fh)
                                })
                                .collect();
                            for open_fh in dirty_fhs {
                                or_err!(self.seal_handle(req, open_fh, false), reply);
                            }
                        }
                        let updated_after_state = if mode.is_some() || size.is_some() {
                            let (before_state, after_state, branch_id) = {
                                let ctx = self.intercept.as_ref().expect("intercept checked");
                                let shared = &ctx.shared;
                                or_err!(
                                    shared
                                        .engine
                                        .flush_path_or_prefix(&shared.branch_id, &rel_path),
                                    reply
                                );
                                let before_state =
                                    or_io!(capture_tracked_state(&abs, &rel_path, shared), reply);
                                let (trunc_outcome, target_mode) = if let Some(new_size) = size {
                                    let target_mode = mode.unwrap_or(before_state.mode) & 0o7777;
                                    let outcome = or_io!(
                                        shared.staging.atomic_truncate_with_cas(
                                            &abs,
                                            new_size,
                                            target_mode,
                                            true,
                                            &shared.cas,
                                            before_state.content_hash.as_ref(),
                                        ),
                                        reply
                                    );
                                    (Some(outcome), target_mode)
                                } else if let Some(m) = mode {
                                    or_io!(set_non_symlink_permissions(&abs, m), reply);
                                    (None, m & 0o7777)
                                } else {
                                    (None, before_state.mode)
                                };
                                if (atime.is_some() || mtime.is_some())
                                    && let Err(e) = utimensat(
                                        None,
                                        &abs,
                                        &to_timespec(atime),
                                        &to_timespec(mtime),
                                        UtimensatFlags::NoFollowSymlink,
                                    )
                                {
                                    return reply.error(e as libc::c_int);
                                }
                                let after_state = if let Some(outcome) = trunc_outcome {
                                    FileState {
                                        exists: true,
                                        kind: Some(FileKind::File),
                                        size: outcome.size,
                                        mode: target_mode,
                                        content_hash: Some(outcome.hash),
                                    }
                                } else {
                                    or_io!(capture_tracked_state(&abs, &rel_path, shared), reply)
                                };
                                (before_state, after_state, shared.branch_id.clone())
                            };
                            let op = if size.is_some() {
                                OpKind::Truncate
                            } else {
                                OpKind::Chmod
                            };
                            or_err!(
                                self.commit_metadata_event(
                                    req,
                                    ino,
                                    op,
                                    branch_id,
                                    rel_path.clone(),
                                    before_state,
                                    after_state.clone(),
                                ),
                                reply
                            );
                            if rel_path.as_str() == ".epochfsignore"
                                && size.is_some()
                                && let Some(ctx) = self.intercept.as_ref()
                            {
                                ctx.shared.reload_router();
                            }
                            Some(after_state)
                        } else {
                            if (atime.is_some() || mtime.is_some())
                                && let Err(e) = utimensat(
                                    None,
                                    &abs,
                                    &to_timespec(atime),
                                    &to_timespec(mtime),
                                    UtimensatFlags::NoFollowSymlink,
                                )
                            {
                                return reply.error(e as libc::c_int);
                            }
                            None
                        };
                        if mode.is_some() || size.is_some() || atime.is_some() || mtime.is_some() {
                            let shared =
                                &self.intercept.as_ref().expect("intercept checked").shared;
                            for (&open_fh, h) in &mut self.handles {
                                if h.ino == ino
                                    && let HandleKind::TrackedWritable {
                                        lower_file,
                                        staged,
                                        append_mode,
                                        dirty,
                                        before_state,
                                        pending_mode,
                                        pending_atime,
                                        pending_mtime,
                                        ..
                                    } = &mut h.kind
                                {
                                    if let Some(ref new_after) = updated_after_state {
                                        *before_state = new_after.clone();
                                    }
                                    if let Some(m) = mode {
                                        *pending_mode = m & 0o7777;
                                        if let Some(st) = staged.as_mut() {
                                            st.set_mode(*pending_mode);
                                        }
                                    }
                                    if size.is_some() {
                                        *lower_file = open_with_raw_flags(
                                            &abs,
                                            libc::O_RDONLY,
                                            None,
                                            libc::O_NOFOLLOW,
                                        )
                                        .ok();
                                        if let Some(st) = staged.take() {
                                            let _ = st.discard();
                                        }
                                        if lower_file.is_none() {
                                            if let Some(ref new_after) = updated_after_state {
                                                *staged = if new_after.size == 0 {
                                                    match shared.staging.create_empty(
                                                        open_fh,
                                                        *append_mode,
                                                        *pending_mode,
                                                    ) {
                                                        Ok(st) => Some(st),
                                                        Err(err) => {
                                                            eprintln!(
                                                                "epochfs: failed to refresh empty staged handle {open_fh} after truncate: {err}"
                                                            );
                                                            None
                                                        }
                                                    }
                                                } else if let Some(hash) = new_after.content_hash
                                                    && let Ok(cas_f) = shared.cas.open_object(&hash)
                                                {
                                                    match shared.staging.materialize_from_file(
                                                        open_fh,
                                                        &cas_f,
                                                        *append_mode,
                                                    ) {
                                                        Ok(mut st) => {
                                                            st.set_mode(*pending_mode);
                                                            Some(st)
                                                        }
                                                        Err(err) => {
                                                            eprintln!(
                                                                "epochfs: failed to rematerialize staged handle {open_fh} after truncate: {err}"
                                                            );
                                                            None
                                                        }
                                                    }
                                                } else {
                                                    None
                                                };
                                            }
                                            *dirty = false;
                                        }
                                        if mtime.is_none() {
                                            *pending_mtime = None;
                                        }
                                    }
                                    if let Some(a) = atime {
                                        *pending_atime = Some(to_timespec(Some(a)));
                                    }
                                    if let Some(m) = mtime {
                                        *pending_mtime = Some(to_timespec(Some(m)));
                                    }
                                    if (atime.is_some() || mtime.is_some())
                                        && let Some(st) = staged.as_ref()
                                        && let Err(e) = futimens(
                                            st.file().as_raw_fd(),
                                            &to_timespec(atime),
                                            &to_timespec(mtime),
                                        )
                                    {
                                        eprintln!(
                                            "epochfs: failed to update timestamps on staged handle {open_fh}: {e}"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }

                let meta = or_io!(fs::symlink_metadata(&abs), reply);
                reply.attr(&TTL, &metadata_to_attr(ino, &meta));
            }
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        let (_, abs) = or_err!(self.resolve_abs(ino), reply);
        let target = or_io!(fs::read_link(&abs), reply);
        reply.data(target.as_os_str().as_bytes());
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        if is_internal_promote_name(&name.to_string_lossy()) {
            return reply.error(libc::EACCES);
        }
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        let eff_mode = (mode & !umask) & 0o7777;

        if self.intercept.is_some() {
            let (rel_path, route) = or_err!(self.route_for(&rel), reply);
            if let PathRoute::Tracked = route
                && let Some(ctx) = self.intercept.as_ref()
            {
                or_err!(
                    ctx.shared
                        .engine
                        .flush_path_or_prefix(&ctx.shared.branch_id, &rel_path),
                    reply
                );
            }
        }

        or_io!(DirBuilder::new().mode(eff_mode).create(&abs), reply);
        let mut meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) => {
                let _ = fs::remove_dir(&abs);
                return reply.error(io_errno(&e));
            }
        };
        let actual = meta.mode() & 0o7777;
        let desired = eff_mode | (actual & libc::S_ISGID);
        if actual != desired {
            if let Err(e) = fs::set_permissions(&abs, fs::Permissions::from_mode(desired)) {
                let _ = fs::remove_dir(&abs);
                return reply.error(io_errno(&e));
            }
            meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) => {
                    let _ = fs::remove_dir(&abs);
                    return reply.error(io_errno(&e));
                }
            };
        }

        let ino = self.inodes.get_or_alloc(rel.clone());
        self.bump_nlookup(ino);

        if self.intercept.is_some() {
            let (rel_path, route) = match self.route_for(&rel) {
                Ok(v) => v,
                Err(err) => {
                    let _ = fs::remove_dir(&abs);
                    self.undo_lookup(ino);
                    return reply.error(err);
                }
            };
            match route {
                PathRoute::GitProtected => {}
                PathRoute::Bypassed {
                    matched_rule,
                    group_prefix,
                } => {
                    if let Some(ctx) = self.intercept.as_ref()
                        && let Err(err) = ctx.record_bypass_write(
                            group_prefix,
                            req.pid(),
                            req.uid(),
                            None,
                            &matched_rule,
                        )
                    {
                        let _ = fs::remove_dir(&abs);
                        self.undo_lookup(ino);
                        return reply.error(err);
                    }
                }
                PathRoute::Tracked => {
                    let after_state = FileState {
                        exists: true,
                        kind: Some(FileKind::Dir),
                        size: 0,
                        mode: meta.mode() & 0o7777,
                        content_hash: None,
                    };
                    if let Some(ctx) = self.intercept.as_ref() {
                        let ident = ctx.resolve_caller(req.pid(), req.uid());
                        let draft = DraftEvent {
                            timestamp_ns: now_timestamp_ns(),
                            actor_id: ident.actor_id,
                            session_id: ident.session_id,
                            tool: ident.tool,
                            trust_level: ident.trust_level,
                            evidence: ident.evidence,
                            op: OpKind::Mkdir,
                            branch_id: ctx.shared.branch_id.clone(),
                            rel_path,
                            dst_path: None,
                            inode_id: InodeId(ino),
                            before_state: FileState::default(),
                            after_state,
                            meta: EventMeta {
                                coalesced_count: 1,
                                ..EventMeta::default()
                            },
                        };
                        if let Err(err) = ctx
                            .shared
                            .engine
                            .commit_events(vec![draft.into_workspace_event()])
                        {
                            let _ = fs::remove_dir(&abs);
                            self.undo_lookup(ino);
                            return reply.error(err);
                        }
                    }
                }
            }
        }

        reply.entry(&TTL, &metadata_to_attr(ino, &meta), 0);
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.remove_entry(req, parent, name, false, reply);
    }

    fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.remove_entry(req, parent, name, true, reply);
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        if is_internal_promote_name(&link_name.to_string_lossy()) {
            return reply.error(libc::EACCES);
        }
        let (rel, abs) = or_err!(self.resolve_child(parent, link_name), reply);
        if self.intercept.is_some() {
            let (rel_path, route) = or_err!(self.route_for(&rel), reply);
            if let PathRoute::Tracked = route
                && let Some(ctx) = self.intercept.as_ref()
            {
                or_err!(
                    ctx.shared
                        .engine
                        .flush_path_or_prefix(&ctx.shared.branch_id, &rel_path),
                    reply
                );
            }
        }

        or_io!(std::os::unix::fs::symlink(target, &abs), reply);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) => {
                let _ = fs::remove_file(&abs);
                return reply.error(io_errno(&e));
            }
        };
        let ino = self.inodes.get_or_alloc(rel.clone());
        self.bump_nlookup(ino);

        if self.intercept.is_some() {
            let (rel_path, route) = match self.route_for(&rel) {
                Ok(v) => v,
                Err(err) => {
                    let _ = fs::remove_file(&abs);
                    self.undo_lookup(ino);
                    return reply.error(err);
                }
            };
            match route {
                PathRoute::GitProtected => {}
                PathRoute::Bypassed {
                    matched_rule,
                    group_prefix,
                } => {
                    if let Some(ctx) = self.intercept.as_ref()
                        && let Err(err) = ctx.record_bypass_write(
                            group_prefix,
                            req.pid(),
                            req.uid(),
                            None,
                            &matched_rule,
                        )
                    {
                        let _ = fs::remove_file(&abs);
                        self.undo_lookup(ino);
                        return reply.error(err);
                    }
                }
                PathRoute::Tracked => {
                    let after_state = match capture_state_from_path(&abs, None) {
                        Ok(s) => s,
                        Err(e) => {
                            let _ = fs::remove_file(&abs);
                            self.undo_lookup(ino);
                            return reply.error(io_errno(&e));
                        }
                    };
                    if let Some(ctx) = self.intercept.as_ref() {
                        let ident = ctx.resolve_caller(req.pid(), req.uid());
                        let draft = DraftEvent {
                            timestamp_ns: now_timestamp_ns(),
                            actor_id: ident.actor_id,
                            session_id: ident.session_id,
                            tool: ident.tool,
                            trust_level: ident.trust_level,
                            evidence: ident.evidence,
                            op: OpKind::Symlink,
                            branch_id: ctx.shared.branch_id.clone(),
                            rel_path,
                            dst_path: None,
                            inode_id: InodeId(ino),
                            before_state: FileState::default(),
                            after_state,
                            meta: EventMeta {
                                coalesced_count: 1,
                                ..EventMeta::default()
                            },
                        };
                        if let Err(err) = ctx
                            .shared
                            .engine
                            .commit_events(vec![draft.into_workspace_event()])
                        {
                            let _ = fs::remove_file(&abs);
                            self.undo_lookup(ino);
                            return reply.error(err);
                        }
                    }
                }
            }
        }

        reply.entry(&TTL, &metadata_to_attr(ino, &meta), 0);
    }

    fn rename(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        if is_internal_promote_name(&newname.to_string_lossy()) {
            return reply.error(libc::EACCES);
        }
        let (old_rel, old_abs) = or_err!(self.resolve_child(parent, name), reply);
        let (new_rel, new_abs) = or_err!(self.resolve_child(newparent, newname), reply);

        if self.intercept.is_none() {
            let exchange = if flags == 0 {
                or_io!(fs::rename(&old_abs, &new_abs), reply);
                false
            } else {
                let Some(rf) = RenameFlags::from_bits(flags) else {
                    return reply.error(libc::EINVAL);
                };
                if let Err(e) = renameat2(None, &old_abs, None, &new_abs, rf) {
                    return reply.error(e as libc::c_int);
                }
                rf.contains(RenameFlags::RENAME_EXCHANGE)
            };
            self.inodes.rename(&old_rel, &new_rel, exchange);
            return reply.ok();
        }

        let (old_rel_path, old_route) = or_err!(self.route_for(&old_rel), reply);
        let (new_rel_path, new_route) = or_err!(self.route_for(&new_rel), reply);
        let rename_flags = if flags == 0 {
            None
        } else {
            let Some(rf) = RenameFlags::from_bits(flags) else {
                return reply.error(libc::EINVAL);
            };
            if rf.contains(RenameFlags::RENAME_EXCHANGE)
                && matches!(old_route, PathRoute::Tracked)
                    != matches!(new_route, PathRoute::Tracked)
            {
                return reply.error(libc::EXDEV);
            }
            Some(rf)
        };
        let old_ino = self.inodes.rel_to_ino.get(&old_rel).copied().unwrap_or(0);

        let (old_before, new_before) = {
            let shared = &self.intercept.as_ref().expect("intercept checked").shared;
            if matches!(old_route, PathRoute::Tracked) {
                or_err!(
                    shared
                        .engine
                        .flush_path_or_prefix(&shared.branch_id, &old_rel_path),
                    reply
                );
            }
            if matches!(new_route, PathRoute::Tracked) {
                or_err!(
                    shared
                        .engine
                        .flush_path_or_prefix(&shared.branch_id, &new_rel_path),
                    reply
                );
            }
            let ob = if matches!(old_route, PathRoute::Tracked) {
                or_io!(
                    capture_tracked_state(&old_abs, &old_rel_path, shared),
                    reply
                )
            } else {
                FileState::default()
            };
            let nb = if matches!(new_route, PathRoute::Tracked) {
                or_io!(
                    capture_tracked_state(&new_abs, &new_rel_path, shared),
                    reply
                )
            } else {
                FileState::default()
            };
            (ob, nb)
        };

        let exchange = if let Some(rf) = rename_flags {
            if let Err(e) = renameat2(None, &old_abs, None, &new_abs, rf) {
                return reply.error(e as libc::c_int);
            }
            rf.contains(RenameFlags::RENAME_EXCHANGE)
        } else {
            or_io!(fs::rename(&old_abs, &new_abs), reply);
            false
        };

        let overwritten = self.inodes.rename(&old_rel, &new_rel, exchange);
        for ino in overwritten {
            self.mark_unlinked_handles(ino);
        }

        let ts = now_timestamp_ns();

        let mut events_to_commit = Vec::new();
        let mut bypass_ops: Vec<(String, RelPath)> = Vec::new();

        {
            let ctx = self.intercept.as_ref().expect("intercept checked");
            let shared = &ctx.shared;
            let ident = ctx.resolve_caller(req.pid(), req.uid());
            let AttributedIdentity {
                actor_id,
                session_id,
                tool,
                trust_level,
                evidence,
            } = ident;
            match (&old_route, &new_route) {
                (PathRoute::Tracked, PathRoute::Tracked) => {
                    let mut moved_state = if exchange {
                        or_io!(capture_state_from_path(&new_abs, Some(&shared.cas)), reply)
                    } else {
                        or_io!(
                            capture_tracked_state(&new_abs, &new_rel_path, shared),
                            reply
                        )
                    };
                    if moved_state.content_hash.is_none()
                        && moved_state.kind == old_before.kind
                        && moved_state.size == old_before.size
                    {
                        moved_state.content_hash = old_before.content_hash;
                    }
                    let audit_reason = if exchange {
                        Some("rename_exchange".to_string())
                    } else {
                        None
                    };
                    events_to_commit.push(
                        DraftEvent {
                            timestamp_ns: ts,
                            actor_id,
                            session_id,
                            tool,
                            trust_level,
                            evidence,
                            op: OpKind::Rename,
                            branch_id: shared.branch_id.clone(),
                            rel_path: old_rel_path.clone(),
                            dst_path: Some(new_rel_path.clone()),
                            inode_id: InodeId(old_ino),
                            before_state: new_before,
                            after_state: moved_state,
                            meta: EventMeta {
                                coalesced_count: 1,
                                audit_reason,
                                ..EventMeta::default()
                            },
                        }
                        .into_workspace_event(),
                    );
                }
                (PathRoute::Tracked, other) => {
                    let remove_op = if old_before.kind == Some(FileKind::Dir) {
                        OpKind::Rmdir
                    } else {
                        OpKind::Unlink
                    };
                    events_to_commit.push(
                        DraftEvent {
                            timestamp_ns: ts,
                            actor_id: actor_id.clone(),
                            session_id: session_id.clone(),
                            tool: tool.clone(),
                            trust_level,
                            evidence,
                            op: remove_op,
                            branch_id: shared.branch_id.clone(),
                            rel_path: old_rel_path.clone(),
                            dst_path: None,
                            inode_id: InodeId(old_ino),
                            before_state: old_before,
                            after_state: FileState::default(),
                            meta: EventMeta {
                                coalesced_count: 1,
                                ..EventMeta::default()
                            },
                        }
                        .into_workspace_event(),
                    );
                    if let PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } = other
                    {
                        bypass_ops.push((matched_rule.clone(), group_prefix.clone()));
                    }
                }
                (other, PathRoute::Tracked) => {
                    let moved_state = or_io!(
                        capture_tracked_state(&new_abs, &new_rel_path, shared),
                        reply
                    );
                    let is_dir = moved_state.kind == Some(FileKind::Dir);
                    let create_op = match moved_state.kind {
                        Some(FileKind::Dir) => OpKind::Mkdir,
                        Some(FileKind::Symlink) => OpKind::Symlink,
                        _ => OpKind::Create,
                    };
                    let new_ino = self.inodes.rel_to_ino.get(&new_rel).copied().unwrap_or(0);
                    events_to_commit.push(
                        DraftEvent {
                            timestamp_ns: ts,
                            actor_id: actor_id.clone(),
                            session_id: session_id.clone(),
                            tool: tool.clone(),
                            trust_level,
                            evidence,
                            op: create_op,
                            branch_id: shared.branch_id.clone(),
                            rel_path: new_rel_path.clone(),
                            dst_path: None,
                            inode_id: InodeId(new_ino),
                            before_state: new_before,
                            after_state: moved_state,
                            meta: EventMeta {
                                coalesced_count: 1,
                                ..EventMeta::default()
                            },
                        }
                        .into_workspace_event(),
                    );
                    if is_dir {
                        or_err!(
                            collect_moved_dir_children(
                                &self.inodes,
                                shared,
                                &new_rel,
                                &new_abs,
                                ts,
                                &actor_id,
                                &session_id,
                                &tool,
                                trust_level,
                                evidence,
                                &mut events_to_commit,
                                &mut bypass_ops,
                            ),
                            reply
                        );
                    }
                    if let PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } = other
                    {
                        bypass_ops.push((matched_rule.clone(), group_prefix.clone()));
                    }
                }
                (other_a, other_b) => {
                    if let PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } = other_a
                    {
                        bypass_ops.push((matched_rule.clone(), group_prefix.clone()));
                    }
                    if let PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } = other_b
                    {
                        bypass_ops.push((matched_rule.clone(), group_prefix.clone()));
                    }
                }
            }

            if !events_to_commit.is_empty() {
                or_err!(shared.engine.flush_and_commit(events_to_commit), reply);
            }
            for (matched_rule, group_prefix) in bypass_ops {
                or_err!(
                    ctx.record_bypass_write(
                        group_prefix,
                        req.pid(),
                        req.uid(),
                        None,
                        &matched_rule,
                    ),
                    reply
                );
            }
        }

        if (old_rel_path.as_str() == ".epochfsignore" || new_rel_path.as_str() == ".epochfsignore")
            && let Some(ctx) = self.intercept.as_ref()
        {
            ctx.shared.reload_router();
        }

        reply.ok();
    }

    fn link(&mut self, _: &Request<'_>, _: u64, _: u64, _: &OsStr, reply: ReplyEntry) {
        reply.error(libc::ENOSYS);
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let (rel, abs) = or_err!(self.resolve_abs(ino), reply);

        if self.intercept.is_none() {
            let file = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
            let fh = self.alloc_fh();
            self.handles.insert(
                fh,
                OpenHandle {
                    ino,
                    kind: HandleKind::Passthrough { file },
                },
            );
            return reply.opened(fh, 0);
        }

        let (rel_path, route) = or_err!(self.route_for(&rel), reply);
        match route {
            PathRoute::GitProtected => {
                let file = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
                let fh = self.alloc_fh();
                self.handles.insert(
                    fh,
                    OpenHandle {
                        ino,
                        kind: HandleKind::Passthrough { file },
                    },
                );
                reply.opened(fh, 0);
            }
            PathRoute::Bypassed {
                matched_rule,
                group_prefix,
            } => {
                let file = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
                let dirty = (flags & libc::O_TRUNC) != 0;
                let open_identity = self
                    .intercept
                    .as_ref()
                    .expect("intercept checked")
                    .resolve_caller(req.pid(), req.uid());
                let fh = self.alloc_fh();
                self.handles.insert(
                    fh,
                    OpenHandle {
                        ino,
                        kind: HandleKind::Bypassed {
                            file,
                            matched_rule,
                            group_prefix,
                            dirty,
                            owner_pid: req.pid(),
                            writer_pids: Vec::new(),
                            open_identity,
                        },
                    },
                );
                reply.opened(fh, 0);
            }
            PathRoute::Tracked => {
                if let Some(ctx) = self.intercept.as_ref() {
                    or_err!(
                        ctx.on_external_access(&rel_path, req.pid(), req.uid()),
                        reply
                    );
                }
                let acc = flags & libc::O_ACCMODE;
                if acc == libc::O_RDONLY {
                    let file = or_io!(
                        open_with_raw_flags(&abs, libc::O_RDONLY, None, libc::O_NOFOLLOW),
                        reply
                    );
                    let fh = self.alloc_fh();
                    self.handles.insert(
                        fh,
                        OpenHandle {
                            ino,
                            kind: HandleKind::TrackedReadOnly { file },
                        },
                    );
                    reply.opened(fh, fuser::consts::FOPEN_DIRECT_IO);
                } else {
                    let (before_state, open_identity) = {
                        let ctx = self.intercept.as_ref().expect("intercept checked");
                        let before_state =
                            or_io!(capture_tracked_state(&abs, &rel_path, &ctx.shared), reply);
                        let open_identity = ctx.resolve_caller(req.pid(), req.uid());
                        (before_state, open_identity)
                    };
                    let (fh, reply_flags) = or_err!(
                        self.open_tracked_writable(
                            ino,
                            &abs,
                            flags,
                            TrackedOpenMode::Existing,
                            before_state,
                            req.pid(),
                            open_identity,
                        ),
                        reply
                    );
                    reply.opened(fh, reply_flags);
                }
            }
        }
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        if is_internal_promote_name(&name.to_string_lossy()) {
            return reply.error(libc::EACCES);
        }
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        let eff_mode = (mode & !umask) & 0o7777;

        if self.intercept.is_none() {
            let create_flags = flags & !libc::O_TRUNC;
            let (file, meta) = match open_with_raw_flags(
                &abs,
                create_flags,
                Some(eff_mode),
                libc::O_CREAT | libc::O_EXCL,
            ) {
                Ok(f) => {
                    let mut meta = or_io!(f.metadata(), reply);
                    if (meta.mode() & 0o7777) != eff_mode {
                        or_io!(
                            f.set_permissions(fs::Permissions::from_mode(eff_mode)),
                            reply
                        );
                        meta = or_io!(f.metadata(), reply);
                    }
                    (f, meta)
                }
                Err(e)
                    if e.kind() == io::ErrorKind::AlreadyExists && (flags & libc::O_EXCL) == 0 =>
                {
                    let f = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
                    let meta = or_io!(f.metadata(), reply);
                    (f, meta)
                }
                Err(e) => return reply.error(io_errno(&e)),
            };
            let ino = self.inodes.get_or_alloc(rel);
            self.bump_nlookup(ino);
            let fh = self.alloc_fh();
            self.handles.insert(
                fh,
                OpenHandle {
                    ino,
                    kind: HandleKind::Passthrough { file },
                },
            );
            return reply.created(&TTL, &metadata_to_attr(ino, &meta), 0, fh, 0);
        }

        let (rel_path, route) = or_err!(self.route_for(&rel), reply);
        match route {
            PathRoute::GitProtected => {
                let create_flags = flags & !libc::O_TRUNC;
                let (file, meta) = match open_with_raw_flags(
                    &abs,
                    create_flags,
                    Some(eff_mode),
                    libc::O_CREAT | libc::O_EXCL,
                ) {
                    Ok(f) => {
                        let mut meta = or_io!(f.metadata(), reply);
                        if (meta.mode() & 0o7777) != eff_mode {
                            or_io!(
                                f.set_permissions(fs::Permissions::from_mode(eff_mode)),
                                reply
                            );
                            meta = or_io!(f.metadata(), reply);
                        }
                        (f, meta)
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::AlreadyExists
                            && (flags & libc::O_EXCL) == 0 =>
                    {
                        let f = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
                        let meta = or_io!(f.metadata(), reply);
                        (f, meta)
                    }
                    Err(e) => return reply.error(io_errno(&e)),
                };
                let ino = self.inodes.get_or_alloc(rel);
                self.bump_nlookup(ino);
                let fh = self.alloc_fh();
                self.handles.insert(
                    fh,
                    OpenHandle {
                        ino,
                        kind: HandleKind::Passthrough { file },
                    },
                );
                reply.created(&TTL, &metadata_to_attr(ino, &meta), 0, fh, 0);
            }
            PathRoute::Bypassed {
                matched_rule,
                group_prefix,
            } => {
                let create_flags = flags & !libc::O_TRUNC;
                let (file, meta, did_create) = match open_with_raw_flags(
                    &abs,
                    create_flags,
                    Some(eff_mode),
                    libc::O_CREAT | libc::O_EXCL,
                ) {
                    Ok(f) => {
                        let mut meta = or_io!(f.metadata(), reply);
                        if (meta.mode() & 0o7777) != eff_mode {
                            or_io!(
                                f.set_permissions(fs::Permissions::from_mode(eff_mode)),
                                reply
                            );
                            meta = or_io!(f.metadata(), reply);
                        }
                        (f, meta, true)
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::AlreadyExists
                            && (flags & libc::O_EXCL) == 0 =>
                    {
                        let f = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
                        let meta = or_io!(f.metadata(), reply);
                        (f, meta, false)
                    }
                    Err(e) => return reply.error(io_errno(&e)),
                };
                let ino = self.inodes.get_or_alloc(rel);
                self.bump_nlookup(ino);
                let open_identity = self
                    .intercept
                    .as_ref()
                    .expect("intercept checked")
                    .resolve_caller(req.pid(), req.uid());
                let fh = self.alloc_fh();
                if (did_create || (flags & libc::O_TRUNC) != 0)
                    && let Some(ctx) = self.intercept.as_ref()
                    && let Err(err) = ctx.record_bypass_write(
                        group_prefix.clone(),
                        req.pid(),
                        req.uid(),
                        Some(&open_identity),
                        &matched_rule,
                    )
                {
                    drop(file);
                    if did_create {
                        let _ = fs::remove_file(&abs);
                    }
                    self.undo_lookup(ino);
                    return reply.error(err);
                }
                self.handles.insert(
                    fh,
                    OpenHandle {
                        ino,
                        kind: HandleKind::Bypassed {
                            file,
                            matched_rule,
                            group_prefix,
                            dirty: false,
                            owner_pid: req.pid(),
                            writer_pids: Vec::new(),
                            open_identity,
                        },
                    },
                );
                reply.created(&TTL, &metadata_to_attr(ino, &meta), 0, fh, 0);
            }
            PathRoute::Tracked => {
                let create_flags = flags & !libc::O_TRUNC;
                match open_with_raw_flags(
                    &abs,
                    create_flags,
                    Some(eff_mode),
                    libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
                ) {
                    Ok(f) => {
                        let mut meta = match f.metadata() {
                            Ok(m) => m,
                            Err(e) => {
                                drop(f);
                                let _ = fs::remove_file(&abs);
                                return reply.error(io_errno(&e));
                            }
                        };
                        if (meta.mode() & 0o7777) != eff_mode {
                            if let Err(e) = f.set_permissions(fs::Permissions::from_mode(eff_mode))
                            {
                                drop(f);
                                let _ = fs::remove_file(&abs);
                                return reply.error(io_errno(&e));
                            }
                            meta = match f.metadata() {
                                Ok(m) => m,
                                Err(e) => {
                                    drop(f);
                                    let _ = fs::remove_file(&abs);
                                    return reply.error(io_errno(&e));
                                }
                            };
                        }
                        drop(f);
                        let ino = self.inodes.get_or_alloc(rel);
                        self.bump_nlookup(ino);
                        let created_mode = meta.mode() & 0o7777;
                        let (empty_outcome, open_identity) = {
                            let ctx = self.intercept.as_ref().expect("intercept checked");
                            let o = match ctx.shared.cas.put_bytes(b"") {
                                Ok(o) => o,
                                Err(_) => {
                                    let _ = fs::remove_file(&abs);
                                    self.undo_lookup(ino);
                                    return reply.error(libc::EIO);
                                }
                            };
                            let ident = ctx.resolve_caller(req.pid(), req.uid());
                            (o, ident)
                        };
                        let created_state = FileState {
                            exists: true,
                            kind: Some(FileKind::File),
                            size: 0,
                            mode: created_mode,
                            content_hash: Some(empty_outcome.hash),
                        };
                        let (fh, reply_flags) = match self.open_tracked_writable(
                            ino,
                            &abs,
                            create_flags,
                            TrackedOpenMode::CreatedEmpty,
                            created_state.clone(),
                            req.pid(),
                            open_identity.clone(),
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                let _ = fs::remove_file(&abs);
                                self.undo_lookup(ino);
                                return reply.error(err);
                            }
                        };
                        {
                            let shared =
                                &self.intercept.as_ref().expect("intercept checked").shared;
                            let create_draft = DraftEvent {
                                timestamp_ns: now_timestamp_ns(),
                                actor_id: open_identity.actor_id,
                                session_id: open_identity.session_id,
                                tool: open_identity.tool,
                                trust_level: open_identity.trust_level,
                                evidence: open_identity.evidence,
                                op: OpKind::Create,
                                branch_id: shared.branch_id.clone(),
                                rel_path,
                                dst_path: None,
                                inode_id: InodeId(ino),
                                before_state: FileState::default(),
                                after_state: created_state,
                                meta: EventMeta {
                                    coalesced_count: 1,
                                    ..EventMeta::default()
                                },
                            };
                            if let Err(err) = shared.engine.submit_write(create_draft) {
                                if let Some(h) = self.handles.remove(&fh)
                                    && let HandleKind::TrackedWritable {
                                        staged: Some(st), ..
                                    } = h.kind
                                {
                                    let _ = fs::remove_file(st.path());
                                }
                                let _ = fs::remove_file(&abs);
                                self.undo_lookup(ino);
                                return reply.error(err);
                            }
                        }
                        if let Some(handle) = self.handles.get_mut(&fh)
                            && let HandleKind::TrackedWritable {
                                create_count_pending,
                                ..
                            } = &mut handle.kind
                        {
                            *create_count_pending = true;
                        }
                        reply.created(&TTL, &metadata_to_attr(ino, &meta), 0, fh, reply_flags);
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::AlreadyExists
                            && (flags & libc::O_EXCL) == 0 =>
                    {
                        if let Some(ctx) = self.intercept.as_ref() {
                            or_err!(
                                ctx.on_external_access(&rel_path, req.pid(), req.uid()),
                                reply
                            );
                        }
                        let ino = self.inodes.get_or_alloc(rel);
                        self.bump_nlookup(ino);
                        let acc = flags & libc::O_ACCMODE;
                        if acc == libc::O_RDONLY {
                            let file = or_io!(
                                open_with_raw_flags(&abs, libc::O_RDONLY, None, libc::O_NOFOLLOW),
                                reply
                            );
                            let meta = or_io!(file.metadata(), reply);
                            let fh = self.alloc_fh();
                            self.handles.insert(
                                fh,
                                OpenHandle {
                                    ino,
                                    kind: HandleKind::TrackedReadOnly { file },
                                },
                            );
                            reply.created(
                                &TTL,
                                &metadata_to_attr(ino, &meta),
                                0,
                                fh,
                                fuser::consts::FOPEN_DIRECT_IO,
                            );
                        } else {
                            let (before_state, open_identity) = {
                                let ctx = self.intercept.as_ref().expect("intercept checked");
                                let before_state = or_io!(
                                    capture_tracked_state(&abs, &rel_path, &ctx.shared),
                                    reply
                                );
                                let open_identity = ctx.resolve_caller(req.pid(), req.uid());
                                (before_state, open_identity)
                            };
                            let (fh, reply_flags) = or_err!(
                                self.open_tracked_writable(
                                    ino,
                                    &abs,
                                    flags,
                                    TrackedOpenMode::Existing,
                                    before_state,
                                    req.pid(),
                                    open_identity,
                                ),
                                reply
                            );
                            let attr = match self.stat_ino_or_fh(ino, Some(fh)) {
                                Ok(attr) => attr,
                                Err(err) => {
                                    self.handles.remove(&fh);
                                    self.undo_lookup(ino);
                                    return reply.error(err);
                                }
                            };
                            reply.created(&TTL, &attr, 0, fh, reply_flags);
                        }
                    }
                    Err(e) => reply.error(io_errno(&e)),
                }
            }
        }
    }

    fn read(
        &mut self,
        _: &Request<'_>,
        _: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        let Some(handle) = self.handles.get(&fh) else {
            return reply.error(libc::EBADF);
        };
        match &handle.kind {
            HandleKind::TrackedWritable {
                staged: Some(st), ..
            } => {
                let data = or_io!(st.read_at(offset as u64, size), reply);
                reply.data(&data);
            }
            HandleKind::TrackedWritable {
                lower_file: Some(file),
                ..
            }
            | HandleKind::Passthrough { file }
            | HandleKind::Bypassed { file, .. }
            | HandleKind::TrackedReadOnly { file } => {
                let mut buf = vec![0u8; size as usize];
                let mut total = 0usize;
                while total < buf.len() {
                    match file.read_at(&mut buf[total..], offset as u64 + total as u64) {
                        Ok(0) => break,
                        Ok(n) => total += n,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return reply.error(io_errno(&e)),
                    }
                }
                reply.data(&buf[..total]);
            }
            HandleKind::TrackedWritable {
                staged: None,
                lower_file: None,
                ..
            } => reply.error(libc::EBADF),
        }
    }

    fn write(
        &mut self,
        req: &Request<'_>,
        _: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyWrite,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        let Some(handle) = self.handles.get_mut(&fh) else {
            return reply.error(libc::EBADF);
        };
        match &mut handle.kind {
            HandleKind::Passthrough { file } => {
                let mut written = 0usize;
                while written < data.len() {
                    match file.write_at(&data[written..], offset as u64 + written as u64) {
                        Ok(0) => return reply.error(libc::EIO),
                        Ok(n) => written += n,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return reply.error(io_errno(&e)),
                    }
                }
                reply.written(written as u32);
            }
            HandleKind::Bypassed {
                file,
                dirty,
                writer_pids,
                ..
            } => {
                let mut written = 0usize;
                while written < data.len() {
                    match file.write_at(&data[written..], offset as u64 + written as u64) {
                        Ok(0) => return reply.error(libc::EIO),
                        Ok(n) => written += n,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return reply.error(io_errno(&e)),
                    }
                }
                record_writer_pid(writer_pids, req.pid());
                *dirty = true;
                reply.written(written as u32);
            }
            HandleKind::TrackedReadOnly { .. } => reply.error(libc::EBADF),
            HandleKind::TrackedWritable {
                lower_file,
                staged,
                append_mode,
                dirty,
                write_ops,
                pending_mode,
                pending_atime,
                pending_mtime,
                writer_pids,
                ..
            } => {
                let Some(ctx) = self.intercept.as_ref() else {
                    return reply.error(libc::EIO);
                };
                let shared = &ctx.shared;
                if staged.is_none() {
                    let mut st = if let Some(lf) = lower_file.as_ref() {
                        or_io!(
                            shared.staging.materialize_from_file(fh, lf, *append_mode),
                            reply
                        )
                    } else {
                        or_io!(
                            shared.staging.create_empty(fh, *append_mode, *pending_mode),
                            reply
                        )
                    };
                    or_io!(
                        apply_pending_times(st.file(), *pending_atime, *pending_mtime),
                        reply
                    );
                    st.set_mode(*pending_mode);
                    *staged = Some(st);
                }
                let st = staged.as_mut().expect("staged initialized above");
                let written = or_io!(st.write_at(offset as u64, data), reply);
                record_writer_pid(writer_pids, req.pid());
                *dirty = true;
                *write_ops = write_ops.saturating_add(1);
                if written > 0 {
                    *pending_mtime = None;
                }
                reply.written(written as u32);
            }
        }
    }

    fn flush(&mut self, req: &Request<'_>, _: u64, fh: u64, _: u64, reply: ReplyEmpty) {
        let Some(handle) = self.handles.get(&fh) else {
            return reply.error(libc::EBADF);
        };
        if handle.kind.should_flush(req.pid()) {
            or_err!(self.seal_handle(req, fh, false), reply);
        }
        reply.ok();
    }

    fn release(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let seal_res = self.seal_handle(req, fh, false);
        if let Some(handle) = self.handles.remove(&fh) {
            self.maybe_evict_inode(handle.ino);
        }
        or_err!(seal_res, reply);
        reply.ok();
    }

    fn fsync(&mut self, req: &Request<'_>, _: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        if self.intercept.is_some() {
            or_err!(self.seal_handle(req, fh, true), reply);
            return reply.ok();
        }
        let Some(handle) = self.handles.get(&fh) else {
            return reply.error(libc::EBADF);
        };
        let Some(file) = handle.raw_lower_file() else {
            return reply.error(libc::EBADF);
        };
        or_io!(
            if datasync {
                file.sync_data()
            } else {
                file.sync_all()
            },
            reply
        );
        reply.ok();
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        let entries = or_err!(self.read_dir_entries(ino), reply);
        let fh = self.alloc_fh();
        self.dir_handles.insert(fh, entries);
        reply.opened(fh, 0);
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: fuser::ReplyDirectory,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        let fallback;
        let entries = if let Some(cached) = self.dir_handles.get(&fh) {
            cached
        } else {
            fallback = or_err!(self.read_dir_entries(ino), reply);
            &fallback
        };
        for (idx, entry) in entries.iter().enumerate().skip(offset as usize) {
            if reply.add(entry.ino, (idx + 1) as i64, entry.kind, &entry.name) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(&mut self, _: &Request<'_>, _: u64, fh: u64, _: i32, reply: ReplyEmpty) {
        self.dir_handles.remove(&fh);
        reply.ok();
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match statvfs(&self.lower_dir) {
            Ok(st) => reply.statfs(
                st.blocks(),
                st.blocks_free(),
                st.blocks_available(),
                st.files(),
                st.files_free(),
                st.block_size() as u32,
                st.name_max() as u32,
                st.fragment_size() as u32,
            ),
            Err(e) => reply.error(e as libc::c_int),
        }
    }

    fn access(&mut self, _req: &Request<'_>, _ino: u64, _mask: i32, reply: ReplyEmpty) {
        reply.ok();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_errno_maps_expected_kinds() {
        assert_eq!(
            io_errno(&io::Error::from_raw_os_error(libc::ENOTEMPTY)),
            libc::ENOTEMPTY
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::InvalidInput, "bad")),
            libc::EINVAL
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::AlreadyExists, "dup")),
            libc::EEXIST
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::NotFound, "miss")),
            libc::ENOENT
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::PermissionDenied, "perm")),
            libc::EACCES
        );
        assert_eq!(io_errno(&io::Error::other("other")), libc::EIO);
    }

    #[test]
    fn readdir_does_not_insert_inodes_and_hides_internal_promote_files() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.txt"), b"a").unwrap();
        fs::write(dir.path().join("b.txt"), b"b").unwrap();
        fs::write(dir.path().join(".epochfs-promote.123.1"), b"tmp").unwrap();

        let mut fs_impl = EpochFuseFs::new(dir.path().to_path_buf());
        let entries = fs_impl.read_dir_entries(FUSE_ROOT_ID).unwrap();
        assert_eq!(entries.len(), 4);
        assert!(!entries.iter().any(|e| e.name == ".epochfs-promote.123.1"));
        assert_eq!(fs_impl.inodes.ino_to_rel.len(), 1);
        assert_eq!(fs_impl.inodes.rel_to_ino.len(), 1);

        let ino_a = fs_impl.inodes.get_or_alloc(PathBuf::from("a.txt"));
        fs_impl.bump_nlookup(ino_a);
        let fh_a = fs_impl.alloc_fh();
        let file_a =
            open_with_raw_flags(&dir.path().join("a.txt"), libc::O_RDONLY, None, 0).unwrap();
        fs_impl.handles.insert(
            fh_a,
            OpenHandle {
                ino: ino_a,
                kind: HandleKind::Passthrough { file: file_a },
            },
        );

        // Decrement nlookup to 0 while open handle remains -> must stay until handle released.
        fs_impl.nlookup.remove(&ino_a);
        fs_impl.maybe_evict_inode(ino_a);
        assert!(fs_impl.inodes.ino_to_rel.contains_key(&ino_a));

        fs_impl.handles.remove(&fh_a);
        fs_impl.maybe_evict_inode(ino_a);
        assert!(!fs_impl.inodes.ino_to_rel.contains_key(&ino_a));
        assert!(!fs_impl.inodes.rel_to_ino.contains_key(Path::new("a.txt")));
    }

    #[test]
    fn getattr_falls_back_to_open_handle_when_unlinked() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("gone.txt");
        fs::write(&path, b"payload").unwrap();

        let mut fs_impl = EpochFuseFs::new(dir.path().to_path_buf());
        let ino = fs_impl.inodes.get_or_alloc(PathBuf::from("gone.txt"));
        let fh = fs_impl.alloc_fh();
        let file = open_with_raw_flags(&path, libc::O_RDONLY, None, 0).unwrap();
        fs_impl.handles.insert(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file },
            },
        );

        fs::remove_file(&path).unwrap();
        fs_impl.inodes.remove_path(Path::new("gone.txt"));

        let attr = fs_impl.stat_ino_or_fh(ino, None).unwrap();
        assert_eq!(attr.size, 7);
    }

    #[test]
    fn set_non_symlink_permissions_rejects_symlinks_with_eopnotsupp() {
        let dir = tempfile::TempDir::new().unwrap();
        let target = dir.path().join("external.txt");
        fs::write(&target, b"keep").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();

        let link = dir.path().join("link.txt");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let err = set_non_symlink_permissions(&link, 0o777).expect_err("symlink chmod must fail");
        assert_eq!(err.raw_os_error(), Some(libc::EOPNOTSUPP));
        assert_eq!(fs::symlink_metadata(&target).unwrap().mode() & 0o777, 0o600);
    }

    #[test]
    fn find_open_handle_id_prefers_tracked_writable_for_unlinked_inode() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = epochfs_core::cas::CasStore::open(&state_dir, Default::default()).unwrap();
        let mut fs_impl = EpochFuseFs::with_interception(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
        )
        .unwrap();

        let file_path = lower_dir.join("ephemeral.txt");
        fs::write(&file_path, b"hello").unwrap();
        let ino = fs_impl.inodes.get_or_alloc(PathBuf::from("ephemeral.txt"));

        let ro_fh = fs_impl.alloc_fh();
        let ro_file = open_with_raw_flags(&file_path, libc::O_RDONLY, None, 0).unwrap();
        fs_impl.handles.insert(
            ro_fh,
            OpenHandle {
                ino,
                kind: HandleKind::TrackedReadOnly { file: ro_file },
            },
        );

        let before = capture_state_from_path(&file_path, None).unwrap();
        let open_id = fs_impl
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(std::process::id(), 1000);
        let (wr_fh, _) = fs_impl
            .open_tracked_writable(
                ino,
                &file_path,
                libc::O_RDWR,
                TrackedOpenMode::Existing,
                before,
                std::process::id(),
                open_id,
            )
            .unwrap();

        fs::remove_file(&file_path).unwrap();
        fs_impl.inodes.remove_path(Path::new("ephemeral.txt"));
        fs_impl.mark_unlinked_handles(ino);

        assert_eq!(fs_impl.find_open_handle_id(ino), Some(wr_fh));
    }

    #[test]
    fn engine_state_poison_blocks_subsequent_writes() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let (journal, _) = Journal::open(&state_dir).unwrap();
        let engine = EngineState::new(journal, Duration::from_millis(50));
        assert!(!engine.has_error());

        {
            let mut guard = engine.inner.lock().unwrap();
            guard.last_error = Some("simulated journal failure".to_string());
        }
        assert!(engine.has_error());
        assert_eq!(engine.flush_and_commit(Vec::new()), Err(libc::EIO));
    }

    #[test]
    fn stat_handle_reflects_staged_pending_times() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = epochfs_core::cas::CasStore::open(&state_dir, Default::default()).unwrap();
        let mut fs_impl = EpochFuseFs::with_interception(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
        )
        .unwrap();

        let file_path = lower_dir.join("timed.txt");
        fs::write(&file_path, b"v1").unwrap();
        let ino = fs_impl.inodes.get_or_alloc(PathBuf::from("timed.txt"));
        let before = capture_state_from_path(&file_path, None).unwrap();
        let open_id = fs_impl
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(std::process::id(), 1000);
        let (fh, _) = fs_impl
            .open_tracked_writable(
                ino,
                &file_path,
                libc::O_RDWR,
                TrackedOpenMode::Existing,
                before,
                std::process::id(),
                open_id,
            )
            .unwrap();

        let ts = TimeSpec::new(1_700_000_999, 0);
        {
            let shared = &fs_impl.intercept.as_ref().unwrap().shared;
            let h = fs_impl.handles.get_mut(&fh).unwrap();
            if let HandleKind::TrackedWritable {
                lower_file,
                staged,
                dirty,
                pending_mtime,
                ..
            } = &mut h.kind
            {
                let mut st = shared
                    .staging
                    .materialize_from_file(fh, lower_file.as_ref().unwrap(), false)
                    .unwrap();
                st.write_at(0, b"v2").unwrap();
                *dirty = true;
                *pending_mtime = Some(ts);
                apply_pending_times(st.file(), None, *pending_mtime).unwrap();
                *staged = Some(st);
            }
        }

        let attr = fs_impl.stat_ino_or_fh(ino, Some(fh)).unwrap();
        assert_eq!(attr.mtime, UNIX_EPOCH + Duration::from_secs(1_700_000_999));
    }

    struct MockViewProbe;

    impl AttributionProbe for MockViewProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            if view_id == "fail-probe" {
                return Err(EpochError::Platform("simulated probe failure".into()));
            }
            if pid == 0 {
                return Ok(AttributedIdentity {
                    actor_id: ActorId::new("user:local"),
                    session_id: SessionId::new("local"),
                    tool: ToolContext {
                        tool_name: "kernel".into(),
                        pid: 0,
                        ppid: 0,
                        exe_basename: "kernel".into(),
                    },
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::UntrackedUid,
                });
            }
            match view_id {
                "agy-s1" | "agy-s2" => Ok(AttributedIdentity {
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new(view_id),
                    tool: ToolContext {
                        tool_name: "language_server".into(),
                        pid,
                        ppid: 1,
                        exe_basename: "language_server".into(),
                    },
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::MountView,
                }),
                _ => Ok(AttributedIdentity {
                    actor_id: ActorId::new("user:local"),
                    session_id: SessionId::new("local"),
                    tool: ToolContext {
                        tool_name: "bash".into(),
                        pid,
                        ppid: 1,
                        exe_basename: "bash".into(),
                    },
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::UntrackedUid,
                }),
            }
        }
    }

    #[test]
    fn pid_zero_triggers_open_handle_fallback_and_probe_error_falls_back_safely() {
        use epochfs_core::version::HistoryFilter;
        use epochfs_core::wal_meta::MetaDb;

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(lower_dir.join("target")).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();

        // Verify probe error fallback returns safe L1 UntrackedUid identity.
        let err_fallback = shared.resolve_caller("fail-probe", 777, 1000);
        assert_eq!(err_fallback.actor_id.as_str(), "user:local");
        assert_eq!(err_fallback.session_id.as_str(), "local");
        assert_eq!(err_fallback.tool.tool_name, "unknown");
        assert_eq!(err_fallback.trust_level, TrustLevel::L1);
        assert_eq!(err_fallback.evidence, EvidenceSource::UntrackedUid);

        let mut fs_view = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1");

        // 1. TrackedWritable handle opened by pid=4242, sealed with caller_pid=0 (e.g. mmap writeback).
        let tracked_path = lower_dir.join("mmap_doc.rs");
        fs::write(&tracked_path, b"v0\n").unwrap();
        let ino = fs_view.inodes.get_or_alloc(PathBuf::from("mmap_doc.rs"));
        let before = capture_tracked_state(
            &tracked_path,
            &RelPath::new("mmap_doc.rs").unwrap(),
            &shared,
        )
        .unwrap();
        let open_id = fs_view
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(4242, 1000);
        assert_eq!(open_id.trust_level, TrustLevel::L3);
        assert_eq!(open_id.evidence, EvidenceSource::MountView);

        let (fh, _) = fs_view
            .open_tracked_writable(
                ino,
                &tracked_path,
                libc::O_RDWR,
                TrackedOpenMode::Existing,
                before,
                4242,
                open_id.clone(),
            )
            .unwrap();
        {
            let h = fs_view.handles.get_mut(&fh).unwrap();
            if let HandleKind::TrackedWritable {
                lower_file,
                staged,
                dirty,
                write_ops,
                ..
            } = &mut h.kind
            {
                let mut st = shared
                    .staging
                    .materialize_from_file(fh, lower_file.as_ref().unwrap(), false)
                    .unwrap();
                st.write_at(0, b"mmap-updated\n").unwrap();
                *staged = Some(st);
                *dirty = true;
                *write_ops = 1;
            }
        }
        fs_view.seal_handle_caller(0, 1000, fh, true).unwrap();

        // 2. Bypassed handle opened by pid=4242, sealed with caller_pid=0.
        let bypass_abs = lower_dir.join("target/app.o");
        fs::write(&bypass_abs, b"elf").unwrap();
        let bypass_ino = fs_view.inodes.get_or_alloc(PathBuf::from("target/app.o"));
        let bypass_file = open_with_raw_flags(&bypass_abs, libc::O_RDWR, None, 0).unwrap();
        let bypass_fh = fs_view.alloc_fh();
        fs_view.handles.insert(
            bypass_fh,
            OpenHandle {
                ino: bypass_ino,
                kind: HandleKind::Bypassed {
                    file: bypass_file,
                    matched_rule: "**/target/**".to_string(),
                    group_prefix: RelPath::new("target").unwrap(),
                    dirty: true,
                    owner_pid: 4242,
                    writer_pids: vec![0],
                    open_identity: open_id,
                },
            },
        );
        fs_view
            .seal_handle_caller(0, 1000, bypass_fh, true)
            .unwrap();

        drop(fs_view);
        shared.shutdown();

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert_eq!(events.len(), 2);

        let write_ev = events
            .iter()
            .find(|e| e.op == OpKind::Write)
            .expect("tracked write event");
        assert_eq!(write_ev.actor_id.as_str(), "agent:antigravity");
        assert_eq!(write_ev.session_id.as_str(), "agy-s1");
        assert_eq!(write_ev.tool.pid, 4242);
        assert_eq!(write_ev.trust_level, TrustLevel::L3);
        assert_eq!(write_ev.evidence, EvidenceSource::OpenHandle);

        let bypass_ev = events
            .iter()
            .find(|e| e.op == OpKind::BypassWrite)
            .expect("bypass write event");
        assert_eq!(bypass_ev.actor_id.as_str(), "agent:antigravity");
        assert_eq!(bypass_ev.session_id.as_str(), "agy-s1");
        assert_eq!(bypass_ev.trust_level, TrustLevel::L3);
        assert_eq!(bypass_ev.evidence, EvidenceSource::OpenHandle);
    }

    #[test]
    fn shared_runtime_dual_mounts_concurrent_writes_and_shared_router_reload() {
        use epochfs_core::cas::CasConfig;
        use epochfs_core::version::HistoryFilter;
        use epochfs_core::wal_meta::MetaDb;
        use std::io::Write as _;
        use std::process::Command;

        let fuse_ok = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_ok()
            && Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            eprintln!("skipping dual-mount test: FUSE unavailable");
            return;
        }

        let root = tempfile::TempDir::new().unwrap();
        let lower = root.path().join("lower");
        let mnt_a = root.path().join("mnt_a");
        let mnt_b = root.path().join("mnt_b");
        let state_dir = root.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt_a).unwrap();
        fs::create_dir_all(&mnt_b).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();

        let shared = SharedInterceptRuntime::new(
            lower.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id,
                coalesce_window: Duration::from_millis(80),
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();

        let sess_a = fuser::spawn_mount2(
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1"),
            &mnt_a,
            &mount_options("dual-ws"),
        )
        .unwrap();
        let sess_b = fuser::spawn_mount2(
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2"),
            &mnt_b,
            &mount_options("dual-ws"),
        )
        .unwrap();

        // Hold open writable handles simultaneously across both views to verify global fh uniqueness.
        let mut f_a = File::create(mnt_a.join("from_a.txt")).unwrap();
        let mut f_b = File::create(mnt_b.join("from_b.txt")).unwrap();
        f_a.write_all(b"payload-from-view-a").unwrap();
        f_b.write_all(b"payload-from-view-b").unwrap();
        drop(f_a);
        drop(f_b);

        // Concurrent multi-file writes from the same process PID across both mount views.
        let mnt_a_bg = mnt_a.clone();
        let mnt_b_bg = mnt_b.clone();
        let ta = thread::spawn(move || {
            for i in 0..5 {
                fs::write(mnt_a_bg.join(format!("a_{i}.txt")), format!("a-{i}")).unwrap();
            }
        });
        let tb = thread::spawn(move || {
            for i in 0..5 {
                fs::write(mnt_b_bg.join(format!("b_{i}.txt")), format!("b-{i}")).unwrap();
            }
        });
        ta.join().unwrap();
        tb.join().unwrap();

        // Update .epochfsignore via mnt_a and immediately verify mnt_b sees the reloaded bypass rule!
        fs::write(mnt_a.join(".epochfsignore"), b"custom_out/**\n").unwrap();
        fs::create_dir_all(mnt_b.join("custom_out")).unwrap();
        fs::write(mnt_b.join("custom_out/artifact.bin"), b"ignored-bytes").unwrap();

        // Unmount secondary view B first while view A remains live and writing.
        sess_b.join();
        fs::write(mnt_a.join("after_b_unmount.txt"), b"still-alive").unwrap();

        sess_a.join();
        shared.shutdown();

        assert_eq!(
            fs::read(lower.join("from_a.txt")).unwrap(),
            b"payload-from-view-a"
        );
        assert_eq!(
            fs::read(lower.join("from_b.txt")).unwrap(),
            b"payload-from-view-b"
        );
        assert_eq!(
            fs::read(lower.join("after_b_unmount.txt")).unwrap(),
            b"still-alive"
        );

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 100,
                ..HistoryFilter::default()
            })
            .unwrap();

        let ev_a = events
            .iter()
            .find(|e| e.rel_path.as_str() == "from_a.txt")
            .unwrap();
        assert_eq!(ev_a.actor_id.as_str(), "agent:antigravity");
        assert_eq!(ev_a.session_id.as_str(), "agy-s1");
        assert_eq!(ev_a.trust_level, TrustLevel::L3);
        assert_eq!(ev_a.evidence, EvidenceSource::MountView);

        let ev_b = events
            .iter()
            .find(|e| e.rel_path.as_str() == "from_b.txt")
            .unwrap();
        assert_eq!(ev_b.actor_id.as_str(), "agent:antigravity");
        assert_eq!(ev_b.session_id.as_str(), "agy-s2");
        assert_eq!(ev_b.trust_level, TrustLevel::L3);
        assert_eq!(ev_b.evidence, EvidenceSource::MountView);

        // custom_out/artifact.bin must have been bypassed via shared router reload (recorded as BypassWrite on custom_out).
        assert!(
            !events
                .iter()
                .any(|e| e.rel_path.as_str() == "custom_out/artifact.bin"),
            "custom_out/artifact.bin should be bypassed after .epochfsignore reload"
        );
        assert!(
            events
                .iter()
                .any(|e| e.op == OpKind::BypassWrite && e.session_id.as_str() == "agy-s2"),
            "expected BypassWrite attributed to agy-s2"
        );
    }
}
