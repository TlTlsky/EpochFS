//! Platform-independent VFS write interception runtime, backing I/O adapter, handle table,
//! and intercepted VFS operation state machine (§4.2, §4.4.1, §5.1.1, §5.2, §5.3).

pub mod backing;
pub mod handles;
pub mod ops;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::attribution::{resolve_with_probe, resolve_with_probe_and_handle};
use crate::cas::CasStore;
use crate::coalesce::{DraftEvent, PathRoute, PathRouter};
use crate::model::{BranchId, RelPath, Result as CoreResult, WorkspaceEvent};
use crate::platform::{AttributedIdentity, AttributionProbe, BackingIo};
use crate::runtime::{EngineState, SharedInodeTable};
use crate::staging::StagingManager;
use crate::wal_meta::Journal;

pub use backing::{
    LocalBackingIo, VfsAttr, VfsEntryKind, VfsErrno, capture_state_from_path,
    capture_tracked_state, errno, io_errno, map_vfs_entry_kind, metadata_to_vfs_attr, open_flags,
    open_with_raw_flags, set_non_symlink_permissions,
};
pub use handles::{
    DirEntryInfo, HandleKind, OpenHandle, SetattrSpec, TrackedOpenMode, ViewSessionCore,
};

pub(crate) fn now_timestamp_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}

/// Configuration for write-intercepted EpochFS VFS sessions.
#[derive(Debug, Clone)]
pub struct InterceptConfig {
    pub state_dir: PathBuf,
    pub branch_id: BranchId,
    pub coalesce_window: Duration,
}

/// Shared multi-view interception runtime hosting shared logical inodes, CAS, staging, router,
/// WAL/SQLite engine, [`BackingIo`], and [`AttributionProbe`] (§4.2, §5.2.1).
pub struct SharedInterceptRuntime {
    pub inodes: Arc<SharedInodeTable>,
    pub(crate) branch_id: BranchId,
    pub(crate) lower_dir: PathBuf,
    pub(crate) cas: CasStore,
    pub(crate) staging: Arc<StagingManager>,
    router: RwLock<PathRouter>,
    pub(crate) engine: Arc<EngineState>,
    pub(crate) probe: Arc<dyn AttributionProbe>,
    pub(crate) backing: Arc<dyn BackingIo>,
    flusher: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for SharedInterceptRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedInterceptRuntime")
            .field("branch_id", &self.branch_id)
            .field("lower_dir", &self.lower_dir)
            .field("inodes", &self.inodes)
            .field("staging", &self.staging)
            .finish_non_exhaustive()
    }
}

impl SharedInterceptRuntime {
    /// Creates a shared multi-view interception runtime backed by [`LocalBackingIo`] and starts
    /// its background coalescer flusher.
    pub fn new(
        lower_dir: PathBuf,
        journal: Journal,
        cas: CasStore,
        cfg: InterceptConfig,
        probe: Arc<dyn AttributionProbe>,
    ) -> CoreResult<Arc<Self>> {
        Self::with_backing(
            lower_dir,
            journal,
            cas,
            cfg,
            probe,
            Arc::new(LocalBackingIo),
        )
    }

    /// Creates a shared multi-view interception runtime with an explicit [`BackingIo`] adapter.
    pub fn with_backing(
        lower_dir: PathBuf,
        journal: Journal,
        cas: CasStore,
        cfg: InterceptConfig,
        probe: Arc<dyn AttributionProbe>,
        backing: Arc<dyn BackingIo>,
    ) -> CoreResult<Arc<Self>> {
        let staging = Arc::new(StagingManager::open(&cfg.state_dir)?);
        let router = RwLock::new(PathRouter::load(&lower_dir)?);
        let (engine, flusher) = EngineState::spawn(journal, cfg.coalesce_window)?;

        Ok(Arc::new(Self {
            inodes: Arc::new(SharedInodeTable::new()),
            branch_id: cfg.branch_id,
            lower_dir,
            cas,
            staging,
            router,
            engine,
            probe,
            backing,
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

    /// Returns the content-addressed object store.
    #[must_use]
    pub fn cas(&self) -> &CasStore {
        &self.cas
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

    /// Returns the shared [`BackingIo`] implementation.
    #[must_use]
    pub fn backing(&self) -> &Arc<dyn BackingIo> {
        &self.backing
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

    /// Commits finalized workspace events to the journal, mapping storage errors to `EIO`.
    pub fn commit_events_errno(
        &self,
        events: Vec<WorkspaceEvent>,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine.commit_events(events).map_err(|_| errno::EIO)
    }

    /// Submits a write draft to the coalescer, mapping storage errors to `EIO`.
    pub fn submit_write_errno(&self, draft: DraftEvent) -> std::result::Result<(), VfsErrno> {
        self.engine.submit_write(draft).map_err(|_| errno::EIO)
    }

    /// Submits a write draft to the coalescer with `absorb_create_unit`, mapping errors to `EIO`.
    pub fn submit_write_with_create_flag_errno(
        &self,
        draft: DraftEvent,
        absorb_create_unit: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .submit_write_with_create_flag(draft, absorb_create_unit)
            .map_err(|_| errno::EIO)
    }

    /// Flushes any buffered coalescer drafts touching `prefix`, mapping errors to `EIO`.
    pub fn flush_path_or_prefix_errno(
        &self,
        prefix: &RelPath,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .flush_path_or_prefix(&self.branch_id, prefix)
            .map_err(|_| errno::EIO)
    }

    /// Idempotently stops the background coalescer flusher and commits all buffered events to WAL/SQLite.
    pub fn shutdown(&self) {
        let handle = {
            let mut flusher_guard = self.flusher.lock().unwrap_or_else(|e| e.into_inner());
            flusher_guard.take()
        };
        self.engine.shutdown(handle);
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
    /// Resolves caller attribution against this view without open-handle context.
    #[must_use]
    pub fn resolve_caller(&self, pid: u32, uid: u32) -> AttributedIdentity {
        self.shared.resolve_caller(&self.view_id, pid, uid)
    }

    /// Resolves caller attribution combining live probing with optional `open_identity` fallback/tool backfill.
    #[must_use]
    pub fn resolve_with_handle(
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

    /// Records a bypassed write summary event under `group_prefix` for `matched_rule`.
    pub fn record_bypass_write(
        &self,
        group_prefix: RelPath,
        caller_pid: u32,
        caller_uid: u32,
        open_identity: Option<&AttributedIdentity>,
        matched_rule: &str,
    ) -> std::result::Result<(), VfsErrno> {
        let ident = self.resolve_with_handle(caller_pid, caller_uid, open_identity);
        self.shared
            .engine
            .record_bypass_event(
                self.shared.branch_id.clone(),
                group_prefix,
                ident,
                now_timestamp_ns(),
                matched_rule,
            )
            .map_err(|_| errno::EIO)
    }

    /// Flushes a pending coalesced write on `rel_path` if accessed by a different actor/session.
    pub fn on_external_access(
        &self,
        rel_path: &RelPath,
        caller_pid: u32,
        caller_uid: u32,
    ) -> std::result::Result<(), VfsErrno> {
        if !self
            .shared
            .engine
            .has_pending_write(&self.shared.branch_id, rel_path)
        {
            return Ok(());
        }
        let ident = self.resolve_caller(caller_pid, caller_uid);
        self.shared
            .engine
            .on_external_access(
                &self.shared.branch_id,
                rel_path,
                &ident.actor_id,
                &ident.session_id,
            )
            .map_err(|_| errno::EIO)
    }

    /// Flushes a pending coalesced write on `rel_path` using an already-resolved caller `ident`.
    pub fn on_external_access_with_identity(
        &self,
        rel_path: &RelPath,
        ident: &AttributedIdentity,
    ) -> std::result::Result<(), VfsErrno> {
        if !self
            .shared
            .engine
            .has_pending_write(&self.shared.branch_id, rel_path)
        {
            return Ok(());
        }
        self.shared
            .engine
            .on_external_access(
                &self.shared.branch_id,
                rel_path,
                &ident.actor_id,
                &ident.session_id,
            )
            .map_err(|_| errno::EIO)
    }
}
