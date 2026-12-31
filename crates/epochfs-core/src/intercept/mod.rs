//! Platform-independent VFS write interception runtime, backing I/O adapter, handle table,
//! and intercepted VFS operation state machine.

pub mod backing;
pub mod handles;
pub mod ops;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::attribution::{resolve_with_probe, resolve_with_probe_and_handle};
use crate::cas::CasStore;
use crate::coalesce::{DraftEvent, PathRoute, PathRouter};
use crate::concurrency::{
    ConcurrencyManager, commit_prepared_conflict_resolve, prepare_conflict_resolve,
};
use crate::git_bridge::{GitHeadTracker, build_git_transition_event, is_linked_worktree_dot_git};
use crate::merge::commit::{CommitOutcome, PreparedMerge, commit_merge};
use crate::model::{
    ActorId, BranchId, CheckpointRecord, ConflictKeepStrategy, ConflictMode, ConflictResolveReport,
    ConflictStatusFilter, ContentHash, EpochError, InFlightHandleInfo, OpKind, RelPath,
    RestoreReport, Result as CoreResult, SessionId, TreeItemSnapshot, WorkspaceEvent,
};
use crate::platform::{
    AttributedIdentity, AttributionProbe, BackingIo, CacheInvalidationOp, KernelCacheInvalidator,
};
use crate::runtime::{EngineState, ROOT_INODE_ID, SharedInodeTable};
use crate::staging::{DeferredCasBlob, StagingManager};
use crate::version::{
    CheckpointOptions, HistoryFilterExt, RestoreOptions, create_checkpoint_with_journal,
    restore_with_journal_checked,
};
use crate::wal_meta::Journal;
use backing::commit_errno;

pub(crate) use crate::fsutil::{now_unix_ms, now_unix_ns};
pub use backing::{
    CacheTier, LocalBackingIo, VfsAttr, VfsEntryKind, VfsErrno, capture_state_from_path,
    capture_tracked_state, errno, io_errno, map_vfs_entry_kind, metadata_to_vfs_attr, open_flags,
    open_with_raw_flags, set_non_symlink_permissions,
};
pub use handles::{
    ActiveHandleEntry, ActiveHandleRegistry, DirEntryInfo, HandleKind, HandleTable, OpenHandle,
    SetattrSpec, TrackedOpenMode, TrackedWritableState, ViewSessionCore, WriterPids,
};

/// Configuration for write-intercepted EpochFS VFS sessions.
#[derive(Debug, Clone)]
pub struct InterceptConfig {
    pub state_dir: PathBuf,
    pub branch_id: BranchId,
    pub coalesce_window: Duration,
}

#[derive(Debug, Clone)]
pub(crate) struct GitPassthroughHandle {
    pub(crate) dirty: bool,
    pub(crate) poll_worktree_on_release: bool,
    pub(crate) virtual_bytes: Option<Arc<[u8]>>,
    pub(crate) open_identity: AttributedIdentity,
}

/// Shared multi-view interception runtime hosting shared logical inodes, CAS, staging, router,
/// WAL/SQLite engine, [`BackingIo`], and [`AttributionProbe`].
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
    pub(crate) active_handles: ActiveHandleRegistry,
    pub(crate) session_inode_locks: handles::SessionInodeLocks,
    pub(crate) sealing_paths: handles::SealingPaths,
    pub(crate) concurrency: Arc<ConcurrencyManager>,
    pub(crate) tracked_hash_cache: backing::TrackedHashCache,
    has_conflict_dirs: AtomicBool,
    conflict_dirs: RwLock<HashSet<PathBuf>>,
    git_tracker: Mutex<GitHeadTracker>,
    git_passthrough_handles: Mutex<HashMap<u64, GitPassthroughHandle>>,
    linked_worktree_mode: AtomicBool,
    virtual_git_handle_count: AtomicUsize,
    last_worktree_git_identity: Mutex<Option<AttributedIdentity>>,
    restore_barrier: RwLock<()>,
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
        let staging = Arc::new(StagingManager::open_for_branch(
            &cfg.state_dir,
            &cfg.branch_id,
        )?);
        let router = RwLock::new(PathRouter::load(&lower_dir)?);
        let linked_worktree = is_linked_worktree_dot_git(&lower_dir);
        let git_tracker = Mutex::new(GitHeadTracker::new(&lower_dir));
        let initial_conflict_dirs: HashSet<PathBuf> = journal
            .db()
            .list_conflicts(Some(&cfg.branch_id), ConflictStatusFilter::Open, None)
            .unwrap_or_default()
            .into_iter()
            .flat_map(|rec| {
                let mut dirs = vec![parent_rel_dir(&rec.rel_path)];
                if let Some(sc) = rec.sidecar_path.as_ref() {
                    dirs.push(parent_rel_dir(sc));
                }
                dirs
            })
            .collect();
        let has_conflict_dirs = AtomicBool::new(!initial_conflict_dirs.is_empty());
        let (engine, flusher) =
            EngineState::spawn_with_cas(journal, cas.clone(), cfg.coalesce_window)?;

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
            active_handles: ActiveHandleRegistry::new(),
            session_inode_locks: handles::SessionInodeLocks::new(),
            sealing_paths: handles::SealingPaths::default(),
            concurrency: Arc::new(ConcurrencyManager::default()),
            tracked_hash_cache: backing::TrackedHashCache::default(),
            has_conflict_dirs,
            conflict_dirs: RwLock::new(initial_conflict_dirs),
            git_tracker,
            git_passthrough_handles: Mutex::new(HashMap::new()),
            linked_worktree_mode: AtomicBool::new(linked_worktree),
            virtual_git_handle_count: AtomicUsize::new(0),
            last_worktree_git_identity: Mutex::new(None),
            restore_barrier: RwLock::new(()),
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

    /// Returns the registered [`KernelCacheInvalidator`] callback handle.
    #[must_use]
    pub fn cache_invalidator(&self) -> Arc<dyn KernelCacheInvalidator> {
        self.engine.cache_invalidator()
    }

    /// Registers a [`KernelCacheInvalidator`] callback handle invoked after VFS/control mutations
    /// release all internal locks.
    pub fn set_cache_invalidator(&self, invalidator: Arc<dyn KernelCacheInvalidator>) {
        self.engine.set_cache_invalidator(invalidator);
    }

    /// Synchronously drains [`crate::runtime::PendingReadSetBuffer`] into `meta.db`.
    pub fn flush_pending_readsets_sync(&self) -> CoreResult<()> {
        if !self.is_linked_worktree_mode() {
            let _ = self.refresh_linked_worktree_mode();
        }
        self.poll_linked_worktree_git_change(None)?;
        self.engine.flush_pending_readsets_sync()
    }

    /// Returns `true` if any internal `ConcurrencyManager`, `Journal`, `SharedInodeTable`,
    /// `SessionInodeLocks`, or `restore_barrier` lock is currently held by the caller.
    #[must_use]
    pub fn any_core_lock_held(&self) -> bool {
        self.concurrency.active_lock_keys_count() > 0
            || self.engine.is_journal_held_by_current_thread()
            || !self.inodes.is_unlocked()
            || self.session_inode_locks.active_keys_count() > 0
            || self.restore_barrier.try_write().is_err()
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

    /// Configures rule-based bypass routing across all views sharing this runtime.
    pub fn set_bypass_enabled(&self, enabled: bool) -> CoreResult<()> {
        let mut guard = self.router.write().unwrap_or_else(|e| e.into_inner());
        guard.set_bypass_enabled(&self.lower_dir, enabled)
    }

    /// Returns `true` when rule-based bypass routing is enabled.
    #[must_use]
    pub fn bypass_enabled(&self) -> bool {
        let guard = self.router.read().unwrap_or_else(|e| e.into_inner());
        guard.bypass_enabled()
    }

    /// Returns the shared registry of open `TrackedWritable` handles across all views.
    #[must_use]
    pub fn active_handles(&self) -> &ActiveHandleRegistry {
        &self.active_handles
    }

    /// Returns the shared [`ConcurrencyManager`].
    #[must_use]
    pub fn concurrency(&self) -> &Arc<ConcurrencyManager> {
        &self.concurrency
    }

    /// Returns the active write-write [`ConflictMode`] (`Sidecar` by default or `Reject`).
    #[must_use]
    pub fn conflict_mode(&self) -> ConflictMode {
        self.concurrency.conflict_mode()
    }

    /// Configures the active write-write [`ConflictMode`].
    pub fn set_conflict_mode(&self, mode: ConflictMode) {
        self.concurrency.set_conflict_mode(mode);
    }

    /// Acquires the shared read side of `restore_barrier` for mutating VFS operations.
    ///
    /// Must not be taken twice by one thread: a restore that starts waiting in between would block
    /// the second time for good.
    pub fn read_restore_barrier(&self) -> RestoreReadGuard<'_> {
        #[cfg(debug_assertions)]
        let _nested = NestedReadCheck::enter(self as *const Self as usize);
        let guard = self
            .restore_barrier
            .read()
            .unwrap_or_else(|e| e.into_inner());
        RestoreReadGuard {
            _guard: guard,
            #[cfg(debug_assertions)]
            _nested,
        }
    }

    /// Acquires the exclusive write side of `restore_barrier`, pausing concurrent mutating VFS ops.
    pub fn write_restore_barrier(&self) -> RwLockWriteGuard<'_, ()> {
        self.restore_barrier
            .write()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Drains and commits all buffered write-coalescer events into the WAL/SQLite journal.
    pub fn flush_coalescer(&self) -> CoreResult<()> {
        if !self.is_linked_worktree_mode() {
            let _ = self.refresh_linked_worktree_mode();
        }
        self.poll_linked_worktree_git_change(None)?;
        self.engine.flush_all()
    }

    /// Immediately solidifies any buffered deferred CAS write (and commits its WAL/SQLite event)
    /// on `rel_path` for this runtime's branch.
    pub fn solidify_deferred_for_path(&self, rel_path: &RelPath) -> CoreResult<bool> {
        self.engine
            .solidify_deferred_for_path(&self.branch_id, rel_path)
    }

    pub(crate) fn open_cas_or_solidify(
        &self,
        rel_path: Option<&RelPath>,
        hash: &ContentHash,
    ) -> CoreResult<std::fs::File> {
        match self.cas.open_object(hash) {
            Ok(f) => Ok(f),
            Err(EpochError::NotFound(_)) => {
                if let Some(rp) = rel_path {
                    let _ = self.solidify_deferred_for_path(rp)?;
                } else {
                    self.flush_coalescer()?;
                }
                self.cas.open_object(hash)
            }
            Err(err) => Err(err),
        }
    }

    /// Captures a snapshot of currently active, non-detached `TrackedWritable` handles across all
    /// views, resolving each handle's `ino` to its live workspace-relative path.
    #[must_use]
    pub fn snapshot_in_flight_handles(&self) -> Vec<InFlightHandleInfo> {
        let mut handles: Vec<InFlightHandleInfo> = self
            .active_handles
            .snapshot()
            .into_iter()
            .filter(|entry| !entry.detached.load(Ordering::Acquire))
            .filter_map(|entry| {
                let rel = self.inodes.get_live_rel(entry.ino)?;
                let rel_path = handles::path_to_relpath(&rel).ok()?;
                Some(InFlightHandleInfo {
                    pid: entry.owner_pid,
                    actor_id: entry.open_identity.actor_id,
                    session_id: entry.open_identity.session_id,
                    rel_path,
                    dirty: entry.dirty.load(Ordering::Acquire),
                })
            })
            .collect();
        handles.sort_by(|a, b| a.rel_path.cmp(&b.rel_path).then(a.pid.cmp(&b.pid)));
        handles
    }

    /// Returns active, non-detached `TrackedWritable` handles overlapping `target_paths`
    /// (or all active handles when `target_paths` is empty).
    #[must_use]
    pub fn overlapping_in_flight_handles(
        &self,
        target_paths: &[RelPath],
    ) -> Vec<InFlightHandleInfo> {
        self.snapshot_in_flight_handles()
            .into_iter()
            .filter(|h| rel_path_overlaps_targets(&h.rel_path, target_paths))
            .collect()
    }

    /// Marks all active `TrackedWritable` handles overlapping `target_paths` (or all when empty)
    /// as `detached` so subsequent writes/flushes fail with `ESTALE`, returning the count newly detached.
    pub fn detach_overlapping_handles(&self, target_paths: &[RelPath]) -> usize {
        let mut detached_count = 0usize;
        for entry in self.active_handles.snapshot() {
            if entry.detached.load(Ordering::Acquire) {
                continue;
            }
            let Some(rel) = self.inodes.get_live_rel(entry.ino) else {
                continue;
            };
            let Ok(rel_path) = handles::path_to_relpath(&rel) else {
                continue;
            };
            if rel_path_overlaps_targets(&rel_path, target_paths)
                && !entry.detached.swap(true, Ordering::AcqRel)
            {
                detached_count += 1;
            }
        }
        detached_count
    }

    /// Checks for active `TrackedWritable` handles overlapping `target_paths` (or all when empty).
    ///
    /// When `force == false` and any overlapping handle is active, returns `Err(EpochError::Conflict)`
    /// without detaching any handles. When `force == true`, atomically detaches all overlapping
    /// handles and returns the count detached.
    pub fn check_or_detach_handles_for_restore(
        &self,
        target_paths: &[RelPath],
        force: bool,
    ) -> CoreResult<usize> {
        let overlapping = self.overlapping_in_flight_handles(target_paths);
        if overlapping.is_empty() {
            return Ok(0);
        }
        if !force {
            return Err(EpochError::Conflict(format_blocking_handles(&overlapping)));
        }
        Ok(self.detach_overlapping_handles(target_paths))
    }

    /// Removes unlinked or type-changed paths (and any subtrees under them) from `self.inodes`
    /// so subsequent lookups allocate fresh logical inodes matching the restored backing tree.
    pub fn remove_inodes_for_paths(&self, paths: &[RelPath]) {
        for rel_path in paths {
            if !rel_path.is_root() {
                self.inodes
                    .remove_path_or_subtree(Path::new(rel_path.as_str()));
            }
        }
    }

    /// Acquires `restore_barrier.write()`, flushes buffered coalescer writes, snapshots active
    /// in-flight `TrackedWritable` handles, and commits an [`OpKind::Checkpoint`] event.
    pub fn create_checkpoint_live(
        &self,
        name: &str,
        note: Option<String>,
        actor: Option<(ActorId, SessionId)>,
    ) -> CoreResult<CheckpointRecord> {
        let _barrier = self.write_restore_barrier();
        self.flush_pending_readsets_sync()?;
        let in_flight_handles = self.snapshot_in_flight_handles();
        let (actor_id, session_id) = match actor {
            Some((a, s)) => (Some(a), Some(s)),
            None => (None, None),
        };
        let opts = CheckpointOptions {
            name: name.to_string(),
            note,
            in_flight_handles,
            actor_id,
            session_id,
            ..Default::default()
        };
        self.engine.with_journal_mut(true, |journal| {
            create_checkpoint_with_journal(journal, &self.branch_id, &opts)
        })
    }

    /// Acquires `restore_barrier.write()`, validates/detaches overlapping `TrackedWritable` handles,
    /// flushes the coalescer, restores `lower_dir` to `opts.rev`, clears stale `self.inodes`
    /// entries for deleted or type-changed paths, and reloads `.epochfsignore`.
    pub fn restore_live(&self, opts: RestoreOptions) -> CoreResult<RestoreReport> {
        self.restore_live_checked(opts, None)
    }

    /// Validate a confirmed preview only after draining writes under the exclusive barrier.
    pub fn restore_live_checked(
        &self,
        opts: RestoreOptions,
        expected_preview: Option<&str>,
    ) -> CoreResult<RestoreReport> {
        let (report, entries_to_inval, inos_to_inval) = {
            let _barrier = self.write_restore_barrier();
            let overlapping = self.overlapping_in_flight_handles(&opts.paths);
            if !overlapping.is_empty() && !opts.force {
                return Err(EpochError::Conflict(format_blocking_handles(&overlapping)));
            }
            if !self.is_linked_worktree_mode() {
                let _ = self.refresh_linked_worktree_mode();
            }
            self.poll_linked_worktree_git_change(None)?;

            let router = self
                .router
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let (mut report, invalidated_paths, all_delta_paths) =
                self.engine.with_journal_mut(true, |journal| {
                    let report = restore_with_journal_checked(
                        journal,
                        &self.lower_dir,
                        &self.branch_id,
                        &self.cas,
                        &router,
                        &opts,
                        expected_preview,
                    )?;
                    let events = journal.db().query_history_ext(&HistoryFilterExt {
                        branch: Some(self.branch_id.as_str().to_string()),
                        op: Some(OpKind::Restore),
                        since_seq: Some(report.audit_seq),
                        until_seq: Some(report.audit_seq),
                        limit: 1,
                        ..Default::default()
                    })?;
                    let (invalidated, all_deltas) = events
                        .first()
                        .and_then(|ev| ev.meta.restore.as_ref())
                        .map(|rm| {
                            let inv = rm
                                .deltas
                                .iter()
                                .filter(|d| {
                                    d.after.is_none()
                                        || d.before
                                            .as_ref()
                                            .zip(d.after.as_ref())
                                            .is_some_and(|(b, a)| b.kind != a.kind)
                                })
                                .map(|d| d.rel_path.clone())
                                .collect::<Vec<_>>();
                            let all = rm
                                .deltas
                                .iter()
                                .map(|d| d.rel_path.clone())
                                .collect::<Vec<_>>();
                            (inv, all)
                        })
                        .unwrap_or_default();
                    Ok((report, invalidated, all_deltas))
                })?;

            if opts.force {
                report.detached_handles = self.detach_overlapping_handles(&opts.paths);
            }
            self.concurrency
                .clear_tombstones_for_paths(&self.branch_id, &opts.paths);
            let (entries_to_inval, inos_to_inval) =
                collect_control_plane_invalidation_targets(&self.inodes, &all_delta_paths);
            self.remove_inodes_for_paths(&invalidated_paths);
            self.tracked_hash_cache.clear();
            self.refresh_conflict_dirs();
            self.reload_router();
            (report, entries_to_inval, inos_to_inval)
        };
        dispatch_control_plane_invalidations(
            self.cache_invalidator().as_ref(),
            &entries_to_inval,
            &inos_to_inval,
        );
        Ok(report)
    }

    /// Commits everything that is buffered, and returns the files that are open with changes that no
    /// event records yet.
    pub fn settle_for_merge(&self) -> CoreResult<Vec<RelPath>> {
        let _barrier = self.write_restore_barrier();
        self.flush_coalescer()?;
        self.flush_pending_readsets_sync()?;
        let mut unsaved: Vec<RelPath> = self
            .snapshot_in_flight_handles()
            .into_iter()
            .filter(|h| h.dirty)
            .map(|h| h.rel_path)
            .collect();
        unsaved.dedup();
        Ok(unsaved)
    }

    /// Commits a merge into this branch while all views are kept from writing.
    pub fn merge_live(&self, merge: &PreparedMerge) -> CoreResult<CommitOutcome> {
        if merge.target != self.branch_id {
            return Err(EpochError::InvalidArgument(format!(
                "this merge is for branch '{}', not '{}'",
                merge.target, self.branch_id
            )));
        }
        let state_dir = self
            .cas
            .cas_dir()
            .parent()
            .ok_or_else(|| EpochError::Storage("object store has no state directory".into()))?;
        let paths = merge.paths();
        let (outcome, entries_to_inval, inos_to_inval) = {
            let _barrier = self.write_restore_barrier();
            let overlapping = if paths.is_empty() {
                Vec::new()
            } else {
                self.overlapping_in_flight_handles(&paths)
            };
            if !overlapping.is_empty() {
                return Ok(CommitOutcome::Refused {
                    reason: format!(
                        "files to be changed are open for writing: {}",
                        list_handles(&overlapping)
                    ),
                });
            }
            if !self.is_linked_worktree_mode() {
                let _ = self.refresh_linked_worktree_mode();
            }
            self.poll_linked_worktree_git_change(None)?;
            let router = self
                .router
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let outcome = self.engine.with_journal_mut(true, |journal| {
                commit_merge(
                    journal,
                    state_dir,
                    &self.lower_dir,
                    &self.cas,
                    &router,
                    merge,
                )
            })?;
            if !matches!(outcome, CommitOutcome::Committed { .. }) || paths.is_empty() {
                return Ok(outcome);
            }
            self.concurrency
                .clear_tombstones_for_paths(&self.branch_id, &paths);
            let (entries_to_inval, inos_to_inval) =
                collect_control_plane_invalidation_targets(&self.inodes, &paths);
            let replaced: Vec<RelPath> = merge
                .meta
                .deltas
                .iter()
                .filter(|d| {
                    let kind = |i: &Option<TreeItemSnapshot>| i.as_ref().map(|i| i.kind);
                    d.after.is_none() || (d.before.is_some() && kind(&d.before) != kind(&d.after))
                })
                .map(|d| d.rel_path.clone())
                .collect();
            self.remove_inodes_for_paths(&replaced);
            self.tracked_hash_cache.clear();
            self.refresh_conflict_dirs();
            self.reload_router();
            (outcome, entries_to_inval, inos_to_inval)
        };
        dispatch_control_plane_invalidations(
            self.cache_invalidator().as_ref(),
            &entries_to_inval,
            &inos_to_inval,
        );
        Ok(outcome)
    }

    /// Acquires `restore_barrier.write()`, flushes buffered coalescer writes, validates or detaches
    /// overlapping active handles according to `force`, resolves an open conflict on `self.branch_id`,
    /// and prunes invalidated sidecar/deleted path inodes.
    pub fn resolve_conflict_live(
        &self,
        conflict_selector: &str,
        strategy: ConflictKeepStrategy,
        force: bool,
        actor: Option<(ActorId, SessionId)>,
    ) -> CoreResult<ConflictResolveReport> {
        self.resolve_conflict_live_checked(conflict_selector, strategy, force, actor, None)
    }

    /// Check both the file and its sidecar before preparing any change, even for forced requests.
    pub fn resolve_conflict_live_checked(
        &self,
        conflict_selector: &str,
        strategy: ConflictKeepStrategy,
        force: bool,
        actor: Option<(ActorId, SessionId)>,
        expected_preview: Option<&str>,
    ) -> CoreResult<ConflictResolveReport> {
        let (report, entries_to_inval, inos_to_inval) = {
            let _barrier = self.write_restore_barrier();
            let (mut report, kind_changed) = self.engine.with_journal_preflight_then_commit(
                true,
                |db| {
                    let rec = db.read_consistently(|db| {
                        let rec =
                            db.get_conflict_by_id_or_seq(&self.branch_id, conflict_selector)?;
                        if let Some(expected) = expected_preview {
                            use crate::version::preview::{PREVIEW_STALE, conflict_preview};
                            let stale = || EpochError::Conflict(PREVIEW_STALE.into());
                            let open = rec
                                .as_ref()
                                .filter(|r| r.status == "Open")
                                .ok_or_else(stale)?;
                            if conflict_preview(db, &self.lower_dir, open)?.token != expected {
                                return Err(stale());
                            }
                        }
                        Ok(rec)
                    })?;
                    if !force
                        && let Some(ref rec) = rec
                        && rec.status == "Open"
                    {
                        let overlapping =
                            self.overlapping_in_flight_handles(std::slice::from_ref(&rec.rel_path));
                        if !overlapping.is_empty() {
                            return Err(EpochError::Conflict(format_blocking_handles(
                                &overlapping,
                            )));
                        }
                    }
                    prepare_conflict_resolve(
                        db,
                        &self.lower_dir,
                        &self.branch_id,
                        &self.cas,
                        conflict_selector,
                        strategy,
                        actor,
                    )
                },
                |journal, prepared| {
                    commit_prepared_conflict_resolve(journal, &self.lower_dir, prepared)
                },
            )?;
            if force {
                report.detached_handles =
                    self.detach_overlapping_handles(std::slice::from_ref(&report.rel_path));
            }
            self.concurrency.clear_tombstones_for_paths(
                &self.branch_id,
                std::slice::from_ref(&report.rel_path),
            );
            let mut affected_paths = vec![report.rel_path.clone()];
            if let Some(ref sidecar) = report.removed_sidecar {
                affected_paths.push(sidecar.clone());
            }
            let (entries_to_inval, inos_to_inval) =
                collect_control_plane_invalidation_targets(&self.inodes, &affected_paths);

            let mut invalidated = Vec::new();
            if report.deleted_target || kind_changed {
                invalidated.push(report.rel_path.clone());
            }
            if let Some(ref sidecar) = report.removed_sidecar {
                invalidated.push(sidecar.clone());
            }
            if !invalidated.is_empty() {
                self.remove_inodes_for_paths(&invalidated);
            }
            self.tracked_hash_cache.clear();
            self.refresh_conflict_dirs();
            (report, entries_to_inval, inos_to_inval)
        };
        dispatch_control_plane_invalidations(
            self.cache_invalidator().as_ref(),
            &entries_to_inval,
            &inos_to_inval,
        );
        Ok(report)
    }

    pub(crate) fn record_conflict_dir(&self, rel_path: &RelPath) {
        let dir = parent_rel_dir(rel_path);
        self.conflict_dirs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(dir);
        self.has_conflict_dirs.store(true, Ordering::Release);
    }

    pub(crate) fn refresh_conflict_dirs(&self) {
        let dirs: HashSet<PathBuf> = self
            .engine
            .with_journal_mut(false, |j| {
                j.db()
                    .list_conflicts(Some(&self.branch_id), ConflictStatusFilter::Open, None)
            })
            .unwrap_or_default()
            .into_iter()
            .flat_map(|rec| {
                let mut out = vec![parent_rel_dir(&rec.rel_path)];
                if let Some(sc) = rec.sidecar_path.as_ref() {
                    out.push(parent_rel_dir(sc));
                }
                out
            })
            .collect();
        let non_empty = !dirs.is_empty();
        *self
            .conflict_dirs
            .write()
            .unwrap_or_else(|e| e.into_inner()) = dirs;
        self.has_conflict_dirs.store(non_empty, Ordering::Release);
    }

    pub(crate) fn has_open_conflict_in_dir(&self, rel: &Path) -> bool {
        if !self.has_conflict_dirs.load(Ordering::Acquire) {
            return false;
        }
        let guard = self.conflict_dirs.read().unwrap_or_else(|e| e.into_inner());
        guard.contains(rel) || rel.parent().is_some_and(|parent| guard.contains(parent))
    }

    /// Resolves caller attribution for `(view_id, pid, uid)`, falling back safely on probe errors.
    #[must_use]
    pub fn resolve_caller(&self, view_id: &str, pid: u32, uid: u32) -> AttributedIdentity {
        resolve_with_probe(self.probe.as_ref(), view_id, pid, uid)
    }

    /// Commits finalized workspace events to the journal, mapping errors with `commit_errno`.
    pub fn commit_events_errno(
        &self,
        events: Vec<WorkspaceEvent>,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .commit_events(events)
            .map_err(|e| commit_errno(&e))
    }

    /// Submits a write draft to the coalescer, mapping errors with `commit_errno`.
    pub fn submit_write_errno(&self, draft: DraftEvent) -> std::result::Result<(), VfsErrno> {
        self.engine
            .submit_write(draft)
            .map_err(|e| commit_errno(&e))
    }

    /// Submits an [`OpKind::Unlink`] draft (buffering same-session ephemeral `Create..Unlink` bursts
    /// when `allow_ephemeral_buffer` is true, otherwise flushing & committing synchronously).
    pub fn submit_unlink_errno(
        &self,
        draft: DraftEvent,
        allow_ephemeral_buffer: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .submit_unlink(draft, allow_ephemeral_buffer)
            .map_err(|e| commit_errno(&e))
    }

    /// Submits a write draft to the coalescer with `absorb_create_unit`, mapping errors with `commit_errno`.
    pub fn submit_write_with_create_flag_errno(
        &self,
        draft: DraftEvent,
        absorb_create_unit: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .submit_write_with_create_flag(draft, absorb_create_unit)
            .map_err(|e| commit_errno(&e))
    }

    /// Submits a write draft carrying an optional [`DeferredCasBlob`] snapshot to the coalescer.
    pub fn submit_write_deferred_errno(
        &self,
        draft: DraftEvent,
        deferred_cas: Option<DeferredCasBlob>,
        absorb_create_unit: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .submit_write_deferred(draft, deferred_cas, absorb_create_unit)
            .map_err(|e| commit_errno(&e))
    }

    /// Flushes any buffered coalescer drafts touching `prefix`, mapping errors with `commit_errno`.
    pub fn flush_path_or_prefix_errno(
        &self,
        prefix: &RelPath,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .flush_path_or_prefix(&self.branch_id, prefix)
            .map_err(|e| commit_errno(&e))
    }

    /// Flushes any buffered coalescer drafts touching `prefix` and commits `events` in a single
    /// group commit batch, mapping errors with `commit_errno`.
    pub fn flush_prefix_and_commit_errno(
        &self,
        prefix: &RelPath,
        events: Vec<WorkspaceEvent>,
    ) -> std::result::Result<(), VfsErrno> {
        self.engine
            .flush_prefix_and_commit(&self.branch_id, prefix, events)
            .map_err(|e| commit_errno(&e))
    }

    #[must_use]
    pub(crate) fn is_linked_worktree_mode(&self) -> bool {
        self.linked_worktree_mode.load(Ordering::Acquire)
    }

    pub(crate) fn set_linked_worktree_mode(&self, enabled: bool) {
        self.linked_worktree_mode.store(enabled, Ordering::Release);
    }

    pub(crate) fn refresh_linked_worktree_mode(&self) -> bool {
        let is_wt = is_linked_worktree_dot_git(&self.lower_dir);
        self.linked_worktree_mode.store(is_wt, Ordering::Release);
        is_wt
    }

    pub(crate) fn record_worktree_git_accessor(&self, ident: AttributedIdentity) {
        *self
            .last_worktree_git_identity
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(ident);
    }

    /// Probes external Git metadata when `lower_dir/.git` is a linked-worktree pointer file,
    /// emitting [`OpKind::GitTransition`] only when a milestone transition has completed.
    pub(crate) fn poll_linked_worktree_git_change(
        &self,
        fallback_ident: Option<AttributedIdentity>,
    ) -> CoreResult<()> {
        self.poll_linked_worktree_git_change_inner(|| fallback_ident)
    }

    pub(crate) fn poll_linked_worktree_git_change_with(
        &self,
        fallback_fn: impl FnOnce() -> AttributedIdentity,
    ) -> std::result::Result<(), VfsErrno> {
        self.poll_linked_worktree_git_change_inner(|| Some(fallback_fn()))
            .map_err(|e| commit_errno(&e))
    }

    fn poll_linked_worktree_git_change_inner(
        &self,
        fallback_fn: impl FnOnce() -> Option<AttributedIdentity>,
    ) -> CoreResult<()> {
        if !self.is_linked_worktree_mode() {
            return Ok(());
        }
        let mut guard = self.git_tracker.lock().unwrap_or_else(|e| e.into_inner());
        let Some(transition) = guard.check_transition(false) else {
            return Ok(());
        };
        let ident = self.resolve_worktree_git_identity_with(fallback_fn);
        let after = transition.after.clone();
        let ev =
            build_git_transition_event(self.branch_id.clone(), ident, now_unix_ns(), &transition);
        self.engine.record_git_transition_event(ev)?;
        guard.mark_committed(after);
        Ok(())
    }

    fn resolve_worktree_git_identity_with(
        &self,
        fallback_fn: impl FnOnce() -> Option<AttributedIdentity>,
    ) -> AttributedIdentity {
        if let Some(saved) = self
            .last_worktree_git_identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            return saved;
        }
        if let Some(fb) = fallback_fn() {
            return fb;
        }
        #[cfg(unix)]
        // SAFETY: `geteuid()` has no preconditions and is thread-safe on POSIX.
        let uid = unsafe { libc::geteuid() };
        #[cfg(not(unix))]
        let uid = 0;
        self.resolve_caller("primary", 0, uid)
    }

    pub(crate) fn poll_linked_worktree_git_change_errno(
        &self,
        fallback_ident: Option<AttributedIdentity>,
    ) -> std::result::Result<(), VfsErrno> {
        self.poll_linked_worktree_git_change(fallback_ident)
            .map_err(|e| commit_errno(&e))
    }

    pub(crate) fn register_git_passthrough(
        &self,
        fh: u64,
        dirty: bool,
        open_identity: AttributedIdentity,
    ) {
        self.register_git_passthrough_full(
            fh,
            dirty,
            self.is_linked_worktree_mode(),
            None,
            open_identity,
        );
    }

    pub(crate) fn register_git_passthrough_full(
        &self,
        fh: u64,
        dirty: bool,
        poll_worktree_on_release: bool,
        virtual_bytes: Option<Arc<[u8]>>,
        open_identity: AttributedIdentity,
    ) {
        let has_virtual = virtual_bytes.is_some();
        let mut guard = self
            .git_passthrough_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = guard.insert(
            fh,
            GitPassthroughHandle {
                dirty,
                poll_worktree_on_release,
                virtual_bytes,
                open_identity,
            },
        );
        if let Some(old) = prev
            && old.virtual_bytes.is_some()
        {
            self.virtual_git_handle_count.fetch_sub(1, Ordering::AcqRel);
        }
        if has_virtual {
            self.virtual_git_handle_count.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[must_use]
    pub(crate) fn virtual_git_passthrough_bytes(&self, fh: u64) -> Option<Arc<[u8]>> {
        if self.virtual_git_handle_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let guard = self
            .git_passthrough_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.get(&fh).and_then(|entry| entry.virtual_bytes.clone())
    }

    #[must_use]
    pub(crate) fn virtual_git_passthrough_len(&self, fh: u64) -> Option<u64> {
        self.virtual_git_passthrough_bytes(fh)
            .map(|b| b.len() as u64)
    }

    pub(crate) fn mark_git_passthrough_dirty(&self, fh: u64) {
        let mut guard = self
            .git_passthrough_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.get_mut(&fh) {
            entry.dirty = true;
        }
    }

    pub(crate) fn take_dirty_git_passthrough(&self, fh: u64) -> Option<AttributedIdentity> {
        let mut guard = self
            .git_passthrough_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.get_mut(&fh)?;
        if entry.dirty {
            entry.dirty = false;
            Some(entry.open_identity.clone())
        } else {
            None
        }
    }

    pub(crate) fn unregister_git_passthrough(&self, fh: u64) -> Option<GitPassthroughHandle> {
        let mut guard = self
            .git_passthrough_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let removed = guard.remove(&fh);
        if let Some(ref entry) = removed
            && entry.virtual_bytes.is_some()
        {
            self.virtual_git_handle_count.fetch_sub(1, Ordering::AcqRel);
        }
        removed
    }

    /// Checks `lower_dir/.git` under the shared tracker lock and emits an
    /// [`OpKind::GitTransition`] event if `HEAD` changed outside an active rebase.
    pub fn observe_git_change(
        &self,
        ident: AttributedIdentity,
        is_rebase_dir_removal: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let mut guard = self.git_tracker.lock().unwrap_or_else(|e| e.into_inner());
        let Some(transition) = guard.check_transition(is_rebase_dir_removal) else {
            return Ok(());
        };
        let after = transition.after.clone();
        let ev =
            build_git_transition_event(self.branch_id.clone(), ident, now_unix_ns(), &transition);
        self.engine
            .record_git_transition_event(ev)
            .map_err(|e| commit_errno(&e))?;
        guard.mark_committed(after);
        Ok(())
    }

    /// Idempotently stops the background coalescer flusher and commits all buffered events to WAL/SQLite.
    pub fn shutdown(&self) {
        let _ = self.poll_linked_worktree_git_change(None);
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
        let ident = match open_identity {
            Some(open_id)
                if caller_pid != 0
                    && open_id.tool.tool_name != "unknown"
                    && caller_pid == open_id.tool.pid =>
            {
                open_id.clone()
            }
            _ => self.resolve_with_handle(caller_pid, caller_uid, open_identity),
        };
        self.shared
            .engine
            .record_bypass_event(
                self.shared.branch_id.clone(),
                group_prefix,
                ident,
                now_unix_ns(),
                matched_rule,
            )
            .map_err(|e| commit_errno(&e))
    }

    /// Observes potential `.git` milestone state changes and emits a `GitTransition` event if
    /// `HEAD` changed outside an active rebase.
    pub fn observe_git_change(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        open_identity: Option<&AttributedIdentity>,
        is_rebase_dir_removal: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let ident = self.resolve_with_handle(caller_pid, caller_uid, open_identity);
        self.shared.observe_git_change(ident, is_rebase_dir_removal)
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
            .map_err(|e| commit_errno(&e))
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
            .map_err(|e| commit_errno(&e))
    }
}

fn parent_rel_dir(rel_path: &RelPath) -> PathBuf {
    Path::new(rel_path.as_str())
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_default()
}

fn rel_path_overlaps_targets(handle_rel: &RelPath, target_paths: &[RelPath]) -> bool {
    if target_paths.is_empty() {
        return true;
    }
    let h = handle_rel.as_str();
    target_paths.iter().any(|target| {
        if target.is_root() {
            return true;
        }
        let t = target.as_str();
        h == t
            || (h.starts_with(t) && h.as_bytes().get(t.len()) == Some(&b'/'))
            || (t.starts_with(h) && t.as_bytes().get(h.len()) == Some(&b'/'))
    })
}

fn format_blocking_handles(overlapping: &[InFlightHandleInfo]) -> String {
    let summary = list_handles(overlapping);
    format!("active in-flight writable handle(s) block restore (pass force to detach): {summary}")
}

fn list_handles(handles: &[InFlightHandleInfo]) -> String {
    handles
        .iter()
        .map(|h| {
            format!(
                "{} (pid={}, actor={}, session={}, dirty={})",
                h.rel_path, h.pid, h.actor_id, h.session_id, h.dirty
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn collect_control_plane_invalidation_targets(
    inodes: &SharedInodeTable,
    paths: &[RelPath],
) -> (Vec<(u64, OsString)>, Vec<u64>) {
    let mut entries: BTreeSet<(u64, OsString)> = BTreeSet::new();
    let mut inos: BTreeSet<u64> = BTreeSet::new();
    for rel_path in paths {
        if rel_path.is_root() {
            continue;
        }
        let p = Path::new(rel_path.as_str());
        let parent_path = p.parent().unwrap_or_else(|| Path::new(""));
        if let (Some(parent_ino), Some(name)) = (inodes.get_ino(parent_path), p.file_name()) {
            entries.insert((parent_ino, name.to_os_string()));
        }
        if let Some(ino) = inodes.get_ino(p)
            && ino != ROOT_INODE_ID
        {
            inos.insert(ino);
        }
        for (desc_ino, _) in inodes.collect_prefix_entries(p) {
            if desc_ino != ROOT_INODE_ID {
                inos.insert(desc_ino);
            }
        }
    }
    (entries.into_iter().collect(), inos.into_iter().collect())
}

fn dispatch_control_plane_invalidations(
    invalidator: &dyn KernelCacheInvalidator,
    entries: &[(u64, OsString)],
    inos: &[u64],
) {
    if entries.is_empty() && inos.is_empty() {
        return;
    }
    let mut ops = Vec::with_capacity(entries.len() + inos.len());
    for (parent_ino, name) in entries {
        ops.push(CacheInvalidationOp::Entry {
            exclude_view: None,
            parent_ino: *parent_ino,
            name: name.clone(),
        });
    }
    for &ino in inos {
        ops.push(CacheInvalidationOp::Inode {
            exclude_view: None,
            ino,
        });
    }
    invalidator.invalidate_batch(&ops);
}

/// Read side of the restore barrier.
pub struct RestoreReadGuard<'a> {
    _guard: RwLockReadGuard<'a, ()>,
    #[cfg(debug_assertions)]
    _nested: NestedReadCheck,
}

/// Panics if a thread takes the read side of one barrier twice.
#[cfg(debug_assertions)]
struct NestedReadCheck(usize);

#[cfg(debug_assertions)]
thread_local! {
    static BARRIERS_READ: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(debug_assertions)]
impl NestedReadCheck {
    fn enter(barrier: usize) -> Self {
        BARRIERS_READ.with_borrow_mut(|held| {
            assert!(
                !held.contains(&barrier),
                "restore barrier taken twice by one thread"
            );
            held.push(barrier);
        });
        Self(barrier)
    }
}

#[cfg(debug_assertions)]
impl Drop for NestedReadCheck {
    fn drop(&mut self) {
        BARRIERS_READ.with_borrow_mut(|held| held.retain(|b| *b != self.0));
    }
}
