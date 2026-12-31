//! OS-neutral VFS open-handle state machine, `nlookup`/inode pin accounting, and per-view
//! [`ViewSessionCore`] state.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::coalesce::PathRoute;
use crate::model::{ActorId, ContentHash, FileState, InFlightHandleInfo, RelPath, SessionId};
use crate::platform::AttributedIdentity;
use crate::runtime::SharedInodeTable;
#[cfg(unix)]
use crate::staging::system_time_from_unix;
use crate::staging::{
    PendingFileTime, PromoteOutcome, StagedFile, StagingManager, apply_file_times,
};

use super::backing::{
    VfsAttr, VfsEntryKind, VfsErrno, errno, io_errno, metadata_to_vfs_attr, open_flags,
    open_with_raw_flags,
};
use super::{SharedInterceptRuntime, ViewInterceptContext};

/// PIDs that wrote through one `TrackedWritable` handle. Clones share the list, so the handle table
/// can match a caller against it without locking the handle, which a seal holds for as long as it
/// takes to hash the file.
#[derive(Debug, Clone, Default)]
pub struct WriterPids(Arc<Mutex<Vec<u32>>>);

impl WriterPids {
    fn lock(&self) -> MutexGuard<'_, Vec<u32>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn contains(&self, pid: u32) -> bool {
        self.lock().contains(&pid)
    }

    pub(crate) fn record(&self, pid: u32) {
        record_writer_pid(&mut self.lock(), pid);
    }
}

/// Per-handle mutable state for an open `TrackedWritable` VFS file descriptor.
#[derive(Debug)]
pub struct TrackedWritableState {
    pub lower_file: Option<File>,
    pub staged: Option<StagedFile>,
    pub staged_base_len: u64,
    pub append_mode: bool,
    pub had_trunc: bool,
    pub is_new_file: bool,
    pub create_count_pending: bool,
    pub open_create_pin: Option<crate::runtime::OpenCreatePin>,
    pub dirty: bool,
    pub dirty_flag: Arc<AtomicBool>,
    pub detached: Arc<AtomicBool>,
    pub unlinked_flag: Arc<AtomicBool>,
    pub write_ops: u32,
    pub before_state: FileState,
    pub opened_rel_path: RelPath,
    pub base_hash: Option<ContentHash>,
    pub base_exists: bool,
    pub base_mode: Option<u32>,
    pub base_size: Option<u64>,
    pub conflict_rejected: bool,
    pub pending_mode: u32,
    pub pending_atime: PendingFileTime,
    pub pending_mtime: PendingFileTime,
    pub pending_parent_fsync: bool,
    pub explicit_fsynced: bool,
    pub unlinked: bool,
    pub wrote_after_unlink: bool,
    pub owner_pid: u32,
    /// Last nonempty write or truncate in this dirty interval, for seals triggered by a sibling.
    pub last_write_pid: Option<u32>,
    pub writer_pids: WriterPids,
    pub open_identity: AttributedIdentity,
}

impl TrackedWritableState {
    pub(crate) fn is_detached(&self) -> bool {
        self.detached.load(Ordering::Acquire)
    }

    pub(crate) fn is_unlinked(&self) -> bool {
        self.unlinked || self.unlinked_flag.load(Ordering::Acquire)
    }

    pub(crate) fn mark_unlinked(&mut self) {
        self.unlinked = true;
        self.unlinked_flag.store(true, Ordering::Release);
    }

    pub(crate) fn mark_dirty(&mut self) {
        self.dirty = true;
        self.dirty_flag.store(true, Ordering::Release);
        self.conflict_rejected = false;
    }

    pub(crate) fn clear_dirty_flags(&mut self) {
        self.dirty = false;
        self.dirty_flag.store(false, Ordering::Release);
        self.is_new_file = false;
        self.create_count_pending = false;
        self.had_trunc = false;
        self.write_ops = 0;
        self.last_write_pid = None;
    }

    pub(crate) fn reset_seal_state(&mut self) {
        self.clear_dirty_flags();
        self.wrote_after_unlink = false;
        self.pending_atime = PendingFileTime::Omit;
        self.pending_mtime = PendingFileTime::Omit;
    }

    pub(crate) fn update_committed_baseline(&mut self, state: &FileState) {
        self.before_state = state.clone();
        self.base_hash = state.content_hash;
        self.base_exists = state.exists;
        self.base_mode = state.exists.then_some(state.mode);
        self.base_size = state.exists.then_some(state.size);
    }

    pub(crate) fn active_entry(
        &self,
        fh: u64,
        ino: u64,
        view_id: String,
        state: SharedWritableSlot,
    ) -> ActiveHandleEntry {
        ActiveHandleEntry {
            fh,
            ino,
            view_id,
            opened_rel_path: self.opened_rel_path.clone(),
            owner_pid: self.owner_pid,
            open_identity: self.open_identity.clone(),
            dirty: Arc::clone(&self.dirty_flag),
            detached: Arc::clone(&self.detached),
            unlinked: Arc::clone(&self.unlinked_flag),
            state,
        }
    }

    pub(crate) fn ensure_staged(
        &mut self,
        staging: &StagingManager,
        fh: u64,
        force_empty: bool,
    ) -> io::Result<&mut StagedFile> {
        if self.staged.is_none() {
            let mut st = if force_empty {
                staging.create_empty(fh, self.append_mode, self.pending_mode)?
            } else if let Some(ref lf) = self.lower_file {
                staging.materialize_from_file(fh, lf, self.append_mode)?
            } else {
                staging.create_empty(fh, self.append_mode, self.pending_mode)?
            };
            apply_file_times(st.file(), self.pending_atime, self.pending_mtime)?;
            st.set_mode(self.pending_mode);
            self.staged_base_len = st.len();
            self.staged = Some(st);
        }
        Ok(self.staged.as_mut().expect("staged initialized above"))
    }

    pub(crate) fn promote_staged_and_refresh_lower(
        &mut self,
        staging: &StagingManager,
        abs: &Path,
        fsync_requested: bool,
        hasher: Option<&mut blake3::Hasher>,
    ) -> std::result::Result<std::result::Result<(), VfsErrno>, VfsErrno> {
        let st = self.staged.as_mut().ok_or(errno::EIO)?;
        let outcome = st
            .promote_to_lower_outcome(
                staging,
                abs,
                Some(st.mode()),
                fsync_requested,
                (self.pending_atime, self.pending_mtime),
                hasher,
            )
            .map_err(|e| io_errno(&e))?;
        self.staged_base_len = st.len();
        self.pending_atime = PendingFileTime::Omit;
        self.pending_mtime = PendingFileTime::Omit;
        self.lower_file =
            open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW).ok();
        match outcome {
            PromoteOutcome::Complete => {
                self.pending_parent_fsync = !fsync_requested;
                Ok(Ok(()))
            }
            PromoteOutcome::ParentDirSyncFailed(err) => {
                self.pending_parent_fsync = true;
                Ok(Err(io_errno(&err)))
            }
        }
    }

    pub(crate) fn promote_non_tracked_staged(
        &mut self,
        staging: &StagingManager,
        fh: u64,
        abs: &Path,
        fsync_requested: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let mode = self.pending_mode;
        let st = self
            .ensure_staged(staging, fh, false)
            .map_err(|e| io_errno(&e))?;
        st.set_mode(mode);
        let dir_sync_res =
            self.promote_staged_and_refresh_lower(staging, abs, fsync_requested, None)?;
        self.clear_dirty_flags();
        dir_sync_res
    }
}

/// Classification and state of an open VFS file descriptor inside a [`ViewSessionCore`].
#[derive(Debug)]
pub enum HandleKind {
    Passthrough {
        file: File,
        dirty: bool,
    },
    Bypassed {
        file: File,
        matched_rule: String,
        group_prefix: RelPath,
        dirty: bool,
        owner_pid: u32,
        writer_pids: Vec<u32>,
        open_identity: Option<AttributedIdentity>,
    },
    TrackedReadOnly {
        file: File,
        rel_path: RelPath,
        committed_state: FileState,
        open_identity: AttributedIdentity,
        active_cross_writers: Vec<InFlightHandleInfo>,
        recorded_read_gen: AtomicU64,
        inline_bytes: Option<Box<[u8]>>,
    },
    TrackedWritable(Box<TrackedWritableState>),
}

impl HandleKind {
    /// Returns `true` when `flush()` from `pid` should seal buffered staged/bypassed writes.
    #[must_use]
    pub fn should_flush(&self, pid: u32) -> bool {
        match self {
            HandleKind::TrackedWritable(tw) => pid == tw.owner_pid || tw.writer_pids.contains(pid),
            HandleKind::Bypassed {
                owner_pid,
                writer_pids,
                ..
            } => pid == *owner_pid || writer_pids.contains(&pid),
            HandleKind::Passthrough { .. } | HandleKind::TrackedReadOnly { .. } => true,
        }
    }
}

/// Entry stored in [`ViewSessionCore`]'s open file-handle table.
#[derive(Debug)]
pub struct OpenHandle {
    pub ino: u64,
    pub kind: HandleKind,
}

impl OpenHandle {
    /// Returns the underlying read/passthrough `lower_dir` file descriptor, if present.
    #[must_use]
    pub fn raw_lower_file(&self) -> Option<&File> {
        match &self.kind {
            HandleKind::Passthrough { file, .. }
            | HandleKind::Bypassed { file, .. }
            | HandleKind::TrackedReadOnly { file, .. } => Some(file),
            HandleKind::TrackedWritable(tw) => tw.lower_file.as_ref(),
        }
    }
}

/// Cached directory entry returned by `opendir` / `readdir`.
#[derive(Debug, Clone)]
pub struct DirEntryInfo {
    pub ino: u64,
    pub kind: VfsEntryKind,
    pub name: OsString,
}

/// OS-neutral `setattr` parameters passed to [`ViewSessionCore::setattr_op`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SetattrSpec {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: PendingFileTime,
    pub mtime: PendingFileTime,
    pub fh: Option<u64>,
}

pub(crate) type SharedWritableSlot = Arc<Mutex<Option<Box<TrackedWritableState>>>>;

type SessionInodeKey = (u64, ActorId, SessionId);

#[derive(Debug, Default)]
struct SessionInodeSlot {
    busy: Mutex<bool>,
    cvar: Condvar,
}

#[derive(Debug)]
struct SessionInodeEntry {
    slot: Arc<SessionInodeSlot>,
    refs: usize,
}

/// Refcounted per-`(ino, actor_id, session_id)` lock table serializing same-session handle
/// mutations and seals across views sharing a [`SharedInterceptRuntime`], without blocking
/// cross-session staged writes or readers.
#[derive(Debug, Default)]
pub(crate) struct SessionInodeLocks {
    entries: Mutex<HashMap<SessionInodeKey, SessionInodeEntry>>,
}

pub(crate) struct SessionInodeGuard<'a> {
    table: &'a SessionInodeLocks,
    key: SessionInodeKey,
    slot: Arc<SessionInodeSlot>,
}

impl SessionInodeLocks {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn acquire(
        &self,
        ino: u64,
        actor_id: &ActorId,
        session_id: &SessionId,
    ) -> SessionInodeGuard<'_> {
        let key = (ino, actor_id.clone(), session_id.clone());
        let slot = {
            let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let entry = map.entry(key.clone()).or_insert_with(|| SessionInodeEntry {
                slot: Arc::new(SessionInodeSlot::default()),
                refs: 0,
            });
            entry.refs += 1;
            Arc::clone(&entry.slot)
        };
        let mut busy = slot.busy.lock().unwrap_or_else(|e| e.into_inner());
        while *busy {
            busy = slot.cvar.wait(busy).unwrap_or_else(|e| e.into_inner());
        }
        *busy = true;
        drop(busy);
        SessionInodeGuard {
            table: self,
            key,
            slot,
        }
    }

    #[must_use]
    pub(crate) fn active_keys_count(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

impl Drop for SessionInodeGuard<'_> {
    fn drop(&mut self) {
        {
            let mut busy = self.slot.busy.lock().unwrap_or_else(|e| e.into_inner());
            *busy = false;
            self.slot.cvar.notify_one();
        }
        let mut map = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(&self.key) {
            entry.refs = entry.refs.saturating_sub(1);
            if entry.refs == 0 {
                map.remove(&self.key);
            }
        }
    }
}

/// Tracked paths whose content is being sealed right now, with their inode.
///
/// A seal holds the path and inode locks for as long as it takes to hash and copy the file, yet
/// changes neither the name nor the inode, and swaps the content in with one `rename`. A `LOOKUP`
/// may therefore answer from the current file instead of waiting. An entry exists only while the
/// sealing thread holds those locks, so nothing can rename or unlink the path while
/// [`Self::with_sealing_ino`] runs.
///
/// The lock is taken under path/inode locks and before the `nlookup` lock.
#[derive(Debug, Default)]
pub(crate) struct SealingPaths {
    count: AtomicUsize,
    paths: Mutex<HashMap<RelPath, u64>>,
}

pub(crate) struct SealingGuard<'a> {
    table: &'a SealingPaths,
    rel_path: RelPath,
}

impl SealingPaths {
    fn lock(&self) -> MutexGuard<'_, HashMap<RelPath, u64>> {
        self.paths.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Marks `rel_path` until the guard drops. The caller holds its exclusive path and inode locks
    /// for longer than the guard.
    pub(crate) fn enter(&self, rel_path: &RelPath, ino: u64) -> SealingGuard<'_> {
        self.lock().insert(rel_path.clone(), ino);
        self.count.fetch_add(1, Ordering::Release);
        SealingGuard {
            table: self,
            rel_path: rel_path.clone(),
        }
    }

    /// Runs `f` with the inode of `rel_path` if that path is being sealed; the seal cannot finish
    /// before `f` returns.
    pub(crate) fn with_sealing_ino<R>(
        &self,
        rel_path: &RelPath,
        f: impl FnOnce(u64) -> R,
    ) -> Option<R> {
        if self.count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let paths = self.lock();
        paths.get(rel_path).map(|&ino| f(ino))
    }
}

impl Drop for SealingGuard<'_> {
    fn drop(&mut self) {
        self.table.lock().remove(&self.rel_path);
        self.table.count.fetch_sub(1, Ordering::Release);
    }
}

/// A read-only, bypassed or passthrough handle.
///
/// Reads share `state`; writes, `setattr`, `flush` and `fsync` hold it exclusively, which keeps the
/// operations of one handle in order. Lock order: `state` comes after the restore barrier and
/// before [`crate::concurrency::ConcurrencyManager`] locks.
#[derive(Debug)]
pub(crate) struct LocalHandle {
    pub(crate) ino: u64,
    /// Access of this descriptor, including passthrough and bypassed opens.
    pub(crate) read_only: bool,
    /// Content hash a `TrackedReadOnly` handle was opened on; `None` for the other kinds.
    pub(crate) read_only_hash: Option<Option<ContentHash>>,
    state: RwLock<OpenHandle>,
}

impl LocalHandle {
    fn new(handle: OpenHandle, read_only: bool) -> Self {
        let read_only_hash = match &handle.kind {
            HandleKind::TrackedReadOnly {
                committed_state, ..
            } => Some(committed_state.content_hash),
            _ => None,
        };
        Self {
            ino: handle.ino,
            read_only: read_only || read_only_hash.is_some(),
            read_only_hash,
            state: RwLock::new(handle),
        }
    }

    pub(crate) fn is_tracked_read_only(&self) -> bool {
        self.read_only_hash.is_some()
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, OpenHandle> {
        self.state.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, OpenHandle> {
        self.state.write().unwrap_or_else(|e| e.into_inner())
    }
}

/// A tracked writable handle. Everything outside `slot` can be read without locking the handle.
#[derive(Debug)]
pub(crate) struct SharedWritableHandle {
    pub(crate) ino: u64,
    actor_id: ActorId,
    session_id: SessionId,
    owner_pid: u32,
    writer_pids: WriterPids,
    dirty: Arc<AtomicBool>,
    pub(crate) slot: SharedWritableSlot,
}

impl SharedWritableHandle {
    pub(crate) fn lock_slot(&self) -> MutexGuard<'_, Option<Box<TrackedWritableState>>> {
        self.slot.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether `flush()` from `pid` seals this handle: `pid` opened it or wrote through it.
    pub(crate) fn belongs_to(&self, pid: u32) -> bool {
        pid == self.owner_pid || self.writer_pids.contains(pid)
    }
}

#[derive(Debug, Clone)]
pub(crate) enum HandleEntry {
    Local(Arc<LocalHandle>),
    SharedWritable(Arc<SharedWritableHandle>),
}

impl HandleEntry {
    pub(crate) fn ino(&self) -> u64 {
        match self {
            HandleEntry::Local(h) => h.ino,
            HandleEntry::SharedWritable(h) => h.ino,
        }
    }
}

/// Per-view open file-handle table.
///
/// The table lock is a leaf held only for map operations. Callers clone the entry out and lock the
/// handle afterwards, so one busy handle never blocks operations on another.
#[derive(Debug, Default)]
pub struct HandleTable {
    entries: Mutex<HashMap<u64, HandleEntry>>,
}

impl HandleTable {
    /// Creates an empty [`HandleTable`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<u64, HandleEntry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Returns `true` when `fh` is present in this view's handle table.
    #[must_use]
    pub fn contains_key(&self, fh: &u64) -> bool {
        self.lock().contains_key(fh)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    pub(crate) fn has_ino(&self, ino: u64) -> bool {
        self.lock().values().any(|e| e.ino() == ino)
    }

    /// Runs `f` on the exclusively locked handle `fh`, or returns `None` when it is not open.
    pub fn with_handle_mut<R>(&self, fh: u64, f: impl FnOnce(&mut OpenHandle) -> R) -> Option<R> {
        match self.get(fh)? {
            HandleEntry::Local(h) => Some(f(&mut h.write())),
            HandleEntry::SharedWritable(h) => {
                let mut slot = h.lock_slot();
                let mut open = OpenHandle {
                    ino: h.ino,
                    kind: HandleKind::TrackedWritable(slot.take()?),
                };
                let out = f(&mut open);
                if let HandleKind::TrackedWritable(tw) = open.kind {
                    tw.dirty_flag.store(tw.dirty, Ordering::Release);
                    if tw.unlinked {
                        tw.unlinked_flag.store(true, Ordering::Release);
                    }
                    *slot = Some(tw);
                }
                Some(out)
            }
        }
    }

    pub(crate) fn shared_writable_session_key(&self, fh: u64) -> Option<(u64, ActorId, SessionId)> {
        match self.lock().get(&fh)? {
            HandleEntry::SharedWritable(h) => {
                Some((h.ino, h.actor_id.clone(), h.session_id.clone()))
            }
            HandleEntry::Local(_) => None,
        }
    }

    pub(crate) fn get(&self, fh: u64) -> Option<HandleEntry> {
        self.lock().get(&fh).cloned()
    }

    pub(crate) fn get_local(&self, fh: u64) -> Option<Arc<LocalHandle>> {
        match self.lock().get(&fh)? {
            HandleEntry::Local(h) => Some(Arc::clone(h)),
            HandleEntry::SharedWritable(_) => None,
        }
    }

    fn writable_ids(&self) -> Vec<u64> {
        let handles = self.lock();
        let writable = handles.iter().filter(|(_, entry)| match entry {
            HandleEntry::SharedWritable(_) => true,
            HandleEntry::Local(h) => !h.is_tracked_read_only(),
        });
        writable.map(|(fh, _)| *fh).collect()
    }

    /// Whether `fh` still is `handle`; it can become a tracked writable handle instead. The answer
    /// stays true for as long as the caller has `handle` locked.
    pub(crate) fn is_local(&self, fh: u64, handle: &Arc<LocalHandle>) -> bool {
        self.get_local(fh)
            .is_some_and(|now| Arc::ptr_eq(&now, handle))
    }

    pub(crate) fn get_shared_writable(&self, fh: u64) -> Option<Arc<SharedWritableHandle>> {
        match self.lock().get(&fh)? {
            HandleEntry::SharedWritable(h) => Some(Arc::clone(h)),
            HandleEntry::Local(_) => None,
        }
    }

    fn shared_writables(
        &self,
        mut keep: impl FnMut(&SharedWritableHandle) -> bool,
    ) -> Vec<Arc<SharedWritableHandle>> {
        self.lock()
            .values()
            .filter_map(|e| match e {
                HandleEntry::SharedWritable(h) if keep(h) => Some(Arc::clone(h)),
                _ => None,
            })
            .collect()
    }
}

/// Snapshot entry for an active `TrackedWritable` handle across all views sharing a runtime.
#[derive(Debug, Clone)]
pub struct ActiveHandleEntry {
    pub fh: u64,
    pub ino: u64,
    pub(crate) view_id: String,
    pub opened_rel_path: RelPath,
    pub owner_pid: u32,
    pub open_identity: AttributedIdentity,
    pub dirty: Arc<AtomicBool>,
    pub detached: Arc<AtomicBool>,
    pub unlinked: Arc<AtomicBool>,
    pub(crate) state: SharedWritableSlot,
}

/// Thread-safe registry of open `TrackedWritable` handles across all views sharing [`SharedInterceptRuntime`].
#[derive(Debug, Default)]
pub struct ActiveHandleRegistry {
    entries: Mutex<HashMap<u64, ActiveHandleEntry>>,
}

impl ActiveHandleRegistry {
    /// Creates an empty [`ActiveHandleRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Registers or replaces an active `TrackedWritable` handle entry keyed by `entry.fh`.
    pub fn register(&self, entry: ActiveHandleEntry) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(entry.fh, entry);
    }

    /// Unregisters the handle entry for `fh`, returning it if present.
    pub fn unregister(&self, fh: u64) -> Option<ActiveHandleEntry> {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&fh)
    }

    /// Marks all registered `TrackedWritable` handles for `ino` as unlinked across all views.
    pub fn mark_ino_unlinked(&self, ino: u64) {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        for entry in guard.values() {
            if entry.ino == ino {
                entry.unlinked.store(true, Ordering::Release);
            }
        }
    }

    /// Returns active, non-detached, non-unlinked `TrackedWritable` handles on `ino` or `rel_path`
    /// belonging to sessions other than `reader_session` (`CONC-1`).
    #[must_use]
    pub fn active_cross_writers(
        &self,
        ino: u64,
        rel_path: &RelPath,
        reader_session: &SessionId,
        inodes: &SharedInodeTable,
    ) -> Vec<InFlightHandleInfo> {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut writers: Vec<InFlightHandleInfo> = guard
            .values()
            .filter(|entry| {
                !entry.detached.load(Ordering::Acquire)
                    && !entry.unlinked.load(Ordering::Acquire)
                    && entry.open_identity.session_id != *reader_session
                    && (entry.ino == ino
                        || inodes
                            .get_live_rel(entry.ino)
                            .and_then(|p| path_to_relpath(&p).ok())
                            .as_ref()
                            == Some(rel_path))
            })
            .map(|entry| {
                let live_rel = inodes
                    .get_live_rel(entry.ino)
                    .and_then(|p| path_to_relpath(&p).ok())
                    .unwrap_or_else(|| entry.opened_rel_path.clone());
                InFlightHandleInfo {
                    pid: entry.owner_pid,
                    actor_id: entry.open_identity.actor_id.clone(),
                    session_id: entry.open_identity.session_id.clone(),
                    rel_path: live_rel,
                    dirty: entry.dirty.load(Ordering::Acquire),
                }
            })
            .collect();
        writers.sort_by(|a, b| {
            a.session_id
                .cmp(&b.session_id)
                .then(a.pid.cmp(&b.pid))
                .then(a.rel_path.cmp(&b.rel_path))
        });
        writers
    }

    #[cfg(not(feature = "many-open-writers"))]
    #[inline]
    pub(crate) fn sibling_candidates(&self, _ino: u64) -> Vec<ActiveHandleEntry> {
        self.snapshot()
    }

    /// Candidates for the caller's sibling check. Small registries keep the
    /// exact-size bulk clone. For larger ones, avoid allocating paths and
    /// identities for unrelated inodes on every write. The caller still
    /// checks inode, handle, session and live state outside the registry lock.
    #[cfg(feature = "many-open-writers")]
    pub(crate) fn sibling_candidates(&self, ino: u64) -> Vec<ActiveHandleEntry> {
        const BULK_CLONE_LIMIT: usize = 16;
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() <= BULK_CLONE_LIMIT {
            return guard.values().cloned().collect();
        }
        guard
            .values()
            .filter(|entry| entry.ino == ino)
            .cloned()
            .collect()
    }

    /// Returns a cloned snapshot of all currently registered entries.
    #[must_use]
    pub fn snapshot(&self) -> Vec<ActiveHandleEntry> {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.values().cloned().collect()
    }

    /// Returns the number of registered handles.
    #[must_use]
    pub fn len(&self) -> usize {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.len()
    }

    /// Returns `true` when no `TrackedWritable` handles are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Indicates whether a tracked writable handle is opening an existing inode or a freshly created empty file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackedOpenMode {
    Existing,
    CreatedEmpty,
}

pub(crate) enum SetattrTarget {
    Handle(Arc<LocalHandle>),
    Path(PathBuf),
}

pub(crate) fn record_writer_pid(writer_pids: &mut Vec<u32>, pid: u32) {
    if !writer_pids.contains(&pid) {
        writer_pids.push(pid);
    }
}

pub(crate) fn path_to_relpath(rel: &Path) -> std::result::Result<RelPath, VfsErrno> {
    if rel.as_os_str().is_empty() {
        return Ok(RelPath::root());
    }
    #[cfg(unix)]
    let s = rel.to_str().ok_or(errno::EINVAL)?;
    #[cfg(not(unix))]
    let owned = {
        let mut parts = Vec::new();
        for comp in rel.components() {
            match comp {
                std::path::Component::Normal(seg) => {
                    parts.push(seg.to_str().ok_or(errno::EINVAL)?);
                }
                std::path::Component::CurDir => {}
                _ => return Err(errno::EINVAL),
            }
        }
        if parts.is_empty() {
            return Ok(RelPath::root());
        }
        parts.join("/")
    };
    #[cfg(not(unix))]
    let s = owned.as_str();
    RelPath::new(s).map_err(|_| errno::EINVAL)
}

fn validate_child_name(name: &OsStr) -> std::result::Result<(), VfsErrno> {
    #[cfg(unix)]
    let b = {
        use std::os::unix::ffi::OsStrExt;
        name.as_bytes()
    };
    #[cfg(not(unix))]
    let b = name.as_encoded_bytes();

    if b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0) {
        return Err(errno::EINVAL);
    }
    #[cfg(windows)]
    if b.contains(&b'\\') {
        return Err(errno::EINVAL);
    }
    Ok(())
}

/// Platform-independent per-view VFS state machine managing `nlookup` pins, open file/directory
/// handles, isolated staging promotion, and write-coalescer / journal commits.
///
/// Every operation takes `&self` and may run on several threads of the same view at once. Lock
/// order: restore barrier, session-inode lock, [`LocalHandle`] state, path/inode locks, writable
/// handle slot, then the engine locks. The handle table, `nlookup` and directory-handle locks are
/// held only around map operations.
#[derive(Debug)]
pub struct ViewSessionCore {
    pub(crate) view_id: String,
    pub(crate) lower_dir: PathBuf,
    pub inodes: Arc<SharedInodeTable>,
    /// Lock order: before `SharedInodeTable`'s lock, so pin and count change together; no other
    /// lock is taken under it.
    nlookup: Mutex<HashMap<u64, u64>>,
    pub handles: HandleTable,
    /// Leaf lock.
    dir_handles: Mutex<HashMap<u64, Arc<Vec<DirEntryInfo>>>>,
    next_fh: AtomicU64,
    pub intercept: Option<ViewInterceptContext>,
}

impl Drop for ViewSessionCore {
    fn drop(&mut self) {
        self.destroy();
    }
}

impl ViewSessionCore {
    /// Creates a pure pass-through [`ViewSessionCore`] (`view_id = "primary"`) backed by `lower_dir`.
    #[must_use]
    pub fn new(lower_dir: PathBuf) -> Self {
        Self {
            view_id: "primary".to_string(),
            lower_dir,
            inodes: Arc::new(SharedInodeTable::new()),
            nlookup: Mutex::default(),
            handles: HandleTable::new(),
            dir_handles: Mutex::default(),
            next_fh: AtomicU64::new(1),
            intercept: None,
        }
    }

    /// Creates a write-intercepted [`ViewSessionCore`] bound to a shared [`SharedInterceptRuntime`].
    #[must_use]
    pub fn with_shared_runtime(
        shared: Arc<SharedInterceptRuntime>,
        view_id: impl Into<String>,
    ) -> Self {
        let view_id = view_id.into();
        let lower_dir = shared.lower_dir.clone();
        let inodes = Arc::clone(&shared.inodes);
        Self {
            view_id: view_id.clone(),
            lower_dir,
            inodes,
            nlookup: Mutex::default(),
            handles: HandleTable::new(),
            dir_handles: Mutex::default(),
            next_fh: AtomicU64::new(1),
            intercept: Some(ViewInterceptContext { view_id, shared }),
        }
    }

    /// Returns this view's identifier (`"primary"` by default).
    #[must_use]
    pub fn view_id(&self) -> &str {
        &self.view_id
    }

    /// Returns the backing `lower_dir` path.
    #[must_use]
    pub fn lower_dir(&self) -> &Path {
        &self.lower_dir
    }

    /// Releases all per-view inode pins and flushes or shuts down the shared interception runtime.
    pub fn destroy(&self) {
        self.release_all_view_pins();
        if let Some(ctx) = &self.intercept {
            if Arc::strong_count(&ctx.shared) == 1 {
                ctx.shared.shutdown();
            } else {
                let _ = ctx.shared.engine.flush_all();
            }
        }
    }

    /// Saves what was written through handles that the kernel never released, because the connection
    /// ended first. Call when no more requests can come.
    pub fn release_remaining_handles(&self) {
        for fh in self.handles.writable_ids() {
            if let Err(err) = self.release_handle(0, 0, fh) {
                eprintln!(
                    "epochfs: warning: could not save the changes of a file that was still open: {}",
                    std::io::Error::from_raw_os_error(err)
                );
            }
        }
    }

    /// Allocates a file-handle ID (globally unique across all views when intercepted).
    pub fn alloc_fh(&self) -> u64 {
        if let Some(ctx) = &self.intercept {
            ctx.shared.staging.alloc_fh()
        } else {
            self.next_fh.fetch_add(1, Ordering::Relaxed)
        }
    }

    fn lock_nlookup(&self) -> MutexGuard<'_, HashMap<u64, u64>> {
        self.nlookup.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Returns the kernel `nlookup` reference count held on `ino`.
    #[must_use]
    pub fn nlookup_count(&self, ino: u64) -> u64 {
        self.lock_nlookup().get(&ino).copied().unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn nlookup_snapshot(&self) -> HashMap<u64, u64> {
        self.lock_nlookup().clone()
    }

    /// Increments kernel `nlookup` reference count for `ino`, pinning `ino` on `0 -> 1`.
    pub fn bump_nlookup(&self, ino: u64) {
        let mut counts = self.lock_nlookup();
        let entry = counts.entry(ino).or_insert(0);
        let was_zero = *entry == 0;
        *entry = entry.saturating_add(1);
        if was_zero {
            self.inodes.pin(ino);
        }
    }

    /// Decrements kernel `nlookup` reference count for `ino` by `delta`, unpinning `ino` on `-> 0`.
    pub fn release_nlookup(&self, ino: u64, delta: u64) {
        if delta == 0 {
            return;
        }
        let mut counts = self.lock_nlookup();
        if let Some(count) = counts.get_mut(&ino) {
            *count = count.saturating_sub(delta);
            if *count == 0 {
                counts.remove(&ino);
                self.inodes.unpin(ino);
            }
        }
    }

    pub(crate) fn insert_dir_handle(&self, fh: u64, entries: Vec<DirEntryInfo>) {
        self.dir_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(fh, Arc::new(entries));
    }

    pub(crate) fn dir_handle(&self, fh: u64) -> Option<Arc<Vec<DirEntryInfo>>> {
        self.dir_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&fh)
            .cloned()
    }

    pub(crate) fn remove_dir_handle(&self, fh: u64) {
        self.dir_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&fh);
    }

    pub(crate) fn undo_lookup(&self, ino: u64) {
        self.release_nlookup(ino, 1);
    }

    pub(crate) fn rollback_created_lookup(&self, ino: u64) {
        self.undo_lookup(ino);
        self.inodes.remove_ino_if_unpinned(ino);
    }

    /// Inserts `handle` at `fh`, pinning its inode in `SharedInodeTable` and registering
    /// `TrackedWritable` handles in [`ActiveHandleRegistry`].
    pub fn insert_handle(&self, fh: u64, handle: OpenHandle) {
        self.insert_handle_checked(fh, handle, false);
    }

    /// If this open could use the page cache, report a conflicting snapshot or writer on
    /// the same inode in this view. Check and insert under the same leaf lock, so even if
    /// a reader sampled the active-writer registry too early, the later open sees the first.
    pub(crate) fn insert_handle_checked(
        &self,
        fh: u64,
        handle: OpenHandle,
        may_cache: bool,
    ) -> bool {
        self.insert_handle_with_access(fh, handle, may_cache, false)
    }

    pub(crate) fn insert_handle_with_access(
        &self,
        fh: u64,
        handle: OpenHandle,
        may_cache: bool,
        read_only: bool,
    ) -> bool {
        let ino = handle.ino;
        self.inodes.pin(ino);
        let (table_entry, reg_entry) = match handle.kind {
            HandleKind::TrackedWritable(tw) => {
                tw.dirty_flag.store(tw.dirty, Ordering::Release);
                if tw.unlinked {
                    tw.unlinked_flag.store(true, Ordering::Release);
                }
                let slot: SharedWritableSlot = Arc::new(Mutex::new(None));
                let active = tw.active_entry(fh, ino, self.view_id.clone(), Arc::clone(&slot));
                let shared = SharedWritableHandle {
                    ino,
                    actor_id: tw.open_identity.actor_id.clone(),
                    session_id: tw.open_identity.session_id.clone(),
                    owner_pid: tw.owner_pid,
                    writer_pids: tw.writer_pids.clone(),
                    dirty: Arc::clone(&tw.dirty_flag),
                    slot,
                };
                *shared.lock_slot() = Some(tw);
                (HandleEntry::SharedWritable(Arc::new(shared)), Some(active))
            }
            kind => (
                HandleEntry::Local(Arc::new(LocalHandle::new(
                    OpenHandle { ino, kind },
                    read_only,
                ))),
                None,
            ),
        };
        let (prev, conflict) = {
            let mut entries = self.handles.lock();
            let conflict = may_cache
                && entries.values().any(|entry| {
                    if entry.ino() != ino {
                        return false;
                    }
                    match (&table_entry, entry) {
                        (HandleEntry::Local(reader), HandleEntry::Local(other)) => {
                            other.is_tracked_read_only()
                                && reader.read_only_hash != other.read_only_hash
                        }
                        (HandleEntry::Local(_), HandleEntry::SharedWritable(_)) => true,
                        (HandleEntry::SharedWritable(_), HandleEntry::Local(reader)) => {
                            reader.is_tracked_read_only()
                        }
                        (HandleEntry::SharedWritable(_), HandleEntry::SharedWritable(_)) => false,
                    }
                });
            (entries.insert(fh, table_entry), conflict)
        };
        if let Some(prev) = prev {
            self.release_entry(fh, &prev);
        }
        if let Some(entry) = reg_entry
            && let Some(ctx) = &self.intercept
        {
            ctx.shared.active_handles.register(entry);
        }
        conflict
    }

    fn release_entry(&self, fh: u64, entry: &HandleEntry) {
        if matches!(entry, HandleEntry::SharedWritable(_))
            && let Some(ctx) = &self.intercept
        {
            ctx.shared.active_handles.unregister(fh);
        }
        self.inodes.unpin(entry.ino());
    }

    /// Removes `fh` from the handle table, unpinning its inode in `SharedInodeTable` and
    /// unregistering any `TrackedWritable` entry from [`ActiveHandleRegistry`]. Returns the state
    /// of a `TrackedWritable` handle, whose staged file the caller may have to discard.
    pub fn remove_handle(&self, fh: u64) -> Option<Box<TrackedWritableState>> {
        let removed = self.handles.lock().remove(&fh)?;
        self.release_entry(fh, &removed);
        match removed {
            HandleEntry::SharedWritable(h) => h.lock_slot().take(),
            HandleEntry::Local(_) => None,
        }
    }

    /// Releases all open handles, `nlookup` pins, and cached directory handles held by this view.
    pub fn release_all_view_pins(&self) {
        let entries = std::mem::take(&mut *self.handles.lock());
        for (fh, entry) in entries {
            self.release_entry(fh, &entry);
        }
        for (ino, count) in self.lock_nlookup().drain() {
            if count > 0 {
                self.inodes.unpin(ino);
            }
        }
        self.dir_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Finds an open handle ID for `ino`, preferring `TrackedWritable` over read-only/passthrough handles.
    #[must_use]
    pub fn find_open_handle_id(&self, ino: u64) -> Option<u64> {
        let mut fallback = None;
        for (&id, entry) in self.handles.lock().iter() {
            if entry.ino() != ino {
                continue;
            }
            if matches!(entry, HandleEntry::SharedWritable(_)) {
                return Some(id);
            }
            fallback.get_or_insert(id);
        }
        fallback
    }

    pub(crate) fn stat_open_staged_handle_for_pid(
        &self,
        ino: u64,
        pid: u32,
    ) -> Option<std::result::Result<VfsAttr, VfsErrno>> {
        // Match on the lock-free fields first: `slot` is held for a whole seal, and another
        // process's `stat` must not wait for that.
        let candidates = self.handles.shared_writables(|h| {
            h.ino == ino && h.dirty.load(Ordering::Acquire) && h.belongs_to(pid)
        });
        candidates.iter().find_map(|h| {
            let guard = h.lock_slot();
            let tw = guard.as_deref()?;
            (tw.staged.is_some() && tw.dirty && !tw.is_detached() && !tw.is_unlinked())
                .then(|| self.stat_tracked_writable(ino, tw))
        })
    }

    /// Marks any open `TrackedWritable` handles for `ino` in this view as unlinked.
    pub fn mark_unlinked_handles(&self, ino: u64) {
        for h in self.handles.shared_writables(|h| h.ino == ino) {
            if let Some(tw) = h.lock_slot().as_deref_mut() {
                tw.mark_unlinked();
            }
        }
    }

    pub(crate) fn resolve_abs(
        &self,
        ino: u64,
    ) -> std::result::Result<(PathBuf, PathBuf), VfsErrno> {
        let rel = self.inodes.get_live_rel(ino).ok_or(errno::ENOENT)?;
        let abs = self.lower_dir.join(&rel);
        Ok((rel, abs))
    }

    pub(crate) fn resolve_child_with_parent(
        &self,
        parent: u64,
        name: &OsStr,
    ) -> std::result::Result<(PathBuf, PathBuf, PathBuf), VfsErrno> {
        validate_child_name(name)?;
        let parent_rel = self.inodes.get_live_rel(parent).ok_or(errno::ENOENT)?;
        let rel = parent_rel.join(name);
        let abs = self.lower_dir.join(&rel);
        Ok((parent_rel, rel, abs))
    }

    pub(crate) fn resolve_child(
        &self,
        parent: u64,
        name: &OsStr,
    ) -> std::result::Result<(PathBuf, PathBuf), VfsErrno> {
        let (_, rel, abs) = self.resolve_child_with_parent(parent, name)?;
        Ok((rel, abs))
    }

    pub(crate) fn route_for(
        &self,
        rel: &Path,
    ) -> std::result::Result<(RelPath, PathRoute), VfsErrno> {
        let rel_path = path_to_relpath(rel)?;
        let route = match &self.intercept {
            Some(ctx) => ctx.shared.route(&rel_path),
            None => PathRoute::GitProtected,
        };
        Ok((rel_path, route))
    }

    pub(crate) fn stat_tracked_writable(
        &self,
        ino: u64,
        tw: &TrackedWritableState,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        let base_meta = match (&tw.lower_file, &tw.staged) {
            (Some(lf), _) => lf.metadata().map_err(|e| io_errno(&e))?,
            (None, Some(st)) => self
                .resolve_abs(ino)
                .ok()
                .and_then(|(_, abs)| fs::symlink_metadata(&abs).ok())
                .map_or_else(|| st.file().metadata().map_err(|e| io_errno(&e)), Ok)?,
            (None, None) => return Err(errno::EBADF),
        };
        let mut attr = metadata_to_vfs_attr(ino, &base_meta);
        if tw.dirty
            && let Some(ref st) = tw.staged
        {
            attr.size = st.len();
            attr.blocks = st.len().div_ceil(512);
            attr.perm = st.mode() as u16;
            if let Ok(st_meta) = st.file().metadata() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    attr.atime = system_time_from_unix(st_meta.atime(), st_meta.atime_nsec());
                    attr.mtime = system_time_from_unix(st_meta.mtime(), st_meta.mtime_nsec());
                }
                #[cfg(not(unix))]
                {
                    if let Ok(at) = st_meta.accessed() {
                        attr.atime = at;
                    }
                    if let Ok(mt) = st_meta.modified() {
                        attr.mtime = mt;
                    }
                }
            }
        } else {
            if let Some(ref st) = tw.staged {
                attr.size = st.len();
                attr.blocks = st.len().div_ceil(512);
            }
            attr.perm = (tw.pending_mode & 0o7777) as u16;
        }
        Ok(attr)
    }

    /// Computes [`VfsAttr`] for an open `handle` (reflecting staged size, mode, and `atime`/`mtime` when dirty).
    pub fn stat_handle(
        &self,
        ino: u64,
        handle: &OpenHandle,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        match &handle.kind {
            HandleKind::Passthrough { file, .. }
            | HandleKind::Bypassed { file, .. }
            | HandleKind::TrackedReadOnly { file, .. } => {
                let meta = file.metadata().map_err(|e| io_errno(&e))?;
                Ok(metadata_to_vfs_attr(ino, &meta))
            }
            HandleKind::TrackedWritable(tw) => self.stat_tracked_writable(ino, tw),
        }
    }

    pub(crate) fn stat_handle_by_id(
        &self,
        ino: u64,
        id: u64,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        match self.handles.get(id).ok_or(errno::EBADF)? {
            HandleEntry::Local(h) => self.stat_handle(ino, &h.read()),
            HandleEntry::SharedWritable(h) => {
                let guard = h.lock_slot();
                self.stat_tracked_writable(ino, guard.as_deref().ok_or(errno::EBADF)?)
            }
        }
    }

    /// Queries [`VfsAttr`] by `fh` or live `ino` (falling back to open handles if `ino` was unlinked).
    pub fn stat_ino_or_fh(
        &self,
        ino: u64,
        fh: Option<u64>,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        if let Some(id) = fh {
            return self.stat_handle_by_id(ino, id);
        }
        match self.resolve_abs(ino) {
            Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                Ok(meta) => Ok(metadata_to_vfs_attr(ino, &meta)),
                Err(e) if io_errno(&e) == errno::ENOENT => {
                    let id = self.find_open_handle_id(ino).ok_or(errno::ENOENT)?;
                    self.stat_handle_by_id(ino, id)
                }
                Err(e) => Err(io_errno(&e)),
            },
            Err(e) if e == errno::ENOENT => {
                let id = self.find_open_handle_id(ino).ok_or(errno::ENOENT)?;
                self.stat_handle_by_id(ino, id)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) fn resolve_setattr_target(
        &self,
        ino: u64,
        fh: Option<u64>,
    ) -> std::result::Result<SetattrTarget, VfsErrno> {
        if let Some(id) = fh {
            let handle = self.handles.get_local(id).ok_or(errno::EBADF)?;
            return Ok(SetattrTarget::Handle(handle));
        }
        let open_handle = || {
            self.find_open_handle_id(ino)
                .and_then(|id| self.handles.get_local(id))
                .map(SetattrTarget::Handle)
                .ok_or(errno::ENOENT)
        };
        match self.resolve_abs(ino) {
            Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                Ok(_) => Ok(SetattrTarget::Path(abs)),
                Err(e) if io_errno(&e) == errno::ENOENT => open_handle(),
                Err(e) => Err(io_errno(&e)),
            },
            Err(e) if e == errno::ENOENT => open_handle(),
            Err(err) => Err(err),
        }
    }
}
