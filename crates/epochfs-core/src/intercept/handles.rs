//! OS-neutral VFS open-handle state machine, `nlookup`/inode pin accounting, and per-view
//! [`ViewSessionCore`] state.

use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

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
    pub writer_pids: Vec<u32>,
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
    ) -> std::result::Result<std::result::Result<(), VfsErrno>, VfsErrno> {
        let st = self.staged.as_mut().ok_or(errno::EIO)?;
        let outcome = st
            .promote_to_lower_outcome(
                staging,
                abs,
                Some(st.mode()),
                fsync_requested,
                self.pending_atime,
                self.pending_mtime,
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
        let dir_sync_res = self.promote_staged_and_refresh_lower(staging, abs, fsync_requested)?;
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
            HandleKind::TrackedWritable(tw) => pid == tw.owner_pid || tw.writer_pids.contains(&pid),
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

#[derive(Debug)]
pub(crate) enum HandleEntry {
    Local(Box<OpenHandle>),
    SharedWritable {
        ino: u64,
        actor_id: ActorId,
        session_id: SessionId,
        slot: SharedWritableSlot,
    },
}

/// Per-view open file-handle table storing local handles directly and `TrackedWritable` handles
/// in shared slots coordinated across views via [`ActiveHandleRegistry`].
#[derive(Debug, Default)]
pub struct HandleTable {
    pub(crate) entries: HashMap<u64, HandleEntry>,
    pub(crate) checked_out: Option<(u64, OpenHandle)>,
    pub(crate) readonly_fhs: HashSet<u64>,
    pub(crate) streaming_readahead_fhs: HashSet<u64>,
}

impl HandleTable {
    /// Creates an empty [`HandleTable`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn check_in(&mut self) {
        let Some((fh, open_handle)) = self.checked_out.take() else {
            return;
        };
        match (self.entries.get_mut(&fh), open_handle.kind) {
            (Some(HandleEntry::SharedWritable { slot, .. }), HandleKind::TrackedWritable(tw)) => {
                tw.dirty_flag.store(tw.dirty, Ordering::Release);
                if tw.unlinked {
                    tw.unlinked_flag.store(true, Ordering::Release);
                }
                let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some(tw);
            }
            (Some(entry @ HandleEntry::Local(_)), kind) => {
                *entry = HandleEntry::Local(Box::new(OpenHandle {
                    ino: open_handle.ino,
                    kind,
                }));
            }
            _ => {}
        }
    }

    /// Returns `true` when `fh` is present in this view's handle table.
    #[must_use]
    pub fn contains_key(&self, fh: &u64) -> bool {
        self.entries.contains_key(fh)
    }

    /// Mutably borrows the [`OpenHandle`] for `fh` (checking out shared `TrackedWritable` state
    /// until the next mutable operation on this table).
    pub fn get_mut(&mut self, fh: &u64) -> Option<&mut OpenHandle> {
        self.check_in();
        match self.entries.get_mut(fh)? {
            HandleEntry::Local(h) => Some(h.as_mut()),
            HandleEntry::SharedWritable { ino, slot, .. } => {
                let tw = slot.lock().unwrap_or_else(|e| e.into_inner()).take()?;
                self.checked_out = Some((
                    *fh,
                    OpenHandle {
                        ino: *ino,
                        kind: HandleKind::TrackedWritable(tw),
                    },
                ));
                self.checked_out.as_mut().map(|(_, h)| h)
            }
        }
    }

    pub(crate) fn shared_writable_session_key(&self, fh: u64) -> Option<(u64, ActorId, SessionId)> {
        match self.entries.get(&fh)? {
            HandleEntry::SharedWritable {
                ino,
                actor_id,
                session_id,
                ..
            } => Some((*ino, actor_id.clone(), session_id.clone())),
            HandleEntry::Local(_) => None,
        }
    }

    pub(crate) fn get_entry(&self, fh: u64) -> Option<&HandleEntry> {
        self.entries.get(&fh)
    }

    pub(crate) fn mark_readonly(&mut self, fh: u64, is_readonly: bool) {
        if is_readonly {
            self.readonly_fhs.insert(fh);
        } else {
            self.readonly_fhs.remove(&fh);
        }
    }

    pub(crate) fn is_readonly(&self, fh: u64) -> bool {
        if self.readonly_fhs.contains(&fh) {
            return true;
        }
        matches!(
            self.entries.get(&fh),
            Some(HandleEntry::Local(h)) if matches!(h.kind, HandleKind::TrackedReadOnly { .. })
        )
    }

    pub(crate) fn get_entry_mut(&mut self, fh: u64) -> Option<&mut HandleEntry> {
        self.check_in();
        self.entries.get_mut(&fh)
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

pub(crate) enum SetattrTarget<'a> {
    Handle(&'a File),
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
#[derive(Debug)]
pub struct ViewSessionCore {
    pub(crate) view_id: String,
    pub(crate) lower_dir: PathBuf,
    pub inodes: Arc<SharedInodeTable>,
    pub(crate) nlookup: HashMap<u64, u64>,
    pub handles: HandleTable,
    pub(crate) dir_handles: HashMap<u64, Vec<DirEntryInfo>>,
    next_fh: u64,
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
            nlookup: HashMap::new(),
            handles: HandleTable::new(),
            dir_handles: HashMap::new(),
            next_fh: 1,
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
            nlookup: HashMap::new(),
            handles: HandleTable::new(),
            dir_handles: HashMap::new(),
            next_fh: 1,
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
    pub fn destroy(&mut self) {
        self.release_all_view_pins();
        if let Some(ctx) = &self.intercept {
            if Arc::strong_count(&ctx.shared) == 1 {
                ctx.shared.shutdown();
            } else {
                let _ = ctx.shared.engine.flush_all();
            }
        }
    }

    /// Allocates a file-handle ID (globally unique across all views when intercepted).
    pub fn alloc_fh(&mut self) -> u64 {
        if let Some(ctx) = &self.intercept {
            ctx.shared.staging.alloc_fh()
        } else {
            let fh = self.next_fh;
            self.next_fh += 1;
            fh
        }
    }

    /// Increments kernel `nlookup` reference count for `ino`, pinning `ino` on `0 -> 1`.
    pub fn bump_nlookup(&mut self, ino: u64) {
        let entry = self.nlookup.entry(ino).or_insert(0);
        let was_zero = *entry == 0;
        *entry = entry.saturating_add(1);
        if was_zero {
            self.inodes.pin(ino);
        }
    }

    /// Decrements kernel `nlookup` reference count for `ino` by `delta`, unpinning `ino` on `-> 0`.
    pub fn release_nlookup(&mut self, ino: u64, delta: u64) {
        if delta == 0 {
            return;
        }
        if let Some(count) = self.nlookup.get_mut(&ino) {
            *count = count.saturating_sub(delta);
            if *count == 0 {
                self.nlookup.remove(&ino);
                self.inodes.unpin(ino);
            }
        }
    }

    pub(crate) fn undo_lookup(&mut self, ino: u64) {
        self.release_nlookup(ino, 1);
    }

    pub(crate) fn rollback_created_lookup(&mut self, ino: u64) {
        self.undo_lookup(ino);
        self.inodes.remove_ino_if_unpinned(ino);
    }

    /// Inserts `handle` at `fh`, pinning its inode in `SharedInodeTable` and registering
    /// `TrackedWritable` handles in [`ActiveHandleRegistry`].
    pub fn insert_handle(&mut self, fh: u64, handle: OpenHandle) {
        self.handles.check_in();
        let ino = handle.ino;
        self.inodes.pin(ino);
        let (table_entry, reg_entry) = match handle.kind {
            HandleKind::TrackedWritable(tw) => {
                tw.dirty_flag.store(tw.dirty, Ordering::Release);
                if tw.unlinked {
                    tw.unlinked_flag.store(true, Ordering::Release);
                }
                let actor_id = tw.open_identity.actor_id.clone();
                let session_id = tw.open_identity.session_id.clone();
                let slot: SharedWritableSlot = Arc::new(Mutex::new(None));
                let active = tw.active_entry(fh, ino, self.view_id.clone(), Arc::clone(&slot));
                *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(tw);
                (
                    HandleEntry::SharedWritable {
                        ino,
                        actor_id,
                        session_id,
                        slot,
                    },
                    Some(active),
                )
            }
            other => (
                HandleEntry::Local(Box::new(OpenHandle { ino, kind: other })),
                None,
            ),
        };
        if let Some(prev) = self.handles.entries.insert(fh, table_entry) {
            match prev {
                HandleEntry::SharedWritable { ino: prev_ino, .. } => {
                    if let Some(ctx) = &self.intercept {
                        ctx.shared.active_handles.unregister(fh);
                    }
                    self.inodes.unpin(prev_ino);
                }
                HandleEntry::Local(prev_h) => {
                    self.inodes.unpin(prev_h.ino);
                }
            }
        }
        if let Some(entry) = reg_entry
            && let Some(ctx) = &self.intercept
        {
            ctx.shared.active_handles.register(entry);
        }
    }

    /// Removes `fh` from the handle table, unpinning its inode in `SharedInodeTable` and
    /// unregistering any `TrackedWritable` entry from [`ActiveHandleRegistry`].
    pub fn remove_handle(&mut self, fh: u64) -> Option<OpenHandle> {
        self.handles.check_in();
        self.handles.readonly_fhs.remove(&fh);
        self.handles.streaming_readahead_fhs.remove(&fh);
        let removed = self.handles.entries.remove(&fh)?;
        match removed {
            HandleEntry::SharedWritable { ino, slot, .. } => {
                if let Some(ctx) = &self.intercept {
                    ctx.shared.active_handles.unregister(fh);
                }
                self.inodes.unpin(ino);
                let tw = slot.lock().unwrap_or_else(|e| e.into_inner()).take()?;
                Some(OpenHandle {
                    ino,
                    kind: HandleKind::TrackedWritable(tw),
                })
            }
            HandleEntry::Local(h) => {
                self.inodes.unpin(h.ino);
                Some(*h)
            }
        }
    }

    /// Releases all open handles, `nlookup` pins, and cached directory handles held by this view.
    pub fn release_all_view_pins(&mut self) {
        self.handles.check_in();
        self.handles.readonly_fhs.clear();
        self.handles.streaming_readahead_fhs.clear();
        for (fh, entry) in self.handles.entries.drain() {
            match entry {
                HandleEntry::SharedWritable { ino, .. } => {
                    if let Some(ctx) = &self.intercept {
                        ctx.shared.active_handles.unregister(fh);
                    }
                    self.inodes.unpin(ino);
                }
                HandleEntry::Local(h) => {
                    self.inodes.unpin(h.ino);
                }
            }
        }
        for (ino, count) in self.nlookup.drain() {
            if count > 0 {
                self.inodes.unpin(ino);
            }
        }
        self.dir_handles.clear();
    }

    /// Finds a local open handle for `ino` (or a currently checked-out handle).
    #[must_use]
    pub fn find_open_handle(&self, ino: u64) -> Option<&OpenHandle> {
        if let Some((_, ref co_h)) = self.handles.checked_out
            && co_h.ino == ino
            && matches!(co_h.kind, HandleKind::TrackedWritable(_))
        {
            return Some(co_h);
        }
        let mut fallback = None;
        if let Some((_, ref co_h)) = self.handles.checked_out
            && co_h.ino == ino
        {
            fallback = Some(co_h);
        }
        for entry in self.handles.entries.values() {
            if let HandleEntry::Local(h) = entry
                && h.ino == ino
            {
                if matches!(h.kind, HandleKind::TrackedWritable(_)) {
                    return Some(h);
                }
                if fallback.is_none() {
                    fallback = Some(h);
                }
            }
        }
        fallback
    }

    /// Finds an open handle ID for `ino`, preferring `TrackedWritable` over read-only/passthrough handles.
    #[must_use]
    pub fn find_open_handle_id(&self, ino: u64) -> Option<u64> {
        let mut fallback = None;
        for (&id, entry) in &self.handles.entries {
            match entry {
                HandleEntry::SharedWritable { ino: entry_ino, .. } if *entry_ino == ino => {
                    return Some(id);
                }
                HandleEntry::Local(h) if h.ino == ino => {
                    if matches!(h.kind, HandleKind::TrackedWritable(_)) {
                        return Some(id);
                    }
                    if fallback.is_none() {
                        fallback = Some(id);
                    }
                }
                _ => {}
            }
        }
        fallback
    }

    pub(crate) fn stat_open_staged_handle_for_pid(
        &self,
        ino: u64,
        pid: u32,
    ) -> Option<std::result::Result<VfsAttr, VfsErrno>> {
        if let Some((_, ref co_h)) = self.handles.checked_out
            && co_h.ino == ino
            && let HandleKind::TrackedWritable(tw) = &co_h.kind
            && tw.staged.is_some()
            && tw.dirty
            && !tw.is_detached()
            && !tw.is_unlinked()
            && co_h.kind.should_flush(pid)
        {
            return Some(self.stat_tracked_writable(ino, tw));
        }
        for (&fh, entry) in &self.handles.entries {
            if self
                .handles
                .checked_out
                .as_ref()
                .is_some_and(|(co_fh, _)| *co_fh == fh)
            {
                continue;
            }
            if let HandleEntry::SharedWritable {
                ino: entry_ino,
                slot,
                ..
            } = entry
                && *entry_ino == ino
            {
                let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(tw) = guard.as_deref()
                    && tw.staged.is_some()
                    && tw.dirty
                    && !tw.is_detached()
                    && !tw.is_unlinked()
                    && (pid == tw.owner_pid || tw.writer_pids.contains(&pid))
                {
                    return Some(self.stat_tracked_writable(ino, tw));
                }
            }
        }
        None
    }

    /// Marks any open `TrackedWritable` handles for `ino` in this view as unlinked.
    pub fn mark_unlinked_handles(&mut self, ino: u64) {
        self.handles.check_in();
        for entry in self.handles.entries.values() {
            if let HandleEntry::SharedWritable {
                ino: entry_ino,
                slot,
                ..
            } = entry
                && *entry_ino == ino
                && let Some(tw) = slot
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_deref_mut()
            {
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
        if let Some((co_fh, ref co_h)) = self.handles.checked_out
            && co_fh == id
        {
            return self.stat_handle(ino, co_h);
        }
        match self.handles.get_entry(id).ok_or(errno::EBADF)? {
            HandleEntry::Local(h) => self.stat_handle(ino, h),
            HandleEntry::SharedWritable { slot, .. } => {
                let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                let tw = guard.as_deref().ok_or(errno::EBADF)?;
                self.stat_tracked_writable(ino, tw)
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
    ) -> std::result::Result<SetattrTarget<'_>, VfsErrno> {
        if let Some(id) = fh {
            if let Some((co_fh, ref co_h)) = self.handles.checked_out
                && co_fh == id
            {
                let file = co_h.raw_lower_file().ok_or(errno::EBADF)?;
                return Ok(SetattrTarget::Handle(file));
            }
            let HandleEntry::Local(handle) = self.handles.get_entry(id).ok_or(errno::EBADF)? else {
                return Err(errno::EBADF);
            };
            let file = handle.raw_lower_file().ok_or(errno::EBADF)?;
            return Ok(SetattrTarget::Handle(file));
        }
        match self.resolve_abs(ino) {
            Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                Ok(_) => Ok(SetattrTarget::Path(abs)),
                Err(e) if io_errno(&e) == errno::ENOENT => self
                    .find_open_handle(ino)
                    .and_then(OpenHandle::raw_lower_file)
                    .map(SetattrTarget::Handle)
                    .ok_or(errno::ENOENT),
                Err(e) => Err(io_errno(&e)),
            },
            Err(e) if e == errno::ENOENT => self
                .find_open_handle(ino)
                .and_then(OpenHandle::raw_lower_file)
                .map(SetattrTarget::Handle)
                .ok_or(errno::ENOENT),
            Err(err) => Err(err),
        }
    }
}
