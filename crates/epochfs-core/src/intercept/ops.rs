//! Platform-independent intercepted VFS operations implemented on [`ViewSessionCore`].

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::coalesce::{DraftEvent, PathRoute};
use crate::concurrency::{
    LockKey, LockMode, MultiLockGuard, TombstoneRecord, format_conflict_sidecar_rel,
    materialize_conflict_sidecar,
};
use crate::fsutil::hash_file_blake3;
use crate::git_bridge::{
    classify_relevant_git_removal, classify_relevant_git_rename, is_relevant_git_file,
    virtualized_worktree_dot_git_bytes,
};
use crate::model::{
    ActorId, BranchId, ConcurrencyEventMeta, ConflictEventMeta, ConflictMode, ConflictStatus,
    ContentHash, EventMeta, FileKind, FileState, InodeId, OpKind, RelPath, SessionId,
    WorkspaceEvent,
};
use crate::platform::{AttributedIdentity, BackingIo, CacheInvalidationOp};
use crate::runtime::{ROOT_INODE_ID, SharedInodeTable};
use crate::staging::{
    PendingFileTime, apply_file_times, is_internal_promote_name, metadata_mode,
    remove_file_clearing_readonly,
};

use super::backing::{
    CacheTier, LocalBackingIo, VfsAttr, VfsEntryKind, VfsErrno, advise_sequential_read,
    apply_fd_utimens, apply_handle_setattr, apply_path_setattr, apply_path_utimens,
    capture_state_from_path, capture_tracked_state_cached, capture_tracked_state_with_head,
    check_chown_noop, create_exclusive_with_mode, create_lower_dir_with_mode, epoch_err_errno,
    errno, execute_lower_rename, io_errno, map_vfs_entry_kind, metadata_to_vfs_attr,
    metadata_uid_gid, open_flags, open_or_create_untracked, open_with_raw_flags,
    read_up_to_at_into, remove_lower_entry, sync_file_compat, validate_rename_flags, write_all_at,
};
use super::handles::{
    DirEntryInfo, HandleEntry, HandleKind, OpenHandle, SessionInodeGuard, SetattrSpec,
    SetattrTarget, SharedWritableSlot, TrackedOpenMode, TrackedWritableState, ViewSessionCore,
    path_to_relpath, record_writer_pid,
};
use super::{SharedInterceptRuntime, ViewInterceptContext, now_unix_ms, now_unix_ns};

#[cfg(unix)]
const EAGAIN_ERRNO: VfsErrno = libc::EAGAIN;
#[cfg(not(unix))]
const EAGAIN_ERRNO: VfsErrno = 11;

/// Thread-safe handle clone for a `SharedWritable` file allowing opt-in concurrent FUSE worker
/// pools to execute `write`/`read`/`flush`/`fsync`/`release` without holding per-view locks.
#[derive(Debug, Clone)]
pub struct DetachedWritableHandle {
    pub ino: u64,
    pub fh: u64,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    slot: SharedWritableSlot,
    ctx: ViewInterceptContext,
}

impl DetachedWritableHandle {
    /// Writes `data` at `offset` directly into the handle's isolated stage without holding
    /// any per-view `ViewSessionCore` lock.
    pub fn write(
        &self,
        caller_pid: u32,
        offset: i64,
        data: &[u8],
    ) -> std::result::Result<u32, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        let shared = &self.ctx.shared;
        let _restore_guard = shared.read_restore_barrier();
        let _session_lock =
            shared
                .session_inode_locks
                .acquire(self.ino, &self.actor_id, &self.session_id);
        let ino_is_live = shared.inodes.is_live(self.ino);
        let mut guard = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        let tw = guard.as_deref_mut().ok_or(errno::EBADF)?;
        if tw.is_detached() {
            return Err(errno::ESTALE);
        }
        if tw.is_unlinked() || !ino_is_live {
            tw.mark_unlinked();
            tw.wrote_after_unlink = true;
        }
        let st = tw
            .ensure_staged(&shared.staging, self.fh, false)
            .map_err(|e| io_errno(&e))?;
        let written = st.write_at(offset as u64, data).map_err(|e| io_errno(&e))?;
        record_writer_pid(&mut tw.writer_pids, caller_pid);
        tw.mark_dirty();
        tw.write_ops = tw.write_ops.saturating_add(1);
        if written > 0 {
            tw.pending_mtime = PendingFileTime::Omit;
        }
        Ok(written as u32)
    }

    /// Reads up to `size` bytes at `offset` into `buf` without holding per-view locks.
    pub fn read_into(
        &self,
        offset: i64,
        size: u32,
        buf: &mut Vec<u8>,
    ) -> std::result::Result<usize, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        let (n, pending) = {
            let guard = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            let tw = guard.as_deref().ok_or(errno::EBADF)?;
            if tw.is_detached() {
                return Err(errno::ESTALE);
            }
            if let Some(ref st) = tw.staged {
                let n = read_up_to_at_into(st.file(), offset as u64, size, buf)?;
                (n, None)
            } else if let Some(ref lf) = tw.lower_file {
                let n = read_up_to_at_into(lf, offset as u64, size, buf)?;
                let pending = if !tw.dirty_flag.load(Ordering::Acquire)
                    && !tw.had_trunc
                    && tw.base_exists
                    && !tw.opened_rel_path.is_root()
                    && let Some(hash) = tw.base_hash
                {
                    Some((tw.open_identity.clone(), tw.opened_rel_path.clone(), hash))
                } else {
                    None
                };
                (n, pending)
            } else {
                return Err(errno::EBADF);
            }
        };
        if let Some((open_identity, opened_rel_path, hash)) = pending {
            let shared = &self.ctx.shared;
            if !shared.concurrency.is_readset_recorded(
                &open_identity.session_id,
                &shared.branch_id,
                &opened_rel_path,
                hash,
            ) {
                self.ctx
                    .on_external_access_with_identity(&opened_rel_path, &open_identity)?;
                let seq = shared.engine.current_branch_seq(&shared.branch_id);
                shared.engine.record_pending_readset(
                    &open_identity.session_id,
                    &shared.branch_id,
                    &opened_rel_path,
                    hash,
                    seq,
                    &open_identity.actor_id,
                    &open_identity.tool.tool_name,
                    open_identity.trust_level,
                );
                shared.concurrency.mark_readset_recorded(
                    &open_identity.session_id,
                    &shared.branch_id,
                    &opened_rel_path,
                    hash,
                );
            }
        }
        Ok(n)
    }

    /// Seals this writable handle (CAS + atomic promote + WAL/SQLite commit + optional `fsync`)
    /// completely outside per-view locks, dispatching kernel cache invalidations after releasing
    /// all core locks.
    pub fn seal(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fsync_requested: bool,
        is_release: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let shared = &self.ctx.shared;
        let mut inval = CacheInvalidationBatch::default();
        let res = {
            let _restore_guard = shared.read_restore_barrier();
            let seal_res = {
                let _session_lock =
                    shared
                        .session_inode_locks
                        .acquire(self.ino, &self.actor_id, &self.session_id);
                if is_release {
                    let mut guard = self.slot.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(tw) = guard.as_deref_mut()
                        && tw.is_detached()
                    {
                        if let Some(st) = tw.staged.take() {
                            let _ = st.discard();
                        }
                        return Ok(());
                    }
                }
                if fsync_requested
                    && let Some(tw) = self
                        .slot
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .as_deref_mut()
                {
                    tw.explicit_fsynced = true;
                }
                seal_shared_tracked_slot(
                    &self.slot,
                    &self.ctx,
                    (caller_pid, caller_uid),
                    (self.fh, self.ino),
                    (fsync_requested, is_release, true),
                    &mut inval,
                )
            };
            if seal_res.is_ok() && shared.is_linked_worktree_mode() {
                shared.poll_linked_worktree_git_change_with(|| {
                    self.ctx.resolve_caller(caller_pid, caller_uid)
                })?;
            }
            if seal_res.is_ok() && fsync_requested {
                shared
                    .flush_pending_readsets_sync()
                    .map_err(|_| errno::EIO)?;
            }
            seal_res
        };
        inval.dispatch(shared);
        res
    }

    /// Returns `true` if `caller_pid` is allowed to trigger `flush` sealing for this handle.
    #[must_use]
    pub fn should_flush(&self, caller_pid: u32) -> bool {
        let guard = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .as_deref()
            .is_some_and(|tw| caller_pid == tw.owner_pid || tw.writer_pids.contains(&caller_pid))
    }
}

fn verify_open_trunc_permissions(
    abs: &Path,
    meta: &fs::Metadata,
    caller_uid: u32,
    need_read: bool,
) -> std::result::Result<(), VfsErrno> {
    if meta.file_type().is_dir() {
        return Err(errno::EISDIR);
    }
    if meta.file_type().is_symlink() {
        return Err(errno::ELOOP);
    }
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::MetadataExt;
        if caller_uid != 0 {
            let mode = meta.mode() & 0o7777;
            if caller_uid == meta.uid() {
                if (mode & 0o200) == 0 || (need_read && (mode & 0o400) == 0) {
                    return Err(errno::EACCES);
                }
            } else {
                let c_path = CString::new(abs.as_os_str().as_bytes()).map_err(|_| errno::EINVAL)?;
                let amode = if need_read {
                    libc::R_OK | libc::W_OK
                } else {
                    libc::W_OK
                };
                // SAFETY: `c_path` is a valid NUL-terminated path string.
                if unsafe { libc::access(c_path.as_ptr(), amode) } != 0 {
                    return Err(io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(errno::EACCES));
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (abs, caller_uid, need_read);
        if meta.permissions().readonly() {
            return Err(errno::EACCES);
        }
    }
    Ok(())
}

fn capture_runtime_tracked_state(
    abs: &Path,
    rel_path: &RelPath,
    shared: &SharedInterceptRuntime,
) -> io::Result<FileState> {
    capture_tracked_state_cached(
        abs,
        rel_path,
        &shared.cas,
        &shared.engine,
        &shared.branch_id,
        &shared.tracked_hash_cache,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn record_tracked_readonly_read(
    ctx: &ViewInterceptContext,
    ino: u64,
    rel_path: &RelPath,
    committed_state: &FileState,
    open_identity: &AttributedIdentity,
    active_cross_writers: &[crate::model::InFlightHandleInfo],
    recorded_read_gen: u64,
) -> std::result::Result<u64, VfsErrno> {
    let Some(hash) = committed_state.content_hash else {
        return Ok(recorded_read_gen);
    };
    let cur_gen = ctx.shared.concurrency.readset_generation();
    if recorded_read_gen == cur_gen {
        return Ok(cur_gen);
    }
    let (already_recorded, checked_gen) = ctx.shared.concurrency.check_readset_recorded(
        &open_identity.session_id,
        &ctx.shared.branch_id,
        rel_path,
        hash,
    );
    let need_readset = !already_recorded;
    let need_read_ev = !active_cross_writers.is_empty()
        && !ctx.shared.concurrency.is_concurrent_read_event_emitted(
            &open_identity.session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
        );
    if need_readset {
        ctx.on_external_access_with_identity(rel_path, open_identity)?;
    }
    let settled_gen = if need_read_ev {
        let seq = ctx
            .shared
            .engine
            .with_journal_mut(false, |journal| {
                let emit_read_ev = !ctx.shared.concurrency.is_concurrent_read_event_emitted(
                    &open_identity.session_id,
                    &ctx.shared.branch_id,
                    rel_path,
                    hash,
                );
                if emit_read_ev {
                    let ev = DraftEvent::from_identity(
                        open_identity,
                        OpKind::Read,
                        ctx.shared.branch_id.clone(),
                        rel_path.clone(),
                        InodeId(ino),
                        committed_state.clone(),
                        committed_state.clone(),
                    )
                    .with_meta(EventMeta {
                        coalesced_count: 1,
                        audit_reason: Some("concurrent_active_writer".to_string()),
                        concurrency: Some(ConcurrencyEventMeta {
                            concurrent_active_writer: true,
                            active_writers: active_cross_writers.to_vec(),
                            ..Default::default()
                        }),
                        ..EventMeta::default()
                    })
                    .into_workspace_event();
                    let receipt = journal.commit(vec![ev])?;
                    ctx.shared.concurrency.mark_concurrent_read_event_emitted(
                        &open_identity.session_id,
                        &ctx.shared.branch_id,
                        rel_path,
                        hash,
                    );
                    Ok(receipt.seqs[0])
                } else {
                    Ok(journal
                        .db()
                        .max_seq_for_branch(&ctx.shared.branch_id)?
                        .unwrap_or(0))
                }
            })
            .map_err(|_| errno::EIO)?;
        if need_readset {
            ctx.shared.engine.record_pending_readset(
                &open_identity.session_id,
                &ctx.shared.branch_id,
                rel_path,
                hash,
                seq,
                &open_identity.actor_id,
                &open_identity.tool.tool_name,
                open_identity.trust_level,
            );
            ctx.shared.concurrency.mark_readset_recorded(
                &open_identity.session_id,
                &ctx.shared.branch_id,
                rel_path,
                hash,
            )
        } else {
            checked_gen
        }
    } else if need_readset {
        let seq = ctx.shared.engine.current_branch_seq(&ctx.shared.branch_id);
        ctx.shared.engine.record_pending_readset(
            &open_identity.session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
            seq,
            &open_identity.actor_id,
            &open_identity.tool.tool_name,
            open_identity.trust_level,
        );
        ctx.shared.concurrency.mark_readset_recorded(
            &open_identity.session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
        )
    } else {
        checked_gen
    };
    Ok(settled_gen)
}

#[derive(Debug, Default)]
struct CacheInvalidationBatch {
    ops: Vec<CacheInvalidationOp>,
}

impl CacheInvalidationBatch {
    fn push_inode(&mut self, exclude_view: Option<&str>, ino: u64) {
        if ino == 0 {
            return;
        }
        let item = CacheInvalidationOp::Inode {
            exclude_view: exclude_view.map(str::to_owned),
            ino,
        };
        if !self.ops.contains(&item) {
            self.ops.push(item);
        }
    }

    fn push_entry(&mut self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr) {
        if parent_ino == 0 || name.is_empty() {
            return;
        }
        let item = CacheInvalidationOp::Entry {
            exclude_view: exclude_view.map(str::to_owned),
            parent_ino,
            name: name.to_os_string(),
        };
        if !self.ops.contains(&item) {
            self.ops.push(item);
        }
    }

    fn dispatch(self, shared: &SharedInterceptRuntime) {
        if self.ops.is_empty() {
            return;
        }
        shared.cache_invalidator().invalidate_batch(&self.ops);
    }
}

const MAX_CREATE_RETRIES: usize = 64;

fn sorted_prefix_entries(inodes: &SharedInodeTable, prefix: &Path) -> Vec<(u64, PathBuf)> {
    let mut entries = inodes.collect_prefix_entries(prefix);
    entries.sort();
    entries
}

enum OpenTrackedOutcome {
    Opened(u64, u32),
    RelChanged,
}

enum CreateLock<'a> {
    Acquired(MultiLockGuard<'a>),
    Retry,
}

fn push_path_and_ancestors(keys: &mut Vec<(LockKey, LockMode)>, rel_path: &RelPath) {
    keys.push((LockKey::Path(rel_path.clone()), LockMode::Exclusive));
    let s = rel_path.as_str();
    for (idx, ch) in s.char_indices() {
        if ch == '/'
            && let Ok(ancestor) = RelPath::new(&s[..idx])
        {
            keys.push((LockKey::Path(ancestor), LockMode::Shared));
        }
    }
}

fn path_and_inode_lock_keys(rel_path: &RelPath, ino: u64) -> Vec<(LockKey, LockMode)> {
    let mut keys = vec![(LockKey::Inode(ino), LockMode::Exclusive)];
    push_path_and_ancestors(&mut keys, rel_path);
    keys
}

fn collect_create_lock_keys(parent: u64, rel_path: &RelPath) -> Vec<(LockKey, LockMode)> {
    path_and_inode_lock_keys(rel_path, parent)
}

enum SealAction {
    None,
    SyncLowerAndFlushTracked(RelPath),
    BypassSeal {
        matched_rule: String,
        group_prefix: RelPath,
        open_identity: Option<AttributedIdentity>,
    },
    GitObserve {
        open_identity: AttributedIdentity,
    },
    CommitImmediate(Box<WorkspaceEvent>),
}

type PendingReadSetRecord = (AttributedIdentity, RelPath, ContentHash);

impl ViewSessionCore {
    fn lock_handle_session_inode<'a>(
        &self,
        shared: Option<&'a Arc<SharedInterceptRuntime>>,
        fh: u64,
    ) -> Option<SessionInodeGuard<'a>> {
        let shared = shared?;
        let (ino, actor_id, session_id) = self.handles.shared_writable_session_key(fh)?;
        Some(
            shared
                .session_inode_locks
                .acquire(ino, &actor_id, &session_id),
        )
    }

    fn acquire_create_lock<'a>(
        &self,
        shared: &'a SharedInterceptRuntime,
        parent: u64,
        name: &OsStr,
        rel: &Path,
        rel_path: &RelPath,
        expected_route: &PathRoute,
    ) -> std::result::Result<CreateLock<'a>, VfsErrno> {
        let lock = shared
            .concurrency
            .acquire_with_modes(collect_create_lock_keys(parent, rel_path));
        let Some(live_parent_rel) = self.inodes.get_live_rel(parent) else {
            return Err(errno::ENOENT);
        };
        let current_rel = live_parent_rel.join(name);
        if current_rel != rel {
            return Ok(CreateLock::Retry);
        }
        let (current_rel_path, current_route) = self.route_for(&current_rel)?;
        let same_route =
            std::mem::discriminant(&current_route) == std::mem::discriminant(expected_route);
        if !same_route || current_rel_path != *rel_path {
            return Ok(CreateLock::Retry);
        }
        if matches!(expected_route, PathRoute::Tracked) {
            shared.flush_path_or_prefix_errno(rel_path)?;
        }
        Ok(CreateLock::Acquired(lock))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_metadata_event(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        op: OpKind,
        branch_id: BranchId,
        rel_path: RelPath,
        before_state: FileState,
        after_state: FileState,
        audit_reason: Option<String>,
        concurrency: Option<ConcurrencyEventMeta>,
    ) -> std::result::Result<(), VfsErrno> {
        let Some(ctx) = self.intercept.as_ref() else {
            return Ok(());
        };
        let ident = ctx.resolve_caller(caller_pid, caller_uid);
        let draft = DraftEvent::from_identity(
            &ident,
            op,
            branch_id,
            rel_path,
            InodeId(ino),
            before_state,
            after_state,
        )
        .with_meta(EventMeta {
            coalesced_count: 1,
            audit_reason,
            concurrency,
            ..EventMeta::default()
        });
        ctx.shared
            .commit_events_errno(vec![draft.into_workspace_event()])
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_created_node(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        rel: PathBuf,
        abs: &Path,
        is_dir: bool,
        meta: &fs::Metadata,
        op: OpKind,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        let ino = self.inodes.get_or_alloc(rel.clone());
        self.bump_nlookup(ino);

        if self.intercept.is_some() {
            let (rel_path, route) = match self.route_for(&rel) {
                Ok(v) => v,
                Err(err) => {
                    let _ = remove_lower_entry(abs, is_dir, None);
                    self.rollback_created_lookup(ino);
                    return Err(err);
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
                            caller_pid,
                            caller_uid,
                            None,
                            &matched_rule,
                        )
                    {
                        let _ = remove_lower_entry(abs, is_dir, None);
                        self.rollback_created_lookup(ino);
                        return Err(err);
                    }
                }
                PathRoute::Tracked => {
                    let after_state = if is_dir {
                        FileState {
                            exists: true,
                            kind: Some(FileKind::Dir),
                            size: 0,
                            mode: metadata_mode(meta),
                            content_hash: None,
                        }
                    } else {
                        let cas = self.intercept.as_ref().map(|c| &c.shared.cas);
                        match capture_state_from_path(abs, cas) {
                            Ok(s) => s,
                            Err(e) => {
                                let _ = remove_lower_entry(abs, is_dir, None);
                                self.rollback_created_lookup(ino);
                                return Err(io_errno(&e));
                            }
                        }
                    };
                    let branch_id = self
                        .intercept
                        .as_ref()
                        .expect("intercept checked")
                        .shared
                        .branch_id
                        .clone();
                    if let Err(err) = self.commit_metadata_event(
                        caller_pid,
                        caller_uid,
                        ino,
                        op,
                        branch_id,
                        rel_path,
                        FileState::default(),
                        after_state,
                        None,
                        None,
                    ) {
                        let _ = remove_lower_entry(abs, is_dir, None);
                        self.rollback_created_lookup(ino);
                        return Err(err);
                    }
                }
            }
        }

        Ok(metadata_to_vfs_attr(ino, meta))
    }

    fn open_passthrough_handle(
        &mut self,
        ino: u64,
        abs: &Path,
        flags: i32,
    ) -> std::result::Result<u64, VfsErrno> {
        let file = open_with_raw_flags(abs, flags, None, 0).map_err(|e| io_errno(&e))?;
        let dirty = (flags & open_flags::O_TRUNC) != 0;
        let is_readonly = (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY;
        let fh = self.alloc_fh();
        self.insert_handle(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file, dirty },
            },
        );
        self.handles.mark_readonly(fh, is_readonly);
        Ok(fh)
    }

    fn create_passthrough_handle(
        &mut self,
        rel: PathBuf,
        abs: &Path,
        flags: i32,
        eff_mode: u32,
    ) -> std::result::Result<(VfsAttr, u64, bool), VfsErrno> {
        let (file, meta, did_create) =
            open_or_create_untracked(abs, flags, eff_mode).map_err(|e| io_errno(&e))?;
        let dirty = did_create || (flags & open_flags::O_TRUNC) != 0;
        let is_readonly = (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY;
        let ino = self.inodes.get_or_alloc(rel);
        self.bump_nlookup(ino);
        let fh = self.alloc_fh();
        self.insert_handle(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file, dirty },
            },
        );
        self.handles.mark_readonly(fh, is_readonly);
        Ok((metadata_to_vfs_attr(ino, &meta), fh, did_create))
    }

    #[allow(clippy::too_many_arguments)]
    fn open_existing_tracked_ino(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        abs: &Path,
        rel_path: &RelPath,
        flags: i32,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<OpenTrackedOutcome, VfsErrno> {
        let acc = flags & open_flags::O_ACCMODE;
        let is_rdonly_trunc = acc == open_flags::O_RDONLY && (flags & open_flags::O_TRUNC) != 0;
        if is_rdonly_trunc {
            self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            let shared = Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
            let open_identity = self
                .intercept
                .as_ref()
                .expect("intercept checked")
                .resolve_caller(caller_pid, caller_uid);
            let (
                file,
                committed_state,
                inline_bytes,
                active_cross_writers,
                initial_read_gen,
                has_active_writer,
            ) = {
                let _session_lock = shared.session_inode_locks.acquire(
                    ino,
                    &open_identity.actor_id,
                    &open_identity.session_id,
                );
                let _conc_lock = shared
                    .concurrency
                    .acquire_with_modes(path_and_inode_lock_keys(rel_path, ino));
                let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                    return Err(errno::ENOENT);
                };
                if live_rel != Path::new(rel_path.as_str()) {
                    return Ok(OpenTrackedOutcome::RelChanged);
                }
                let cur_meta = fs::symlink_metadata(abs).map_err(|e| io_errno(&e))?;
                verify_open_trunc_permissions(abs, &cur_meta, caller_uid, true)?;
                {
                    let ctx = self.intercept.as_ref().expect("intercept checked");
                    ctx.on_external_access_with_identity(rel_path, &open_identity)?;
                }

                // Seal any dirty same-session sibling writable handles before truncating.
                self.handles.check_in();
                let mut dirty_entries: Vec<_> = shared
                    .active_handles
                    .snapshot()
                    .into_iter()
                    .filter(|entry| {
                        entry.ino == ino
                            && !entry.detached.load(Ordering::Acquire)
                            && !entry.unlinked.load(Ordering::Acquire)
                            && entry.open_identity.actor_id == open_identity.actor_id
                            && entry.open_identity.session_id == open_identity.session_id
                    })
                    .collect();
                dirty_entries.sort_by_key(|e| e.fh);
                for entry in dirty_entries {
                    let is_dirty = entry
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .as_deref()
                        .is_some_and(|tw| tw.dirty && !tw.is_detached());
                    if is_dirty {
                        let entry_ctx = ViewInterceptContext {
                            view_id: entry.view_id,
                            shared: Arc::clone(&shared),
                        };
                        seal_shared_tracked_slot(
                            &entry.state,
                            &entry_ctx,
                            (caller_pid, caller_uid),
                            (entry.fh, entry.ino),
                            (false, false, false),
                            inval,
                        )?;
                    }
                }

                shared.flush_path_or_prefix_errno(rel_path)?;
                let before_state = capture_runtime_tracked_state(abs, rel_path, &shared)
                    .map_err(|e| io_errno(&e))?;
                let target_mode = before_state.mode & 0o7777;
                let outcome = shared
                    .staging
                    .atomic_truncate_with_cas(
                        abs,
                        0,
                        target_mode,
                        true,
                        &shared.cas,
                        before_state.content_hash.as_ref(),
                    )
                    .map_err(|e| io_errno(&e))?;
                let after_state = FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: outcome.size,
                    mode: target_mode,
                    content_hash: Some(outcome.hash),
                };
                if let Ok(new_meta) = fs::symlink_metadata(abs) {
                    shared
                        .tracked_hash_cache
                        .insert(abs, &new_meta, outcome.hash);
                } else {
                    shared.tracked_hash_cache.remove(abs);
                }
                self.commit_metadata_event(
                    caller_pid,
                    caller_uid,
                    ino,
                    OpKind::Truncate,
                    shared.branch_id.clone(),
                    rel_path.clone(),
                    before_state,
                    after_state.clone(),
                    None,
                    None,
                )?;
                shared
                    .concurrency
                    .invalidate_readset_paths(&shared.branch_id, std::slice::from_ref(rel_path));
                if rel_path.as_str() == ".epochfsignore" {
                    shared.reload_router();
                }
                refresh_open_handles_after_path_setattr_shared(
                    ino,
                    abs,
                    &shared,
                    &open_identity,
                    None,
                    Some(0),
                    PendingFileTime::Omit,
                    PendingFileTime::Omit,
                    Some(&after_state),
                    true,
                );
                inval.push_inode(Some(&self.view_id), ino);

                let file =
                    open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW)
                        .map_err(|e| io_errno(&e))?;
                let active_cross_writers = if shared.active_handles.is_empty() {
                    Vec::new()
                } else {
                    shared.active_handles.active_cross_writers(
                        ino,
                        rel_path,
                        &open_identity.session_id,
                        &shared.inodes,
                    )
                };
                let ctx = self.intercept.as_ref().expect("intercept checked");
                let initial_read_gen = record_tracked_readonly_read(
                    ctx,
                    ino,
                    rel_path,
                    &after_state,
                    &open_identity,
                    &active_cross_writers,
                    0,
                )?;
                let has_active_writer = !active_cross_writers.is_empty()
                    || (!shared.active_handles.is_empty()
                        && shared.active_handles.snapshot().into_iter().any(|entry| {
                            !entry.detached.load(Ordering::Acquire)
                                && !entry.unlinked.load(Ordering::Acquire)
                                && (entry.ino == ino
                                    || shared
                                        .inodes
                                        .get_live_rel(entry.ino)
                                        .and_then(|p| path_to_relpath(&p).ok())
                                        .as_ref()
                                        == Some(rel_path))
                        }));
                let inline = (!has_active_writer).then(|| Box::<[u8]>::from([]));
                (
                    file,
                    after_state,
                    inline,
                    active_cross_writers,
                    initial_read_gen,
                    has_active_writer,
                )
            };
            let has_divergent_rdonly = self.handles.entries.values().any(|entry| {
                matches!(
                    entry,
                    HandleEntry::Local(h)
                        if h.ino == ino
                            && matches!(
                                &h.kind,
                                HandleKind::TrackedReadOnly {
                                    committed_state: other,
                                    ..
                                } if other.content_hash != committed_state.content_hash
                            )
                )
            });
            // Never set VFS_FOPEN_KEEP_CACHE after O_TRUNC so the kernel evicts same-view pages.
            let reply_flags = if has_active_writer || has_divergent_rdonly {
                open_flags::VFS_FOPEN_DIRECT_IO
            } else {
                0
            };
            let fh = self.alloc_fh();
            self.insert_handle(
                fh,
                OpenHandle {
                    ino,
                    kind: HandleKind::TrackedReadOnly {
                        file,
                        rel_path: rel_path.clone(),
                        committed_state,
                        open_identity,
                        active_cross_writers,
                        recorded_read_gen: AtomicU64::new(initial_read_gen),
                        inline_bytes,
                    },
                },
            );
            return Ok(OpenTrackedOutcome::Opened(fh, reply_flags));
        }
        if acc == open_flags::O_RDONLY {
            let (
                file,
                committed_state,
                inline_bytes,
                open_identity,
                active_cross_writers,
                initial_read_gen,
                has_active_writer,
            ) = {
                let ctx = self.intercept.as_ref().expect("intercept checked");
                let _conc_lock = ctx
                    .shared
                    .concurrency
                    .acquire_with_modes(path_and_inode_lock_keys(rel_path, ino));
                let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                    return Err(errno::ENOENT);
                };
                if live_rel != Path::new(rel_path.as_str()) {
                    return Ok(OpenTrackedOutcome::RelChanged);
                }
                let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                ctx.on_external_access_with_identity(rel_path, &open_identity)?;
                let file =
                    open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW)
                        .map_err(|e| io_errno(&e))?;
                let (committed_state, inline_bytes) = capture_tracked_state_with_head(
                    abs,
                    rel_path,
                    &ctx.shared.cas,
                    &ctx.shared.engine,
                    &ctx.shared.branch_id,
                    &ctx.shared.tracked_hash_cache,
                    &file,
                )
                .map_err(|e| io_errno(&e))?;
                advise_sequential_read(&file, committed_state.size);
                let active_cross_writers = if ctx.shared.active_handles.is_empty() {
                    Vec::new()
                } else {
                    ctx.shared.active_handles.active_cross_writers(
                        ino,
                        rel_path,
                        &open_identity.session_id,
                        &ctx.shared.inodes,
                    )
                };
                // Pre-bind ReadSet (and any concurrent-writer OpKind::Read) under `_conc_lock`
                // so warm page-cache hits that never enter `FUSE_READ` remain 100% attributed.
                let initial_read_gen = record_tracked_readonly_read(
                    ctx,
                    ino,
                    rel_path,
                    &committed_state,
                    &open_identity,
                    &active_cross_writers,
                    0,
                )?;
                let has_active_writer = !active_cross_writers.is_empty()
                    || (!ctx.shared.active_handles.is_empty()
                        && ctx
                            .shared
                            .active_handles
                            .snapshot()
                            .into_iter()
                            .any(|entry| {
                                !entry.detached.load(Ordering::Acquire)
                                    && !entry.unlinked.load(Ordering::Acquire)
                                    && (entry.ino == ino
                                        || ctx
                                            .shared
                                            .inodes
                                            .get_live_rel(entry.ino)
                                            .and_then(|p| path_to_relpath(&p).ok())
                                            .as_ref()
                                            == Some(rel_path))
                            }));
                let inline = (!has_active_writer).then_some(inline_bytes).flatten();
                (
                    file,
                    committed_state,
                    inline,
                    open_identity,
                    active_cross_writers,
                    initial_read_gen,
                    has_active_writer,
                )
            };
            // Keep FOPEN_DIRECT_IO if an unsealed writer exists, if another open O_RDONLY handle
            // on this view holds a different snapshot hash for `ino`, or for oversized streaming
            // blobs (> large_file_threshold, default 64 MiB) so Linux FUSE issues full 1 MiB
            // FUSE_MAX_PAGES reads instead of double-caching via 128 KiB readahead chunks.
            let has_divergent_rdonly = self.handles.entries.values().any(|entry| {
                matches!(
                    entry,
                    HandleEntry::Local(h)
                        if h.ino == ino
                            && matches!(
                                &h.kind,
                                HandleKind::TrackedReadOnly {
                                    committed_state: other,
                                    ..
                                } if other.content_hash != committed_state.content_hash
                            )
                )
            });
            let is_streaming_large = committed_state.size
                > self
                    .intercept
                    .as_ref()
                    .expect("intercept checked")
                    .shared
                    .cas
                    .config()
                    .large_file_threshold;
            let reply_flags = if has_active_writer || has_divergent_rdonly || is_streaming_large {
                open_flags::VFS_FOPEN_DIRECT_IO
            } else {
                open_flags::VFS_FOPEN_KEEP_CACHE
            };
            let streaming_readahead_eligible = !has_active_writer
                && is_streaming_large
                && (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) != 0;
            let fh = self.alloc_fh();
            self.insert_handle(
                fh,
                OpenHandle {
                    ino,
                    kind: HandleKind::TrackedReadOnly {
                        file,
                        rel_path: rel_path.clone(),
                        committed_state,
                        open_identity,
                        active_cross_writers,
                        recorded_read_gen: AtomicU64::new(initial_read_gen),
                        inline_bytes,
                    },
                },
            );
            if streaming_readahead_eligible {
                self.handles.streaming_readahead_fhs.insert(fh);
            }
            Ok(OpenTrackedOutcome::Opened(fh, reply_flags))
        } else {
            self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            let shared = Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
            let open_identity = self
                .intercept
                .as_ref()
                .expect("intercept checked")
                .resolve_caller(caller_pid, caller_uid);
            let _session_lock = shared.session_inode_locks.acquire(
                ino,
                &open_identity.actor_id,
                &open_identity.session_id,
            );
            let _conc_lock = shared
                .concurrency
                .acquire_with_modes(path_and_inode_lock_keys(rel_path, ino));
            let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                return Err(errno::ENOENT);
            };
            if live_rel != Path::new(rel_path.as_str()) {
                return Ok(OpenTrackedOutcome::RelChanged);
            }
            let before_state = {
                let ctx = self.intercept.as_ref().expect("intercept checked");
                ctx.on_external_access_with_identity(rel_path, &open_identity)?;
                capture_runtime_tracked_state(abs, rel_path, &ctx.shared)
                    .map_err(|e| io_errno(&e))?
            };
            let (fh, reply_flags) = self.open_tracked_writable_inner(
                ino,
                abs,
                flags,
                TrackedOpenMode::Existing,
                before_state,
                caller_pid,
                open_identity,
            )?;
            Ok(OpenTrackedOutcome::Opened(fh, reply_flags))
        }
    }

    /// Opens an isolated `TrackedWritable` handle on `ino` (supporting unreadable `0444`/`0200`/`0000`
    /// CAS fallback on `O_WRONLY` and returning `(fh, reply_flags)`).
    #[allow(clippy::too_many_arguments)]
    pub fn open_tracked_writable(
        &mut self,
        ino: u64,
        abs: &Path,
        flags: i32,
        open_mode: TrackedOpenMode,
        before_state: FileState,
        owner_pid: u32,
        open_identity: AttributedIdentity,
    ) -> std::result::Result<(u64, u32), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let _session_lock = barrier.as_ref().map(|s| {
            s.session_inode_locks
                .acquire(ino, &open_identity.actor_id, &open_identity.session_id)
        });
        self.open_tracked_writable_inner(
            ino,
            abs,
            flags,
            open_mode,
            before_state,
            owner_pid,
            open_identity,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_tracked_writable_inner(
        &mut self,
        ino: u64,
        abs: &Path,
        flags: i32,
        open_mode: TrackedOpenMode,
        before_state: FileState,
        owner_pid: u32,
        open_identity: AttributedIdentity,
    ) -> std::result::Result<(u64, u32), VfsErrno> {
        let fh = self.alloc_fh();
        let ctx = self.intercept.as_ref().expect("intercept checked");
        let shared = &ctx.shared;
        let acc = flags & open_flags::O_ACCMODE;
        let append_mode = (flags & open_flags::O_APPEND) != 0;
        let (mode, create_count_pending, open_create_pin) =
            if matches!(open_mode, TrackedOpenMode::Existing)
                && (flags & open_flags::O_TRUNC) != 0
                && self.inodes.is_live(ino)
            {
                supersede_same_session_siblings_on_open_trunc(
                    shared,
                    ino,
                    &before_state,
                    &open_identity,
                )
            } else {
                (before_state.mode, false, None)
            };

        let opened_rel_path = self
            .inodes
            .get_live_rel(ino)
            .and_then(|rel| path_to_relpath(&rel).ok())
            .or_else(|| {
                abs.strip_prefix(&self.lower_dir)
                    .ok()
                    .and_then(|rel| path_to_relpath(rel).ok())
            })
            .unwrap_or_else(RelPath::root);

        let (lower_file, staged, had_trunc, dirty, pending_mode) = match open_mode {
            TrackedOpenMode::CreatedEmpty => {
                let lower_file =
                    open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW)
                        .ok();
                let st = shared
                    .staging
                    .create_empty(fh, append_mode, mode)
                    .map_err(|e| io_errno(&e))?;
                (lower_file, Some(st), false, false, mode)
            }
            TrackedOpenMode::Existing => {
                let had_trunc = (flags & open_flags::O_TRUNC) != 0;
                match open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW) {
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
                        if e.kind() == io::ErrorKind::PermissionDenied
                            && acc == open_flags::O_WRONLY =>
                    {
                        if had_trunc || before_state.size == 0 {
                            let st = shared
                                .staging
                                .create_empty(fh, append_mode, mode)
                                .map_err(|e| io_errno(&e))?;
                            (None, Some(st), had_trunc, had_trunc, mode)
                        } else if let Some(hash) = before_state.content_hash
                            && let Ok(cas_f) = shared.open_cas_or_solidify(
                                (!opened_rel_path.is_root()).then_some(&opened_rel_path),
                                &hash,
                            )
                        {
                            let mut st = shared
                                .staging
                                .materialize_from_file(fh, &cas_f, append_mode)
                                .map_err(|e| io_errno(&e))?;
                            st.set_mode(mode);
                            (None, Some(st), false, false, mode)
                        } else {
                            return Err(errno::EACCES);
                        }
                    }
                    Err(e) => return Err(io_errno(&e)),
                }
            }
        };
        let base_hash = before_state.content_hash;
        let base_exists = before_state.exists;
        let base_mode = before_state.exists.then_some(before_state.mode);
        let base_size = before_state.exists.then_some(before_state.size);
        let staged_base_len = staged.as_ref().map_or(0, crate::staging::StagedFile::len);
        #[cfg(unix)]
        let explicit_fsynced = (flags & (libc::O_SYNC | libc::O_DSYNC)) != 0;
        #[cfg(not(unix))]
        let explicit_fsynced = false;

        self.insert_handle(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::TrackedWritable(Box::new(TrackedWritableState {
                    lower_file,
                    staged,
                    staged_base_len,
                    append_mode,
                    had_trunc,
                    is_new_file: false,
                    create_count_pending,
                    open_create_pin,
                    dirty,
                    dirty_flag: Arc::new(AtomicBool::new(dirty)),
                    detached: Arc::new(AtomicBool::new(false)),
                    unlinked_flag: Arc::new(AtomicBool::new(false)),
                    write_ops: 0,
                    before_state,
                    opened_rel_path,
                    base_hash,
                    base_exists,
                    base_mode,
                    base_size,
                    conflict_rejected: false,
                    pending_mode,
                    pending_atime: PendingFileTime::Omit,
                    pending_mtime: PendingFileTime::Omit,
                    pending_parent_fsync: matches!(open_mode, TrackedOpenMode::CreatedEmpty),
                    explicit_fsynced,
                    unlinked: false,
                    wrote_after_unlink: false,
                    owner_pid,
                    writer_pids: Vec::new(),
                    open_identity,
                })),
            },
        );
        let reply_flags = if acc == open_flags::O_RDWR {
            0
        } else {
            open_flags::VFS_FOPEN_DIRECT_IO
        };
        Ok((fh, reply_flags))
    }

    fn poll_linked_worktree_git(
        &self,
        caller_pid: u32,
        caller_uid: u32,
    ) -> std::result::Result<(), VfsErrno> {
        let Some(ctx) = self.intercept.as_ref() else {
            return Ok(());
        };
        if !ctx.shared.is_linked_worktree_mode() {
            return Ok(());
        }
        ctx.shared
            .poll_linked_worktree_git_change_with(|| ctx.resolve_caller(caller_pid, caller_uid))
    }

    /// Seals buffered staged/bypassed writes on `fh` to CAS, `lower_dir`, and the write coalescer.
    pub fn seal_handle_caller(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.handles.check_in();
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            let seal_res = {
                let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                self.seal_handle_caller_inner(
                    caller_pid,
                    caller_uid,
                    fh,
                    fsync_requested,
                    false,
                    &mut inval,
                )
            };
            if seal_res.is_ok() {
                self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            }
            seal_res
        };
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    fn seal_handle_caller_inner(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
        is_release: bool,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<(), VfsErrno> {
        self.seal_handle_caller_inner_with_lock(
            caller_pid,
            caller_uid,
            fh,
            fsync_requested,
            is_release,
            true,
            inval,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn seal_handle_caller_inner_with_lock(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
        is_release: bool,
        acquire_conc_lock: bool,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<(), VfsErrno> {
        self.handles.check_in();
        let Some(ctx) = self.intercept.as_ref().cloned() else {
            return if self.handles.contains_key(&fh) {
                Ok(())
            } else {
                Err(errno::EBADF)
            };
        };
        if let Some(HandleEntry::SharedWritable { ino, slot, .. }) = self.handles.get_entry(fh) {
            let ino = *ino;
            let slot = Arc::clone(slot);
            return seal_shared_tracked_slot(
                &slot,
                &ctx,
                (caller_pid, caller_uid),
                (fh, ino),
                (fsync_requested, is_release, acquire_conc_lock),
                inval,
            );
        }

        let shared = &ctx.shared;
        let inodes = Arc::clone(&self.inodes);
        let is_readonly = self.handles.is_readonly(fh);
        let Some(HandleEntry::Local(handle)) = self.handles.get_entry_mut(fh) else {
            return Err(errno::EBADF);
        };
        let ino = handle.ino;

        let live_abs = inodes
            .get_live_rel(ino)
            .map(|rel| shared.lower_dir.join(rel));
        let action = match &mut handle.kind {
            HandleKind::Passthrough { file, dirty } => {
                if fsync_requested {
                    sync_file_compat(file, live_abs.as_deref(), false, is_readonly, true)
                        .map_err(|e| io_errno(&e))?;
                }
                let was_dirty = std::mem::take(dirty);
                if let Some(open_identity) = shared.take_dirty_git_passthrough(fh) {
                    inval.push_inode(Some(&ctx.view_id), ino);
                    SealAction::GitObserve { open_identity }
                } else {
                    if was_dirty {
                        inval.push_inode(Some(&ctx.view_id), ino);
                    }
                    SealAction::None
                }
            }
            HandleKind::TrackedReadOnly { file, .. } => {
                if fsync_requested {
                    sync_file_compat(file, live_abs.as_deref(), false, true, true)
                        .map_err(|e| io_errno(&e))?;
                    if let Some(rel) = inodes.get_live_rel(ino)
                        && let Ok(rel_path) = path_to_relpath(&rel)
                    {
                        let live_abs = shared.lower_dir.join(&rel);
                        if let Ok(live_f) = open_with_raw_flags(
                            &live_abs,
                            open_flags::O_RDONLY,
                            None,
                            open_flags::O_NOFOLLOW,
                        ) {
                            let _ = sync_file_compat(&live_f, Some(&live_abs), false, true, false);
                        }
                        if let Some(parent) = live_abs.parent() {
                            let _ = crate::fsutil::fsync_dir(parent);
                        }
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
                    sync_file_compat(file, live_abs.as_deref(), false, is_readonly, true)
                        .map_err(|e| io_errno(&e))?;
                }
                if *dirty {
                    *dirty = false;
                    inval.push_inode(Some(&ctx.view_id), ino);
                    SealAction::BypassSeal {
                        matched_rule: matched_rule.clone(),
                        group_prefix: group_prefix.clone(),
                        open_identity: open_identity.clone(),
                    }
                } else {
                    SealAction::None
                }
            }
            HandleKind::TrackedWritable(_) => unreachable!("handled via SharedWritable above"),
        };

        execute_seal_action(&ctx, (caller_pid, caller_uid), action)
    }

    /// Resolves a child entry under `parent`, incrementing `nlookup` and returning its [`VfsAttr`].
    pub fn lookup_op(
        &mut self,
        parent: u64,
        name: &OsStr,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        if is_internal_promote_name(&name.to_string_lossy()) {
            return Err(errno::ENOENT);
        }
        let Some(shared) = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared)) else {
            let (rel, abs) = self.resolve_child(parent, name)?;
            let meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
            let ino = self.inodes.get_or_alloc(rel);
            self.bump_nlookup(ino);
            return Ok(metadata_to_vfs_attr(ino, &meta));
        };

        let _restore_guard = shared.read_restore_barrier();
        for _attempt in 0..MAX_CREATE_RETRIES {
            let (parent_rel, rel, abs) = self.resolve_child_with_parent(parent, name)?;
            let rel_path = path_to_relpath(&rel)?;
            let mut lock_keys = Vec::with_capacity(4);
            if parent != ROOT_INODE_ID {
                lock_keys.push((LockKey::Inode(parent), LockMode::Exclusive));
            }
            push_path_and_ancestors(&mut lock_keys, &rel_path);
            let _conc_lock = shared.concurrency.acquire_with_modes(lock_keys);
            match self.inodes.get_live_rel(parent) {
                Some(live_parent_rel) if live_parent_rel == parent_rel => {}
                Some(_) => {
                    drop(_conc_lock);
                    std::thread::yield_now();
                    continue;
                }
                None => return Err(errno::ENOENT),
            }
            let meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
            let ino = self.inodes.get_or_alloc(rel);
            self.bump_nlookup(ino);
            let mut attr = metadata_to_vfs_attr(ino, &meta);
            drop(_conc_lock);
            if parent == ROOT_INODE_ID && name == OsStr::new(".git") {
                let is_file = !meta.file_type().is_symlink() && meta.is_file();
                shared.set_linked_worktree_mode(is_file);
                if is_file {
                    if let Some(vbytes) = virtualized_worktree_dot_git_bytes(&self.lower_dir) {
                        attr.size = vbytes.len() as u64;
                        attr.blocks = attr.size.div_ceil(512);
                    }
                    shared.poll_linked_worktree_git_change_errno(None)?;
                }
            }
            return Ok(attr);
        }
        Err(EAGAIN_ERRNO)
    }

    /// Decrements `nlookup` reference count for `ino`.
    pub fn forget_op(&mut self, ino: u64, nlookup: u64) {
        self.release_nlookup(ino, nlookup);
    }

    /// Queries [`VfsAttr`] for `ino` or `fh`, preferring the caller's dirty staged handle when `fh` is `None`.
    pub fn getattr_op(
        &self,
        caller_pid: u32,
        ino: u64,
        fh: Option<u64>,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        let mut attr = if fh.is_none()
            && let Some(attr_res) = self.stat_open_staged_handle_for_pid(ino, caller_pid)
        {
            attr_res?
        } else {
            self.stat_ino_or_fh(ino, fh)?
        };
        if let Some(ctx) = self.intercept.as_ref() {
            if let Some(id) = fh {
                if let Some(vlen) = ctx.shared.virtual_git_passthrough_len(id) {
                    attr.size = vlen;
                    attr.blocks = vlen.div_ceil(512);
                }
            } else if attr.kind == VfsEntryKind::RegularFile
                && self.inodes.get_ino(Path::new(".git")) == Some(ino)
                && let Some(vbytes) = virtualized_worktree_dot_git_bytes(&self.lower_dir)
            {
                attr.size = vbytes.len() as u64;
                attr.blocks = attr.size.div_ceil(512);
            }
        }
        Ok(attr)
    }

    /// Reads the target path of a symbolic link at `ino`.
    pub fn readlink_op(&self, ino: u64) -> std::result::Result<PathBuf, VfsErrno> {
        let (_, abs) = self.resolve_abs(ino)?;
        if let Some(ctx) = &self.intercept {
            ctx.shared
                .backing
                .read_link(&abs)
                .map_err(|e| epoch_err_errno(&e))
        } else {
            fs::read_link(&abs).map_err(|e| io_errno(&e))
        }
    }

    /// Creates a child directory under `parent` with `(mode & !umask) & 0o7777`.
    pub fn mkdir_op(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        if is_internal_promote_name(&name.to_string_lossy()) {
            return Err(errno::EACCES);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let eff_mode = (mode & !umask) & 0o7777;
        let Some(shared) = barrier else {
            let (rel, abs) = self.resolve_child(parent, name)?;
            let meta = create_lower_dir_with_mode(&abs, eff_mode).map_err(|e| io_errno(&e))?;
            return self.finish_created_node(
                caller_pid,
                caller_uid,
                rel,
                &abs,
                true,
                &meta,
                OpKind::Mkdir,
            );
        };
        let res = {
            let _restore_guard = shared.read_restore_barrier();
            let mut out = Err(EAGAIN_ERRNO);
            for _attempt in 0..MAX_CREATE_RETRIES {
                let (rel, abs) = self.resolve_child(parent, name)?;
                let (rel_path, route) = self.route_for(&rel)?;
                let _conc_lock = match self
                    .acquire_create_lock(&shared, parent, name, &rel, &rel_path, &route)?
                {
                    CreateLock::Acquired(lock) => lock,
                    CreateLock::Retry => {
                        std::thread::yield_now();
                        continue;
                    }
                };
                let meta = create_lower_dir_with_mode(&abs, eff_mode).map_err(|e| io_errno(&e))?;
                out = self.finish_created_node(
                    caller_pid,
                    caller_uid,
                    rel,
                    &abs,
                    true,
                    &meta,
                    OpKind::Mkdir,
                );
                break;
            }
            out
        };
        if res.is_ok() {
            shared
                .cache_invalidator()
                .invalidate_entry(Some(&self.view_id), parent, name);
        }
        res
    }

    /// Creates a symbolic link `link_name` under `parent` pointing to `target`.
    pub fn symlink_op(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        if is_internal_promote_name(&link_name.to_string_lossy()) {
            return Err(errno::EACCES);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let Some(shared) = barrier else {
            let (rel, abs) = self.resolve_child(parent, link_name)?;
            LocalBackingIo
                .symlink(target, &abs)
                .map_err(|e| epoch_err_errno(&e))?;
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) => {
                    let _ = remove_file_clearing_readonly(&abs);
                    return Err(io_errno(&e));
                }
            };
            return self.finish_created_node(
                caller_pid,
                caller_uid,
                rel,
                &abs,
                false,
                &meta,
                OpKind::Symlink,
            );
        };
        let res = {
            let _restore_guard = shared.read_restore_barrier();
            let mut out = Err(EAGAIN_ERRNO);
            for _attempt in 0..MAX_CREATE_RETRIES {
                let (rel, abs) = self.resolve_child(parent, link_name)?;
                let (rel_path, route) = self.route_for(&rel)?;
                let _conc_lock = match self
                    .acquire_create_lock(&shared, parent, link_name, &rel, &rel_path, &route)?
                {
                    CreateLock::Acquired(lock) => lock,
                    CreateLock::Retry => {
                        std::thread::yield_now();
                        continue;
                    }
                };
                shared
                    .backing
                    .symlink(target, &abs)
                    .map_err(|e| epoch_err_errno(&e))?;
                let meta = match fs::symlink_metadata(&abs) {
                    Ok(m) => m,
                    Err(e) => {
                        let _ = remove_file_clearing_readonly(&abs);
                        return Err(io_errno(&e));
                    }
                };
                out = self.finish_created_node(
                    caller_pid,
                    caller_uid,
                    rel,
                    &abs,
                    false,
                    &meta,
                    OpKind::Symlink,
                );
                break;
            }
            out
        };
        if res.is_ok() {
            shared
                .cache_invalidator()
                .invalidate_entry(Some(&self.view_id), parent, link_name);
        }
        res
    }

    /// Removes a child file/symlink (`is_dir == false`) or directory (`is_dir == true`) under `parent`.
    pub fn remove_entry_op(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        is_dir: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let Some(shared) = barrier else {
            let (rel, abs) = self.resolve_child(parent, name)?;
            remove_lower_entry(&abs, is_dir, None)?;
            self.inodes.remove_path(&rel);
            return Ok(());
        };

        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(), VfsErrno> {
            let _restore_guard = shared.read_restore_barrier();
            let (rel, abs, rel_path, route, _conc_lock) = 'remove_retry: {
                for _attempt in 0..MAX_CREATE_RETRIES {
                    let (parent_rel, rel, abs) = self.resolve_child_with_parent(parent, name)?;
                    let (rel_path, _) = self.route_for(&rel)?;
                    let pre_existing_ino = self.inodes.get_ino(&rel);
                    let prefix_entries = if is_dir {
                        sorted_prefix_entries(&self.inodes, &rel)
                    } else {
                        Vec::new()
                    };

                    let mut lock_keys = Vec::new();
                    push_path_and_ancestors(&mut lock_keys, &rel_path);
                    if parent != ROOT_INODE_ID {
                        lock_keys.push((LockKey::Inode(parent), LockMode::Exclusive));
                    }
                    if let Some(ino) = pre_existing_ino {
                        lock_keys.push((LockKey::Inode(ino), LockMode::Exclusive));
                    }
                    for (entry_ino, entry_path) in &prefix_entries {
                        lock_keys.push((LockKey::Inode(*entry_ino), LockMode::Exclusive));
                        if let Ok(rp) = path_to_relpath(entry_path) {
                            lock_keys.push((LockKey::Path(rp), LockMode::Exclusive));
                        }
                    }

                    let conc_lock = shared.concurrency.acquire_with_modes(lock_keys);
                    let Some(live_parent_rel) = self.inodes.get_live_rel(parent) else {
                        return Err(errno::ENOENT);
                    };
                    let prefix_changed =
                        is_dir && sorted_prefix_entries(&self.inodes, &rel) != prefix_entries;
                    if live_parent_rel != parent_rel
                        || self.inodes.get_ino(&rel) != pre_existing_ino
                        || prefix_changed
                    {
                        drop(conc_lock);
                        std::thread::yield_now();
                        continue;
                    }
                    let (rel_path, route) = self.route_for(&rel)?;
                    break 'remove_retry (rel, abs, rel_path, route, conc_lock);
                }
                return Err(EAGAIN_ERRNO);
            };

            match route {
                PathRoute::GitProtected => {
                    remove_lower_entry(&abs, is_dir, Some(shared.backing.as_ref()))?;
                    if rel_path.as_str() == ".git" {
                        let _ = shared.refresh_linked_worktree_mode();
                    }
                    let removed_ino = self.inodes.remove_path(&rel).unwrap_or(0);
                    inval.push_entry(Some(&self.view_id), parent, name);
                    if removed_ino != ROOT_INODE_ID {
                        inval.push_inode(Some(&self.view_id), removed_ino);
                    }
                    if let Some(ctx) = self.intercept.as_ref()
                        && let Some(is_rebase_dir_removal) =
                            classify_relevant_git_removal(&rel_path, is_dir)
                    {
                        ctx.observe_git_change(
                            caller_pid,
                            caller_uid,
                            None,
                            is_rebase_dir_removal,
                        )?;
                    }
                    Ok(())
                }
                PathRoute::Bypassed {
                    matched_rule,
                    group_prefix,
                } => {
                    remove_lower_entry(&abs, is_dir, Some(shared.backing.as_ref()))?;
                    let removed_ino = self.inodes.remove_path(&rel).unwrap_or(0);
                    inval.push_entry(Some(&self.view_id), parent, name);
                    if removed_ino != ROOT_INODE_ID {
                        inval.push_inode(Some(&self.view_id), removed_ino);
                    }
                    if let Some(ctx) = self.intercept.as_ref() {
                        ctx.record_bypass_write(
                            group_prefix,
                            caller_pid,
                            caller_uid,
                            None,
                            &matched_rule,
                        )?;
                    }
                    Ok(())
                }
                PathRoute::Tracked => {
                    if is_dir {
                        shared.flush_path_or_prefix_errno(&rel_path)?;
                    }
                    let before_state = capture_runtime_tracked_state(&abs, &rel_path, &shared)
                        .map_err(|e| io_errno(&e))?;
                    let branch_id = shared.branch_id.clone();

                    remove_lower_entry(&abs, is_dir, Some(shared.backing.as_ref()))?;

                    let removed_ino = self.inodes.remove_path(&rel).unwrap_or(0);
                    inval.push_entry(Some(&self.view_id), parent, name);
                    if removed_ino != ROOT_INODE_ID {
                        inval.push_inode(Some(&self.view_id), removed_ino);
                    }
                    let ident = self
                        .intercept
                        .as_ref()
                        .expect("intercept checked")
                        .resolve_caller(caller_pid, caller_uid);
                    if !is_dir && removed_ino != 0 {
                        self.mark_unlinked_handles(removed_ino);
                        shared.active_handles.mark_ino_unlinked(removed_ino);
                        shared.concurrency.record_unlink_tombstone(TombstoneRecord {
                            branch_id: branch_id.clone(),
                            rel_path: rel_path.clone(),
                            unlinked_ino: removed_ino,
                            actor_id: ident.actor_id.clone(),
                            session_id: ident.session_id.clone(),
                            unlinked_at_ns: now_unix_ns(),
                        });
                    }

                    let op = if is_dir {
                        OpKind::Rmdir
                    } else {
                        OpKind::Unlink
                    };
                    let (audit_reason, concurrency) = if is_dir {
                        (None, None)
                    } else {
                        (
                            Some("PathTombstone".to_string()),
                            Some(ConcurrencyEventMeta {
                                path_tombstone: true,
                                ..Default::default()
                            }),
                        )
                    };
                    let draft = DraftEvent::from_identity(
                        &ident,
                        op,
                        branch_id,
                        rel_path.clone(),
                        InodeId(removed_ino),
                        before_state,
                        FileState::default(),
                    )
                    .with_meta(EventMeta {
                        coalesced_count: 1,
                        audit_reason,
                        concurrency,
                        ..EventMeta::default()
                    });
                    shared.tracked_hash_cache.remove(&abs);
                    if is_dir {
                        shared.commit_events_errno(vec![draft.into_workspace_event()])?;
                    } else {
                        let has_open_handle = removed_ino != 0
                            && (self.handles.entries.values().any(|e| match e {
                                HandleEntry::Local(h) => h.ino == removed_ino,
                                HandleEntry::SharedWritable { ino, .. } => *ino == removed_ino,
                            }) || (!shared.active_handles.is_empty()
                                && shared
                                    .active_handles
                                    .snapshot()
                                    .into_iter()
                                    .any(|h| h.ino == removed_ino)));
                        shared.submit_unlink_errno(draft, !has_open_handle)?;
                    }
                    drop(_conc_lock);
                    if !is_dir && rel_path.as_str() == ".epochfsignore" {
                        shared.reload_router();
                    }
                    Ok(())
                }
            }
        })();
        inval.dispatch(&shared);
        res
    }

    /// Atomically renames `(parent, name)` to `(newparent, newname)` with optional `renameat2` `flags`.
    #[allow(clippy::too_many_arguments)]
    pub fn rename_op(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
    ) -> std::result::Result<(), VfsErrno> {
        if is_internal_promote_name(&newname.to_string_lossy()) {
            return Err(errno::EACCES);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let Some(shared) = barrier else {
            let (old_rel, old_abs) = self.resolve_child(parent, name)?;
            let (new_rel, new_abs) = self.resolve_child(newparent, newname)?;
            let exchange = execute_lower_rename(&old_abs, &new_abs, flags, None)?;
            self.inodes.rename(&old_rel, &new_rel, exchange);
            return Ok(());
        };

        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(), VfsErrno> {
            let _restore_guard = shared.read_restore_barrier();
            let (
                old_rel,
                old_abs,
                new_rel,
                new_abs,
                old_rel_path,
                old_route,
                new_rel_path,
                new_route,
                _conc_lock,
            ) = 'rename_retry: {
                for _attempt in 0..MAX_CREATE_RETRIES {
                    let (old_parent_rel, old_rel, old_abs) =
                        self.resolve_child_with_parent(parent, name)?;
                    let (new_parent_rel, new_rel, new_abs) =
                        self.resolve_child_with_parent(newparent, newname)?;
                    let (old_rel_path, _) = self.route_for(&old_rel)?;
                    let (new_rel_path, _) = self.route_for(&new_rel)?;

                    let old_prefix = sorted_prefix_entries(&self.inodes, &old_rel);
                    let new_prefix = sorted_prefix_entries(&self.inodes, &new_rel);

                    let mut lock_keys = Vec::new();
                    push_path_and_ancestors(&mut lock_keys, &old_rel_path);
                    push_path_and_ancestors(&mut lock_keys, &new_rel_path);
                    if parent != ROOT_INODE_ID {
                        lock_keys.push((LockKey::Inode(parent), LockMode::Exclusive));
                    }
                    if newparent != ROOT_INODE_ID {
                        lock_keys.push((LockKey::Inode(newparent), LockMode::Exclusive));
                    }
                    for (entry_ino, entry_path) in old_prefix.iter().chain(new_prefix.iter()) {
                        lock_keys.push((LockKey::Inode(*entry_ino), LockMode::Exclusive));
                        if let Ok(rp) = path_to_relpath(entry_path) {
                            lock_keys.push((LockKey::Path(rp), LockMode::Exclusive));
                        }
                    }

                    let conc_lock = shared.concurrency.acquire_with_modes(lock_keys);
                    let Some(live_old_parent) = self.inodes.get_live_rel(parent) else {
                        return Err(errno::ENOENT);
                    };
                    let Some(live_new_parent) = self.inodes.get_live_rel(newparent) else {
                        return Err(errno::ENOENT);
                    };
                    if live_old_parent != old_parent_rel
                        || live_new_parent != new_parent_rel
                        || sorted_prefix_entries(&self.inodes, &old_rel) != old_prefix
                        || sorted_prefix_entries(&self.inodes, &new_rel) != new_prefix
                    {
                        drop(conc_lock);
                        std::thread::yield_now();
                        continue;
                    }
                    let (old_rel_path, old_route) = self.route_for(&old_rel)?;
                    let (new_rel_path, new_route) = self.route_for(&new_rel)?;
                    break 'rename_retry (
                        old_rel,
                        old_abs,
                        new_rel,
                        new_abs,
                        old_rel_path,
                        old_route,
                        new_rel_path,
                        new_route,
                        conc_lock,
                    );
                }
                return Err(EAGAIN_ERRNO);
            };

            validate_rename_flags(
                flags,
                matches!(old_route, PathRoute::Tracked),
                matches!(new_route, PathRoute::Tracked),
            )?;
            let old_ino = self.inodes.get_ino(&old_rel).unwrap_or(0);
            let dst_existing_ino = self.inodes.get_ino(&new_rel).unwrap_or(0);

            let (old_before, new_before) = {
                if !matches!(old_route, PathRoute::GitProtected) {
                    shared.flush_path_or_prefix_errno(&old_rel_path)?;
                }
                if !matches!(new_route, PathRoute::GitProtected) {
                    shared.flush_path_or_prefix_errno(&new_rel_path)?;
                }
                let ob = if matches!(old_route, PathRoute::Tracked) {
                    capture_runtime_tracked_state(&old_abs, &old_rel_path, &shared)
                        .map_err(|e| io_errno(&e))?
                } else {
                    FileState::default()
                };
                let nb = if matches!(new_route, PathRoute::Tracked) {
                    capture_runtime_tracked_state(&new_abs, &new_rel_path, &shared)
                        .map_err(|e| io_errno(&e))?
                } else {
                    FileState::default()
                };
                (ob, nb)
            };

            let exchange =
                execute_lower_rename(&old_abs, &new_abs, flags, Some(shared.backing.as_ref()))?;
            shared.tracked_hash_cache.remove(&old_abs);
            shared.tracked_hash_cache.remove(&new_abs);

            let overwritten = self.inodes.rename(&old_rel, &new_rel, exchange);
            inval.push_entry(Some(&self.view_id), parent, name);
            inval.push_entry(Some(&self.view_id), newparent, newname);
            if old_ino != ROOT_INODE_ID {
                inval.push_inode(Some(&self.view_id), old_ino);
            }
            if dst_existing_ino != ROOT_INODE_ID {
                inval.push_inode(Some(&self.view_id), dst_existing_ino);
            }
            for &ov_ino in &overwritten {
                if ov_ino != ROOT_INODE_ID {
                    inval.push_inode(Some(&self.view_id), ov_ino);
                }
            }
            for ino in overwritten {
                self.mark_unlinked_handles(ino);
                shared.active_handles.mark_ino_unlinked(ino);
            }
            if !exchange && matches!(new_route, PathRoute::Tracked) {
                shared.concurrency.clear_tombstones_for_paths(
                    &shared.branch_id,
                    std::slice::from_ref(&new_rel_path),
                );
            }

            let ts = now_unix_ns();
            let mut events_to_commit = Vec::new();
            let mut bypass_ops: Vec<(String, RelPath)> = Vec::new();

            {
                let ctx = self.intercept.as_ref().expect("intercept checked");
                let shared = &ctx.shared;
                let ident = ctx.resolve_caller(caller_pid, caller_uid);
                let git_rename = if matches!(old_route, PathRoute::GitProtected)
                    || matches!(new_route, PathRoute::GitProtected)
                {
                    classify_relevant_git_rename(&old_rel_path, &new_rel_path)
                } else {
                    None
                };
                match (&old_route, &new_route) {
                    (PathRoute::Tracked, PathRoute::Tracked) => {
                        let mut moved_state = if exchange {
                            capture_state_from_path(&new_abs, Some(&shared.cas))
                                .map_err(|e| io_errno(&e))?
                        } else {
                            capture_runtime_tracked_state(&new_abs, &new_rel_path, shared)
                                .map_err(|e| io_errno(&e))?
                        };
                        if moved_state.content_hash.is_none()
                            && moved_state.kind == old_before.kind
                            && moved_state.size == old_before.size
                        {
                            moved_state.content_hash = old_before.content_hash;
                        }
                        let audit_reason = exchange.then(|| "rename_exchange".to_string());
                        events_to_commit.push(
                            DraftEvent::from_identity(
                                &ident,
                                OpKind::Rename,
                                shared.branch_id.clone(),
                                old_rel_path.clone(),
                                InodeId(old_ino),
                                new_before,
                                moved_state,
                            )
                            .with_timestamp_ns(ts)
                            .with_dst_path(new_rel_path.clone())
                            .with_meta(EventMeta {
                                coalesced_count: 1,
                                audit_reason,
                                ..EventMeta::default()
                            })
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
                            DraftEvent::from_identity(
                                &ident,
                                remove_op,
                                shared.branch_id.clone(),
                                old_rel_path.clone(),
                                InodeId(old_ino),
                                old_before,
                                FileState::default(),
                            )
                            .with_timestamp_ns(ts)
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
                        let moved_state =
                            capture_runtime_tracked_state(&new_abs, &new_rel_path, shared)
                                .map_err(|e| io_errno(&e))?;
                        let is_dir = moved_state.kind == Some(FileKind::Dir);
                        let create_op = match moved_state.kind {
                            Some(FileKind::Dir) => OpKind::Mkdir,
                            Some(FileKind::Symlink) => OpKind::Symlink,
                            _ => OpKind::Create,
                        };
                        let new_ino = self.inodes.get_ino(&new_rel).unwrap_or(0);
                        events_to_commit.push(
                            DraftEvent::from_identity(
                                &ident,
                                create_op,
                                shared.branch_id.clone(),
                                new_rel_path.clone(),
                                InodeId(new_ino),
                                new_before,
                                moved_state,
                            )
                            .with_timestamp_ns(ts)
                            .into_workspace_event(),
                        );
                        if is_dir {
                            collect_moved_dir_children(
                                &self.inodes,
                                shared,
                                &new_rel,
                                &new_abs,
                                (ts, &ident),
                                &mut events_to_commit,
                                &mut bypass_ops,
                            )?;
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
                    shared.commit_events_errno(events_to_commit)?;
                }
                for (matched_rule, group_prefix) in bypass_ops {
                    ctx.record_bypass_write(
                        group_prefix,
                        caller_pid,
                        caller_uid,
                        None,
                        &matched_rule,
                    )?;
                }
                if let Some(is_rebase_dir_removal) = git_rename {
                    if old_rel_path.as_str() == ".git" || new_rel_path.as_str() == ".git" {
                        let _ = shared.refresh_linked_worktree_mode();
                    }
                    shared.observe_git_change(ident, is_rebase_dir_removal)?;
                }
            }

            drop(_conc_lock);
            if (old_rel_path.as_str() == ".epochfsignore"
                || new_rel_path.as_str() == ".epochfsignore")
                && let Some(ctx) = self.intercept.as_ref()
            {
                ctx.shared.reload_router();
            }

            Ok(())
        })();
        inval.dispatch(&shared);
        res
    }

    /// Opens an existing file at `ino` with `flags`, returning `(fh, open_reply_flags)`.
    pub fn open_existing(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        flags: i32,
    ) -> std::result::Result<(u64, u32), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            self.open_existing_inner(caller_pid, caller_uid, ino, flags, &mut inval)
        };
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    fn open_existing_inner(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        flags: i32,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<(u64, u32), VfsErrno> {
        const MAX_RENAME_RETRIES: usize = 64;

        for _ in 0..MAX_RENAME_RETRIES {
            let (rel, abs) = self.resolve_abs(ino)?;

            if self.intercept.is_none() {
                let fh = self.open_passthrough_handle(ino, &abs, flags)?;
                return Ok((fh, 0));
            }

            let (rel_path, route) = self.route_for(&rel)?;
            match route {
                PathRoute::GitProtected => {
                    let is_root_dot_git = rel_path.as_str() == ".git";
                    let truncated = (flags & open_flags::O_TRUNC) != 0;
                    let is_ro =
                        (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY && !truncated;
                    if truncated {
                        let cur_meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                        let need_read = (flags & open_flags::O_ACCMODE) != open_flags::O_WRONLY;
                        verify_open_trunc_permissions(&abs, &cur_meta, caller_uid, need_read)?;
                        crate::fsutil::break_hardlink_if_shared(&abs).map_err(|e| io_errno(&e))?;
                    }
                    let fh = self.open_passthrough_handle(ino, &abs, flags)?;
                    if let Some(ctx) = self.intercept.as_ref() {
                        if truncated {
                            inval.push_inode(Some(&self.view_id), ino);
                        }
                        if is_root_dot_git {
                            let is_file = fs::symlink_metadata(&abs)
                                .map(|m| !m.file_type().is_symlink() && m.is_file())
                                .unwrap_or(false);
                            ctx.shared.set_linked_worktree_mode(is_file);
                            if is_file && is_ro {
                                let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                                if let Err(err) = ctx.shared.poll_linked_worktree_git_change_errno(
                                    Some(open_identity.clone()),
                                ) {
                                    self.remove_handle(fh);
                                    return Err(err);
                                }
                                ctx.shared
                                    .record_worktree_git_accessor(open_identity.clone());
                                let virtual_bytes =
                                    virtualized_worktree_dot_git_bytes(&self.lower_dir)
                                        .map(Arc::<[u8]>::from);
                                ctx.shared.register_git_passthrough_full(
                                    fh,
                                    false,
                                    true,
                                    virtual_bytes,
                                    open_identity,
                                );
                                return Ok((fh, open_flags::VFS_FOPEN_DIRECT_IO));
                            }
                        }
                        if is_relevant_git_file(&rel_path)
                            && ((flags & open_flags::O_ACCMODE) != open_flags::O_RDONLY
                                || truncated)
                        {
                            let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                            ctx.shared
                                .register_git_passthrough(fh, truncated, open_identity);
                        }
                    }
                    let reply_flags = if is_ro {
                        open_flags::VFS_FOPEN_KEEP_CACHE
                    } else {
                        0
                    };
                    return Ok((fh, reply_flags));
                }
                PathRoute::Bypassed {
                    matched_rule,
                    group_prefix,
                } => {
                    let dirty = (flags & open_flags::O_TRUNC) != 0;
                    if dirty {
                        let cur_meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                        let need_read = (flags & open_flags::O_ACCMODE) != open_flags::O_WRONLY;
                        verify_open_trunc_permissions(&abs, &cur_meta, caller_uid, need_read)?;
                        crate::fsutil::break_hardlink_if_shared(&abs).map_err(|e| io_errno(&e))?;
                    }
                    let file =
                        open_with_raw_flags(&abs, flags, None, 0).map_err(|e| io_errno(&e))?;
                    let is_ro = (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY && !dirty;
                    if dirty {
                        inval.push_inode(Some(&self.view_id), ino);
                    }
                    let open_identity = if !is_ro {
                        Some(
                            self.intercept
                                .as_ref()
                                .expect("intercept checked")
                                .resolve_caller(caller_pid, caller_uid),
                        )
                    } else {
                        None
                    };
                    let fh = self.alloc_fh();
                    self.insert_handle(
                        fh,
                        OpenHandle {
                            ino,
                            kind: HandleKind::Bypassed {
                                file,
                                matched_rule,
                                group_prefix,
                                dirty,
                                owner_pid: caller_pid,
                                writer_pids: Vec::new(),
                                open_identity,
                            },
                        },
                    );
                    self.handles
                        .mark_readonly(fh, (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY);
                    let reply_flags = if is_ro {
                        open_flags::VFS_FOPEN_KEEP_CACHE
                    } else {
                        0
                    };
                    return Ok((fh, reply_flags));
                }
                PathRoute::Tracked => {
                    match self.open_existing_tracked_ino(
                        caller_pid, caller_uid, ino, &abs, &rel_path, flags, inval,
                    )? {
                        OpenTrackedOutcome::Opened(fh, reply_flags) => {
                            return Ok((fh, reply_flags));
                        }
                        OpenTrackedOutcome::RelChanged => {
                            std::thread::yield_now();
                            continue;
                        }
                    }
                }
            }
        }
        Err(EAGAIN_ERRNO)
    }

    /// Creates or opens a file `(parent, name)` with `(mode & !umask) & 0o7777` and `flags`.
    #[allow(clippy::too_many_arguments)]
    pub fn create_file(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
    ) -> std::result::Result<(VfsAttr, u64, u32), VfsErrno> {
        if is_internal_promote_name(&name.to_string_lossy()) {
            return Err(errno::EACCES);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let eff_mode = (mode & !umask) & 0o7777;

        let Some(shared) = barrier else {
            let (rel, abs) = self.resolve_child(parent, name)?;
            let (attr, fh, _) = self.create_passthrough_handle(rel, &abs, flags, eff_mode)?;
            return Ok((attr, fh, 0));
        };

        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(VfsAttr, u64, u32), VfsErrno> {
            let _restore_guard = shared.read_restore_barrier();
            self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            for _attempt in 0..MAX_CREATE_RETRIES {
                let (rel, abs) = self.resolve_child(parent, name)?;
                let (rel_path, route) = self.route_for(&rel)?;
                let conc_lock = match self
                    .acquire_create_lock(&shared, parent, name, &rel, &rel_path, &route)?
                {
                    CreateLock::Acquired(lock) => lock,
                    CreateLock::Retry => {
                        std::thread::yield_now();
                        continue;
                    }
                };
                match route {
                    PathRoute::GitProtected => {
                        let (attr, fh, did_create) =
                            self.create_passthrough_handle(rel, &abs, flags, eff_mode)?;
                        if rel_path.as_str() == ".git" {
                            let _ = shared.refresh_linked_worktree_mode();
                        }
                        if did_create {
                            inval.push_entry(Some(&self.view_id), parent, name);
                        } else if (flags & open_flags::O_TRUNC) != 0 {
                            inval.push_inode(Some(&self.view_id), attr.ino);
                        }
                        if let Some(ctx) = self.intercept.as_ref()
                            && is_relevant_git_file(&rel_path)
                            && (did_create
                                || (flags & open_flags::O_TRUNC) != 0
                                || (flags & open_flags::O_ACCMODE) != open_flags::O_RDONLY)
                        {
                            let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                            ctx.shared.register_git_passthrough(
                                fh,
                                did_create || (flags & open_flags::O_TRUNC) != 0,
                                open_identity,
                            );
                        }
                        drop(conc_lock);
                        return Ok((attr, fh, 0));
                    }
                    PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } => {
                        let (file, meta, did_create) =
                            open_or_create_untracked(&abs, flags, eff_mode)
                                .map_err(|e| io_errno(&e))?;
                        let ino = self.inodes.get_or_alloc(rel);
                        self.bump_nlookup(ino);
                        if did_create {
                            inval.push_entry(Some(&self.view_id), parent, name);
                        } else if (flags & open_flags::O_TRUNC) != 0 {
                            inval.push_inode(Some(&self.view_id), ino);
                        }
                        let dirty = did_create || (flags & open_flags::O_TRUNC) != 0;
                        let open_identity =
                            if (flags & open_flags::O_ACCMODE) != open_flags::O_RDONLY || dirty {
                                Some(
                                    self.intercept
                                        .as_ref()
                                        .expect("intercept checked")
                                        .resolve_caller(caller_pid, caller_uid),
                                )
                            } else {
                                None
                            };
                        let fh = self.alloc_fh();
                        self.insert_handle(
                            fh,
                            OpenHandle {
                                ino,
                                kind: HandleKind::Bypassed {
                                    file,
                                    matched_rule,
                                    group_prefix,
                                    dirty,
                                    owner_pid: caller_pid,
                                    writer_pids: Vec::new(),
                                    open_identity,
                                },
                            },
                        );
                        self.handles.mark_readonly(
                            fh,
                            (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY,
                        );
                        drop(conc_lock);
                        return Ok((metadata_to_vfs_attr(ino, &meta), fh, 0));
                    }
                    PathRoute::Tracked => {
                        let create_flags = flags & !open_flags::O_TRUNC;

                        match create_exclusive_with_mode(
                            &abs,
                            create_flags,
                            eff_mode,
                            open_flags::O_NOFOLLOW,
                        ) {
                            Ok((f, meta)) => {
                                drop(f);
                                let ino = self.inodes.get_or_alloc(rel);
                                self.bump_nlookup(ino);
                                let created_mode = metadata_mode(&meta);
                                let (empty_outcome, open_identity) = {
                                    let ctx = self.intercept.as_ref().expect("intercept checked");
                                    let o = match ctx.shared.cas.put_bytes(b"") {
                                        Ok(o) => o,
                                        Err(_) => {
                                            let _ = remove_file_clearing_readonly(&abs);
                                            self.rollback_created_lookup(ino);
                                            return Err(errno::EIO);
                                        }
                                    };
                                    let ident = ctx.resolve_caller(caller_pid, caller_uid);
                                    (o, ident)
                                };
                                let created_state = FileState {
                                    exists: true,
                                    kind: Some(FileKind::File),
                                    size: 0,
                                    mode: created_mode,
                                    content_hash: Some(empty_outcome.hash),
                                };
                                let (fh, reply_flags) = match self.open_tracked_writable_inner(
                                    ino,
                                    &abs,
                                    create_flags,
                                    TrackedOpenMode::CreatedEmpty,
                                    created_state.clone(),
                                    caller_pid,
                                    open_identity.clone(),
                                ) {
                                    Ok(v) => v,
                                    Err(err) => {
                                        let _ = remove_file_clearing_readonly(&abs);
                                        self.rollback_created_lookup(ino);
                                        return Err(err);
                                    }
                                };
                                let tombstone = shared
                                    .concurrency
                                    .take_tombstone_on_create(&shared.branch_id, &rel_path);
                                let (audit_reason, concurrency) = if tombstone.is_some() {
                                    (
                                        Some("ReincarnatedAfterUnlink".to_string()),
                                        Some(ConcurrencyEventMeta {
                                            reincarnated_after_unlink: true,
                                            ..Default::default()
                                        }),
                                    )
                                } else {
                                    (None, None)
                                };
                                let open_create_pin = shared
                                    .engine
                                    .pin_open_create(shared.branch_id.clone(), rel_path.clone());
                                {
                                    let create_draft = DraftEvent::from_identity(
                                        &open_identity,
                                        OpKind::Create,
                                        shared.branch_id.clone(),
                                        rel_path,
                                        InodeId(ino),
                                        FileState::default(),
                                        created_state,
                                    )
                                    .with_meta(EventMeta {
                                        coalesced_count: 1,
                                        audit_reason,
                                        concurrency,
                                        ..EventMeta::default()
                                    });
                                    if let Err(err) = shared.submit_write_errno(create_draft) {
                                        if let Some(h) = self.remove_handle(fh)
                                            && let HandleKind::TrackedWritable(tw) = h.kind
                                            && let Some(st) = tw.staged
                                        {
                                            let _ = remove_file_clearing_readonly(st.path());
                                        }
                                        let _ = remove_file_clearing_readonly(&abs);
                                        self.rollback_created_lookup(ino);
                                        return Err(err);
                                    }
                                }
                                if let Some(HandleEntry::SharedWritable { slot, .. }) =
                                    self.handles.get_entry(fh)
                                    && let Some(tw) = slot
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .as_deref_mut()
                                {
                                    tw.create_count_pending = true;
                                    tw.open_create_pin = open_create_pin;
                                }
                                inval.push_entry(Some(&self.view_id), parent, name);
                                drop(conc_lock);
                                return Ok((metadata_to_vfs_attr(ino, &meta), fh, reply_flags));
                            }
                            Err(e)
                                if e.kind() == io::ErrorKind::AlreadyExists
                                    && (flags & open_flags::O_EXCL) == 0 =>
                            {
                                drop(conc_lock);
                                let ino = self.inodes.get_or_alloc(rel.clone());
                                self.bump_nlookup(ino);
                                let (fh, reply_flags) = match self.open_existing_tracked_ino(
                                    caller_pid, caller_uid, ino, &abs, &rel_path, flags, &mut inval,
                                ) {
                                    Ok(OpenTrackedOutcome::Opened(fh, reply_flags)) => {
                                        (fh, reply_flags)
                                    }
                                    Ok(OpenTrackedOutcome::RelChanged) => {
                                        self.undo_lookup(ino);
                                        std::thread::yield_now();
                                        continue;
                                    }
                                    Err(err) if err == errno::ENOENT => {
                                        self.undo_lookup(ino);
                                        if !abs.exists()
                                            && self.inodes.get_live_rel(ino).as_deref()
                                                == Some(rel.as_path())
                                        {
                                            self.inodes.remove_ino_if_unpinned(ino);
                                        }
                                        std::thread::yield_now();
                                        continue;
                                    }
                                    Err(err) => {
                                        self.undo_lookup(ino);
                                        if !abs.exists()
                                            && self.inodes.get_live_rel(ino).as_deref()
                                                == Some(rel.as_path())
                                        {
                                            self.inodes.remove_ino_if_unpinned(ino);
                                        }
                                        return Err(err);
                                    }
                                };
                                let attr = match self.stat_ino_or_fh(ino, Some(fh)) {
                                    Ok(attr) => attr,
                                    Err(err) => {
                                        self.remove_handle(fh);
                                        self.undo_lookup(ino);
                                        return Err(err);
                                    }
                                };
                                return Ok((attr, fh, reply_flags));
                            }
                            Err(e) => return Err(io_errno(&e)),
                        }
                    }
                }
            }
            Err(EAGAIN_ERRNO)
        })();
        inval.dispatch(&shared);
        res
    }

    fn read_tracked_writable_into(
        &self,
        tw: &TrackedWritableState,
        offset: u64,
        size: u32,
        buf: &mut Vec<u8>,
    ) -> std::result::Result<(usize, Option<PendingReadSetRecord>), VfsErrno> {
        if tw.is_detached() {
            return Err(errno::ESTALE);
        }
        if let Some(ref st) = tw.staged {
            let bytes = st.read_at(offset, size).map_err(|e| io_errno(&e))?;
            let n = bytes.len();
            if buf.len() < n {
                buf.resize(n, 0);
            }
            buf[..n].copy_from_slice(&bytes);
            return Ok((n, None));
        }
        let Some(ref file) = tw.lower_file else {
            return Err(errno::EBADF);
        };
        let n = read_up_to_at_into(file, offset, size, buf)?;
        // Best-effort ReadSet capture on O_RDWR handles: O_RDWR is not opened with
        // `FOPEN_DIRECT_IO` (reply_flags=0), so the kernel page cache may serve
        // subsequent reads without invoking `read_handle`.
        let pending_readset = if !tw.dirty_flag.load(Ordering::Acquire)
            && !tw.had_trunc
            && tw.base_exists
            && !tw.opened_rel_path.is_root()
            && let Some(hash) = tw.base_hash
            && let Some(ctx) = self.intercept.as_ref()
            && !ctx.shared.concurrency.is_readset_recorded(
                &tw.open_identity.session_id,
                &ctx.shared.branch_id,
                &tw.opened_rel_path,
                hash,
            ) {
            Some((tw.open_identity.clone(), tw.opened_rel_path.clone(), hash))
        } else {
            None
        };
        Ok((n, pending_readset))
    }

    fn finish_tracked_writable_read(
        &self,
        n: usize,
        pending_readset: Option<PendingReadSetRecord>,
    ) -> std::result::Result<usize, VfsErrno> {
        if let Some((open_identity, opened_rel_path, hash)) = pending_readset
            && let Some(ctx) = self.intercept.as_ref()
        {
            let (already, _) = ctx.shared.concurrency.check_readset_recorded(
                &open_identity.session_id,
                &ctx.shared.branch_id,
                &opened_rel_path,
                hash,
            );
            if !already {
                ctx.on_external_access_with_identity(&opened_rel_path, &open_identity)?;
                let seq = ctx.shared.engine.current_branch_seq(&ctx.shared.branch_id);
                ctx.shared.engine.record_pending_readset(
                    &open_identity.session_id,
                    &ctx.shared.branch_id,
                    &opened_rel_path,
                    hash,
                    seq,
                    &open_identity.actor_id,
                    &open_identity.tool.tool_name,
                    open_identity.trust_level,
                );
                ctx.shared.concurrency.mark_readset_recorded(
                    &open_identity.session_id,
                    &ctx.shared.branch_id,
                    &opened_rel_path,
                    hash,
                );
            }
        }
        Ok(n)
    }

    /// Reads up to `size` bytes at `offset` from open handle `fh` into caller-owned `buf`,
    /// reusing `buf`'s capacity across calls and returning the byte count read (`&buf[..n]`).
    pub fn read_handle_into(
        &self,
        fh: u64,
        offset: i64,
        size: u32,
        buf: &mut Vec<u8>,
    ) -> std::result::Result<usize, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        if let Some((co_fh, ref co_h)) = self.handles.checked_out
            && co_fh == fh
            && let HandleKind::TrackedWritable(tw) = &co_h.kind
        {
            let (n, pending) = self.read_tracked_writable_into(tw, offset as u64, size, buf)?;
            return self.finish_tracked_writable_read(n, pending);
        }
        let handle = match self.handles.get_entry(fh) {
            Some(HandleEntry::SharedWritable { slot, .. }) => {
                let (n, pending) = {
                    let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                    let tw = guard.as_deref().ok_or(errno::EBADF)?;
                    self.read_tracked_writable_into(tw, offset as u64, size, buf)?
                };
                return self.finish_tracked_writable_read(n, pending);
            }
            Some(HandleEntry::Local(h)) => h,
            None => return Err(errno::EBADF),
        };
        match &handle.kind {
            HandleKind::TrackedWritable(tw) => {
                let (n, pending) = self.read_tracked_writable_into(tw, offset as u64, size, buf)?;
                self.finish_tracked_writable_read(n, pending)
            }
            HandleKind::Passthrough { file, .. } => {
                if let Some(ctx) = self.intercept.as_ref()
                    && let Some(vbytes) = ctx.shared.virtual_git_passthrough_bytes(fh)
                {
                    let start = usize::try_from(offset).unwrap_or(usize::MAX);
                    if start >= vbytes.len() {
                        return Ok(0);
                    }
                    let end = start.saturating_add(size as usize).min(vbytes.len());
                    let slice = &vbytes[start..end];
                    if buf.len() < slice.len() {
                        buf.resize(slice.len(), 0);
                    }
                    buf[..slice.len()].copy_from_slice(slice);
                    return Ok(slice.len());
                }
                read_up_to_at_into(file, offset as u64, size, buf)
            }
            HandleKind::Bypassed { file, .. } => read_up_to_at_into(file, offset as u64, size, buf),
            HandleKind::TrackedReadOnly {
                file,
                rel_path,
                committed_state,
                open_identity,
                active_cross_writers,
                recorded_read_gen,
                inline_bytes,
            } => {
                let prev_gen = recorded_read_gen.load(Ordering::Acquire);
                let cur_gen = self
                    .intercept
                    .as_ref()
                    .map_or(prev_gen, |ctx| ctx.shared.concurrency.readset_generation());
                let n = if let Some(bytes) = inline_bytes.as_deref()
                    && prev_gen == cur_gen
                {
                    let start = usize::try_from(offset).unwrap_or(usize::MAX);
                    if start >= bytes.len() {
                        0
                    } else {
                        let end = start.saturating_add(size as usize).min(bytes.len());
                        let slice = &bytes[start..end];
                        if buf.len() < slice.len() {
                            buf.resize(slice.len(), 0);
                        }
                        buf[..slice.len()].copy_from_slice(slice);
                        slice.len()
                    }
                } else {
                    read_up_to_at_into(file, offset as u64, size, buf)?
                };
                if let Some(ctx) = self.intercept.as_ref()
                    && prev_gen != cur_gen
                {
                    let settled_gen = record_tracked_readonly_read(
                        ctx,
                        handle.ino,
                        rel_path,
                        committed_state,
                        open_identity,
                        active_cross_writers,
                        prev_gen,
                    )?;
                    if settled_gen > prev_gen {
                        recorded_read_gen.fetch_max(settled_gen, Ordering::Release);
                    }
                }
                Ok(n)
            }
        }
    }

    /// Reads up to `size` bytes at `offset` from open handle `fh`.
    pub fn read_handle(
        &self,
        fh: u64,
        offset: i64,
        size: u32,
    ) -> std::result::Result<Vec<u8>, VfsErrno> {
        let mut buf = Vec::new();
        let n = self.read_handle_into(fh, offset, size, &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Clones a [`DetachedWritableHandle`] for `fh` when `fh` is a `SharedWritable` handle with
    /// no other dirty same-session sibling writers on the same inode (safe to execute `write`,
    /// `read`, `flush`, `fsync`, and `release` outside per-view locks).
    #[must_use]
    pub fn clone_detached_writable(&self, fh: u64) -> Option<DetachedWritableHandle> {
        if self.handles.checked_out.is_some() {
            return None;
        }
        let ctx = self.intercept.as_ref()?.clone();
        let HandleEntry::SharedWritable {
            ino,
            actor_id,
            session_id,
            slot,
        } = self.handles.get_entry(fh)?
        else {
            return None;
        };
        let has_sibling_writer = ctx.shared.active_handles.snapshot().into_iter().any(|e| {
            e.fh != fh
                && e.ino == *ino
                && !e.detached.load(Ordering::Acquire)
                && !e.unlinked.load(Ordering::Acquire)
                && e.open_identity.actor_id == *actor_id
                && e.open_identity.session_id == *session_id
        });
        if has_sibling_writer {
            return None;
        }
        Some(DetachedWritableHandle {
            ino: *ino,
            fh,
            actor_id: actor_id.clone(),
            session_id: session_id.clone(),
            slot: Arc::clone(slot),
            ctx,
        })
    }

    /// Clones the backing `File` for a local read handle (`TrackedReadOnly` without inline bytes,
    /// `Bypassed`, or `Passthrough` without virtualized git bytes) so pooled workers can `pread`
    /// outside per-view locks. Returns `(file, is_tracked_readonly)`.
    #[must_use]
    pub fn clone_local_read_file(&self, fh: u64) -> Option<(fs::File, bool)> {
        let HandleEntry::Local(h) = self.handles.get_entry(fh)? else {
            return None;
        };
        match &h.kind {
            HandleKind::TrackedReadOnly {
                file, inline_bytes, ..
            } => {
                if inline_bytes.is_some() {
                    return None;
                }
                Some((file.try_clone().ok()?, true))
            }
            HandleKind::Bypassed { file, .. } => Some((file.try_clone().ok()?, false)),
            HandleKind::Passthrough { file, .. } => {
                if let Some(ctx) = self.intercept.as_ref()
                    && ctx.shared.virtual_git_passthrough_bytes(fh).is_some()
                {
                    return None;
                }
                Some((file.try_clone().ok()?, false))
            }
            HandleKind::TrackedWritable(_) => None,
        }
    }

    /// Returns `true` when `fh` is eligible for direct-I/O sequential double-buffered readahead
    /// (`!has_active_writer` + `TrackedReadOnly` + `VFS_FOPEN_DIRECT_IO` large file).
    #[must_use]
    pub fn is_streaming_readahead_eligible(&self, fh: u64) -> bool {
        self.handles.streaming_readahead_fhs.contains(&fh)
    }

    /// Clones the underlying read-only backing file descriptor once for an eligible streaming
    /// readahead handle (`None` for ineligible, passthrough, bypassed, or writable handles).
    #[must_use]
    pub fn clone_streaming_readahead_file(&self, fh: u64) -> Option<fs::File> {
        if !self.handles.streaming_readahead_fhs.contains(&fh) {
            return None;
        }
        match self.handles.get_entry(fh)? {
            HandleEntry::Local(h) => match &h.kind {
                HandleKind::TrackedReadOnly { file, .. } => file.try_clone().ok(),
                _ => None,
            },
            HandleEntry::SharedWritable { .. } => None,
        }
    }

    /// Ensures ReadSet attribution for a `TrackedReadOnly` handle stays synchronized across
    /// generation changes (e.g. `A -> B -> A` rebinding) when data is served from readahead.
    pub fn sync_tracked_readonly_readset(&self, fh: u64) -> std::result::Result<(), VfsErrno> {
        let Some(HandleEntry::Local(handle)) = self.handles.get_entry(fh) else {
            return Err(errno::EBADF);
        };
        let HandleKind::TrackedReadOnly {
            rel_path,
            committed_state,
            open_identity,
            active_cross_writers,
            recorded_read_gen,
            ..
        } = &handle.kind
        else {
            return Ok(());
        };
        let Some(ctx) = self.intercept.as_ref() else {
            return Ok(());
        };
        let prev_gen = recorded_read_gen.load(Ordering::Acquire);
        let cur_gen = ctx.shared.concurrency.readset_generation();
        if prev_gen != cur_gen {
            let settled_gen = record_tracked_readonly_read(
                ctx,
                handle.ino,
                rel_path,
                committed_state,
                open_identity,
                active_cross_writers,
                prev_gen,
            )?;
            if settled_gen > prev_gen {
                recorded_read_gen.fetch_max(settled_gen, Ordering::Release);
            }
        }
        Ok(())
    }

    /// Returns the committed content hash bound to an open `TrackedReadOnly` handle, if any.
    #[must_use]
    pub fn handle_content_hash(&self, fh: u64) -> Option<ContentHash> {
        match self.handles.get_entry(fh)? {
            HandleEntry::Local(h) => match &h.kind {
                HandleKind::TrackedReadOnly {
                    committed_state, ..
                } => committed_state.content_hash,
                _ => None,
            },
            HandleEntry::SharedWritable { .. } => None,
        }
    }

    /// Returns `true` when the workspace `.git` entry is a linked-worktree pointer file.
    #[must_use]
    pub fn is_linked_worktree_mode(&self) -> bool {
        self.intercept
            .as_ref()
            .is_some_and(|ctx| ctx.shared.is_linked_worktree_mode())
    }

    /// Returns `true` while `ino` still holds a non-zero kernel `nlookup` reference count.
    #[must_use]
    pub fn has_nlookup(&self, ino: u64) -> bool {
        self.nlookup.get(&ino).copied().unwrap_or(0) > 0
    }

    /// Classifies `ino` into an adaptive metadata caching tier (`Volatile` / `Normal` / `Stable`).
    #[must_use]
    pub fn cache_tier(&self, ino: u64) -> CacheTier {
        self.cache_tier_with_kind(ino, None)
    }

    /// Classifies `ino` into an adaptive metadata caching tier using an optional `is_dir` hint
    /// (`Some(true)` strictly for non-symlink directories).
    #[must_use]
    pub fn cache_tier_with_kind(&self, ino: u64, is_dir: Option<bool>) -> CacheTier {
        let Some(rel) = self.inodes.get_live_rel(ino) else {
            return CacheTier::Volatile;
        };
        self.cache_tier_for_rel_with_kind(&rel, is_dir)
    }

    pub(crate) fn cache_tier_for_rel_with_kind(
        &self,
        rel: &Path,
        is_dir: Option<bool>,
    ) -> CacheTier {
        if let Some(ctx) = self.intercept.as_ref()
            && ctx.shared.has_open_conflict_in_dir(rel)
        {
            return CacheTier::Volatile;
        }
        let Ok(rel_path) = path_to_relpath(rel) else {
            return CacheTier::Volatile;
        };
        self.cache_tier_for_rel_str(rel_path.as_str(), Some(&rel_path), is_dir)
    }

    pub(crate) fn cache_tier_for_rel_str(
        &self,
        s: &str,
        parsed: Option<&RelPath>,
        is_dir: Option<bool>,
    ) -> CacheTier {
        let name = s.rsplit('/').next().unwrap_or(s);
        if name.ends_with(".lock") || name.contains(".epochfs-conflict.") || s == ".epochfsignore" {
            return CacheTier::Volatile;
        }
        if s == ".git" {
            let dot_git_is_real_dir = match is_dir {
                Some(d) => d,
                None => fs::symlink_metadata(self.lower_dir.join(".git"))
                    .is_ok_and(|m| !m.file_type().is_symlink() && m.is_dir()),
            };
            return if dot_git_is_real_dir {
                CacheTier::Normal
            } else {
                CacheTier::Volatile
            };
        }
        if let Some(git_rest) = s.strip_prefix(".git/") {
            if matches!(
                git_rest,
                "HEAD" | "index" | "packed-refs" | "COMMIT_EDITMSG"
            ) || (!git_rest.contains('/') && git_rest.ends_with("_HEAD"))
                || git_rest == "rebase-merge"
                || git_rest.starts_with("rebase-merge/")
                || git_rest == "rebase-apply"
                || git_rest.starts_with("rebase-apply/")
            {
                return CacheTier::Volatile;
            }
            if matches!(
                git_rest,
                "refs" | "refs/heads" | "refs/tags" | "refs/remotes" | "info"
            ) {
                return if is_dir == Some(false) {
                    CacheTier::Volatile
                } else {
                    CacheTier::Normal
                };
            }
            if git_rest.starts_with("refs/") {
                return CacheTier::Volatile;
            }
            if git_rest == "objects" {
                return if is_dir == Some(false) {
                    CacheTier::Volatile
                } else {
                    CacheTier::Stable
                };
            }
            if git_rest.starts_with("objects/") {
                if name.starts_with("tmp_") {
                    return CacheTier::Volatile;
                }
                return CacheTier::Stable;
            }
            return CacheTier::Normal;
        }
        if let Some(ctx) = self.intercept.as_ref() {
            let route = if let Some(rp) = parsed {
                ctx.shared.route(rp)
            } else if let Ok(rp) = RelPath::new(s) {
                ctx.shared.route(&rp)
            } else {
                return CacheTier::Volatile;
            };
            match route {
                PathRoute::Bypassed { matched_rule, .. } => {
                    if matched_rule.starts_with("secret:") {
                        CacheTier::Volatile
                    } else {
                        CacheTier::Stable
                    }
                }
                PathRoute::Tracked | PathRoute::GitProtected => CacheTier::Normal,
            }
        } else {
            CacheTier::Normal
        }
    }

    /// Writes `data` at `offset` into open handle `fh`, returning the byte count written.
    pub fn write_handle(
        &mut self,
        caller_pid: u32,
        fh: u64,
        offset: i64,
        data: &[u8],
    ) -> std::result::Result<u32, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        self.handles.check_in();
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<u32, VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
            self.seal_dirty_sibling_writers(fh, &mut inval);
            if let Some(HandleEntry::SharedWritable { ino, slot, .. }) = self.handles.get_entry(fh)
            {
                let ino_is_live = self.inodes.is_live(*ino);
                let slot = Arc::clone(slot);
                let Some(ctx) = self.intercept.as_ref() else {
                    return Err(errno::EIO);
                };
                let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                let tw = guard.as_deref_mut().ok_or(errno::EBADF)?;
                if tw.is_detached() {
                    return Err(errno::ESTALE);
                }
                if tw.is_unlinked() || !ino_is_live {
                    tw.mark_unlinked();
                    tw.wrote_after_unlink = true;
                }
                let st = tw
                    .ensure_staged(&ctx.shared.staging, fh, false)
                    .map_err(|e| io_errno(&e))?;
                let written = st.write_at(offset as u64, data).map_err(|e| io_errno(&e))?;
                record_writer_pid(&mut tw.writer_pids, caller_pid);
                tw.mark_dirty();
                tw.write_ops = tw.write_ops.saturating_add(1);
                if written > 0 {
                    tw.pending_mtime = PendingFileTime::Omit;
                }
                return Ok(written as u32);
            }

            let Some(HandleEntry::Local(handle)) = self.handles.get_entry_mut(fh) else {
                return Err(errno::EBADF);
            };
            let handle_ino = handle.ino;
            match &mut handle.kind {
                HandleKind::Passthrough { file, dirty } => {
                    let written = write_all_at(file, offset as u64, data)?;
                    if written > 0 {
                        *dirty = true;
                        inval.push_inode(Some(&self.view_id), handle_ino);
                    }
                    if let Some(ref shared) = barrier {
                        shared.mark_git_passthrough_dirty(fh);
                    }
                    Ok(written)
                }
                HandleKind::Bypassed {
                    file,
                    dirty,
                    writer_pids,
                    ..
                } => {
                    let written = write_all_at(file, offset as u64, data)?;
                    record_writer_pid(writer_pids, caller_pid);
                    *dirty = true;
                    if written > 0 {
                        inval.push_inode(Some(&self.view_id), handle_ino);
                    }
                    Ok(written)
                }
                HandleKind::TrackedReadOnly { .. } => Err(errno::EBADF),
                HandleKind::TrackedWritable(_) => unreachable!("handled via SharedWritable above"),
            }
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    /// Seals unsealed writes buffered on other same-session `TrackedWritable` handles of the
    /// same inode across all views on this branch before `fh` mutates it, so per-handle staging
    /// preserves the order in which writes were issued (as on a native filesystem where all
    /// descriptors share one inode) instead of handle close order (#5, #14). The sealed siblings'
    /// committed state then becomes `fh`'s merge baseline via
    /// [`refresh_sibling_handles_after_seal_shared`]. Failures are left for the sibling's own
    /// `flush`/`fsync`/`release` to report.
    fn seal_dirty_sibling_writers(&mut self, fh: u64, inval: &mut CacheInvalidationBatch) {
        self.handles.check_in();
        let Some(shared) = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared)) else {
            return;
        };
        let Some(HandleEntry::SharedWritable { ino, slot, .. }) = self.handles.get_entry(fh) else {
            return;
        };
        let ino = *ino;
        if !self.inodes.is_live(ino) {
            return;
        }
        let (actor_id, session_id) = {
            let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
            let Some(tw) = guard.as_deref() else {
                return;
            };
            if tw.is_detached() || tw.is_unlinked() {
                return;
            }
            (
                tw.open_identity.actor_id.clone(),
                tw.open_identity.session_id.clone(),
            )
        };

        let mut siblings: Vec<_> = shared
            .active_handles
            .snapshot()
            .into_iter()
            .filter(|entry| {
                entry.fh != fh
                    && entry.ino == ino
                    && !entry.detached.load(Ordering::Acquire)
                    && !entry.unlinked.load(Ordering::Acquire)
                    && entry.open_identity.actor_id == actor_id
                    && entry.open_identity.session_id == session_id
            })
            .collect();
        siblings.sort_by_key(|e| e.fh);

        for entry in siblings {
            let owner_pid = {
                let guard = entry.state.lock().unwrap_or_else(|e| e.into_inner());
                let Some(other) = guard.as_deref() else {
                    continue;
                };
                if (!other.dirty && !other.is_new_file)
                    || other.conflict_rejected
                    || other.is_detached()
                    || other.is_unlinked()
                {
                    continue;
                }
                other.owner_pid
            };
            let sibling_ctx = ViewInterceptContext {
                view_id: entry.view_id,
                shared: Arc::clone(&shared),
            };
            if let Err(err) = seal_shared_tracked_slot(
                &entry.state,
                &sibling_ctx,
                (owner_pid, 0),
                (entry.fh, entry.ino),
                (false, false, true),
                inval,
            ) {
                eprintln!(
                    "epochfs: failed to seal sibling handle {} before writing via {fh}: errno {err}",
                    entry.fh
                );
            }
        }
    }

    /// Returns `true` when open handle `fh` still holds unsealed dirty mutations.
    #[must_use]
    pub fn is_handle_dirty(&self, fh: u64) -> bool {
        if let Some((co_fh, ref co_h)) = self.handles.checked_out
            && co_fh == fh
        {
            return match &co_h.kind {
                HandleKind::TrackedWritable(tw) => {
                    !tw.is_detached() && (tw.dirty || tw.is_new_file)
                }
                HandleKind::Passthrough { dirty, .. } | HandleKind::Bypassed { dirty, .. } => {
                    *dirty
                }
                HandleKind::TrackedReadOnly { .. } => false,
            };
        }
        match self.handles.get_entry(fh) {
            Some(HandleEntry::SharedWritable { slot, .. }) => slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_deref()
                .is_some_and(|tw| !tw.is_detached() && (tw.dirty || tw.is_new_file)),
            Some(HandleEntry::Local(h)) => match &h.kind {
                HandleKind::TrackedWritable(tw) => {
                    !tw.is_detached() && (tw.dirty || tw.is_new_file)
                }
                HandleKind::Passthrough { dirty, .. } | HandleKind::Bypassed { dirty, .. } => {
                    *dirty
                }
                HandleKind::TrackedReadOnly { .. } => false,
            },
            None => false,
        }
    }

    /// Flushes `fh` on descriptor `close()` when `caller_pid` is the opener or an active writer.
    pub fn flush_handle(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        self.handles.check_in();
        if let Some(HandleEntry::Local(h)) = self.handles.get_entry(fh)
            && matches!(h.kind, HandleKind::TrackedReadOnly { .. })
        {
            if let Some(ctx) = self.intercept.as_ref()
                && ctx.shared.is_linked_worktree_mode()
            {
                let _restore_guard = ctx.shared.read_restore_barrier();
                self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            }
            return Ok(());
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(), VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            let should_flush = {
                let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                let should_flush = match self.handles.get_entry(fh) {
                    Some(HandleEntry::SharedWritable { slot, .. }) => {
                        let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                        let tw = guard.as_deref().ok_or(errno::EBADF)?;
                        if tw.is_detached() {
                            return Err(errno::ESTALE);
                        }
                        caller_pid == tw.owner_pid || tw.writer_pids.contains(&caller_pid)
                    }
                    Some(HandleEntry::Local(handle)) => handle.kind.should_flush(caller_pid),
                    None => return Err(errno::EBADF),
                };
                if should_flush {
                    self.seal_handle_caller_inner(
                        caller_pid, caller_uid, fh, false, false, &mut inval,
                    )?;
                }
                should_flush
            };
            if should_flush {
                self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            }
            Ok(())
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    /// Seals and removes `fh` when the kernel drops the last open file description.
    pub fn release_handle(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        self.handles.check_in();
        if let Some(HandleEntry::Local(h)) = self.handles.get_entry(fh)
            && matches!(h.kind, HandleKind::TrackedReadOnly { .. })
        {
            self.remove_handle(fh);
            if let Some(ctx) = self.intercept.as_ref()
                && ctx.shared.is_linked_worktree_mode()
            {
                let _restore_guard = ctx.shared.read_restore_barrier();
                self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            }
            return Ok(());
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(), VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            let (seal_res, released_git) = {
                let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                let is_detached = match self.handles.get_entry(fh) {
                    Some(HandleEntry::SharedWritable { slot, .. }) => slot
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .as_deref()
                        .is_some_and(TrackedWritableState::is_detached),
                    _ => false,
                };
                if is_detached {
                    if let Some(mut removed) = self.remove_handle(fh)
                        && let HandleKind::TrackedWritable(tw) = &mut removed.kind
                        && let Some(st) = tw.staged.take()
                    {
                        let _ = st.discard();
                    }
                    return Ok(());
                }
                let seal_res = self
                    .seal_handle_caller_inner(caller_pid, caller_uid, fh, false, true, &mut inval);
                self.remove_handle(fh);
                let released_git = self
                    .intercept
                    .as_ref()
                    .and_then(|ctx| ctx.shared.unregister_git_passthrough(fh));
                (seal_res, released_git)
            };
            seal_res?;
            if let (Some(ctx), Some(gh)) = (self.intercept.as_ref(), released_git) {
                if gh.poll_worktree_on_release {
                    let ident =
                        ctx.resolve_with_handle(caller_pid, caller_uid, Some(&gh.open_identity));
                    ctx.shared.record_worktree_git_accessor(ident.clone());
                    ctx.shared
                        .poll_linked_worktree_git_change_errno(Some(ident))?;
                }
            } else {
                self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            }
            Ok(())
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    /// Flushes and `fsync`s `fh` (promoting staged bytes + immediately flushing coalescer drafts
    /// and [`crate::runtime::PendingReadSetBuffer`]).
    pub fn fsync_handle(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        datasync: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.handles.check_in();
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(), VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            if let Some(ref shared) = barrier {
                {
                    let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                    if let Some(HandleEntry::SharedWritable { slot, .. }) =
                        self.handles.get_entry(fh)
                        && let Some(tw) = slot
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .as_deref_mut()
                    {
                        tw.explicit_fsynced = true;
                    }
                    self.seal_dirty_sibling_writers(fh, &mut inval);
                    self.seal_handle_caller_inner(
                        caller_pid, caller_uid, fh, true, false, &mut inval,
                    )?;
                }
                shared
                    .flush_pending_readsets_sync()
                    .map_err(|_| errno::EIO)?;
                return Ok(());
            }
            let is_readonly = self.handles.is_readonly(fh);
            let Some(HandleEntry::Local(handle)) = self.handles.get_entry(fh) else {
                return Err(errno::EBADF);
            };
            let live_abs = self
                .inodes
                .get_live_rel(handle.ino)
                .map(|r| self.lower_dir.join(r));
            let Some(file) = handle.raw_lower_file() else {
                return Err(errno::EBADF);
            };
            sync_file_compat(file, live_abs.as_deref(), datasync, is_readonly, true)
                .map_err(|e| io_errno(&e))
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    /// Synchronizes directory `ino` / `fh` on disk and flushes pending write-coalescer drafts
    /// (including deferred CAS snapshots) and [`crate::runtime::PendingReadSetBuffer`] entries.
    pub fn fsyncdir_op(
        &mut self,
        ino: u64,
        fh: u64,
        datasync: bool,
    ) -> std::result::Result<(), VfsErrno> {
        if !self.dir_handles.contains_key(&fh) {
            return Err(errno::EBADF);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let (rel, abs) = self.resolve_abs(ino)?;
        if let Some(ref shared) = barrier {
            let rel_path = path_to_relpath(&rel)?;
            if !matches!(shared.route(&rel_path), PathRoute::GitProtected) {
                shared.flush_path_or_prefix_errno(&rel_path)?;
            }
            shared
                .flush_pending_readsets_sync()
                .map_err(|_| errno::EIO)?;
        }
        #[cfg(unix)]
        {
            let dir_file = open_with_raw_flags(&abs, open_flags::O_RDONLY, None, 0)
                .map_err(|e| io_errno(&e))?;
            if datasync {
                dir_file.sync_data().map_err(|e| io_errno(&e))?;
            } else {
                dir_file.sync_all().map_err(|e| io_errno(&e))?;
            }
        }
        #[cfg(not(unix))]
        {
            let _ = datasync;
            let meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
            if !meta.is_dir() {
                return Err(errno::ENOTDIR);
            }
            crate::fsutil::fsync_dir(&abs).map_err(|e| epoch_err_errno(&e))?;
        }
        Ok(())
    }

    /// Applies `setattr` (`chmod`, `truncate`, `utimens`, no-op `chown` check) against `ino` or `spec.fh`.
    pub fn setattr_op(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        spec: SetattrSpec,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        let SetattrSpec {
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
            fh,
        } = spec;
        let has_any_time = atime.is_some() || mtime.is_some();

        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let Some(shared) = barrier else {
            if let Some(id) = fh
                && size.is_some()
                && self.handles.is_readonly(id)
            {
                return Err(errno::EBADF);
            }
            let will_mutate = mode.is_some() || size.is_some() || has_any_time;
            let handle_abs = if fh.is_some() && will_mutate {
                self.resolve_abs(ino).ok().map(|(_, p)| p)
            } else {
                None
            };
            let target = self.resolve_setattr_target(ino, fh)?;
            let mut broke_handle_path: Option<PathBuf> = None;
            let meta = match &target {
                SetattrTarget::Handle(file) => {
                    let cur = file.metadata().map_err(|e| io_errno(&e))?;
                    let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                    check_chown_noop(cur_uid, cur_gid, uid, gid)?;
                    if will_mutate
                        && crate::fsutil::metadata_nlink(&cur) > 1
                        && let Some(abs) = handle_abs
                    {
                        crate::fsutil::break_hardlink_if_shared(&abs).map_err(|e| io_errno(&e))?;
                        apply_path_setattr(&abs, mode, size, atime, mtime, None)?;
                        let updated = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                        broke_handle_path = Some(abs);
                        updated
                    } else {
                        apply_handle_setattr(file, mode, size, atime, mtime)?;
                        file.metadata().map_err(|e| io_errno(&e))?
                    }
                }
                SetattrTarget::Path(abs) => {
                    let cur = fs::symlink_metadata(abs).map_err(|e| io_errno(&e))?;
                    let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                    check_chown_noop(cur_uid, cur_gid, uid, gid)?;
                    if will_mutate {
                        crate::fsutil::break_hardlink_if_shared(abs).map_err(|e| io_errno(&e))?;
                    }
                    apply_path_setattr(abs, mode, size, atime, mtime, None)?;
                    fs::symlink_metadata(abs).map_err(|e| io_errno(&e))?
                }
            };
            if let (Some(id), Some(abs)) = (fh, broke_handle_path) {
                self.handles.check_in();
                if let Some(HandleEntry::Local(handle)) = self.handles.get_entry_mut(id)
                    && let HandleKind::Passthrough { file, .. } = &mut handle.kind
                    && let Some(reopened) = reopen_broken_link_fd(&abs, file)
                {
                    *file = reopened;
                }
            }
            return Ok(metadata_to_vfs_attr(ino, &meta));
        };

        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<VfsAttr, VfsErrno> {
            let _restore_guard = shared.read_restore_barrier();

            if let Some(id) = fh {
                let attr =
                    self.setattr_by_handle_id(caller_pid, caller_uid, ino, id, spec, &mut inval)?;
                inval.push_inode(Some(&self.view_id), ino);
                return Ok(attr);
            }

            // Path-based setattr (fh = None)
            for attempt in 0..MAX_CREATE_RETRIES {
                let Some(rel) = self.inodes.get_live_rel(ino) else {
                    let attr = self
                        .setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec, &mut inval)?;
                    inval.push_inode(Some(&self.view_id), ino);
                    return Ok(attr);
                };
                let (rel_path, route) = self.route_for(&rel)?;
                match route {
                    PathRoute::Tracked => {
                        let caller_identity = (mode.is_some() || size.is_some() || has_any_time)
                            .then(|| {
                                self.intercept
                                    .as_ref()
                                    .expect("intercept checked")
                                    .resolve_caller(caller_pid, caller_uid)
                            });
                        let _session_lock = caller_identity.as_ref().map(|ident| {
                            shared.session_inode_locks.acquire(
                                ino,
                                &ident.actor_id,
                                &ident.session_id,
                            )
                        });
                        let _conc_lock = shared
                            .concurrency
                            .acquire_with_modes(path_and_inode_lock_keys(&rel_path, ino));
                        let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                            drop(_conc_lock);
                            drop(_session_lock);
                            let attr = self.setattr_unlinked_fallback(
                                caller_pid, caller_uid, ino, spec, &mut inval,
                            )?;
                            inval.push_inode(Some(&self.view_id), ino);
                            return Ok(attr);
                        };
                        if live_rel != rel {
                            drop(_conc_lock);
                            drop(_session_lock);
                            std::thread::yield_now();
                            continue;
                        }
                        let abs = self.lower_dir.join(&rel);
                        let cur = match fs::symlink_metadata(&abs) {
                            Ok(m) => m,
                            Err(e) if io_errno(&e) == errno::ENOENT => {
                                drop(_conc_lock);
                                drop(_session_lock);
                                if attempt + 1 < MAX_CREATE_RETRIES && self.inodes.is_live(ino) {
                                    std::thread::yield_now();
                                    continue;
                                }
                                let attr = self.setattr_unlinked_fallback(
                                    caller_pid, caller_uid, ino, spec, &mut inval,
                                )?;
                                inval.push_inode(Some(&self.view_id), ino);
                                return Ok(attr);
                            }
                            Err(e) => return Err(io_errno(&e)),
                        };
                        let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                        check_chown_noop(cur_uid, cur_gid, uid, gid)?;

                        if let Some(ref caller_identity) = caller_identity {
                            self.handles.check_in();
                            let mut dirty_entries: Vec<_> = shared
                                .active_handles
                                .snapshot()
                                .into_iter()
                                .filter(|entry| {
                                    entry.ino == ino
                                        && !entry.detached.load(Ordering::Acquire)
                                        && !entry.unlinked.load(Ordering::Acquire)
                                        && entry.open_identity.actor_id == caller_identity.actor_id
                                        && entry.open_identity.session_id
                                            == caller_identity.session_id
                                })
                                .collect();
                            dirty_entries.sort_by_key(|e| e.fh);
                            for entry in dirty_entries {
                                let is_dirty = entry
                                    .state
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .as_deref()
                                    .is_some_and(|tw| tw.dirty && !tw.is_detached());
                                if is_dirty {
                                    // `_conc_lock` is already held on `[Path(rel_path), Inode(ino)]`,
                                    // so skip `concurrency.acquire` to avoid same-thread deadlock.
                                    let entry_ctx = ViewInterceptContext {
                                        view_id: entry.view_id,
                                        shared: Arc::clone(&shared),
                                    };
                                    seal_shared_tracked_slot(
                                        &entry.state,
                                        &entry_ctx,
                                        (caller_pid, caller_uid),
                                        (entry.fh, entry.ino),
                                        (false, false, false),
                                        &mut inval,
                                    )?;
                                }
                            }
                        }
                        let mut broke_link = false;
                        let updated_after_state = if mode.is_some() || size.is_some() {
                            let (before_state, after_state, branch_id) = {
                                shared.flush_path_or_prefix_errno(&rel_path)?;
                                let before_state =
                                    capture_runtime_tracked_state(&abs, &rel_path, &shared)
                                        .map_err(|e| io_errno(&e))?;
                                let (trunc_outcome, target_mode) = if let Some(new_size) = size {
                                    let target_mode = mode.unwrap_or(before_state.mode) & 0o7777;
                                    let outcome = shared
                                        .staging
                                        .atomic_truncate_with_cas(
                                            &abs,
                                            new_size,
                                            target_mode,
                                            true,
                                            &shared.cas,
                                            before_state.content_hash.as_ref(),
                                        )
                                        .map_err(|e| io_errno(&e))?;
                                    (Some(outcome), target_mode)
                                } else if let Some(m) = mode {
                                    broke_link = break_tracked_hardlink_if_shared(
                                        &abs,
                                        &rel_path,
                                        &shared,
                                        before_state.content_hash,
                                    )?;
                                    shared
                                        .backing
                                        .set_mode(&abs, m)
                                        .map_err(|e| epoch_err_errno(&e))?;
                                    (None, m & 0o7777)
                                } else {
                                    (None, before_state.mode)
                                };
                                apply_path_utimens(&abs, atime, mtime)?;
                                let after_state = if let Some(outcome) = trunc_outcome {
                                    FileState {
                                        exists: true,
                                        kind: Some(FileKind::File),
                                        size: outcome.size,
                                        mode: target_mode,
                                        content_hash: Some(outcome.hash),
                                    }
                                } else {
                                    capture_runtime_tracked_state(&abs, &rel_path, &shared)
                                        .map_err(|e| io_errno(&e))?
                                };
                                (before_state, after_state, shared.branch_id.clone())
                            };
                            let op = if size.is_some() {
                                OpKind::Truncate
                            } else {
                                OpKind::Chmod
                            };
                            self.commit_metadata_event(
                                caller_pid,
                                caller_uid,
                                ino,
                                op,
                                branch_id,
                                rel_path.clone(),
                                before_state,
                                after_state.clone(),
                                None,
                                None,
                            )?;
                            if rel_path.as_str() == ".epochfsignore" && size.is_some() {
                                shared.reload_router();
                            }
                            Some(after_state)
                        } else {
                            if has_any_time {
                                broke_link = break_tracked_hardlink_if_shared(
                                    &abs, &rel_path, &shared, None,
                                )?;
                            }
                            apply_path_utimens(&abs, atime, mtime)?;
                            None
                        };
                        if let Some(ref caller_identity) = caller_identity {
                            refresh_open_handles_after_path_setattr_shared(
                                ino,
                                &abs,
                                &shared,
                                caller_identity,
                                mode,
                                size,
                                atime,
                                mtime,
                                updated_after_state.as_ref(),
                                broke_link,
                            );
                        }
                        let meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                        inval.push_inode(Some(&self.view_id), ino);
                        return Ok(metadata_to_vfs_attr(ino, &meta));
                    }
                    PathRoute::GitProtected | PathRoute::Bypassed { .. } => {
                        let abs = self.lower_dir.join(&rel);
                        let meta_res = (|| -> std::result::Result<fs::Metadata, VfsErrno> {
                            let cur = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                            let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                            check_chown_noop(cur_uid, cur_gid, uid, gid)?;
                            if mode.is_some() || size.is_some() || has_any_time {
                                crate::fsutil::break_hardlink_if_shared(&abs)
                                    .map_err(|e| io_errno(&e))?;
                            }
                            let backing = self
                                .intercept
                                .as_ref()
                                .map(|ctx| ctx.shared.backing.as_ref());
                            apply_path_setattr(&abs, mode, size, atime, mtime, backing)?;
                            fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))
                        })();
                        let meta = match meta_res {
                            Ok(m) => m,
                            Err(err) if err == errno::ENOENT => {
                                if attempt + 1 < MAX_CREATE_RETRIES && self.inodes.is_live(ino) {
                                    std::thread::yield_now();
                                    continue;
                                }
                                let attr = self.setattr_unlinked_fallback(
                                    caller_pid, caller_uid, ino, spec, &mut inval,
                                )?;
                                inval.push_inode(Some(&self.view_id), ino);
                                return Ok(attr);
                            }
                            Err(err) => return Err(err),
                        };
                        match route {
                            PathRoute::Bypassed {
                                matched_rule,
                                group_prefix,
                            } => {
                                if (mode.is_some() || size.is_some())
                                    && let Some(ctx) = self.intercept.as_ref()
                                {
                                    ctx.record_bypass_write(
                                        group_prefix,
                                        caller_pid,
                                        caller_uid,
                                        None,
                                        &matched_rule,
                                    )?;
                                }
                            }
                            PathRoute::GitProtected => {
                                if size.is_some()
                                    && is_relevant_git_file(&rel_path)
                                    && let Some(ctx) = self.intercept.as_ref()
                                {
                                    ctx.observe_git_change(caller_pid, caller_uid, None, false)?;
                                }
                            }
                            PathRoute::Tracked => unreachable!("handled in outer match"),
                        }
                        inval.push_inode(Some(&self.view_id), ino);
                        return Ok(metadata_to_vfs_attr(ino, &meta));
                    }
                }
            }
            Err(EAGAIN_ERRNO)
        })();
        inval.dispatch(&shared);
        res
    }

    fn setattr_unlinked_fallback(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        spec: SetattrSpec,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        if let Some(open_id) = self.find_open_handle_id(ino) {
            self.setattr_by_handle_id(caller_pid, caller_uid, ino, open_id, spec, inval)
        } else {
            Err(errno::ENOENT)
        }
    }

    fn setattr_by_handle_id(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        id: u64,
        spec: SetattrSpec,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        let SetattrSpec {
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
            fh: _,
        } = spec;
        let has_any_time = atime.is_some() || mtime.is_some();

        self.handles.check_in();
        let shared = Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
        let _session_lock = self.lock_handle_session_inode(Some(&shared), id);
        if let Some(HandleEntry::SharedWritable { slot, .. }) = self.handles.get_entry(id)
            && slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_deref()
                .is_some_and(TrackedWritableState::is_detached)
        {
            return Err(errno::ESTALE);
        }
        if mode.is_some() || size.is_some() {
            self.seal_dirty_sibling_writers(id, inval);
        }
        let cur_attr = self.stat_ino_or_fh(ino, Some(id))?;
        check_chown_noop(cur_attr.uid, cur_attr.gid, uid, gid)?;
        let mut bypass_record: Option<(String, RelPath, Option<AttributedIdentity>)> = None;
        let mut tracked_chmod: Option<(
            MultiLockGuard<'_>,
            RelPath,
            FileState,
            FileState,
            BranchId,
        )> = None;
        let mut stat_by_path_after_break = false;
        if let Some(HandleEntry::SharedWritable { slot, .. }) = self.handles.get_entry(id) {
            let slot = Arc::clone(slot);
            let mut broke_utimens_on_path = false;
            if mode.is_none() && size.is_none() && has_any_time {
                let needs_break = slot
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_deref()
                    .is_some_and(|tw| {
                        tw.staged.is_none()
                            && tw
                                .lower_file
                                .as_ref()
                                .and_then(|lf| lf.metadata().ok())
                                .is_some_and(|m| crate::fsutil::metadata_nlink(&m) > 1)
                    });
                if needs_break {
                    for _attempt in 0..MAX_CREATE_RETRIES {
                        let Some(rel) = self.inodes.get_live_rel(ino) else {
                            break;
                        };
                        let Ok(rel_path) = path_to_relpath(&rel) else {
                            break;
                        };
                        let _conc_lock = shared
                            .concurrency
                            .acquire_with_modes(path_and_inode_lock_keys(&rel_path, ino));
                        let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                            break;
                        };
                        if live_rel != rel {
                            drop(_conc_lock);
                            std::thread::yield_now();
                            continue;
                        }
                        let abs = self.lower_dir.join(&rel);
                        if break_tracked_hardlink_if_shared(&abs, &rel_path, &shared, None)? {
                            apply_path_utimens(&abs, atime, mtime)?;
                            let reopened = open_with_raw_flags(
                                &abs,
                                open_flags::O_RDONLY,
                                None,
                                open_flags::O_NOFOLLOW,
                            )
                            .ok();
                            if let Some(tw) = slot
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .as_deref_mut()
                                && tw.staged.is_none()
                            {
                                if reopened.is_none() {
                                    stat_by_path_after_break = true;
                                }
                                tw.lower_file = reopened;
                            }
                            broke_utimens_on_path = true;
                        }
                        break;
                    }
                }
            }
            let ino_is_live = self.inodes.is_live(ino);
            let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
            let tw = guard.as_deref_mut().ok_or(errno::EBADF)?;
            if tw.is_detached() {
                return Err(errno::ESTALE);
            }
            if mode.is_some() || size.is_some() {
                if tw.is_unlinked() || !ino_is_live {
                    tw.mark_unlinked();
                    if size.is_some() && !tw.is_new_file && !tw.create_count_pending {
                        tw.wrote_after_unlink = true;
                    }
                }
                tw.ensure_staged(&shared.staging, id, size == Some(0))
                    .map_err(|e| io_errno(&e))?;
                if let Some(m) = mode {
                    tw.pending_mode = m & 0o7777;
                    if let Some(st) = tw.staged.as_mut() {
                        st.set_mode(tw.pending_mode);
                    }
                    tw.mark_dirty();
                }
                if let Some(new_size) = size {
                    tw.staged
                        .as_mut()
                        .expect("staged initialized above")
                        .set_len(new_size)
                        .map_err(|e| io_errno(&e))?;
                    tw.had_trunc = true;
                    tw.mark_dirty();
                    tw.write_ops = tw.write_ops.saturating_add(1);
                    tw.pending_mtime = PendingFileTime::Omit;
                }
            }
            if has_any_time {
                if atime.is_some() {
                    tw.pending_atime = atime;
                }
                if mtime.is_some() {
                    tw.pending_mtime = mtime;
                }
                if let Some(st) = tw.staged.as_mut() {
                    st.ensure_exclusive().map_err(|e| io_errno(&e))?;
                    apply_fd_utimens(st.file(), atime, mtime)?;
                } else if !broke_utimens_on_path {
                    if tw.is_unlinked() || !ino_is_live {
                        tw.ensure_staged(&shared.staging, id, false)
                            .map_err(|e| io_errno(&e))?;
                        if let Some(st) = tw.staged.as_ref() {
                            apply_fd_utimens(st.file(), atime, mtime)?;
                        }
                    } else if let Some(lf) = tw.lower_file.as_ref() {
                        apply_fd_utimens(lf, atime, mtime)?;
                    }
                }
            }
            if mode.is_some() || size.is_some() || has_any_time {
                record_writer_pid(&mut tw.writer_pids, caller_pid);
            }
        } else {
            let inodes = Arc::clone(&self.inodes);
            let lower_dir = self.lower_dir.clone();
            let is_readonly = self.handles.is_readonly(id);
            let Some(HandleEntry::Local(handle)) = self.handles.get_entry_mut(id) else {
                return Err(errno::EBADF);
            };
            match &mut handle.kind {
                HandleKind::Passthrough { file, .. } => {
                    if size.is_some() && is_readonly {
                        return Err(errno::EBADF);
                    }
                    let will_mutate = mode.is_some() || size.is_some() || has_any_time;
                    if will_mutate
                        && file
                            .metadata()
                            .map(|m| crate::fsutil::metadata_nlink(&m) > 1)
                            .unwrap_or(false)
                        && let Some(rel) = inodes.get_live_rel(ino)
                    {
                        let abs = lower_dir.join(&rel);
                        crate::fsutil::break_hardlink_if_shared(&abs).map_err(|e| io_errno(&e))?;
                        apply_path_setattr(
                            &abs,
                            mode,
                            size,
                            atime,
                            mtime,
                            Some(shared.backing.as_ref()),
                        )?;
                        if let Some(reopened) = reopen_broken_link_fd(&abs, file) {
                            *file = reopened;
                        } else {
                            stat_by_path_after_break = true;
                        }
                    } else {
                        apply_handle_setattr(file, mode, size, atime, mtime)?;
                    }
                    if size.is_some() {
                        shared.mark_git_passthrough_dirty(id);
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
                    if size.is_some() && is_readonly {
                        return Err(errno::EBADF);
                    }
                    let will_mutate = mode.is_some() || size.is_some() || has_any_time;
                    if will_mutate
                        && file
                            .metadata()
                            .map(|m| crate::fsutil::metadata_nlink(&m) > 1)
                            .unwrap_or(false)
                        && let Some(rel) = inodes.get_live_rel(ino)
                    {
                        let abs = lower_dir.join(&rel);
                        crate::fsutil::break_hardlink_if_shared(&abs).map_err(|e| io_errno(&e))?;
                        apply_path_setattr(
                            &abs,
                            mode,
                            size,
                            atime,
                            mtime,
                            Some(shared.backing.as_ref()),
                        )?;
                        if let Some(reopened) = reopen_broken_link_fd(&abs, file) {
                            *file = reopened;
                        } else {
                            stat_by_path_after_break = true;
                        }
                    } else {
                        apply_handle_setattr(file, mode, size, atime, mtime)?;
                    }
                    if mode.is_some() || size.is_some() || has_any_time {
                        record_writer_pid(writer_pids, caller_pid);
                    }
                    if mode.is_some() || size.is_some() {
                        bypass_record = Some((
                            matched_rule.clone(),
                            group_prefix.clone(),
                            open_identity.clone(),
                        ));
                    }
                }
                HandleKind::TrackedReadOnly { file, .. } => {
                    if size.is_some() {
                        return Err(errno::EBADF);
                    }
                    if let Some(m) = mode {
                        let mut completed = false;
                        for _attempt in 0..MAX_CREATE_RETRIES {
                            let Some(rel) = inodes.get_live_rel(ino) else {
                                apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                completed = true;
                                break;
                            };
                            let rel_path = path_to_relpath(&rel)?;
                            let _conc_lock = shared
                                .concurrency
                                .acquire_with_modes(path_and_inode_lock_keys(&rel_path, ino));
                            let Some(live_rel) = inodes.get_live_rel(ino) else {
                                drop(_conc_lock);
                                apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                completed = true;
                                break;
                            };
                            if live_rel != rel {
                                drop(_conc_lock);
                                std::thread::yield_now();
                                continue;
                            }
                            match shared.route(&rel_path) {
                                PathRoute::Tracked => {
                                    let abs = lower_dir.join(&rel);
                                    shared.flush_path_or_prefix_errno(&rel_path)?;
                                    let before_state =
                                        capture_runtime_tracked_state(&abs, &rel_path, &shared)
                                            .map_err(|e| io_errno(&e))?;
                                    if break_tracked_hardlink_if_shared(
                                        &abs,
                                        &rel_path,
                                        &shared,
                                        before_state.content_hash,
                                    )? {
                                        if let Ok(reopened) = open_with_raw_flags(
                                            &abs,
                                            open_flags::O_RDONLY,
                                            None,
                                            open_flags::O_NOFOLLOW,
                                        ) {
                                            *file = reopened;
                                            apply_handle_setattr(
                                                file,
                                                Some(m),
                                                None,
                                                atime,
                                                mtime,
                                            )?;
                                        } else {
                                            shared
                                                .backing
                                                .set_mode(&abs, m)
                                                .map_err(|e| epoch_err_errno(&e))?;
                                            apply_path_utimens(&abs, atime, mtime)?;
                                            if let Ok(reopened) = open_with_raw_flags(
                                                &abs,
                                                open_flags::O_RDONLY,
                                                None,
                                                open_flags::O_NOFOLLOW,
                                            ) {
                                                *file = reopened;
                                            } else {
                                                stat_by_path_after_break = true;
                                            }
                                        }
                                    } else {
                                        apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                    }
                                    if before_state.exists {
                                        let after_state =
                                            capture_runtime_tracked_state(&abs, &rel_path, &shared)
                                                .map_err(|e| io_errno(&e))?;
                                        tracked_chmod = Some((
                                            _conc_lock,
                                            rel_path,
                                            before_state,
                                            after_state,
                                            shared.branch_id.clone(),
                                        ));
                                    }
                                    completed = true;
                                    break;
                                }
                                PathRoute::Bypassed {
                                    matched_rule,
                                    group_prefix,
                                } => {
                                    let abs = lower_dir.join(&rel);
                                    if crate::fsutil::break_hardlink_if_shared(&abs)
                                        .map_err(|e| io_errno(&e))?
                                    {
                                        apply_path_setattr(
                                            &abs,
                                            Some(m),
                                            None,
                                            atime,
                                            mtime,
                                            Some(shared.backing.as_ref()),
                                        )?;
                                        if let Ok(reopened) = open_with_raw_flags(
                                            &abs,
                                            open_flags::O_RDONLY,
                                            None,
                                            open_flags::O_NOFOLLOW,
                                        ) {
                                            *file = reopened;
                                        } else {
                                            stat_by_path_after_break = true;
                                        }
                                        drop(_conc_lock);
                                    } else {
                                        drop(_conc_lock);
                                        apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                    }
                                    bypass_record = Some((matched_rule, group_prefix, None));
                                    completed = true;
                                    break;
                                }
                                PathRoute::GitProtected => {
                                    let abs = lower_dir.join(&rel);
                                    if crate::fsutil::break_hardlink_if_shared(&abs)
                                        .map_err(|e| io_errno(&e))?
                                    {
                                        apply_path_setattr(
                                            &abs,
                                            Some(m),
                                            None,
                                            atime,
                                            mtime,
                                            Some(shared.backing.as_ref()),
                                        )?;
                                        if let Ok(reopened) = open_with_raw_flags(
                                            &abs,
                                            open_flags::O_RDONLY,
                                            None,
                                            open_flags::O_NOFOLLOW,
                                        ) {
                                            *file = reopened;
                                        } else {
                                            stat_by_path_after_break = true;
                                        }
                                        drop(_conc_lock);
                                    } else {
                                        drop(_conc_lock);
                                        apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                    }
                                    completed = true;
                                    break;
                                }
                            }
                        }
                        if !completed {
                            return Err(EAGAIN_ERRNO);
                        }
                    } else if has_any_time
                        && file
                            .metadata()
                            .map(|m| crate::fsutil::metadata_nlink(&m) > 1)
                            .unwrap_or(false)
                    {
                        let mut broke = false;
                        for _attempt in 0..MAX_CREATE_RETRIES {
                            let Some(rel) = inodes.get_live_rel(ino) else {
                                break;
                            };
                            let Ok(rel_path) = path_to_relpath(&rel) else {
                                break;
                            };
                            let _conc_lock = shared
                                .concurrency
                                .acquire_with_modes(path_and_inode_lock_keys(&rel_path, ino));
                            let Some(live_rel) = inodes.get_live_rel(ino) else {
                                break;
                            };
                            if live_rel != rel {
                                drop(_conc_lock);
                                std::thread::yield_now();
                                continue;
                            }
                            let abs = lower_dir.join(&rel);
                            if break_tracked_hardlink_if_shared(&abs, &rel_path, &shared, None)? {
                                apply_path_utimens(&abs, atime, mtime)?;
                                if let Ok(reopened) = open_with_raw_flags(
                                    &abs,
                                    open_flags::O_RDONLY,
                                    None,
                                    open_flags::O_NOFOLLOW,
                                ) {
                                    *file = reopened;
                                } else {
                                    stat_by_path_after_break = true;
                                }
                                broke = true;
                            }
                            break;
                        }
                        if !broke {
                            apply_fd_utimens(file, atime, mtime)?;
                        }
                    } else {
                        apply_fd_utimens(file, atime, mtime)?;
                    }
                }
                HandleKind::TrackedWritable(_) => unreachable!("handled via SharedWritable above"),
            }
        }
        if let Some((_conc_lock, rel_path, before_state, after_state, branch_id)) = tracked_chmod {
            self.commit_metadata_event(
                caller_pid,
                caller_uid,
                ino,
                OpKind::Chmod,
                branch_id,
                rel_path,
                before_state,
                after_state,
                None,
                None,
            )?;
        }
        if let Some((matched_rule, group_prefix, open_id)) = bypass_record
            && let Some(ctx) = self.intercept.as_ref()
        {
            ctx.record_bypass_write(
                group_prefix,
                caller_pid,
                caller_uid,
                open_id.as_ref(),
                &matched_rule,
            )?;
        }
        if stat_by_path_after_break {
            self.stat_ino_or_fh(ino, None)
        } else {
            self.stat_ino_or_fh(ino, Some(id))
        }
    }

    /// Enumerates `.`, `..`, and non-internal children of directory `ino` without inserting unpinned inodes.
    pub fn read_dir_entries(
        &mut self,
        ino: u64,
    ) -> std::result::Result<Vec<DirEntryInfo>, VfsErrno> {
        let (rel, abs) = self.resolve_abs(ino)?;
        let parent_ino = rel
            .parent()
            .and_then(|p| self.inodes.get_ino(p))
            .unwrap_or(ROOT_INODE_ID);
        let mut entries = vec![
            DirEntryInfo {
                ino,
                kind: VfsEntryKind::Directory,
                name: OsString::from("."),
            },
            DirEntryInfo {
                ino: parent_ino,
                kind: VfsEntryKind::Directory,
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
                kind: map_vfs_entry_kind(ft),
                name,
            });
        }
        Ok(entries)
    }

    /// Opens directory `ino` and caches its entries under a fresh directory handle ID.
    pub fn opendir_op(&mut self, ino: u64) -> std::result::Result<u64, VfsErrno> {
        let entries = self.read_dir_entries(ino)?;
        let fh = self.alloc_fh();
        self.dir_handles.insert(fh, entries);
        Ok(fh)
    }

    /// Streams directory entries starting at `offset` to `visit(ino, next_offset, kind, name)`,
    /// stopping early if `visit` returns `true` (buffer full).
    pub fn readdir_op<F>(
        &mut self,
        ino: u64,
        fh: u64,
        offset: i64,
        mut visit: F,
    ) -> std::result::Result<(), VfsErrno>
    where
        F: FnMut(u64, i64, VfsEntryKind, &OsStr) -> bool,
    {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        let fallback;
        let entries = if let Some(cached) = self.dir_handles.get(&fh) {
            cached
        } else {
            fallback = self.read_dir_entries(ino)?;
            &fallback
        };
        for (idx, entry) in entries.iter().enumerate().skip(offset as usize) {
            if visit(entry.ino, (idx + 1) as i64, entry.kind, &entry.name) {
                break;
            }
        }
        Ok(())
    }

    /// Streams directory entries with persistent inode allocation and full [`VfsAttr`] starting at
    /// `offset`, bumping `nlookup` strictly for non-`.`/non-`..` entries accepted by `visit`
    /// (`visit` returns `true` when the reply buffer is full).
    pub fn readdirplus_op<F>(
        &mut self,
        ino: u64,
        fh: u64,
        offset: i64,
        mut visit: F,
    ) -> std::result::Result<(), VfsErrno>
    where
        F: FnMut(i64, &OsStr, &VfsAttr) -> bool,
    {
        self.readdirplus_with_tier(ino, fh, offset, 0, false, |next_off, name, attr, _tier| {
            visit(next_off, name, attr)
        })
    }

    /// Streams `readdirplus` entries along with optional adaptive [`CacheTier`] classification.
    /// Never bumps `nlookup` for `"."`, `".."`, or any entry rejected (buffer full) by `visit`.
    pub fn readdirplus_with_tier<F>(
        &mut self,
        ino: u64,
        fh: u64,
        offset: i64,
        caller_pid: u32,
        compute_tier: bool,
        mut visit: F,
    ) -> std::result::Result<(), VfsErrno>
    where
        F: FnMut(i64, &OsStr, &VfsAttr, CacheTier) -> bool,
    {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let (dir_rel, dir_abs) = self.resolve_abs(ino)?;
        let dir_meta = fs::symlink_metadata(&dir_abs).map_err(|e| io_errno(&e))?;

        let (entries, was_cached) = match self.dir_handles.remove(&fh) {
            Some(cached) => (cached, true),
            None => (self.read_dir_entries(ino)?, false),
        };
        let has_writers = caller_pid != 0 && !self.handles.entries.is_empty();
        let dir_still_live = self.inodes.get_live_rel(ino).as_deref() == Some(dir_rel.as_path());
        let has_any_conflicts = barrier
            .as_ref()
            .is_some_and(|shared| shared.has_any_open_conflicts());
        let dir_has_conflict = has_any_conflicts
            && barrier
                .as_ref()
                .is_some_and(|shared| shared.has_open_conflict_in_dir(&dir_rel));
        let dir_rel_prefix = if compute_tier {
            path_to_relpath(&dir_rel).ok().map(|rp| {
                let mut s = rp.as_str().to_owned();
                if !s.is_empty() {
                    s.push('/');
                }
                s
            })
        } else {
            None
        };
        let mut child_rel = dir_rel.clone();
        let mut child_abs = dir_abs.clone();
        let mut rel_str_buf = dir_rel_prefix.as_deref().unwrap_or("").to_owned();
        let rel_str_prefix_len = rel_str_buf.len();

        let res = (|| -> std::result::Result<(), VfsErrno> {
            for (idx, entry) in entries.iter().enumerate().skip(offset as usize) {
                let next_off = (idx + 1) as i64;
                if entry.name == OsStr::new(".") || entry.name == OsStr::new("..") {
                    // Kernel `fuse_direntplus_link` ignores entry counts for "." and ".."; never bump nlookup.
                    let dot_attr = metadata_to_vfs_attr(entry.ino, &dir_meta);
                    if visit(next_off, &entry.name, &dot_attr, CacheTier::Volatile) {
                        break;
                    }
                    continue;
                }
                if entry
                    .name
                    .as_encoded_bytes()
                    .starts_with(crate::staging::PROMOTE_PREFIX.as_bytes())
                {
                    continue;
                }
                if !dir_still_live {
                    break;
                }
                child_rel.push(&entry.name);
                child_abs.push(&entry.name);
                let meta_res = fs::symlink_metadata(&child_abs);
                child_abs.pop();
                let meta = match meta_res {
                    Ok(m) => m,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        child_rel.pop();
                        continue;
                    }
                    Err(e) => {
                        child_rel.pop();
                        return Err(io_errno(&e));
                    }
                };
                let child_ino = self.inodes.get_or_alloc_ref(&child_rel);
                let mut attr = if has_writers
                    && let Some(staged_res) =
                        self.stat_open_staged_handle_for_pid(child_ino, caller_pid)
                {
                    match staged_res {
                        Ok(a) => a,
                        Err(e) => {
                            child_rel.pop();
                            return Err(e);
                        }
                    }
                } else {
                    metadata_to_vfs_attr(child_ino, &meta)
                };
                let is_real_dir = !meta.file_type().is_symlink() && meta.is_dir();
                if ino == ROOT_INODE_ID
                    && entry.name == OsStr::new(".git")
                    && !meta.file_type().is_symlink()
                    && meta.is_file()
                    && let Some(ref shared) = barrier
                {
                    shared.set_linked_worktree_mode(true);
                    if let Some(vbytes) = virtualized_worktree_dot_git_bytes(&self.lower_dir) {
                        attr.size = vbytes.len() as u64;
                        attr.blocks = attr.size.div_ceil(512);
                    }
                }
                let tier = if compute_tier {
                    if dir_has_conflict
                        || (has_any_conflicts
                            && barrier
                                .as_ref()
                                .is_some_and(|s| s.has_open_conflict_in_dir(&child_rel)))
                    {
                        CacheTier::Volatile
                    } else if dir_rel_prefix.is_some()
                        && let Some(name_str) = entry.name.to_str()
                    {
                        rel_str_buf.truncate(rel_str_prefix_len);
                        rel_str_buf.push_str(name_str);
                        self.cache_tier_for_rel_str(&rel_str_buf, None, Some(is_real_dir))
                    } else {
                        self.cache_tier_for_rel_with_kind(&child_rel, Some(is_real_dir))
                    }
                } else {
                    CacheTier::Normal
                };
                child_rel.pop();
                if visit(next_off, &entry.name, &attr, tier) {
                    // Reply buffer full: kernel did NOT link this entry, so do NOT bump nlookup.
                    break;
                }
                self.bump_nlookup(child_ino);
            }
            Ok(())
        })();
        if was_cached {
            self.dir_handles.insert(fh, entries);
        }
        res
    }

    /// Releases cached directory entries associated with `fh`.
    pub fn releasedir_op(&mut self, fh: u64) {
        self.dir_handles.remove(&fh);
    }
}

fn break_tracked_hardlink_if_shared(
    abs: &Path,
    rel_path: &RelPath,
    shared: &SharedInterceptRuntime,
    known_hash: Option<ContentHash>,
) -> std::result::Result<bool, VfsErrno> {
    let cb = || -> io::Result<fs::File> {
        let hash = match known_hash {
            Some(h) => Some(h),
            None => capture_runtime_tracked_state(abs, rel_path, shared)?.content_hash,
        };
        let Some(h) = hash else {
            return Err(io::Error::from(io::ErrorKind::PermissionDenied));
        };
        shared
            .open_cas_or_solidify(Some(rel_path), &h)
            .map_err(crate::staging::epoch_error_to_io)
    };
    crate::fsutil::break_hardlink_if_shared_with_fallback(abs, Some(&cb)).map_err(|e| io_errno(&e))
}

fn reopen_broken_link_fd(abs: &Path, existing: &fs::File) -> Option<fs::File> {
    #[cfg(unix)]
    let desired_flags = {
        use std::os::unix::io::AsRawFd;
        // SAFETY: `existing.as_raw_fd()` is a valid open file descriptor.
        let fl = unsafe { libc::fcntl(existing.as_raw_fd(), libc::F_GETFL) };
        if fl >= 0 {
            Some(fl & (libc::O_ACCMODE | libc::O_APPEND))
        } else {
            None
        }
    };
    #[cfg(not(unix))]
    let desired_flags: Option<i32> = {
        let _ = existing;
        None
    };

    if let Some(flags) = desired_flags
        && let Ok(f) = open_with_raw_flags(abs, flags, None, open_flags::O_NOFOLLOW)
    {
        return Some(f);
    }
    open_with_raw_flags(abs, open_flags::O_RDWR, None, open_flags::O_NOFOLLOW)
        .or_else(|_| open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW))
        .or_else(|_| open_with_raw_flags(abs, open_flags::O_WRONLY, None, open_flags::O_NOFOLLOW))
        .ok()
}

fn rematerialize_unreadable_truncated_stage(
    shared: &SharedInterceptRuntime,
    open_fh: u64,
    append_mode: bool,
    pending_mode: u32,
    new_after: &FileState,
) -> Option<crate::staging::StagedFile> {
    if new_after.size == 0 {
        match shared
            .staging
            .create_empty(open_fh, append_mode, pending_mode)
        {
            Ok(st) => Some(st),
            Err(err) => {
                eprintln!(
                    "epochfs: failed to refresh empty staged handle {open_fh} after truncate: {err}"
                );
                None
            }
        }
    } else if let Some(hash) = new_after.content_hash
        && let Ok(cas_f) = shared.open_cas_or_solidify(None, &hash)
    {
        match shared
            .staging
            .materialize_from_file(open_fh, &cas_f, append_mode)
        {
            Ok(mut st) => {
                st.set_mode(pending_mode);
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
    }
}

#[allow(clippy::too_many_arguments)]
fn refresh_open_handles_after_path_setattr_shared(
    ino: u64,
    abs: &Path,
    shared: &SharedInterceptRuntime,
    caller_identity: &AttributedIdentity,
    mode: Option<u32>,
    size: Option<u64>,
    atime: PendingFileTime,
    mtime: PendingFileTime,
    updated_after_state: Option<&FileState>,
    broke_link: bool,
) {
    let entries: Vec<_> = shared
        .active_handles
        .snapshot()
        .into_iter()
        .filter(|entry| {
            entry.ino == ino
                && !entry.detached.load(Ordering::Acquire)
                && entry.open_identity.actor_id == caller_identity.actor_id
                && entry.open_identity.session_id == caller_identity.session_id
        })
        .collect();
    for entry in entries {
        let open_fh = entry.fh;
        let mut guard = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tw) = guard.as_deref_mut() else {
            continue;
        };
        if tw.is_detached() {
            continue;
        }
        if let Some(new_after) = updated_after_state {
            tw.update_committed_baseline(new_after);
        }
        if let Some(m) = mode {
            tw.pending_mode = m & 0o7777;
            if let Some(st) = tw.staged.as_mut() {
                st.set_mode(tw.pending_mode);
            }
        }
        if size.is_some() {
            tw.lower_file =
                open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW).ok();
            if let Some(st) = tw.staged.take() {
                let _ = st.discard();
            }
            tw.staged_base_len = 0;
            if tw.lower_file.is_none() {
                if let Some(new_after) = updated_after_state {
                    tw.staged = rematerialize_unreadable_truncated_stage(
                        shared,
                        open_fh,
                        tw.append_mode,
                        tw.pending_mode,
                        new_after,
                    );
                    tw.staged_base_len = tw
                        .staged
                        .as_ref()
                        .map_or(0, crate::staging::StagedFile::len);
                }
                tw.dirty = false;
                tw.dirty_flag.store(false, Ordering::Release);
            }
            if mtime.is_omit() {
                tw.pending_mtime = PendingFileTime::Omit;
            }
        } else if broke_link
            && tw.staged.is_none()
            && let Ok(reopened) =
                open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW)
        {
            tw.lower_file = Some(reopened);
        }
        if atime.is_some() {
            tw.pending_atime = atime;
        }
        if mtime.is_some() {
            tw.pending_mtime = mtime;
        }
        if (atime.is_some() || mtime.is_some())
            && let Some(st) = tw.staged.as_mut()
        {
            let _ = st.ensure_exclusive();
            if let Err(e) = apply_fd_utimens(st.file(), atime, mtime) {
                eprintln!("epochfs: failed to update timestamps on staged handle {open_fh}: {e}");
            }
        }
    }
}

/// In POSIX, `open(..., O_TRUNC)` truncates the inode immediately upon open, superseding any
/// unflushed bytes buffered on same-session sibling handles across all views on the same branch
/// (#13, #14) without touching cross-session handles (`CONC-2`).
fn supersede_same_session_siblings_on_open_trunc(
    shared: &SharedInterceptRuntime,
    ino: u64,
    before_state: &FileState,
    open_identity: &AttributedIdentity,
) -> (u32, bool, Option<crate::runtime::OpenCreatePin>) {
    let mut effective_mode = before_state.mode;
    let mut inherit_create_count_pending = false;
    let mut inherited_pin = None;
    let mut entries: Vec<_> = shared
        .active_handles
        .snapshot()
        .into_iter()
        .filter(|entry| {
            entry.ino == ino
                && !entry.detached.load(Ordering::Acquire)
                && !entry.unlinked.load(Ordering::Acquire)
                && entry.open_identity.actor_id == open_identity.actor_id
                && entry.open_identity.session_id == open_identity.session_id
        })
        .collect();
    entries.sort_by_key(|e| e.fh);

    for entry in &entries {
        let guard = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tw) = guard.as_deref()
            && !tw.is_detached()
            && !tw.is_unlinked()
            && tw.dirty
            && tw
                .base_mode
                .is_some_and(|bm| tw.pending_mode & 0o7777 != bm & 0o7777)
        {
            effective_mode = tw.pending_mode & 0o7777;
        }
    }

    for entry in entries {
        let mut guard = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tw) = guard.as_deref_mut() else {
            continue;
        };
        if tw.is_detached() || tw.is_unlinked() {
            continue;
        }
        if tw.create_count_pending {
            tw.create_count_pending = false;
            inherit_create_count_pending = true;
        }
        if inherited_pin.is_none() {
            inherited_pin = tw.open_create_pin.take();
        } else {
            tw.open_create_pin = None;
        }
        if let Some(st) = tw.staged.take() {
            let _ = st.discard();
        }
        tw.pending_mode = effective_mode;
        tw.staged = shared
            .staging
            .create_empty(entry.fh, tw.append_mode, tw.pending_mode)
            .ok();
        tw.staged_base_len = 0;
        tw.clear_dirty_flags();
        tw.conflict_rejected = false;
        tw.pending_mtime = PendingFileTime::Omit;
        tw.update_committed_baseline(before_state);
    }

    (effective_mode, inherit_create_count_pending, inherited_pin)
}

/// Same-session handles share one inode on a native filesystem: once `sealed_fh` replaced the
/// `lower_dir` file with `committed`, clean sibling handles of the same session across all views
/// on this branch drop their open-time snapshot (stale `lower_file` / staged copy) and adopt
/// `committed` as their merge baseline, so their next write applies on top of it instead of
/// reverting it (#9, #5, #14). Dirty siblings keep their own base;
/// [`ViewSessionCore::seal_dirty_sibling_writers`] seals them before another handle mutates the file.
fn refresh_sibling_handles_after_seal_shared(
    shared: &SharedInterceptRuntime,
    abs: &Path,
    (sealed_fh, ino): (u64, u64),
    committed: &FileState,
    identity: &AttributedIdentity,
    pending_parent_fsync: bool,
) {
    let entries: Vec<_> = shared
        .active_handles
        .snapshot()
        .into_iter()
        .filter(|entry| {
            entry.fh != sealed_fh
                && entry.ino == ino
                && !entry.detached.load(Ordering::Acquire)
                && !entry.unlinked.load(Ordering::Acquire)
                && entry.open_identity.actor_id == identity.actor_id
                && entry.open_identity.session_id == identity.session_id
        })
        .collect();
    for entry in entries {
        let open_fh = entry.fh;
        let mut guard = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tw) = guard.as_deref_mut() else {
            continue;
        };
        if tw.is_detached() || tw.is_unlinked() || tw.dirty || tw.is_new_file {
            continue;
        }
        if let Some(st) = tw.staged.take() {
            let _ = st.discard();
        }
        tw.pending_mode = committed.mode & 0o7777;
        tw.lower_file =
            open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW).ok();
        if tw.lower_file.is_none() {
            tw.staged = rematerialize_unreadable_truncated_stage(
                shared,
                open_fh,
                tw.append_mode,
                tw.pending_mode,
                committed,
            );
        }
        tw.staged_base_len = tw
            .staged
            .as_ref()
            .map_or(0, crate::staging::StagedFile::len);
        tw.pending_parent_fsync |= pending_parent_fsync;
        tw.update_committed_baseline(committed);
    }
}

fn execute_seal_action(
    ctx: &ViewInterceptContext,
    (caller_pid, caller_uid): (u32, u32),
    action: SealAction,
) -> std::result::Result<(), VfsErrno> {
    let shared = &ctx.shared;
    match action {
        SealAction::None => Ok(()),
        SealAction::SyncLowerAndFlushTracked(rel_path) => {
            shared.flush_path_or_prefix_errno(&rel_path)
        }
        SealAction::BypassSeal {
            matched_rule,
            group_prefix,
            open_identity,
        } => ctx.record_bypass_write(
            group_prefix,
            caller_pid,
            caller_uid,
            open_identity.as_ref(),
            &matched_rule,
        ),
        SealAction::GitObserve { open_identity } => {
            ctx.observe_git_change(caller_pid, caller_uid, Some(&open_identity), false)
        }
        SealAction::CommitImmediate(ev) => {
            let rel = ev.rel_path.clone();
            shared.flush_prefix_and_commit_errno(&rel, vec![*ev])
        }
    }
}

fn seal_clean_tracked_handle(
    tw: &mut TrackedWritableState,
    shared: &SharedInterceptRuntime,
    lower_dir: &Path,
    rel_opt: Option<PathBuf>,
    fsync_requested: bool,
) -> std::result::Result<SealAction, VfsErrno> {
    if fsync_requested {
        tw.explicit_fsynced = true;
        if let Some(ref lf) = tw.lower_file {
            let live_abs = rel_opt.as_ref().map(|r| lower_dir.join(r));
            sync_file_compat(lf, live_abs.as_deref(), false, true, true)
                .map_err(|e| io_errno(&e))?;
        }
        if tw.pending_parent_fsync {
            if let Some(ref rel) = rel_opt
                && let Some(parent) = lower_dir.join(rel).parent()
            {
                shared
                    .staging
                    .sync_parent_dir(parent)
                    .map_err(|e| io_errno(&e))?;
            }
            tw.pending_parent_fsync = false;
        }
        if let Some(rel) = rel_opt
            && let Ok(rel_path) = path_to_relpath(&rel)
            && matches!(shared.route(&rel_path), PathRoute::Tracked)
        {
            return Ok(SealAction::SyncLowerAndFlushTracked(rel_path));
        }
    }
    Ok(SealAction::None)
}

fn seal_shared_tracked_slot(
    slot: &SharedWritableSlot,
    ctx: &ViewInterceptContext,
    caller: (u32, u32),
    ids: (u64, u64),
    flags: (bool, bool, bool),
    inval: &mut CacheInvalidationBatch,
) -> std::result::Result<(), VfsErrno> {
    let (fh, ino) = ids;
    let (fsync_requested, is_release, acquire_conc_lock) = flags;
    let shared = &ctx.shared;
    let inodes = &shared.inodes;
    let lower_dir = &shared.lower_dir;

    for _attempt in 0..MAX_CREATE_RETRIES {
        let rel_opt = inodes.get_live_rel(ino);
        let fallback_rel_opt = inodes.get_rel(ino);
        let ino_is_live = inodes.is_live(ino);

        let (rel, rel_path, abs, opened_rel_path) = {
            let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
            let tw = guard.as_deref_mut().ok_or(errno::EBADF)?;
            if tw.is_detached() {
                return Err(errno::ESTALE);
            }
            if tw.conflict_rejected {
                return if is_release {
                    tw.reset_seal_state();
                    Ok(())
                } else {
                    Err(EAGAIN_ERRNO)
                };
            }
            if tw.is_unlinked() || !ino_is_live {
                let action = seal_unlinked_tracked_writable(
                    tw,
                    ctx,
                    caller,
                    ids,
                    is_release,
                    fallback_rel_opt.as_deref(),
                )?;
                drop(guard);
                return execute_seal_action(ctx, caller, action);
            }
            if !tw.dirty && !tw.is_new_file {
                let action =
                    seal_clean_tracked_handle(tw, shared, lower_dir, rel_opt, fsync_requested)?;
                drop(guard);
                return execute_seal_action(ctx, caller, action);
            }
            if shared.engine.has_error() {
                return Err(errno::EIO);
            }
            let Some(rel) = rel_opt else {
                return Err(errno::ENOENT);
            };
            let rel_path = path_to_relpath(&rel)?;
            let route = shared.route(&rel_path);
            let abs = lower_dir.join(&rel);
            match route {
                PathRoute::Tracked => {
                    if !acquire_conc_lock {
                        let mut promoted = None;
                        let res = seal_live_tracked_route(
                            tw,
                            lower_dir,
                            ctx,
                            caller,
                            ids,
                            (&abs, &rel_path),
                            fsync_requested,
                            &mut promoted,
                        );
                        drop(guard);
                        if let Some((committed, identity, sidecar_rel)) = promoted {
                            inval.push_inode(Some(&ctx.view_id), ino);
                            push_sidecar_parent_invalidation(inval, inodes, sidecar_rel.as_ref());
                            refresh_sibling_handles_after_seal_shared(
                                shared,
                                &abs,
                                (fh, ino),
                                &committed,
                                &identity,
                                !fsync_requested,
                            );
                        }
                        let action = res?;
                        return execute_seal_action(ctx, caller, action);
                    }
                    (rel, rel_path, abs, tw.opened_rel_path.clone())
                }
                PathRoute::Bypassed { .. } | PathRoute::GitProtected => {
                    tw.promote_non_tracked_staged(&shared.staging, fh, &abs, fsync_requested)?;
                    inval.push_inode(Some(&ctx.view_id), ino);
                    let action = if let PathRoute::Bypassed {
                        matched_rule,
                        group_prefix,
                    } = route
                    {
                        SealAction::BypassSeal {
                            matched_rule,
                            group_prefix,
                            open_identity: Some(tw.open_identity.clone()),
                        }
                    } else {
                        SealAction::None
                    };
                    drop(guard);
                    return execute_seal_action(ctx, caller, action);
                }
            }
        };

        let mut lock_keys = path_and_inode_lock_keys(&rel_path, ino);
        if !opened_rel_path.is_root() && opened_rel_path != rel_path {
            push_path_and_ancestors(&mut lock_keys, &opened_rel_path);
        }
        let _conc_lock = shared.concurrency.acquire_with_modes(lock_keys);
        let live_matches = inodes
            .get_live_rel(ino)
            .is_some_and(|live_rel| live_rel == rel);
        if !live_matches || !matches!(shared.route(&rel_path), PathRoute::Tracked) {
            drop(_conc_lock);
            std::thread::yield_now();
            continue;
        }

        let mut promoted = None;
        let res = {
            let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
            let tw = guard.as_deref_mut().ok_or(errno::EBADF)?;
            if tw.is_detached()
                || tw.conflict_rejected
                || tw.is_unlinked()
                || (!tw.dirty && !tw.is_new_file)
            {
                drop(guard);
                drop(_conc_lock);
                continue;
            }
            seal_live_tracked_route(
                tw,
                lower_dir,
                ctx,
                caller,
                ids,
                (&abs, &rel_path),
                fsync_requested,
                &mut promoted,
            )
        };
        if let Some((committed, identity, sidecar_rel)) = promoted {
            inval.push_inode(Some(&ctx.view_id), ino);
            push_sidecar_parent_invalidation(inval, inodes, sidecar_rel.as_ref());
            refresh_sibling_handles_after_seal_shared(
                shared,
                &abs,
                (fh, ino),
                &committed,
                &identity,
                !fsync_requested,
            );
        }
        drop(_conc_lock);
        let action = res?;
        return execute_seal_action(ctx, caller, action);
    }
    Err(EAGAIN_ERRNO)
}

fn seal_unlinked_tracked_writable(
    tw: &mut TrackedWritableState,
    ctx: &ViewInterceptContext,
    (caller_pid, caller_uid): (u32, u32),
    (fh, ino): (u64, u64),
    is_release: bool,
    fallback_rel: Option<&Path>,
) -> std::result::Result<SealAction, VfsErrno> {
    let shared = &ctx.shared;
    tw.mark_unlinked();
    if !is_release {
        // CONC-3: `flush_handle` on unlinked handles leaves `dirty`/`staged`
        // intact when writes occurred after unlink, for `release_handle` to archive.
        if tw.wrote_after_unlink {
            return Ok(SealAction::None);
        }
        tw.clear_dirty_flags();
        tw.pending_atime = PendingFileTime::Omit;
        tw.pending_mtime = PendingFileTime::Omit;
        return Ok(SealAction::None);
    }
    if !tw.wrote_after_unlink
        || (!tw.dirty && !tw.had_trunc && !tw.is_new_file && tw.staged.is_none())
    {
        tw.reset_seal_state();
        return Ok(SealAction::None);
    }
    if shared.engine.has_error() {
        return Err(errno::EIO);
    }

    let pending_mode = tw.pending_mode;
    let (outcome, st_mode) = {
        let st = tw
            .ensure_staged(&shared.staging, fh, false)
            .map_err(|e| io_errno(&e))?;
        st.set_mode(pending_mode);
        let outcome = st.store_in_cas(&shared.cas).map_err(|_| errno::EIO)?;
        (outcome, st.mode())
    };
    let orphan_rel = fallback_rel
        .and_then(|p| path_to_relpath(p).ok())
        .filter(|rp| !rp.is_root())
        .unwrap_or_else(|| tw.opened_rel_path.clone());
    let after_state = FileState {
        exists: false,
        kind: Some(FileKind::File),
        size: outcome.size,
        mode: st_mode,
        content_hash: Some(outcome.hash),
    };
    let coalesced_count = tw.write_ops.max(1);
    let prev_before = std::mem::replace(&mut tw.before_state, after_state.clone());
    tw.reset_seal_state();

    let ident = ctx.resolve_with_handle(caller_pid, caller_uid, Some(&tw.open_identity));
    let ev = DraftEvent::from_identity(
        &ident,
        OpKind::Write,
        shared.branch_id.clone(),
        orphan_rel,
        InodeId(ino),
        prev_before,
        after_state,
    )
    .with_meta(EventMeta {
        coalesced_count,
        audit_reason: Some("OrphanedWriteAfterUnlink:PathTombstone".to_string()),
        concurrency: Some(ConcurrencyEventMeta {
            path_tombstone: true,
            orphaned_write_after_unlink: true,
            ..Default::default()
        }),
        ..EventMeta::default()
    })
    .into_workspace_event();
    Ok(SealAction::CommitImmediate(Box::new(ev)))
}

fn resolve_tracked_write_conflict(
    tw: &mut TrackedWritableState,
    lower_dir: &Path,
    shared: &SharedInterceptRuntime,
    rel_path: &RelPath,
    ident: &AttributedIdentity,
    prev_state: &FileState,
    (curr_hash, curr_mode, curr_size): (ContentHash, u32, u64),
) -> std::result::Result<(ConflictStatus, Option<ConflictEventMeta>, Option<String>), VfsErrno> {
    if prev_state.exists == tw.base_exists && prev_state.content_hash == tw.base_hash {
        return Ok((ConflictStatus::None, None, None));
    }
    shared.flush_path_or_prefix_errno(rel_path)?;
    let last_writer = shared
        .engine
        .with_journal_mut(false, |j| {
            j.db().last_writer_for_path(&shared.branch_id, rel_path)
        })
        .map_err(|_| errno::EIO)?;
    let is_cross_session = last_writer
        .as_ref()
        .is_none_or(|(prev_actor, prev_sess, _)| {
            (prev_actor, prev_sess) != (&ident.actor_id, &ident.session_id)
        });
    if !is_cross_session || (prev_state.exists && prev_state.content_hash == Some(curr_hash)) {
        return Ok((ConflictStatus::None, None, None));
    }

    match shared.concurrency.conflict_mode() {
        ConflictMode::Reject => {
            tw.conflict_rejected = true;
            Err(EAGAIN_ERRNO)
        }
        ConflictMode::Sidecar => {
            let (prev_actor, prev_session) = match last_writer {
                Some((a, s, _)) => (a, s),
                None => (ActorId::new("user:local"), SessionId::new("unknown")),
            };
            let sidecar_rel = if prev_state.exists {
                let sc = format_conflict_sidecar_rel(
                    lower_dir,
                    rel_path,
                    &prev_session,
                    now_unix_ms() as u128,
                )
                .map_err(|e| epoch_err_errno(&e))?;
                materialize_conflict_sidecar(lower_dir, rel_path, &sc, &shared.cas, prev_state)
                    .map_err(|e| epoch_err_errno(&e))?;
                Some(sc)
            } else {
                None
            };
            let base_opt = tw.base_exists.then_some(tw.base_hash).flatten();
            let status = ConflictStatus::WriteWriteConflict {
                base: base_opt,
                prev: prev_state.content_hash,
                curr: Some(curr_hash),
            };
            let reason = Some(match &sidecar_rel {
                Some(sc) => format!("write-write conflict on {rel_path} (sidecar={sc})"),
                None => format!("write-write conflict on {rel_path}"),
            });
            let meta = ConflictEventMeta {
                conflict_id: None,
                mode: ConflictMode::Sidecar,
                base_hash: base_opt,
                prev_hash: prev_state.content_hash,
                curr_hash: Some(curr_hash),
                base_mode: tw.base_mode,
                base_size: tw.base_size,
                prev_mode: prev_state.exists.then_some(prev_state.mode),
                prev_size: prev_state.exists.then_some(prev_state.size),
                curr_mode: Some(curr_mode),
                curr_size: Some(curr_size),
                prev_actor: Some(prev_actor),
                prev_session: Some(prev_session),
                sidecar_path: sidecar_rel,
            };
            Ok((status, Some(meta), reason))
        }
    }
}

fn push_sidecar_parent_invalidation(
    inval: &mut CacheInvalidationBatch,
    inodes: &SharedInodeTable,
    sidecar_rel: Option<&RelPath>,
) {
    let Some(sc_rel) = sidecar_rel else {
        return;
    };
    let sc_path = Path::new(sc_rel.as_str());
    let Some(sc_name) = sc_path.file_name() else {
        return;
    };
    let parent_rel = sc_path.parent().unwrap_or_else(|| Path::new(""));
    let parent_ino_opt = if parent_rel.as_os_str().is_empty() {
        Some(ROOT_INODE_ID)
    } else {
        inodes.get_ino(parent_rel)
    };
    if let Some(parent_ino) = parent_ino_opt {
        inval.push_entry(None, parent_ino, sc_name);
        inval.push_inode(None, parent_ino);
    }
}

#[allow(clippy::too_many_arguments)]
fn seal_live_tracked_route(
    tw: &mut TrackedWritableState,
    lower_dir: &Path,
    ctx: &ViewInterceptContext,
    (caller_pid, caller_uid): (u32, u32),
    (fh, ino): (u64, u64),
    (abs, rel_path): (&Path, &RelPath),
    fsync_requested: bool,
    promoted_for_siblings: &mut Option<(FileState, AttributedIdentity, Option<RelPath>)>,
) -> std::result::Result<SealAction, VfsErrno> {
    let shared = &ctx.shared;
    let ident = ctx.resolve_with_handle(caller_pid, caller_uid, Some(&tw.open_identity));
    ctx.on_external_access_with_identity(rel_path, &ident)?;
    let prev_state =
        capture_runtime_tracked_state(abs, rel_path, shared).map_err(|e| io_errno(&e))?;

    // Permission bits merge independently of content (#10): a handle that never changed the
    // mode relative to its baseline must not revert a chmod committed after it was opened.
    if prev_state.exists
        && let Some(base_mode) = tw.base_mode
        && tw.pending_mode & 0o7777 == base_mode & 0o7777
        && prev_state.mode & 0o7777 != base_mode & 0o7777
    {
        tw.pending_mode = prev_state.mode & 0o7777;
    }
    let pending_mode = tw.pending_mode;
    {
        let st = tw
            .ensure_staged(&shared.staging, fh, false)
            .map_err(|e| io_errno(&e))?;
        st.set_mode(pending_mode);
    }

    if tw.append_mode
        && !tw.had_trunc
        && (prev_state.exists != tw.base_exists || prev_state.content_hash != tw.base_hash)
    {
        shared.flush_path_or_prefix_errno(rel_path)?;
        let last_writer = shared
            .engine
            .with_journal_mut(false, |j| {
                j.db().last_writer_for_path(&shared.branch_id, rel_path)
            })
            .map_err(|_| errno::EIO)?;
        let is_same_session = last_writer
            .as_ref()
            .is_some_and(|(prev_actor, prev_sess, _)| {
                (prev_actor, prev_sess) == (&ident.actor_id, &ident.session_id)
            });
        if is_same_session && prev_state.exists && prev_state.kind == Some(FileKind::File) {
            let base_file = if prev_state.size == 0 {
                None
            } else {
                match open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW) {
                    Ok(f) => Some(f),
                    Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                        if let Some(prev_hash) = prev_state.content_hash {
                            Some(shared.cas.open_object(&prev_hash).map_err(|_| errno::EIO)?)
                        } else {
                            return Err(io_errno(&e));
                        }
                    }
                    Err(e) => return Err(io_errno(&e)),
                }
            };
            let (new_staged, rebased_base_len) = {
                let old_staged = tw.staged.as_ref().ok_or(errno::EIO)?;
                shared
                    .staging
                    .rebase_append_stage(
                        base_file.as_ref(),
                        old_staged,
                        tw.staged_base_len,
                        pending_mode,
                    )
                    .map_err(|e| io_errno(&e))?
            };
            apply_file_times(new_staged.file(), tw.pending_atime, tw.pending_mtime)
                .map_err(|e| io_errno(&e))?;
            if let Some(old) = tw.staged.replace(new_staged) {
                let _ = old.discard();
            }
            tw.staged_base_len = rebased_base_len;
            tw.update_committed_baseline(&prev_state);
        }
    }

    if fsync_requested {
        tw.explicit_fsynced = true;
    }

    let (curr_hash, curr_mode, curr_size) = {
        let st = tw.staged.as_ref().ok_or(errno::EIO)?;
        let h = if let Some((hint_hash, hint_size)) = st.sequential_blake3_hint()
            && hint_size == st.len()
        {
            hint_hash
        } else {
            let (h, _) = hash_file_blake3(st.file()).map_err(|e| io_errno(&e))?;
            h
        };
        (h, st.mode(), st.len())
    };

    let (conflict_status, conflict_meta, conflict_reason) = resolve_tracked_write_conflict(
        tw,
        lower_dir,
        shared,
        rel_path,
        &ident,
        &prev_state,
        (curr_hash, curr_mode, curr_size),
    )?;

    let was_moved = !tw.opened_rel_path.is_root() && tw.opened_rel_path != *rel_path;
    let can_defer_cas =
        !fsync_requested && !tw.explicit_fsynced && conflict_meta.is_none() && !was_moved;

    let (after_hash, after_size, deferred_cas) = if can_defer_cas {
        let deferred = if curr_size == 0 || curr_size > shared.cas.config().large_file_threshold {
            if curr_size == 0 {
                shared.cas.put_bytes(b"").map_err(|_| errno::EIO)?;
            }
            None
        } else {
            let st = tw.staged.as_mut().ok_or(errno::EIO)?;
            Some(
                shared
                    .staging
                    .create_deferred_snapshot(st, rel_path, curr_hash, curr_size)
                    .map_err(|e| io_errno(&e))?,
            )
        };
        (curr_hash, curr_size, deferred)
    } else {
        let st = tw.staged.as_ref().ok_or(errno::EIO)?;
        let outcome = shared
            .cas
            .put_file_with_verified_hash(st.path(), curr_hash, curr_size)
            .map_err(|_| errno::EIO)?;
        (outcome.hash, outcome.size, None)
    };
    let dir_sync_res =
        tw.promote_staged_and_refresh_lower(&shared.staging, abs, fsync_requested)?;
    if tw.lower_file.is_some()
        && after_size >= 1024 * 1024
        && let Some(st) = tw.staged.take()
    {
        // Release large promoted staging files immediately so subsequent FUSE_RELEASE doesn't
        // stall the next open() on the single-threaded FUSE loop unlinking a multi-MiB temp file.
        let _ = st.discard();
    }
    if let Ok(promoted_meta) = fs::symlink_metadata(abs) {
        shared
            .tracked_hash_cache
            .insert(abs, &promoted_meta, after_hash);
    }

    let after_state = FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: after_size,
        mode: curr_mode,
        content_hash: Some(after_hash),
    };
    let op = if tw.is_new_file && !prev_state.exists {
        OpKind::Create
    } else if tw.had_trunc && tw.write_ops == 0 {
        OpKind::Truncate
    } else {
        OpKind::Write
    };
    let coalesced_count = tw.write_ops.max(1);
    let absorb_create_unit = tw.create_count_pending && conflict_meta.is_none();

    let mut concurrency_meta = None;
    let mut audit_reason = conflict_reason;
    if was_moved {
        let moved_tag = format!("InodeMovedTo({rel_path})");
        audit_reason = Some(match audit_reason {
            Some(existing) => format!("{existing}; {moved_tag}"),
            None => moved_tag,
        });
        concurrency_meta = Some(ConcurrencyEventMeta {
            moved_from_path: Some(tw.opened_rel_path.clone()),
            moved_to_path: Some(rel_path.clone()),
            ..Default::default()
        });
        tw.opened_rel_path = rel_path.clone();
    }

    let sidecar_rel = conflict_meta.as_ref().and_then(|m| m.sidecar_path.clone());

    let conflict_sidecar = sidecar_rel.clone();
    // The live `lower_dir` file was replaced (even if a later parent-dir fsync fails):
    // same-session sibling handles across all views on this branch must rebase onto `after_state`.
    let _held_create_pin = tw.open_create_pin.take();
    *promoted_for_siblings = Some((after_state.clone(), tw.open_identity.clone(), sidecar_rel));
    tw.update_committed_baseline(&after_state);
    tw.conflict_rejected = false;
    tw.clear_dirty_flags();

    let draft = DraftEvent::from_identity(
        &ident,
        op,
        shared.branch_id.clone(),
        rel_path.clone(),
        InodeId(ino),
        prev_state,
        after_state,
    )
    .with_meta(EventMeta {
        coalesced_count,
        conflict_status,
        audit_reason,
        conflict: conflict_meta,
        concurrency: concurrency_meta,
        ..EventMeta::default()
    });

    if draft.meta.conflict.is_some() {
        drop(_held_create_pin);
        shared.flush_path_or_prefix_errno(rel_path)?;
        shared.commit_events_errno(vec![draft.into_workspace_event()])?;
        shared.record_conflict_dir(rel_path);
        if let Some(ref sc) = conflict_sidecar {
            shared.record_conflict_dir(sc);
        }
    } else {
        let submit_res =
            shared.submit_write_deferred_errno(draft, deferred_cas, absorb_create_unit);
        drop(_held_create_pin);
        submit_res?;
        if fsync_requested || tw.explicit_fsynced {
            shared.flush_path_or_prefix_errno(rel_path)?;
        }
    }
    if rel_path.as_str() == ".epochfsignore" {
        shared.reload_router();
    }
    dir_sync_res?;
    Ok(SealAction::None)
}

fn collect_moved_dir_children(
    inodes: &SharedInodeTable,
    shared: &SharedInterceptRuntime,
    dir_rel: &Path,
    dir_abs: &Path,
    stamp: (i64, &AttributedIdentity),
    events_to_commit: &mut Vec<WorkspaceEvent>,
    bypass_ops: &mut Vec<(String, RelPath)>,
) -> std::result::Result<(), VfsErrno> {
    let (ts, ident) = stamp;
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
                        stamp,
                        events_to_commit,
                        bypass_ops,
                    )?;
                }
            }
            PathRoute::Tracked => {
                let child_state =
                    capture_runtime_tracked_state(&child_abs, &child_rel_path, shared)
                        .map_err(|e| io_errno(&e))?;
                let child_op = match child_state.kind {
                    Some(FileKind::Dir) => OpKind::Mkdir,
                    Some(FileKind::Symlink) => OpKind::Symlink,
                    _ => OpKind::Create,
                };
                let child_ino = inodes.get_ino(&child_rel).unwrap_or(0);
                events_to_commit.push(
                    DraftEvent::from_identity(
                        ident,
                        child_op,
                        shared.branch_id.clone(),
                        child_rel_path,
                        InodeId(child_ino),
                        FileState::default(),
                        child_state,
                    )
                    .with_timestamp_ns(ts)
                    .into_workspace_event(),
                );
                if meta.file_type().is_dir() {
                    collect_moved_dir_children(
                        inodes,
                        shared,
                        &child_rel,
                        &child_abs,
                        stamp,
                        events_to_commit,
                        bypass_ops,
                    )?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, UNIX_EPOCH};

    use crate::cas::CasStore;
    use crate::intercept::InterceptConfig;
    use crate::model::{
        ContentHash, EvidenceSource, Result as CoreResult, ToolContext, TrustLevel,
    };
    use crate::platform::AttributionProbe;
    use crate::wal_meta::Journal;

    use super::*;

    struct DummyProbe;

    impl AttributionProbe for DummyProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new("user:local"),
                session_id: SessionId::new("local"),
                tool: ToolContext {
                    tool_name: "test".into(),
                    pid,
                    ppid: 1,
                    exe_basename: "test".into(),
                },
                trust_level: TrustLevel::L1,
                evidence: EvidenceSource::UntrackedUid,
            })
        }
    }

    #[test]
    fn readdir_does_not_insert_inodes_and_balances_pin_counts() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.txt"), b"a").unwrap();
        fs::write(dir.path().join("b.txt"), b"b").unwrap();
        fs::write(dir.path().join(".epochfs-promote.123.1"), b"tmp").unwrap();

        let mut core = ViewSessionCore::new(dir.path().to_path_buf());
        let entries = core.read_dir_entries(ROOT_INODE_ID).unwrap();
        assert_eq!(entries.len(), 4);
        assert!(!entries.iter().any(|e| e.name == ".epochfs-promote.123.1"));
        assert_eq!(core.inodes.get_ino(Path::new("a.txt")), None);
        assert_eq!(core.inodes.get_ino(Path::new("b.txt")), None);

        let ino_a = core.inodes.get_or_alloc(PathBuf::from("a.txt"));
        core.bump_nlookup(ino_a);
        assert_eq!(core.inodes.pin_count(ino_a), 1);

        let fh_a = core.alloc_fh();
        let file_a =
            open_with_raw_flags(&dir.path().join("a.txt"), open_flags::O_RDONLY, None, 0).unwrap();
        core.insert_handle(
            fh_a,
            OpenHandle {
                ino: ino_a,
                kind: HandleKind::Passthrough {
                    file: file_a,
                    dirty: false,
                },
            },
        );
        assert_eq!(core.inodes.pin_count(ino_a), 2);

        core.release_nlookup(ino_a, 1);
        assert_eq!(core.inodes.pin_count(ino_a), 1);
        assert_eq!(core.inodes.get_ino(Path::new("a.txt")), Some(ino_a));

        core.inodes.remove_path(Path::new("a.txt"));
        assert_eq!(core.inodes.get_ino(Path::new("a.txt")), None);
        assert_eq!(core.inodes.get_live_rel(ino_a), None);
        assert_eq!(core.inodes.get_rel(ino_a), Some(PathBuf::from("a.txt")));

        core.remove_handle(fh_a);
        assert_eq!(core.inodes.pin_count(ino_a), 0);
        assert_eq!(core.inodes.get_rel(ino_a), None);
    }

    #[test]
    fn getattr_falls_back_to_open_handle_when_unlinked_and_prefers_tracked_writable() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

        let file_path = lower_dir.join("ephemeral.txt");
        fs::write(&file_path, b"hello").unwrap();
        let ino = core.inodes.get_or_alloc(PathBuf::from("ephemeral.txt"));

        let ro_fh = core.alloc_fh();
        let ro_file = open_with_raw_flags(&file_path, open_flags::O_RDONLY, None, 0).unwrap();
        let ro_state = capture_state_from_path(&file_path, None).unwrap();
        let ro_ident = core
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(std::process::id(), 1000);
        core.insert_handle(
            ro_fh,
            OpenHandle {
                ino,
                kind: HandleKind::TrackedReadOnly {
                    file: ro_file,
                    rel_path: RelPath::new("ephemeral.txt").unwrap(),
                    committed_state: ro_state,
                    open_identity: ro_ident,
                    active_cross_writers: Vec::new(),
                    recorded_read_gen: AtomicU64::new(0),
                    inline_bytes: None,
                },
            },
        );

        let before = capture_state_from_path(&file_path, None).unwrap();
        let open_id = core
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(std::process::id(), 1000);
        let (wr_fh, _) = core
            .open_tracked_writable(
                ino,
                &file_path,
                open_flags::O_RDWR,
                TrackedOpenMode::Existing,
                before,
                std::process::id(),
                open_id,
            )
            .unwrap();

        fs::remove_file(&file_path).unwrap();
        core.inodes.remove_path(Path::new("ephemeral.txt"));
        core.mark_unlinked_handles(ino);

        assert_eq!(core.find_open_handle_id(ino), Some(wr_fh));
        assert_eq!(core.stat_ino_or_fh(ino, None).unwrap().size, 5);
    }

    #[test]
    fn stat_handle_reflects_staged_pending_times_and_engine_poison_blocks_writes() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

        let file_path = lower_dir.join("timed.txt");
        fs::write(&file_path, b"v1").unwrap();
        let ino = core.inodes.get_or_alloc(PathBuf::from("timed.txt"));
        let before = capture_state_from_path(&file_path, None).unwrap();
        let open_id = core
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(std::process::id(), 1000);
        let (fh, _) = core
            .open_tracked_writable(
                ino,
                &file_path,
                open_flags::O_RDWR,
                TrackedOpenMode::Existing,
                before,
                std::process::id(),
                open_id,
            )
            .unwrap();

        let pft = PendingFileTime::Exact {
            secs: 1_700_000_999,
            nsecs: 0,
        };
        {
            let h = core.handles.get_mut(&fh).unwrap();
            if let HandleKind::TrackedWritable(tw) = &mut h.kind {
                let mut st = shared
                    .staging
                    .materialize_from_file(fh, tw.lower_file.as_ref().unwrap(), false)
                    .unwrap();
                st.write_at(0, b"v2").unwrap();
                tw.mark_dirty();
                tw.pending_mtime = pft;
                apply_file_times(st.file(), PendingFileTime::Omit, tw.pending_mtime).unwrap();
                tw.staged = Some(st);
            }
        }

        let attr = core.stat_ino_or_fh(ino, Some(fh)).unwrap();
        assert_eq!(attr.mtime, UNIX_EPOCH + Duration::from_secs(1_700_000_999));

        // Poison engine with oversized payload and assert EIO
        let mut oversized = DraftEvent {
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("user:local"),
            session_id: SessionId::new("local"),
            tool: ToolContext {
                tool_name: "test".into(),
                pid: 1,
                ppid: 1,
                exe_basename: "test".into(),
            },
            trust_level: TrustLevel::L1,
            evidence: EvidenceSource::UntrackedUid,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("huge.txt").unwrap(),
            dst_path: None,
            inode_id: InodeId(2),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta {
                coalesced_count: 1,
                ..EventMeta::default()
            },
        }
        .into_workspace_event();
        oversized.meta.audit_reason = Some("x".repeat(crate::wal_meta::MAX_PAYLOAD_LEN + 64));
        assert_eq!(shared.commit_events_errno(vec![oversized]), Err(errno::EIO));
        assert!(shared.engine.has_error());
        assert_eq!(shared.commit_events_errno(Vec::new()), Err(errno::EIO));
    }

    #[test]
    fn on_external_access_skips_probe_without_pending_write() {
        #[derive(Default)]
        struct CountingProbe {
            calls: AtomicUsize,
        }

        impl AttributionProbe for CountingProbe {
            fn resolve(
                &self,
                _view_id: &str,
                pid: u32,
                _uid: u32,
            ) -> CoreResult<AttributedIdentity> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                Ok(AttributedIdentity {
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new(format!("s-{pid}")),
                    tool: ToolContext {
                        tool_name: "rustc".into(),
                        pid,
                        ppid: 1,
                        exe_basename: "rustc".into(),
                    },
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::CgroupScope,
                })
            }
        }

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("hot.rs"), b"fn main() {}\n").unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let counting_probe = Arc::new(CountingProbe::default());
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::clone(&counting_probe) as Arc<dyn AttributionProbe>,
        )
        .unwrap();

        let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let ctx = core.intercept.as_ref().unwrap();
        let rel_path = RelPath::new("hot.rs").unwrap();

        ctx.on_external_access(&rel_path, 1001, 1000).unwrap();
        assert_eq!(counting_probe.calls.load(Ordering::Relaxed), 0);

        shared
            .submit_write_errno(DraftEvent {
                timestamp_ns: 1_700_000_000_000_000_000,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("s-1001"),
                tool: ToolContext {
                    tool_name: "rustc".into(),
                    pid: 1001,
                    ppid: 1,
                    exe_basename: "rustc".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::CgroupScope,
                op: OpKind::Write,
                branch_id: BranchId::new("main"),
                rel_path: rel_path.clone(),
                dst_path: None,
                inode_id: InodeId(2),
                before_state: FileState::default(),
                after_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 13,
                    mode: 0o644,
                    content_hash: Some(ContentHash::of(b"fn main() {}\n")),
                },
                meta: EventMeta {
                    coalesced_count: 1,
                    ..EventMeta::default()
                },
            })
            .unwrap();
        ctx.on_external_access(&rel_path, 1002, 1000).unwrap();
        assert_eq!(counting_probe.calls.load(Ordering::Relaxed), 1);
        assert!(
            !shared
                .engine
                .has_pending_write(&BranchId::new("main"), &rel_path)
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlink_op_persists_target_bytes_in_cas() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

        let target = Path::new("src/real.rs");
        let attr = core
            .symlink_op(
                std::process::id(),
                1000,
                ROOT_INODE_ID,
                OsStr::new("link.rs"),
                target,
            )
            .unwrap();
        assert_eq!(attr.kind, VfsEntryKind::Symlink);

        let expected_hash = ContentHash::of(b"src/real.rs");
        assert!(shared.cas.contains(&expected_hash));
        assert_eq!(shared.cas.get(&expected_hash).unwrap(), b"src/real.rs");

        // Also verify `capture_state_from_path` with `Some(&cas)` stores symlink bytes.
        let link2 = lower_dir.join("link2.rs");
        std::os::unix::fs::symlink("other/target.txt", &link2).unwrap();
        let st2 = capture_state_from_path(&link2, Some(&shared.cas)).unwrap();
        let hash2 = ContentHash::of(b"other/target.txt");
        assert_eq!(st2.kind, Some(FileKind::Symlink));
        assert_eq!(st2.content_hash, Some(hash2));
        assert_eq!(shared.cas.get(&hash2).unwrap(), b"other/target.txt");
    }

    #[test]
    fn active_handle_registry_tracks_across_views_and_cleans_up_on_remove_and_destroy() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(lower_dir.join("target")).unwrap();
        fs::write(lower_dir.join("a.txt"), b"alpha").unwrap();
        fs::write(lower_dir.join("b.txt"), b"beta").unwrap();
        fs::write(lower_dir.join("target/out.o"), b"obj").unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();

        let mut view1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v1");
        let mut view2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v2");

        let ino_a = view1.inodes.get_or_alloc(PathBuf::from("a.txt"));
        let ino_b = view2.inodes.get_or_alloc(PathBuf::from("b.txt"));
        let ino_bypass = view1.inodes.get_or_alloc(PathBuf::from("target/out.o"));

        // Read-only and bypassed handles must NOT appear in `ActiveHandleRegistry`.
        let (fh_ro, _) = view1
            .open_existing(101, 1000, ino_a, open_flags::O_RDONLY)
            .unwrap();
        let (fh_bypass, _) = view1
            .open_existing(101, 1000, ino_bypass, open_flags::O_RDWR)
            .unwrap();
        assert!(shared.active_handles().is_empty());
        assert!(shared.snapshot_in_flight_handles().is_empty());

        // TrackedWritable handles across two views are registered and track dirty toggles.
        let (fh_a, _) = view1
            .open_existing(201, 1000, ino_a, open_flags::O_RDWR)
            .unwrap();
        let (_fh_b, _) = view2
            .open_existing(202, 1000, ino_b, open_flags::O_RDWR)
            .unwrap();
        assert_eq!(shared.active_handles().len(), 2);

        let snap1 = shared.snapshot_in_flight_handles();
        assert_eq!(snap1.len(), 2);
        assert_eq!(snap1[0].rel_path.as_str(), "a.txt");
        assert_eq!(snap1[0].pid, 201);
        assert!(!snap1[0].dirty);
        assert_eq!(snap1[1].rel_path.as_str(), "b.txt");
        assert_eq!(snap1[1].pid, 202);
        assert!(!snap1[1].dirty);

        view1.write_handle(201, fh_a, 0, b"ALPHA!").unwrap();
        let snap2 = shared.snapshot_in_flight_handles();
        assert!(snap2[0].dirty);
        assert!(!snap2[1].dirty);

        view1.seal_handle_caller(201, 1000, fh_a, false).unwrap();
        let snap3 = shared.snapshot_in_flight_handles();
        assert!(!snap3[0].dirty);

        // `remove_handle` unregisters `fh_a`; `release_all_view_pins` (via `destroy`) unregisters `fh_b`.
        view1.remove_handle(fh_ro);
        view1.remove_handle(fh_bypass);
        view1.remove_handle(fh_a);
        assert_eq!(shared.active_handles().len(), 1);
        assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

        view2.destroy();
        assert!(shared.active_handles().is_empty());
        assert!(shared.snapshot_in_flight_handles().is_empty());
    }

    #[test]
    fn detached_handle_returns_estale_and_releases_cleanly_without_promoting() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        let doc_abs = lower_dir.join("doc.txt");
        fs::write(&doc_abs, b"original").unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

        let ino = core.inodes.get_or_alloc(PathBuf::from("doc.txt"));
        let (fh, _) = core
            .open_existing(301, 1000, ino, open_flags::O_RDWR)
            .unwrap();
        core.write_handle(301, fh, 0, b"stale-draft").unwrap();

        let stage_path = shared.staging().staging_dir().join(format!("{fh}.stage"));
        assert!(stage_path.exists());

        // Without `force`, restore check rejects with Conflict and leaves handle attached.
        let err = shared
            .check_or_detach_handles_for_restore(&[], false)
            .unwrap_err();
        assert!(matches!(err, crate::model::EpochError::Conflict(_)));
        assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

        // Non-overlapping path does not detach `doc.txt`.
        assert_eq!(
            shared
                .check_or_detach_handles_for_restore(&[RelPath::new("other.txt").unwrap()], true)
                .unwrap(),
            0
        );
        assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

        // Overlapping restore with `force = true` detaches the handle.
        assert_eq!(
            shared
                .check_or_detach_handles_for_restore(&[RelPath::new("doc.txt").unwrap()], true)
                .unwrap(),
            1
        );
        assert!(shared.snapshot_in_flight_handles().is_empty());

        // Subsequent read, write, flush, fsync, seal, and handle setattr all return ESTALE.
        assert_eq!(core.read_handle(fh, 0, 16), Err(errno::ESTALE));
        assert_eq!(core.write_handle(301, fh, 0, b"more"), Err(errno::ESTALE));
        assert_eq!(core.flush_handle(301, 1000, fh), Err(errno::ESTALE));
        assert_eq!(core.fsync_handle(301, 1000, fh, false), Err(errno::ESTALE));
        assert_eq!(
            core.seal_handle_caller(301, 1000, fh, false),
            Err(errno::ESTALE)
        );
        assert_eq!(
            core.setattr_op(
                301,
                1000,
                ino,
                SetattrSpec {
                    mode: Some(0o600),
                    fh: Some(fh),
                    ..Default::default()
                },
            ),
            Err(errno::ESTALE)
        );

        // Simulate restore rewriting `lower_dir/doc.txt`.
        fs::write(&doc_abs, b"restored-v2").unwrap();

        // Path-based setattr on restored file succeeds while detached handle awaits release.
        let path_attr = core
            .setattr_op(
                301,
                1000,
                ino,
                SetattrSpec {
                    mode: Some(0o640),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(path_attr.size, 11);

        // `release_handle` cleans up staged file and handle without promoting stale bytes or failing.
        core.release_handle(301, 1000, fh).unwrap();
        assert!(!stage_path.exists());
        assert!(!core.handles.contains_key(&fh));
        assert!(shared.active_handles().is_empty());
        assert_eq!(fs::read(&doc_abs).unwrap(), b"restored-v2");

        // Confirm no stale Write event with "stale-draft" was committed.
        shared.flush_coalescer().unwrap();
        let events = shared
            .engine
            .with_journal_mut(false, |j| {
                j.db()
                    .query_history(&crate::version::HistoryFilter::default())
            })
            .unwrap();
        assert!(
            events
                .iter()
                .all(|ev| ev.after_state.content_hash != Some(ContentHash::of(b"stale-draft")))
        );
    }

    #[test]
    fn restore_barrier_helpers_reload_router_and_prune_inodes() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("gone.txt"), b"x").unwrap();
        fs::write(lower_dir.join("keep.txt"), b"y").unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();

        let core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let ino_gone = core.inodes.get_or_alloc(PathBuf::from("gone.txt"));
        let ino_keep = core.inodes.get_or_alloc(PathBuf::from("keep.txt"));

        assert_eq!(
            shared.route(&RelPath::new("scratch.tmp").unwrap()),
            PathRoute::Tracked
        );
        {
            let _write_guard = shared.write_restore_barrier();
            fs::write(lower_dir.join(".epochfsignore"), b"*.tmp\n").unwrap();
            shared.reload_router();
            shared.remove_inodes_for_paths(&[RelPath::new("gone.txt").unwrap()]);
        }
        assert!(matches!(
            shared.route(&RelPath::new("scratch.tmp").unwrap()),
            PathRoute::Bypassed { .. }
        ));
        assert_eq!(core.inodes.get_ino(Path::new("gone.txt")), None);
        assert_eq!(core.inodes.get_rel(ino_gone), None);
        assert_eq!(core.inodes.get_ino(Path::new("keep.txt")), Some(ino_keep));

        // Verify `write_restore_barrier` blocks concurrent mutating VFS op until dropped.
        let write_guard = shared.write_restore_barrier();
        let shared_clone = Arc::clone(&shared);
        let completed = Arc::new(AtomicBool::new(false));
        let completed_clone = Arc::clone(&completed);
        let handle = std::thread::spawn(move || {
            let mut v2 = ViewSessionCore::with_shared_runtime(shared_clone, "v2");
            v2.mkdir_op(401, 1000, ROOT_INODE_ID, OsStr::new("sub"), 0o755, 0)
                .unwrap();
            completed_clone.store(true, Ordering::Release);
        });
        std::thread::sleep(Duration::from_millis(40));
        assert!(!completed.load(Ordering::Acquire));
        drop(write_guard);
        handle.join().unwrap();
        assert!(completed.load(Ordering::Acquire));
    }

    #[test]
    fn create_checkpoint_live_and_restore_live_handle_conflict_detach_estale_and_inode_invalidation()
     {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let pid = std::process::id();

        // Create and seal `app.txt` = b"v1\n".
        let (attr_app, fh_init, _) = core
            .create_file(
                pid,
                1000,
                ROOT_INODE_ID,
                OsStr::new("app.txt"),
                0o644,
                0,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
            )
            .unwrap();
        core.write_handle(pid, fh_init, 0, b"v1\n").unwrap();
        core.release_handle(pid, 1000, fh_init).unwrap();

        let cp1 = shared
            .create_checkpoint_live(
                "cp-v1",
                Some("baseline".into()),
                Some((ActorId::new("user:local"), SessionId::new("s1"))),
            )
            .unwrap();
        assert!(cp1.in_flight_handles.is_empty());
        assert_eq!(cp1.note.as_deref(), Some("baseline"));

        // Create and seal `extra.txt` (kept pinned via `nlookup` to verify inode invalidation).
        let (attr_extra, fh_extra, _) = core
            .create_file(
                pid,
                1000,
                ROOT_INODE_ID,
                OsStr::new("extra.txt"),
                0o644,
                0,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
            )
            .unwrap();
        core.write_handle(pid, fh_extra, 0, b"extra\n").unwrap();
        core.release_handle(pid, 1000, fh_extra).unwrap();
        let ino_extra = attr_extra.ino;
        assert_eq!(core.inodes.get_ino(Path::new("extra.txt")), Some(ino_extra));
        assert!(core.inodes.is_live(ino_extra));

        // Re-open `app.txt` writable and leave dirty bytes in staging without sealing.
        let (fh_app, _) = core
            .open_existing(pid, 1000, attr_app.ino, open_flags::O_RDWR)
            .unwrap();
        core.write_handle(pid, fh_app, 0, b"dirty-in-flight")
            .unwrap();

        let cp2 = shared
            .create_checkpoint_live("cp-in-flight", None, None)
            .unwrap();
        assert_eq!(cp2.in_flight_handles.len(), 1);
        assert_eq!(cp2.in_flight_handles[0].rel_path.as_str(), "app.txt");
        assert!(cp2.in_flight_handles[0].dirty);
        assert_eq!(cp2.in_flight_handles[0].pid, pid);
        assert_eq!(
            cp2.in_flight_handles[0].actor_id,
            ActorId::new("user:local")
        );
        assert_eq!(cp2.in_flight_handles[0].session_id, SessionId::new("local"));

        // Without `force`, `restore_live` rejects with `Conflict` listing pid/actor/session/path and mutates nothing.
        let err = shared
            .restore_live(crate::version::RestoreOptions {
                rev: "cp-v1".into(),
                force: false,
                ..Default::default()
            })
            .unwrap_err();
        match err {
            crate::model::EpochError::Conflict(msg) => {
                assert!(msg.contains("app.txt"), "unexpected conflict: {msg}");
                assert!(msg.contains(&pid.to_string()), "unexpected conflict: {msg}");
                assert!(msg.contains("user:local"), "unexpected conflict: {msg}");
                assert!(msg.contains("local"), "unexpected conflict: {msg}");
            }
            other => panic!("expected Conflict, got {other:?}"),
        }
        assert!(lower_dir.join("extra.txt").exists());
        assert_eq!(fs::read(lower_dir.join("app.txt")).unwrap(), b"v1\n");
        assert_eq!(shared.snapshot_in_flight_handles().len(), 1);

        // With `force = true`, `restore_live` detaches overlapping handles, deletes `extra.txt`,
        // clears `extra.txt` from `inodes`, and restores `app.txt`.
        let report = shared
            .restore_live(crate::version::RestoreOptions {
                rev: "cp-v1".into(),
                force: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(report.detached_handles, 1);
        assert_eq!(report.deleted_files, 1);
        assert!(!lower_dir.join("extra.txt").exists());
        assert_eq!(fs::read(lower_dir.join("app.txt")).unwrap(), b"v1\n");
        assert_eq!(core.inodes.get_ino(Path::new("extra.txt")), None);
        assert!(!core.inodes.is_live(ino_extra));
        assert!(shared.snapshot_in_flight_handles().is_empty());

        // Subsequent operations on detached handle return ESTALE.
        assert_eq!(core.read_handle(fh_app, 0, 16), Err(errno::ESTALE));
        assert_eq!(
            core.write_handle(pid, fh_app, 0, b"more"),
            Err(errno::ESTALE)
        );
        assert_eq!(core.flush_handle(pid, 1000, fh_app), Err(errno::ESTALE));
        assert_eq!(
            core.fsync_handle(pid, 1000, fh_app, false),
            Err(errno::ESTALE)
        );
        assert_eq!(
            core.setattr_op(
                pid,
                1000,
                attr_app.ino,
                SetattrSpec {
                    mode: Some(0o600),
                    fh: Some(fh_app),
                    ..Default::default()
                },
            ),
            Err(errno::ESTALE)
        );

        // Releasing the detached handle discards staging without overwriting restored `app.txt`.
        core.release_handle(pid, 1000, fh_app).unwrap();
        assert_eq!(fs::read(lower_dir.join("app.txt")).unwrap(), b"v1\n");
    }

    #[test]
    fn read_handle_returns_estale_when_detached() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("clean.txt"), b"clean-bytes").unwrap();
        fs::write(lower_dir.join("staged.txt"), b"initial").unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::new(DummyProbe),
        )
        .unwrap();
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");

        let ino_clean = core.inodes.get_or_alloc(PathBuf::from("clean.txt"));
        let ino_staged = core.inodes.get_or_alloc(PathBuf::from("staged.txt"));

        // 1. Unstaged TrackedWritable handle (`staged: None, lower_file: Some(...)`)
        let (fh_clean, _) = core
            .open_existing(501, 1000, ino_clean, open_flags::O_RDWR)
            .unwrap();
        assert_eq!(core.read_handle(fh_clean, 0, 32).unwrap(), b"clean-bytes");

        // 2. Staged TrackedWritable handle (`staged: Some(...)`)
        let (fh_staged, _) = core
            .open_existing(501, 1000, ino_staged, open_flags::O_RDWR)
            .unwrap();
        core.write_handle(501, fh_staged, 0, b"staged-v2").unwrap();
        assert_eq!(core.read_handle(fh_staged, 0, 32).unwrap(), b"staged-v2");

        // Detach both handles and verify `read_handle` returns `ESTALE` for both.
        assert_eq!(
            shared
                .check_or_detach_handles_for_restore(&[], true)
                .unwrap(),
            2
        );
        assert_eq!(core.read_handle(fh_clean, 0, 32), Err(errno::ESTALE));
        assert_eq!(core.read_handle(fh_staged, 0, 32), Err(errno::ESTALE));

        core.release_handle(501, 1000, fh_clean).unwrap();
        core.release_handle(501, 1000, fh_staged).unwrap();
    }

    /// Resolves every view to its own `agent:<view>` actor / `<view>` session (per-session mounts).
    struct PerViewProbe;

    impl AttributionProbe for PerViewProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new(format!("agent:{view_id}")),
                session_id: SessionId::new(view_id),
                tool: ToolContext {
                    tool_name: "test".into(),
                    pid,
                    ppid: 1,
                    exe_basename: "test".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    fn shared_runtime_with_files(
        dir: &Path,
        files: &[(&str, &[u8])],
        probe: Arc<dyn AttributionProbe>,
    ) -> (PathBuf, Arc<SharedInterceptRuntime>) {
        let state_dir = dir.join("state");
        let lower_dir = dir.join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        for (rel, bytes) in files {
            fs::write(lower_dir.join(rel), bytes).unwrap();
        }
        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(200),
            },
            probe,
        )
        .unwrap();
        (lower_dir, shared)
    }

    fn conflict_count(shared: &SharedInterceptRuntime) -> usize {
        shared.flush_coalescer().unwrap();
        shared
            .engine
            .with_journal_mut(false, |j| {
                j.db()
                    .list_conflicts(None, crate::model::ConflictStatusFilter::All, None)
            })
            .unwrap()
            .len()
    }

    #[test]
    fn same_session_independent_handles_keep_fsynced_disjoint_writes_and_truncate() {
        let dir = tempfile::TempDir::new().unwrap();
        let (lower_dir, shared) = shared_runtime_with_files(
            dir.path(),
            &[
                ("closed.txt", b"00000000"),
                ("held.txt", b"00000000"),
                ("trunc.txt", b"00000000"),
                ("dup.txt", b"00000000"),
            ],
            Arc::new(DummyProbe),
        );
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let rdwr = open_flags::O_RDWR;

        // #9: `a` writes + fsyncs + closes, then the independently opened `b` writes.
        let ino = core.inodes.get_or_alloc(PathBuf::from("closed.txt"));
        let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        core.write_handle(401, a, 0, b"AAAA").unwrap();
        core.fsync_handle(401, 1000, a, false).unwrap();
        assert_eq!(fs::read(lower_dir.join("closed.txt")).unwrap(), b"AAAA0000");
        assert_eq!(core.read_handle(b, 0, 16).unwrap(), b"AAAA0000");
        core.flush_handle(401, 1000, a).unwrap();
        core.release_handle(401, 1000, a).unwrap();
        core.write_handle(401, b, 4, b"BBBB").unwrap();
        core.fsync_handle(401, 1000, b, false).unwrap();
        core.flush_handle(401, 1000, b).unwrap();
        core.release_handle(401, 1000, b).unwrap();
        assert_eq!(fs::read(lower_dir.join("closed.txt")).unwrap(), b"AAAABBBB");

        // Same, but `a` stays open until `b` has synced (and unsynced interleaving afterwards).
        let ino = core.inodes.get_or_alloc(PathBuf::from("held.txt"));
        let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        core.write_handle(401, a, 0, b"AAAA").unwrap();
        core.fsync_handle(401, 1000, a, false).unwrap();
        core.write_handle(401, b, 4, b"BBBB").unwrap();
        core.fsync_handle(401, 1000, b, false).unwrap();
        assert_eq!(fs::read(lower_dir.join("held.txt")).unwrap(), b"AAAABBBB");
        core.write_handle(401, a, 0, b"C").unwrap();
        core.write_handle(401, b, 7, b"D").unwrap();
        core.release_handle(401, 1000, a).unwrap();
        core.release_handle(401, 1000, b).unwrap();
        assert_eq!(fs::read(lower_dir.join("held.txt")).unwrap(), b"CAAABBBD");

        // `a` truncates to 3 bytes and syncs; `b` then rewrites a single byte.
        let ino = core.inodes.get_or_alloc(PathBuf::from("trunc.txt"));
        let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        core.setattr_op(
            401,
            1000,
            ino,
            SetattrSpec {
                size: Some(3),
                fh: Some(a),
                ..Default::default()
            },
        )
        .unwrap();
        core.fsync_handle(401, 1000, a, false).unwrap();
        core.release_handle(401, 1000, a).unwrap();
        core.write_handle(401, b, 1, b"X").unwrap();
        core.fsync_handle(401, 1000, b, false).unwrap();
        core.release_handle(401, 1000, b).unwrap();
        assert_eq!(fs::read(lower_dir.join("trunc.txt")).unwrap(), b"0X0");

        // Control: a reopened handle after `a` closed.
        let ino = core.inodes.get_or_alloc(PathBuf::from("dup.txt"));
        let (a, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        core.write_handle(401, a, 0, b"AAAA").unwrap();
        core.fsync_handle(401, 1000, a, false).unwrap();
        core.release_handle(401, 1000, a).unwrap();
        let (b, _) = core.open_existing(401, 1000, ino, rdwr).unwrap();
        core.write_handle(401, b, 4, b"BBBB").unwrap();
        core.release_handle(401, 1000, b).unwrap();
        assert_eq!(fs::read(lower_dir.join("dup.txt")).unwrap(), b"AAAABBBB");

        assert_eq!(conflict_count(&shared), 0);
    }

    #[test]
    fn same_session_o_append_handles_keep_write_order_despite_reverse_close() {
        let dir = tempfile::TempDir::new().unwrap();
        let (lower_dir, shared) = shared_runtime_with_files(
            dir.path(),
            &[("two.log", b"seed\n"), ("three.log", b"seed\n")],
            Arc::new(DummyProbe),
        );
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let flags = open_flags::O_WRONLY | open_flags::O_APPEND;

        // #5: write via fd1 then fd2, close fd2 first.
        let ino = core.inodes.get_or_alloc(PathBuf::from("two.log"));
        let (fd1, _) = core.open_existing(402, 1000, ino, flags).unwrap();
        let (fd2, _) = core.open_existing(402, 1000, ino, flags).unwrap();
        core.write_handle(402, fd1, 0, b"one\n").unwrap();
        core.write_handle(402, fd2, 0, b"two\n").unwrap();
        core.flush_handle(402, 1000, fd2).unwrap();
        core.release_handle(402, 1000, fd2).unwrap();
        core.flush_handle(402, 1000, fd1).unwrap();
        core.release_handle(402, 1000, fd1).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("two.log")).unwrap(),
            b"seed\none\ntwo\n"
        );

        // A further fd1 append after fd2's write, same reverse close order.
        let ino = core.inodes.get_or_alloc(PathBuf::from("three.log"));
        let (fd1, _) = core.open_existing(402, 1000, ino, flags).unwrap();
        let (fd2, _) = core.open_existing(402, 1000, ino, flags).unwrap();
        core.write_handle(402, fd1, 0, b"one\n").unwrap();
        core.write_handle(402, fd2, 0, b"two\n").unwrap();
        core.write_handle(402, fd1, 0, b"three\n").unwrap();
        core.release_handle(402, 1000, fd2).unwrap();
        core.release_handle(402, 1000, fd1).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("three.log")).unwrap(),
            b"seed\none\ntwo\nthree\n"
        );

        assert_eq!(conflict_count(&shared), 0);
    }

    #[cfg(unix)]
    #[test]
    fn content_only_handle_keeps_cross_session_chmod() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::TempDir::new().unwrap();
        let (lower_dir, shared) = shared_runtime_with_files(
            dir.path(),
            &[("sample.txt", b"00000000"), ("own.txt", b"00000000")],
            Arc::new(PerViewProbe),
        );
        for name in ["sample.txt", "own.txt"] {
            fs::set_permissions(lower_dir.join(name), fs::Permissions::from_mode(0o644)).unwrap();
        }
        let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "view-a");
        let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "view-b");
        let mode_of = |name: &str| {
            fs::metadata(lower_dir.join(name))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777
        };

        // #10: B chmods 0600 while A holds an O_RDWR handle that only writes content.
        let ino_a = view_a.inodes.get_or_alloc(PathBuf::from("sample.txt"));
        let (fh, _) = view_a
            .open_existing(501, 1000, ino_a, open_flags::O_RDWR)
            .unwrap();
        let ino_b = view_b.inodes.get_or_alloc(PathBuf::from("sample.txt"));
        let attr = view_b
            .setattr_op(
                502,
                1000,
                ino_b,
                SetattrSpec {
                    mode: Some(0o600),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(attr.perm & 0o7777, 0o600);
        view_a.write_handle(501, fh, 1, b"XX").unwrap();
        view_a.fsync_handle(501, 1000, fh, false).unwrap();
        view_a.release_handle(501, 1000, fh).unwrap();
        assert_eq!(fs::read(lower_dir.join("sample.txt")).unwrap(), b"0XX00000");
        assert_eq!(mode_of("sample.txt"), 0o600);
        assert_eq!(
            view_a.getattr_op(501, ino_a, None).unwrap().perm & 0o7777,
            0o600
        );

        // A handle that changed the mode itself still wins over the older baseline.
        let ino_own = view_a.inodes.get_or_alloc(PathBuf::from("own.txt"));
        let (fh, _) = view_a
            .open_existing(501, 1000, ino_own, open_flags::O_RDWR)
            .unwrap();
        view_a
            .setattr_op(
                501,
                1000,
                ino_own,
                SetattrSpec {
                    mode: Some(0o640),
                    fh: Some(fh),
                    ..Default::default()
                },
            )
            .unwrap();
        view_a.write_handle(501, fh, 0, b"Y").unwrap();
        view_a.release_handle(501, 1000, fh).unwrap();
        assert_eq!(mode_of("own.txt"), 0o640);

        assert_eq!(conflict_count(&shared), 0);
    }

    /// Resolves named views (`"a"`, `"b"`, `"c"`) to one shared `(agent:writer, writer)` session.
    struct SharedWriterViewsProbe;

    impl AttributionProbe for SharedWriterViewsProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:writer"),
                session_id: SessionId::new("writer"),
                tool: ToolContext {
                    tool_name: "python3".into(),
                    pid,
                    ppid: 1,
                    exe_basename: "python3".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    #[test]
    fn o_trunc_supersedes_same_session_dirty_siblings_and_preserves_cross_session_conflicts() {
        let dir = tempfile::TempDir::new().unwrap();
        let (lower_dir, shared) = shared_runtime_with_files(
            dir.path(),
            &[
                ("fsync_only.txt", b"00000000"),
                ("write_after.txt", b"00000000"),
                ("write_before_close.txt", b"00000000"),
                ("fsync_before_close.txt", b"00000000"),
                ("from_empty.txt", b""),
            ],
            Arc::new(DummyProbe),
        );
        let mut core = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let rdwr = open_flags::O_RDWR;
        let wr_trunc = open_flags::O_WRONLY | open_flags::O_TRUNC;

        // #13 Case 1: `a` stages `AAAA`, `b` opens `O_TRUNC` and closes, `a` only `fsync`s + closes.
        let ino = core.inodes.get_or_alloc(PathBuf::from("fsync_only.txt"));
        let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
        core.write_handle(601, a, 0, b"AAAA").unwrap();
        let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
        assert_eq!(core.read_handle(a, 0, 16).unwrap(), b"");
        assert_eq!(core.stat_ino_or_fh(ino, Some(a)).unwrap().size, 0);
        core.flush_handle(601, 1000, b).unwrap();
        core.release_handle(601, 1000, b).unwrap();
        assert_eq!(fs::read(lower_dir.join("fsync_only.txt")).unwrap(), b"");
        core.fsync_handle(601, 1000, a, false).unwrap();
        core.flush_handle(601, 1000, a).unwrap();
        core.release_handle(601, 1000, a).unwrap();
        assert_eq!(fs::read(lower_dir.join("fsync_only.txt")).unwrap(), b"");

        // #13 Case 2: after `close(b)`, `pwrite(a, b"X", 1)` zero-extends from 0-byte baseline -> `\0X`.
        let ino = core.inodes.get_or_alloc(PathBuf::from("write_after.txt"));
        let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
        core.write_handle(601, a, 0, b"AAAA").unwrap();
        let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
        core.flush_handle(601, 1000, b).unwrap();
        core.release_handle(601, 1000, b).unwrap();
        assert_eq!(fs::read(lower_dir.join("write_after.txt")).unwrap(), b"");
        core.write_handle(601, a, 1, b"X").unwrap();
        core.fsync_handle(601, 1000, a, false).unwrap();
        core.flush_handle(601, 1000, a).unwrap();
        core.release_handle(601, 1000, a).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("write_after.txt")).unwrap(),
            b"\x00X"
        );

        // `pwrite(a, b"X", 1)` issued BEFORE `close(b)` still lands on top of `b`'s truncation.
        let ino = core
            .inodes
            .get_or_alloc(PathBuf::from("write_before_close.txt"));
        let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
        core.write_handle(601, a, 0, b"AAAA").unwrap();
        let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
        core.write_handle(601, a, 1, b"X").unwrap();
        core.flush_handle(601, 1000, b).unwrap();
        core.release_handle(601, 1000, b).unwrap();
        core.fsync_handle(601, 1000, a, false).unwrap();
        core.release_handle(601, 1000, a).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("write_before_close.txt")).unwrap(),
            b"\x00X"
        );

        // `fsync(a)` issued BEFORE `close(b)` seals `b`'s truncation and does not resurrect `AAAA`.
        let ino = core
            .inodes
            .get_or_alloc(PathBuf::from("fsync_before_close.txt"));
        let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
        core.write_handle(601, a, 0, b"AAAA").unwrap();
        let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
        core.fsync_handle(601, 1000, a, false).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("fsync_before_close.txt")).unwrap(),
            b""
        );
        core.release_handle(601, 1000, a).unwrap();
        core.release_handle(601, 1000, b).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("fsync_before_close.txt")).unwrap(),
            b""
        );

        // Starting from an already-empty file (`prev_baseline == after_state == b""`).
        let ino = core.inodes.get_or_alloc(PathBuf::from("from_empty.txt"));
        let (a, _) = core.open_existing(601, 1000, ino, rdwr).unwrap();
        core.write_handle(601, a, 0, b"AAAA").unwrap();
        let (b, _) = core.open_existing(601, 1000, ino, wr_trunc).unwrap();
        core.release_handle(601, 1000, b).unwrap();
        core.fsync_handle(601, 1000, a, false).unwrap();
        core.release_handle(601, 1000, a).unwrap();
        assert_eq!(fs::read(lower_dir.join("from_empty.txt")).unwrap(), b"");

        assert_eq!(conflict_count(&shared), 0);

        // Cross-session control (`Sidecar` and `Reject`): another session's `O_TRUNC` must NOT
        // silently discard `view_s1`'s dirty staged bytes.
        let dir_cs = tempfile::TempDir::new().unwrap();
        let (lower_cs, shared_cs) = shared_runtime_with_files(
            dir_cs.path(),
            &[("sidecar.txt", b"00000000"), ("reject.txt", b"00000000")],
            Arc::new(PerViewProbe),
        );
        let mut v_s1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s1");
        let mut v_s2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s2");

        // Sidecar mode: s2 truncates to `""`, then s1 flushes `AAAA0000` -> conflict + empty sidecar.
        let ino_sc = v_s1.inodes.get_or_alloc(PathBuf::from("sidecar.txt"));
        let (a_sc, _) = v_s1.open_existing(701, 1000, ino_sc, rdwr).unwrap();
        v_s1.write_handle(701, a_sc, 0, b"AAAA").unwrap();
        let (b_sc, _) = v_s2.open_existing(702, 1000, ino_sc, wr_trunc).unwrap();
        v_s2.release_handle(702, 1000, b_sc).unwrap();
        assert_eq!(fs::read(lower_cs.join("sidecar.txt")).unwrap(), b"");
        v_s1.fsync_handle(701, 1000, a_sc, false).unwrap();
        v_s1.release_handle(701, 1000, a_sc).unwrap();
        assert_eq!(fs::read(lower_cs.join("sidecar.txt")).unwrap(), b"AAAA0000");
        assert_eq!(conflict_count(&shared_cs), 1);

        // Reject mode: s2 truncates to `""`, then s1's fsync/flush returns EAGAIN without clobbering.
        shared_cs.set_conflict_mode(ConflictMode::Reject);
        let ino_rj = v_s1.inodes.get_or_alloc(PathBuf::from("reject.txt"));
        let (a_rj, _) = v_s1.open_existing(701, 1000, ino_rj, rdwr).unwrap();
        v_s1.write_handle(701, a_rj, 0, b"AAAA").unwrap();
        let (b_rj, _) = v_s2.open_existing(702, 1000, ino_rj, wr_trunc).unwrap();
        v_s2.release_handle(702, 1000, b_rj).unwrap();
        assert_eq!(fs::read(lower_cs.join("reject.txt")).unwrap(), b"");
        assert_eq!(v_s1.fsync_handle(701, 1000, a_rj, false), Err(EAGAIN_ERRNO));
        assert_eq!(v_s1.flush_handle(701, 1000, a_rj), Err(EAGAIN_ERRNO));
        v_s1.release_handle(701, 1000, a_rj).unwrap();
        assert_eq!(fs::read(lower_cs.join("reject.txt")).unwrap(), b"");
    }

    #[test]
    fn multiview_same_session_coordinates_pwrite_o_append_o_trunc_rename_and_isolates_branches() {
        let dir = tempfile::TempDir::new().unwrap();
        let (lower_dir, shared) = shared_runtime_with_files(
            dir.path(),
            &[
                ("pwrite.txt", b"00000000"),
                ("append.log", b"seed\n"),
                ("mv_trunc1.txt", b"00000000"),
                ("mv_trunc2.txt", b"00000000"),
                ("before_mv.txt", b"00000000"),
                ("victim.txt", b"00000000"),
                ("replacement.txt", b"RRRRRRRR"),
                ("branch_iso.txt", b"00000000"),
            ],
            Arc::new(SharedWriterViewsProbe),
        );
        let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "a");
        let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "b");
        let rdwr = open_flags::O_RDWR;
        let wr_trunc = open_flags::O_WRONLY | open_flags::O_TRUNC;

        // #14 Case 1: two views (`a` and `b`) of same session pre-open `pwrite.txt` (`O_RDWR`).
        let ino = view_a.inodes.get_or_alloc(PathBuf::from("pwrite.txt"));
        let (a, _) = view_a.open_existing(801, 1000, ino, rdwr).unwrap();
        let (b, _) = view_b.open_existing(801, 1000, ino, rdwr).unwrap();
        view_a.write_handle(801, a, 0, b"AAAA").unwrap();
        view_a.fsync_handle(801, 1000, a, false).unwrap();
        assert_eq!(view_b.read_handle(b, 0, 16).unwrap(), b"AAAA0000");
        view_b.write_handle(801, b, 4, b"BBBB").unwrap();
        view_b.fsync_handle(801, 1000, b, false).unwrap();
        assert_eq!(view_a.read_handle(a, 0, 16).unwrap(), b"AAAABBBB");
        view_b.flush_handle(801, 1000, b).unwrap();
        view_b.release_handle(801, 1000, b).unwrap();
        view_a.flush_handle(801, 1000, a).unwrap();
        view_a.release_handle(801, 1000, a).unwrap();
        assert_eq!(fs::read(lower_dir.join("pwrite.txt")).unwrap(), b"AAAABBBB");

        // #14 Case 2: two views `O_RDWR | O_APPEND`, write `one`, `two`, `three`, close `b` then `a`.
        let ino_app = view_a.inodes.get_or_alloc(PathBuf::from("append.log"));
        let app_flags = open_flags::O_RDWR | open_flags::O_APPEND;
        let (a, _) = view_a.open_existing(801, 1000, ino_app, app_flags).unwrap();
        let (b, _) = view_b.open_existing(801, 1000, ino_app, app_flags).unwrap();
        view_a.write_handle(801, a, 0, b"one\n").unwrap();
        view_b.write_handle(801, b, 0, b"two\n").unwrap();
        view_a.write_handle(801, a, 0, b"three\n").unwrap();
        view_b.flush_handle(801, 1000, b).unwrap();
        view_b.release_handle(801, 1000, b).unwrap();
        view_a.fsync_handle(801, 1000, a, false).unwrap();
        view_a.flush_handle(801, 1000, a).unwrap();
        view_a.release_handle(801, 1000, a).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("append.log")).unwrap(),
            b"seed\none\ntwo\nthree\n"
        );

        // #13 across two views (`a` dirty in view `a`, `O_TRUNC` opened in view `b`).
        let ino_t1 = view_a.inodes.get_or_alloc(PathBuf::from("mv_trunc1.txt"));
        let (a, _) = view_a.open_existing(801, 1000, ino_t1, rdwr).unwrap();
        view_a.write_handle(801, a, 0, b"AAAA").unwrap();
        let (b, _) = view_b.open_existing(801, 1000, ino_t1, wr_trunc).unwrap();
        view_b.release_handle(801, 1000, b).unwrap();
        view_a.fsync_handle(801, 1000, a, false).unwrap();
        view_a.release_handle(801, 1000, a).unwrap();
        assert_eq!(fs::read(lower_dir.join("mv_trunc1.txt")).unwrap(), b"");

        let ino_t2 = view_a.inodes.get_or_alloc(PathBuf::from("mv_trunc2.txt"));
        let (a, _) = view_a.open_existing(801, 1000, ino_t2, rdwr).unwrap();
        view_a.write_handle(801, a, 0, b"AAAA").unwrap();
        let (b, _) = view_b.open_existing(801, 1000, ino_t2, wr_trunc).unwrap();
        view_b.release_handle(801, 1000, b).unwrap();
        view_a.write_handle(801, a, 1, b"X").unwrap();
        view_a.fsync_handle(801, 1000, a, false).unwrap();
        view_a.release_handle(801, 1000, a).unwrap();
        assert_eq!(fs::read(lower_dir.join("mv_trunc2.txt")).unwrap(), b"\x00X");

        // Live rename between `a`'s dirty write and `b`'s open/write in view `b`: same underlying inode.
        let ino_mv = view_a.inodes.get_or_alloc(PathBuf::from("before_mv.txt"));
        let (a, _) = view_a.open_existing(801, 1000, ino_mv, rdwr).unwrap();
        view_a.write_handle(801, a, 0, b"AAAA").unwrap();
        view_a
            .rename_op(
                801,
                1000,
                ROOT_INODE_ID,
                OsStr::new("before_mv.txt"),
                ROOT_INODE_ID,
                OsStr::new("after_mv.txt"),
                0,
            )
            .unwrap();
        let attr_after = view_b
            .lookup_op(ROOT_INODE_ID, OsStr::new("after_mv.txt"))
            .unwrap();
        assert_eq!(attr_after.ino, ino_mv);
        let (b, _) = view_b
            .open_existing(801, 1000, attr_after.ino, rdwr)
            .unwrap();
        view_b.write_handle(801, b, 4, b"BBBB").unwrap();
        view_b.release_handle(801, 1000, b).unwrap();
        view_a.release_handle(801, 1000, a).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("after_mv.txt")).unwrap(),
            b"AAAABBBB"
        );

        // Rename-overwrite detaches old inode (`victim.txt`), so new `"victim.txt"` handle in view `b`
        // never cross-seals or collides with orphaned `a` in view `a`.
        let ino_victim = view_a.inodes.get_or_alloc(PathBuf::from("victim.txt"));
        let _ino_rep = view_a.inodes.get_or_alloc(PathBuf::from("replacement.txt"));
        let (a_orph, _) = view_a.open_existing(801, 1000, ino_victim, rdwr).unwrap();
        view_a
            .rename_op(
                801,
                1000,
                ROOT_INODE_ID,
                OsStr::new("replacement.txt"),
                ROOT_INODE_ID,
                OsStr::new("victim.txt"),
                0,
            )
            .unwrap();
        let attr_new = view_b
            .lookup_op(ROOT_INODE_ID, OsStr::new("victim.txt"))
            .unwrap();
        assert_ne!(attr_new.ino, ino_victim);
        let (b_new, _) = view_b.open_existing(801, 1000, attr_new.ino, rdwr).unwrap();
        view_a.write_handle(801, a_orph, 0, b"ORPH").unwrap();
        view_b.write_handle(801, b_new, 0, b"NEW!").unwrap();
        view_b.release_handle(801, 1000, b_new).unwrap();
        view_a.release_handle(801, 1000, a_orph).unwrap();
        assert_eq!(fs::read(lower_dir.join("victim.txt")).unwrap(), b"NEW!RRRR");

        // Multi-branch isolation: a second branch runtime with identical `(agent:writer, writer)`
        // and relative path `"branch_iso.txt"` never seals, refreshes, or truncates `main`'s handles.
        let feat_dir = dir.path().join("feat_env");
        let state_feat = feat_dir.join("state");
        let lower_feat = feat_dir.join("lower");
        fs::create_dir_all(&lower_feat).unwrap();
        fs::write(lower_feat.join("branch_iso.txt"), b"FFFFFFFF").unwrap();
        let (journal_feat, _) =
            Journal::open_for_branch(&state_feat, &BranchId::new("feat")).unwrap();
        let cas_feat = CasStore::open(&state_feat, Default::default()).unwrap();
        let shared_feat = SharedInterceptRuntime::new(
            lower_feat.clone(),
            journal_feat,
            cas_feat,
            InterceptConfig {
                state_dir: state_feat,
                branch_id: BranchId::new("feat"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(SharedWriterViewsProbe),
        )
        .unwrap();
        let mut view_feat = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_feat), "a");

        let ino_main_iso = view_a.inodes.get_or_alloc(PathBuf::from("branch_iso.txt"));
        let ino_feat_iso = view_feat
            .inodes
            .get_or_alloc(PathBuf::from("branch_iso.txt"));
        let (fh_main, _) = view_a.open_existing(801, 1000, ino_main_iso, rdwr).unwrap();
        view_a.write_handle(801, fh_main, 0, b"MMMM").unwrap();
        let (fh_feat, _) = view_feat
            .open_existing(801, 1000, ino_feat_iso, wr_trunc)
            .unwrap();
        view_feat.release_handle(801, 1000, fh_feat).unwrap();
        assert_eq!(fs::read(lower_feat.join("branch_iso.txt")).unwrap(), b"");
        view_a.fsync_handle(801, 1000, fh_main, false).unwrap();
        view_a.release_handle(801, 1000, fh_main).unwrap();
        assert_eq!(
            fs::read(lower_dir.join("branch_iso.txt")).unwrap(),
            b"MMMM0000"
        );

        assert_eq!(conflict_count(&shared), 0);
        assert_eq!(conflict_count(&shared_feat), 0);
    }

    #[test]
    fn multiview_same_session_simultaneous_disjoint_pwrite_preserves_both_blocks() {
        use std::sync::Barrier;
        use std::time::Instant;

        let init_8k = vec![b'0'; 8192];
        let block_a = vec![b'A'; 4096];
        let block_b = vec![b'B'; 4096];
        let mut expected_8k = Vec::with_capacity(8192);
        expected_8k.extend_from_slice(&block_a);
        expected_8k.extend_from_slice(&block_b);

        for (mode, window) in [
            (ConflictMode::Reject, Duration::ZERO),
            (ConflictMode::Reject, Duration::from_millis(200)),
            (ConflictMode::Sidecar, Duration::ZERO),
            (ConflictMode::Sidecar, Duration::from_millis(200)),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let state_dir = dir.path().join("state");
            let lower_dir = dir.path().join("lower");
            fs::create_dir_all(&lower_dir).unwrap();

            let file_count = 32usize;
            for i in 0..file_count {
                fs::write(lower_dir.join(format!("block-{i}")), &init_8k).unwrap();
            }
            fs::write(lower_dir.join("append_race.log"), b"seed\n").unwrap();

            let (journal, _) = Journal::open(&state_dir).unwrap();
            let cas = CasStore::open(&state_dir, Default::default()).unwrap();
            let shared = SharedInterceptRuntime::new(
                lower_dir.clone(),
                journal,
                cas,
                InterceptConfig {
                    state_dir,
                    branch_id: BranchId::new("main"),
                    coalesce_window: window,
                },
                Arc::new(SharedWriterViewsProbe),
            )
            .unwrap();
            shared.set_conflict_mode(mode);

            let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "a");
            let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "b");
            let rdwr = open_flags::O_RDWR;

            for i in 0..file_count {
                let name = format!("block-{i}");
                let ino = view_a.inodes.get_or_alloc(PathBuf::from(&name));
                let (fh_a, _) = view_a.open_existing(901, 1000, ino, rdwr).unwrap();
                let (fh_b, _) = view_b.open_existing(902, 1000, ino, rdwr).unwrap();

                let use_monotonic_deadline = i >= file_count / 2;
                let gate = Barrier::new(2);
                let deadline = Instant::now() + Duration::from_micros(400);

                std::thread::scope(|s| {
                    let h_a = s.spawn(|| {
                        if use_monotonic_deadline {
                            gate.wait();
                            while Instant::now() < deadline {
                                std::hint::spin_loop();
                            }
                        } else {
                            gate.wait();
                        }
                        view_a.write_handle(901, fh_a, 0, &block_a)
                    });
                    let h_b = s.spawn(|| {
                        if use_monotonic_deadline {
                            gate.wait();
                            while Instant::now() < deadline {
                                std::hint::spin_loop();
                            }
                        } else {
                            gate.wait();
                        }
                        view_b.write_handle(902, fh_b, 4096, &block_b)
                    });
                    assert_eq!(h_a.join().unwrap(), Ok(4096));
                    assert_eq!(h_b.join().unwrap(), Ok(4096));
                });

                if i % 2 == 0 {
                    view_a.fsync_handle(901, 1000, fh_a, false).unwrap();
                    view_b.fsync_handle(902, 1000, fh_b, false).unwrap();
                } else {
                    view_b.fsync_handle(902, 1000, fh_b, false).unwrap();
                    view_a.fsync_handle(901, 1000, fh_a, false).unwrap();
                }

                assert_eq!(view_a.read_handle(fh_a, 0, 8192).unwrap(), expected_8k);
                assert_eq!(view_b.read_handle(fh_b, 0, 8192).unwrap(), expected_8k);

                view_b.flush_handle(902, 1000, fh_b).unwrap();
                view_b.release_handle(902, 1000, fh_b).unwrap();
                view_a.flush_handle(901, 1000, fh_a).unwrap();
                view_a.release_handle(901, 1000, fh_a).unwrap();

                assert_eq!(
                    fs::read(lower_dir.join(&name)).unwrap(),
                    expected_8k,
                    "failed at {mode:?} window={window:?} file={name}"
                );
            }

            // Simultaneous cross-view same-session O_APPEND must also preserve both appends.
            let ino_app = view_a.inodes.get_or_alloc(PathBuf::from("append_race.log"));
            let app_flags = open_flags::O_RDWR | open_flags::O_APPEND;
            let (fh_a, _) = view_a.open_existing(901, 1000, ino_app, app_flags).unwrap();
            let (fh_b, _) = view_b.open_existing(902, 1000, ino_app, app_flags).unwrap();
            let gate = Barrier::new(2);
            std::thread::scope(|s| {
                let h_a = s.spawn(|| {
                    gate.wait();
                    view_a.write_handle(901, fh_a, 0, b"alpha\n")
                });
                let h_b = s.spawn(|| {
                    gate.wait();
                    view_b.write_handle(902, fh_b, 0, b"beta\n")
                });
                assert_eq!(h_a.join().unwrap(), Ok(6));
                assert_eq!(h_b.join().unwrap(), Ok(5));
            });
            view_b.release_handle(902, 1000, fh_b).unwrap();
            view_a.release_handle(901, 1000, fh_a).unwrap();
            let app_res = fs::read(lower_dir.join("append_race.log")).unwrap();
            assert!(
                app_res == b"seed\nalpha\nbeta\n" || app_res == b"seed\nbeta\nalpha\n",
                "unexpected O_APPEND output: {:?}",
                String::from_utf8_lossy(&app_res)
            );

            assert_eq!(conflict_count(&shared), 0);
            assert_eq!(shared.session_inode_locks.active_keys_count(), 0);
            assert_eq!(shared.concurrency.active_lock_keys_count(), 0);
        }

        // Cross-session control: simultaneous pwrite across two different sessions still triggers
        // genuine write-write conflict handling (`Sidecar` and `Reject`).
        let dir_cs = tempfile::TempDir::new().unwrap();
        let (lower_cs, shared_cs) = shared_runtime_with_files(
            dir_cs.path(),
            &[("cs_sidecar.bin", &init_8k), ("cs_reject.bin", &init_8k)],
            Arc::new(PerViewProbe),
        );
        let mut s1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s1");
        let mut s2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cs), "s2");
        let ino_sc = s1.inodes.get_or_alloc(PathBuf::from("cs_sidecar.bin"));
        let (fh_1, _) = s1
            .open_existing(911, 1000, ino_sc, open_flags::O_RDWR)
            .unwrap();
        let (fh_2, _) = s2
            .open_existing(912, 1000, ino_sc, open_flags::O_RDWR)
            .unwrap();
        let gate = Barrier::new(2);
        std::thread::scope(|s| {
            let h1 = s.spawn(|| {
                gate.wait();
                s1.write_handle(911, fh_1, 0, &block_a)
            });
            let h2 = s.spawn(|| {
                gate.wait();
                s2.write_handle(912, fh_2, 4096, &block_b)
            });
            assert_eq!(h1.join().unwrap(), Ok(4096));
            assert_eq!(h2.join().unwrap(), Ok(4096));
        });
        s1.fsync_handle(911, 1000, fh_1, false).unwrap();
        s2.fsync_handle(912, 1000, fh_2, false).unwrap();
        s1.release_handle(911, 1000, fh_1).unwrap();
        s2.release_handle(912, 1000, fh_2).unwrap();
        assert_eq!(conflict_count(&shared_cs), 1);

        shared_cs.set_conflict_mode(ConflictMode::Reject);
        let ino_rj = s1.inodes.get_or_alloc(PathBuf::from("cs_reject.bin"));
        let (fh_1, _) = s1
            .open_existing(911, 1000, ino_rj, open_flags::O_RDWR)
            .unwrap();
        let (fh_2, _) = s2
            .open_existing(912, 1000, ino_rj, open_flags::O_RDWR)
            .unwrap();
        let gate = Barrier::new(2);
        std::thread::scope(|s| {
            let h1 = s.spawn(|| {
                gate.wait();
                s1.write_handle(911, fh_1, 0, &block_a)
            });
            let h2 = s.spawn(|| {
                gate.wait();
                s2.write_handle(912, fh_2, 4096, &block_b)
            });
            assert_eq!(h1.join().unwrap(), Ok(4096));
            assert_eq!(h2.join().unwrap(), Ok(4096));
        });
        s1.fsync_handle(911, 1000, fh_1, false).unwrap();
        assert_eq!(s2.fsync_handle(912, 1000, fh_2, false), Err(EAGAIN_ERRNO));
        s1.release_handle(911, 1000, fh_1).unwrap();
        s2.release_handle(912, 1000, fh_2).unwrap();
        let mut expected_s1_winner = vec![b'A'; 4096];
        expected_s1_winner.extend_from_slice(&vec![b'0'; 4096]);
        assert_eq!(
            fs::read(lower_cs.join("cs_reject.bin")).unwrap(),
            expected_s1_winner
        );
        assert_eq!(shared_cs.session_inode_locks.active_keys_count(), 0);
    }

    #[test]
    fn tracked_rdonly_open_prebinds_readset_and_keeps_cache_only_without_active_writers() {
        let dir = tempfile::TempDir::new().unwrap();
        let (_lower, shared) =
            shared_runtime_with_files(dir.path(), &[("a.txt", b"v1\n")], Arc::new(PerViewProbe));
        let mut reader = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "r");
        let mut writer = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "w");
        let r_ino = reader
            .lookup_op(ROOT_INODE_ID, OsStr::new("a.txt"))
            .unwrap()
            .ino;
        let w_ino = writer
            .lookup_op(ROOT_INODE_ID, OsStr::new("a.txt"))
            .unwrap()
            .ino;

        // A clean O_RDONLY open binds the ReadSet before any FUSE_READ and may use the page cache.
        let (fh1, flags1) = reader
            .open_existing(11, 1000, r_ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(flags1, open_flags::VFS_FOPEN_KEEP_CACHE);
        assert_eq!(shared.engine.pending_readset_len(), 1);
        reader.release_handle(11, 1000, fh1).unwrap();

        // An unsealed cross-session writer forces FOPEN_DIRECT_IO and emits the concurrent
        // `OpKind::Read` event at open time (warm page-cache hits never reach `read_handle`).
        let (wfh, wflags) = writer
            .open_existing(21, 1000, w_ino, open_flags::O_WRONLY)
            .unwrap();
        assert_eq!(wflags, open_flags::VFS_FOPEN_DIRECT_IO);
        let (fh2, flags2) = reader
            .open_existing(12, 1000, r_ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(flags2, open_flags::VFS_FOPEN_DIRECT_IO);
        shared.flush_coalescer().unwrap();
        let reads = shared
            .engine
            .with_journal_mut(false, |j| {
                j.db()
                    .query_history(&crate::version::HistoryFilter::default())
            })
            .unwrap()
            .into_iter()
            .filter(|e| e.op == OpKind::Read)
            .count();
        assert_eq!(
            reads, 1,
            "concurrent-writer Read event must be emitted at open"
        );
        assert_eq!(reader.read_handle(fh2, 0, 16).unwrap(), b"v1\n");
        reader.release_handle(12, 1000, fh2).unwrap();
        writer.release_handle(21, 1000, wfh).unwrap();
    }

    #[test]
    fn bypassed_and_git_object_rdonly_opens_keep_cache_while_writers_stay_direct_io() {
        let dir = tempfile::TempDir::new().unwrap();
        let (lower, shared) = shared_runtime_with_files(dir.path(), &[], Arc::new(PerViewProbe));
        fs::create_dir_all(lower.join("target")).unwrap();
        fs::create_dir_all(lower.join(".git/objects/ab")).unwrap();
        fs::write(lower.join("target/app.o"), b"elf").unwrap();
        fs::write(lower.join(".git/objects/ab/cdef"), b"blob").unwrap();
        fs::write(lower.join("t.txt"), b"tracked").unwrap();
        let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
        let target = view.lookup_op(ROOT_INODE_ID, OsStr::new("target")).unwrap();
        let obj_ino = view.lookup_op(target.ino, OsStr::new("app.o")).unwrap().ino;
        let (fh, flags) = view
            .open_existing(1, 1000, obj_ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(flags, open_flags::VFS_FOPEN_KEEP_CACHE);
        view.release_handle(1, 1000, fh).unwrap();

        let git = view.lookup_op(ROOT_INODE_ID, OsStr::new(".git")).unwrap();
        let objs = view.lookup_op(git.ino, OsStr::new("objects")).unwrap();
        let ab = view.lookup_op(objs.ino, OsStr::new("ab")).unwrap();
        let blob = view.lookup_op(ab.ino, OsStr::new("cdef")).unwrap();
        let (fh, flags) = view
            .open_existing(1, 1000, blob.ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(flags, open_flags::VFS_FOPEN_KEEP_CACHE);
        view.release_handle(1, 1000, fh).unwrap();

        let t = view.lookup_op(ROOT_INODE_ID, OsStr::new("t.txt")).unwrap();
        let (fh, flags) = view
            .open_existing(1, 1000, t.ino, open_flags::O_WRONLY)
            .unwrap();
        assert_eq!(flags, open_flags::VFS_FOPEN_DIRECT_IO);
        view.release_handle(1, 1000, fh).unwrap();
    }

    #[test]
    fn readdirplus_op_bumps_nlookup_only_for_accepted_real_entries() {
        let dir = tempfile::TempDir::new().unwrap();
        for name in ["a.txt", "b.txt", "c.txt"] {
            fs::write(dir.path().join(name), name.as_bytes()).unwrap();
        }
        let mut core = ViewSessionCore::new(dir.path().to_path_buf());
        let fh = core.opendir_op(ROOT_INODE_ID).unwrap();

        let mut accepted: Vec<(OsString, u64)> = Vec::new();
        let mut next = 0;
        core.readdirplus_op(ROOT_INODE_ID, fh, 0, |off, name, attr| {
            if accepted.len() == 4 {
                return true; // buffer full: this entry must not be linked
            }
            assert_eq!(
                attr.kind == VfsEntryKind::Directory,
                name == "." || name == ".."
            );
            accepted.push((name.to_os_string(), attr.ino));
            next = off;
            false
        })
        .unwrap();
        assert_eq!(accepted.len(), 4);
        assert!(
            !core.nlookup.contains_key(&ROOT_INODE_ID),
            "'.'/'..' must not bump nlookup"
        );
        let real: Vec<u64> = accepted
            .iter()
            .filter(|(n, _)| n != "." && n != "..")
            .map(|(_, ino)| *ino)
            .collect();
        assert_eq!(real.len(), 2);
        for ino in &real {
            assert_eq!(core.nlookup.get(ino), Some(&1));
        }
        assert_eq!(
            core.nlookup.len(),
            2,
            "rejected entry must not bump nlookup"
        );

        let mut rest = Vec::new();
        core.readdirplus_op(ROOT_INODE_ID, fh, next, |_, name, attr| {
            rest.push((name.to_os_string(), attr.ino));
            false
        })
        .unwrap();
        assert_eq!(rest.len(), 1);
        assert_eq!(core.nlookup.len(), 3);
        assert!(core.nlookup.values().all(|&n| n == 1));
        for (_, ino) in accepted
            .iter()
            .chain(&rest)
            .filter(|(n, _)| n != "." && n != "..")
        {
            core.forget_op(*ino, 1);
        }
        assert!(
            core.nlookup.is_empty(),
            "FORGET must balance readdirplus lookups"
        );
        core.releasedir_op(fh);
    }

    #[test]
    fn read_handle_into_reuses_caller_buffer_without_reallocation() {
        let dir = tempfile::TempDir::new().unwrap();
        let payload: Vec<u8> = (0..300_000u32).map(|i| (i % 253) as u8).collect();
        fs::write(dir.path().join("blob.bin"), &payload).unwrap();
        let mut core = ViewSessionCore::new(dir.path().to_path_buf());
        let ino = core
            .lookup_op(ROOT_INODE_ID, OsStr::new("blob.bin"))
            .unwrap()
            .ino;
        let (fh, _) = core
            .open_existing(1, 1000, ino, open_flags::O_RDONLY)
            .unwrap();
        let mut buf = Vec::new();
        let n = core.read_handle_into(fh, 0, 131_072, &mut buf).unwrap();
        assert_eq!(&buf[..n], &payload[..131_072]);
        let ptr = buf.as_ptr();
        let n = core
            .read_handle_into(fh, 131_072, 131_072, &mut buf)
            .unwrap();
        assert_eq!(&buf[..n], &payload[131_072..262_144]);
        assert_eq!(
            buf.as_ptr(),
            ptr,
            "steady-state reads must reuse the same allocation"
        );
        let n = core
            .read_handle_into(fh, 262_144, 131_072, &mut buf)
            .unwrap();
        assert_eq!(&buf[..n], &payload[262_144..]);
        assert_eq!(
            core.read_handle_into(fh, 400_000, 4096, &mut buf).unwrap(),
            0
        );
        core.release_handle(1, 1000, fh).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn tracked_hash_cache_reuses_verified_hash_and_detects_replaced_or_rewritten_files() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::TempDir::new().unwrap();
        let v1 = vec![b'1'; 64 * 1024];
        let (lower, shared) =
            shared_runtime_with_files(dir.path(), &[("big.bin", &v1)], Arc::new(PerViewProbe));
        let abs = lower.join("big.bin");
        let rel = RelPath::new("big.bin").unwrap();
        let s1 = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
        assert_eq!(s1.content_hash, Some(ContentHash::of(&v1)));
        let hits = shared.tracked_hash_cache.hits();
        let s1b = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
        assert_eq!(s1b, s1);
        assert_eq!(
            shared.tracked_hash_cache.hits(),
            hits + 1,
            "unchanged file must hit"
        );

        // Same-size replacement via rename with the original mtime restored.
        let old = fs::metadata(&abs).unwrap();
        let v2 = vec![b'2'; 64 * 1024];
        let tmp = lower.join("big.tmp");
        fs::write(&tmp, &v2).unwrap();
        let mtime = filetime_from(old.mtime(), old.mtime_nsec());
        fs::File::options()
            .write(true)
            .open(&tmp)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        fs::rename(&tmp, &abs).unwrap();
        let s2 = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
        assert_eq!(s2.content_hash, Some(ContentHash::of(&v2)));

        // Same-size in-place rewrite with mtime restored (ctime still advances).
        let v3 = vec![b'3'; 64 * 1024];
        let before = fs::metadata(&abs).unwrap();
        fs::write(&abs, &v3).unwrap();
        fs::File::options()
            .write(true)
            .open(&abs)
            .unwrap()
            .set_modified(filetime_from(before.mtime(), before.mtime_nsec()))
            .unwrap();
        let s3 = capture_runtime_tracked_state(&abs, &rel, &shared).unwrap();
        assert_eq!(s3.content_hash, Some(ContentHash::of(&v3)));
    }

    #[cfg(unix)]
    fn filetime_from(secs: i64, nsec: i64) -> std::time::SystemTime {
        UNIX_EPOCH + Duration::new(secs as u64, nsec as u32)
    }

    #[test]
    fn cache_tier_classifies_volatile_stable_and_normal_paths() {
        use super::super::backing::CacheTier;

        let dir = tempfile::TempDir::new().unwrap();
        let (lower, shared) = shared_runtime_with_files(dir.path(), &[], Arc::new(PerViewProbe));
        for rel in [
            "src/main.rs",
            ".git/HEAD",
            ".git/index",
            ".git/packed-refs",
            ".git/FETCH_HEAD",
            ".git/COMMIT_EDITMSG",
            ".git/info/exclude",
            ".git/refs/heads/main",
            ".git/refs/tags/v1",
            ".git/refs/remotes/origin/main",
            ".git/objects/ab/cdef",
            ".git/objects/ab/tmp_obj_1234",
            ".git/objects/pack/p.pack",
            ".git/objects/pack/tmp_pack_5678",
            ".git/objects/info/packs.lock",
            "notes.lock",
            ".epochfsignore",
            "target/debug/app",
        ] {
            let p = lower.join(rel);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(&p, b"x").unwrap();
        }
        let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
        let tier = |rel: &str| view.cache_tier(view.inodes.get_or_alloc(PathBuf::from(rel)));
        for normal in [
            "src/main.rs",
            "src",
            ".git",
            ".git/refs",
            ".git/refs/heads",
            ".git/refs/tags",
            ".git/refs/remotes",
            ".git/info",
            ".git/info/exclude",
        ] {
            assert_eq!(tier(normal), CacheTier::Normal, "{normal}");
        }
        for volatile in [
            ".git/HEAD",
            ".git/index",
            ".git/packed-refs",
            ".git/FETCH_HEAD",
            ".git/COMMIT_EDITMSG",
            ".git/refs/heads/main",
            ".git/refs/tags/v1",
            ".git/refs/remotes/origin/main",
            ".git/objects/ab/tmp_obj_1234",
            ".git/objects/pack/tmp_pack_5678",
            ".git/objects/info/packs.lock",
            "notes.lock",
            ".epochfsignore",
        ] {
            assert_eq!(tier(volatile), CacheTier::Volatile, "{volatile}");
        }
        for stable in [
            ".git/objects",
            ".git/objects/ab",
            ".git/objects/ab/cdef",
            ".git/objects/pack",
            ".git/objects/pack/p.pack",
            "target/debug/app",
        ] {
            assert_eq!(tier(stable), CacheTier::Stable, "{stable}");
        }
        assert_eq!(
            view.cache_tier(9_999_999),
            CacheTier::Volatile,
            "unknown inode"
        );

        // Linked worktree regular gitfile `.git` MUST remain Volatile (0 ms)!
        let wt_dir = tempfile::TempDir::new().unwrap();
        let (_wt_lower, wt_shared) = shared_runtime_with_files(
            wt_dir.path(),
            &[(".git", b"gitdir: /tmp/fake-main/.git/worktrees/wt1\n")],
            Arc::new(PerViewProbe),
        );
        let wt_view = ViewSessionCore::with_shared_runtime(Arc::clone(&wt_shared), "wt");
        let wt_git_ino = wt_view.inodes.get_or_alloc(PathBuf::from(".git"));
        assert_eq!(
            wt_view.cache_tier(wt_git_ino),
            CacheTier::Volatile,
            "linked worktree regular gitfile .git must stay Volatile"
        );

        // Symlinked `.git` MUST also remain Volatile (0 ms)!
        #[cfg(unix)]
        {
            let sym_dir = tempfile::TempDir::new().unwrap();
            let (sym_lower, sym_shared) =
                shared_runtime_with_files(sym_dir.path(), &[], Arc::new(PerViewProbe));
            let ext_git = sym_dir.path().join("ext_git_dir");
            fs::create_dir_all(&ext_git).unwrap();
            std::os::unix::fs::symlink(&ext_git, sym_lower.join(".git")).unwrap();
            let sym_view = ViewSessionCore::with_shared_runtime(Arc::clone(&sym_shared), "sym");
            let sym_git_ino = sym_view.inodes.get_or_alloc(PathBuf::from(".git"));
            assert_eq!(
                sym_view.cache_tier(sym_git_ino),
                CacheTier::Volatile,
                "symlinked .git must stay Volatile"
            );
        }
    }

    #[test]
    fn oversized_streaming_blob_uses_direct_io_while_normal_file_keeps_cache() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("small.bin"), vec![b's'; 512]).unwrap();
        fs::write(lower_dir.join("large.bin"), vec![b'l'; 2048]).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::new(1024)).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(PerViewProbe),
        )
        .unwrap();
        let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");
        let s_ino = view
            .lookup_op(ROOT_INODE_ID, OsStr::new("small.bin"))
            .unwrap()
            .ino;
        let l_ino = view
            .lookup_op(ROOT_INODE_ID, OsStr::new("large.bin"))
            .unwrap()
            .ino;
        let (s_fh, s_flags) = view
            .open_existing(1, 1000, s_ino, open_flags::O_RDONLY)
            .unwrap();
        let (l_fh, l_flags) = view
            .open_existing(1, 1000, l_ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(s_flags, open_flags::VFS_FOPEN_KEEP_CACHE);
        assert_eq!(l_flags, open_flags::VFS_FOPEN_DIRECT_IO);
        assert_eq!(shared.engine.pending_readset_len(), 2);
        view.release_handle(1, 1000, s_fh).unwrap();
        view.release_handle(1, 1000, l_fh).unwrap();
    }

    #[test]
    fn unlink_within_coalesce_window_batches_flushed_write_and_passes_fsck() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        let branch = BranchId::new("main");

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: branch.clone(),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::new(PerViewProbe),
        )
        .unwrap();
        let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");

        let (attr, fh, _) = view
            .create_file(
                10,
                1000,
                ROOT_INODE_ID,
                OsStr::new("short_lived.txt"),
                0o644,
                0,
                open_flags::O_WRONLY | open_flags::O_CREAT | open_flags::O_TRUNC,
            )
            .unwrap();
        view.write_handle(10, fh, 0, b"v0").unwrap();
        view.release_handle(10, 1000, fh).unwrap();

        for payload in [b"v1-overwrite".as_slice(), b"v2-final".as_slice()] {
            let (wfh, _) = view
                .open_existing(
                    10,
                    1000,
                    attr.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();
            view.write_handle(10, wfh, 0, payload).unwrap();
            view.release_handle(10, 1000, wfh).unwrap();
        }

        let rel = RelPath::new("short_lived.txt").unwrap();
        // Write is still buffered in the 10s coalescer window before unlink.
        assert!(shared.engine.has_pending_write(&branch, &rel));

        view.remove_entry_op(
            10,
            1000,
            ROOT_INODE_ID,
            OsStr::new("short_lived.txt"),
            false,
        )
        .unwrap();
        assert!(!lower_dir.join("short_lived.txt").exists());
        // Within the 10s coalesce window, both Create(v2-final) and Unlink stay buffered
        // without forcing a synchronous per-unlink WAL fsync, and flush cleanly on shutdown.
        assert!(shared.engine.has_pending_write(&branch, &rel));
        assert_eq!(shared.engine.peek_pending_write_state(&branch, &rel), None);

        shared.shutdown();
        drop(view);
        drop(shared);

        let report =
            crate::wal_meta::check_offline_read_only(&state_dir, &lower_dir, &branch, true)
                .unwrap();
        assert!(report.ok, "fsck failed: {report:?}");

        let (reopened, _) = Journal::open(&state_dir).unwrap();
        let events = reopened.db().events_after(0, 10).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].op, OpKind::Create);
        assert_eq!(events[1].op, OpKind::Unlink);
        assert_ne!(events[0].tx_id, events[1].tx_id);
        assert_eq!(
            events[0].after_state.content_hash,
            events[1].before_state.content_hash
        );
        let reopen_cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let hash = events[0].after_state.content_hash.unwrap();
        assert_eq!(reopen_cas.get(&hash).unwrap(), b"v2-final");
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_0200_same_size_overwrite_then_unlink_within_window_preserves_event_chain() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        let branch = BranchId::new("main");

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: branch.clone(),
                coalesce_window: Duration::from_secs(10),
            },
            Arc::new(PerViewProbe),
        )
        .unwrap();
        let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v");

        // 1. Create and durability-flush v1 ("aaaaaaaa", mode 0o200) into tree_entries.
        let (attr, fh, _) = view
            .create_file(
                10,
                1000,
                ROOT_INODE_ID,
                OsStr::new("wo.bin"),
                0o200,
                0,
                open_flags::O_WRONLY | open_flags::O_CREAT | open_flags::O_TRUNC,
            )
            .unwrap();
        view.write_handle(10, fh, 0, b"aaaaaaaa").unwrap();
        view.fsync_handle(10, 1000, fh, false).unwrap();
        view.release_handle(10, 1000, fh).unwrap();

        // 2. Overwrite with same-length v2 ("bbbbbbbb") inside the 10s coalesce window, then unlink.
        let (wfh, _) = view
            .open_existing(
                10,
                1000,
                attr.ino,
                open_flags::O_WRONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        view.write_handle(10, wfh, 0, b"bbbbbbbb").unwrap();
        view.release_handle(10, 1000, wfh).unwrap();

        view.remove_entry_op(10, 1000, ROOT_INODE_ID, OsStr::new("wo.bin"), false)
            .unwrap();

        shared.shutdown();
        drop(view);
        drop(shared);

        let report =
            crate::wal_meta::check_offline_read_only(&state_dir, &lower_dir, &branch, true)
                .unwrap();
        assert!(report.ok, "fsck failed: {report:?}");

        let (reopened, _) = Journal::open(&state_dir).unwrap();
        let events = reopened.db().events_after(0, 10).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].op, OpKind::Create);
        assert_eq!(events[1].op, OpKind::Write);
        assert_eq!(events[2].op, OpKind::Unlink);
        assert_eq!(
            events[1].after_state.content_hash,
            Some(ContentHash::of(b"bbbbbbbb"))
        );
        assert_eq!(
            events[2].before_state.content_hash,
            Some(ContentHash::of(b"bbbbbbbb")),
            "Unlink before_state on 0o200 file must capture pending v2 hash, not stale v1"
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_rdonly_trunc_truncates_tracked_breaks_hardlink_checks_perms_and_supports_all_routes() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        let peer_dir = dir.path().join("peer");
        fs::create_dir_all(lower_dir.join("target")).unwrap();
        fs::create_dir_all(lower_dir.join(".git")).unwrap();
        fs::create_dir_all(&peer_dir).unwrap();

        let tracked_abs = lower_dir.join("doc.txt");
        let ro_abs = lower_dir.join("ro.txt");
        let wo_abs = lower_dir.join("wo.txt");
        let byp_abs = lower_dir.join("target/byp.bin");
        let git_abs = lower_dir.join(".git/notes.txt");
        fs::write(&tracked_abs, b"abc").unwrap();
        fs::write(&ro_abs, b"abc").unwrap();
        fs::write(&wo_abs, b"abc").unwrap();
        fs::write(&byp_abs, b"abc").unwrap();
        fs::write(&git_abs, b"abc").unwrap();

        // Create shared hardlink peers (`nlink == 2`) for Tracked, Bypassed, and GitProtected.
        let tracked_peer = peer_dir.join("doc_peer.txt");
        let ro_peer = peer_dir.join("ro_peer.txt");
        let byp_peer = peer_dir.join("byp_peer.bin");
        let git_peer = peer_dir.join("git_peer.txt");
        fs::hard_link(&tracked_abs, &tracked_peer).unwrap();
        fs::hard_link(&ro_abs, &ro_peer).unwrap();
        fs::hard_link(&byp_abs, &byp_peer).unwrap();
        fs::hard_link(&git_abs, &git_peer).unwrap();

        fs::set_permissions(&ro_abs, fs::Permissions::from_mode(0o444)).unwrap();

        let branch = BranchId::new("main");
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let router = crate::coalesce::PathRouter::load(&lower_dir).unwrap();
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
            .unwrap();
        fs::set_permissions(&wo_abs, fs::Permissions::from_mode(0o200)).unwrap();

        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: branch.clone(),
                coalesce_window: Duration::from_millis(200),
            },
            Arc::new(PerViewProbe),
        )
        .unwrap();
        let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v-a");
        let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v-b");

        // Record a Fresh ReadSet on view_b for `doc.txt` ("abc") before truncation.
        let doc_attr_b = view_b
            .lookup_op(ROOT_INODE_ID, OsStr::new("doc.txt"))
            .unwrap();
        let (rfh_b, _) = view_b
            .open_existing(20, 1000, doc_attr_b.ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(view_b.read_handle(rfh_b, 0, 16).unwrap(), b"abc");
        view_b.release_handle(20, 1000, rfh_b).unwrap();
        shared.flush_pending_readsets_sync().unwrap();

        // 1. Tracked `O_RDONLY | O_TRUNC` on `"abc"` (with nlink == 2).
        let doc_attr = view_a
            .lookup_op(ROOT_INODE_ID, OsStr::new("doc.txt"))
            .unwrap();
        let orig_peer_ino = fs::metadata(&tracked_peer).unwrap().ino();
        let (fh, reply_flags) = view_a
            .open_existing(
                10,
                1000,
                doc_attr.ino,
                open_flags::O_RDONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        assert_eq!(
            reply_flags & open_flags::VFS_FOPEN_KEEP_CACHE,
            0,
            "O_RDONLY|O_TRUNC must not keep stale kernel page cache"
        );
        assert_eq!(view_a.read_handle(fh, 0, 16).unwrap(), b"");
        assert_eq!(view_a.write_handle(10, fh, 0, b"x"), Err(errno::EBADF));
        assert_eq!(fs::metadata(&tracked_abs).unwrap().len(), 0);
        // Hardlink peer must stay untouched on original inode!
        assert_eq!(fs::read(&tracked_peer).unwrap(), b"abc");
        assert_ne!(fs::metadata(&tracked_abs).unwrap().ino(), orig_peer_ino);
        view_a.release_handle(10, 1000, fh).unwrap();

        // Verify ReadSet on view_b for "abc" is now Stale.
        shared.flush_pending_readsets_sync().unwrap();
        let rs_b = shared
            .engine
            .with_journal_mut(false, |j| {
                crate::readset::readset_status(j.db(), Some(&SessionId::new("v-b")), &branch, false)
            })
            .unwrap();
        let doc_rs = rs_b
            .iter()
            .find(|e| e.rel_path.as_str() == "doc.txt")
            .expect("view_b ReadSet");
        assert_eq!(doc_rs.status, crate::readset::ClaimStatus::Stale);

        // 2. Read-only `0444` file -> `EACCES`, untouched content and untouched hardlink!
        let ro_attr = view_a
            .lookup_op(ROOT_INODE_ID, OsStr::new("ro.txt"))
            .unwrap();
        let ro_orig_ino = fs::metadata(&ro_abs).unwrap().ino();
        assert_eq!(
            view_a.open_existing(
                10,
                1000,
                ro_attr.ino,
                open_flags::O_RDONLY | open_flags::O_TRUNC,
            ),
            Err(errno::EACCES)
        );
        assert_eq!(fs::read(&ro_abs).unwrap(), b"abc");
        assert_eq!(fs::metadata(&ro_abs).unwrap().ino(), ro_orig_ino);

        // 3. Write-only `0200` file -> `EACCES` before truncating!
        let wo_attr = view_a
            .lookup_op(ROOT_INODE_ID, OsStr::new("wo.txt"))
            .unwrap();
        assert_eq!(
            view_a.open_existing(
                10,
                1000,
                wo_attr.ino,
                open_flags::O_RDONLY | open_flags::O_TRUNC,
            ),
            Err(errno::EACCES)
        );
        assert_eq!(fs::metadata(&wo_abs).unwrap().len(), 3);

        // 4. Bypassed & GitProtected `O_RDONLY | O_TRUNC` truncate + break hardlink + return RO fd.
        let target_dir = view_a
            .lookup_op(ROOT_INODE_ID, OsStr::new("target"))
            .unwrap();
        let byp_attr = view_a
            .lookup_op(target_dir.ino, OsStr::new("byp.bin"))
            .unwrap();
        let (byp_fh, _) = view_a
            .open_existing(
                10,
                1000,
                byp_attr.ino,
                open_flags::O_RDONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        assert_eq!(view_a.read_handle(byp_fh, 0, 16).unwrap(), b"");
        assert_eq!(view_a.write_handle(10, byp_fh, 0, b"x"), Err(errno::EBADF));
        assert_eq!(fs::metadata(&byp_abs).unwrap().len(), 0);
        assert_eq!(fs::read(&byp_peer).unwrap(), b"abc");
        view_a.release_handle(10, 1000, byp_fh).unwrap();

        let git_dir = view_a.lookup_op(ROOT_INODE_ID, OsStr::new(".git")).unwrap();
        let git_attr = view_a
            .lookup_op(git_dir.ino, OsStr::new("notes.txt"))
            .unwrap();
        let (git_fh, _) = view_a
            .open_existing(
                10,
                1000,
                git_attr.ino,
                open_flags::O_RDONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        assert_eq!(view_a.read_handle(git_fh, 0, 16).unwrap(), b"");
        assert_eq!(view_a.write_handle(10, git_fh, 0, b"x"), Err(errno::EBADF));
        assert_eq!(fs::metadata(&git_abs).unwrap().len(), 0);
        assert_eq!(fs::read(&git_peer).unwrap(), b"abc");
        view_a.release_handle(10, 1000, git_fh).unwrap();

        // 5. Pure passthrough `ViewSessionCore::new` `O_RDONLY | O_TRUNC`.
        let pt_dir = tempfile::TempDir::new().unwrap();
        fs::write(pt_dir.path().join("pt.txt"), b"abc").unwrap();
        let mut pt = ViewSessionCore::new(pt_dir.path().to_path_buf());
        let pt_attr = pt.lookup_op(ROOT_INODE_ID, OsStr::new("pt.txt")).unwrap();
        let (pt_fh, _) = pt
            .open_existing(
                10,
                1000,
                pt_attr.ino,
                open_flags::O_RDONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        assert_eq!(pt.read_handle(pt_fh, 0, 16).unwrap(), b"");
        assert_eq!(pt.write_handle(10, pt_fh, 0, b"x"), Err(errno::EBADF));
        assert_eq!(fs::metadata(pt_dir.path().join("pt.txt")).unwrap().len(), 0);
        pt.release_handle(10, 1000, pt_fh).unwrap();

        drop(view_a);
        drop(view_b);
        shared.shutdown();

        // Verify OpKind::Truncate event recorded for `doc.txt` with caller attribution.
        let db = crate::wal_meta::MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&crate::version::HistoryFilter {
                path: Some(RelPath::new("doc.txt").unwrap()),
                ..Default::default()
            })
            .unwrap();
        let trunc_ev = events
            .iter()
            .find(|e| e.op == OpKind::Truncate)
            .unwrap_or_else(|| panic!("expected OpKind::Truncate for doc.txt: {events:?}"));
        assert_eq!(trunc_ev.before_state.size, 3);
        assert_eq!(trunc_ev.after_state.size, 0);
        assert_eq!(
            trunc_ev.after_state.content_hash,
            Some(ContentHash::of(b""))
        );
        assert_eq!(trunc_ev.session_id.as_str(), "v-a");
    }

    #[cfg(unix)]
    #[test]
    fn setattr_ftruncate_on_readonly_bypassed_and_passthrough_handles_returns_ebadf_preserving_hardlink()
     {
        use std::os::unix::fs::MetadataExt;

        let tmp = tempfile::TempDir::new().unwrap();
        let lower_dir = tmp.path().join("lower");
        let state_dir = tmp.path().join("state");
        let peer_dir = tmp.path().join("peers");
        fs::create_dir_all(lower_dir.join("target")).unwrap();
        fs::create_dir_all(lower_dir.join(".git")).unwrap();
        fs::create_dir_all(&peer_dir).unwrap();

        fs::write(lower_dir.join(".epochfsignore"), "target/\n").unwrap();
        let byp_shared = lower_dir.join("target/shared.bin");
        let byp_peer = peer_dir.join("byp.peer");
        let byp_single = lower_dir.join("target/single.bin");
        fs::write(&byp_shared, b"keep-byp").unwrap();
        fs::hard_link(&byp_shared, &byp_peer).unwrap();
        fs::write(&byp_single, b"keep-byp-1").unwrap();

        let git_shared = lower_dir.join(".git/shared.txt");
        let git_peer = peer_dir.join("git.peer");
        let git_single = lower_dir.join(".git/single.txt");
        fs::write(&git_shared, b"keep-git").unwrap();
        fs::hard_link(&git_shared, &git_peer).unwrap();
        fs::write(&git_single, b"keep-git-1").unwrap();

        let branch = BranchId::new("main");
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let router = crate::coalesce::PathRouter::load(&lower_dir).unwrap();
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
            .unwrap();

        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: branch,
                coalesce_window: Duration::from_millis(200),
            },
            Arc::new(PerViewProbe),
        )
        .unwrap();

        let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "v-ro");

        // 1. Intercepted Bypassed (nlink == 2 and nlink == 1): ftruncate via O_RDONLY fh must
        //    return EBADF without breaking the hardlink or truncating, while fchmod still works.
        let target_dir = view.lookup_op(ROOT_INODE_ID, OsStr::new("target")).unwrap();
        let byp_attr = view
            .lookup_op(target_dir.ino, OsStr::new("shared.bin"))
            .unwrap();
        let (byp_fh, _) = view
            .open_existing(10, 1000, byp_attr.ino, open_flags::O_RDONLY)
            .unwrap();
        let orig_byp_ino = fs::metadata(&byp_shared).unwrap().ino();
        assert_eq!(fs::metadata(&byp_shared).unwrap().nlink(), 2);
        assert_eq!(
            view.setattr_op(
                10,
                1000,
                byp_attr.ino,
                SetattrSpec {
                    size: Some(0),
                    fh: Some(byp_fh),
                    ..Default::default()
                },
            ),
            Err(errno::EBADF),
            "ftruncate on nlink==2 O_RDONLY Bypassed fd must fail with EBADF"
        );
        assert_eq!(fs::metadata(&byp_shared).unwrap().ino(), orig_byp_ino);
        assert_eq!(fs::metadata(&byp_shared).unwrap().nlink(), 2);
        assert_eq!(fs::read(&byp_shared).unwrap(), b"keep-byp");
        // Control: fchmod on the same O_RDONLY Bypassed fd still succeeds.
        view.setattr_op(
            10,
            1000,
            byp_attr.ino,
            SetattrSpec {
                mode: Some(0o640),
                fh: Some(byp_fh),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(fs::metadata(&byp_shared).unwrap().mode() & 0o777, 0o640);
        view.release_handle(10, 1000, byp_fh).unwrap();

        let byp_s_attr = view
            .lookup_op(target_dir.ino, OsStr::new("single.bin"))
            .unwrap();
        let (byp_s_fh, _) = view
            .open_existing(10, 1000, byp_s_attr.ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(
            view.setattr_op(
                10,
                1000,
                byp_s_attr.ino,
                SetattrSpec {
                    size: Some(0),
                    fh: Some(byp_s_fh),
                    ..Default::default()
                },
            ),
            Err(errno::EBADF),
            "ftruncate on nlink==1 O_RDONLY Bypassed fd must fail with EBADF (not EINVAL)"
        );
        assert_eq!(fs::read(&byp_single).unwrap(), b"keep-byp-1");
        view.release_handle(10, 1000, byp_s_fh).unwrap();

        // 2. Intercepted GitProtected (HandleKind::Passthrough, nlink == 2 and nlink == 1).
        let git_dir = view.lookup_op(ROOT_INODE_ID, OsStr::new(".git")).unwrap();
        let git_attr = view
            .lookup_op(git_dir.ino, OsStr::new("shared.txt"))
            .unwrap();
        let (git_fh, _) = view
            .open_existing(10, 1000, git_attr.ino, open_flags::O_RDONLY)
            .unwrap();
        let orig_git_ino = fs::metadata(&git_shared).unwrap().ino();
        assert_eq!(fs::metadata(&git_shared).unwrap().nlink(), 2);
        assert_eq!(
            view.setattr_op(
                10,
                1000,
                git_attr.ino,
                SetattrSpec {
                    size: Some(0),
                    fh: Some(git_fh),
                    ..Default::default()
                },
            ),
            Err(errno::EBADF),
            "ftruncate on nlink==2 O_RDONLY GitProtected/Passthrough fd must fail with EBADF"
        );
        assert_eq!(fs::metadata(&git_shared).unwrap().ino(), orig_git_ino);
        assert_eq!(fs::metadata(&git_shared).unwrap().nlink(), 2);
        assert_eq!(fs::read(&git_shared).unwrap(), b"keep-git");
        // Control: fchmod on the same O_RDONLY GitProtected/Passthrough fd still succeeds.
        view.setattr_op(
            10,
            1000,
            git_attr.ino,
            SetattrSpec {
                mode: Some(0o640),
                fh: Some(git_fh),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(fs::metadata(&git_shared).unwrap().mode() & 0o777, 0o640);
        view.release_handle(10, 1000, git_fh).unwrap();

        let git_s_attr = view
            .lookup_op(git_dir.ino, OsStr::new("single.txt"))
            .unwrap();
        let (git_s_fh, _) = view
            .open_existing(10, 1000, git_s_attr.ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(
            view.setattr_op(
                10,
                1000,
                git_s_attr.ino,
                SetattrSpec {
                    size: Some(0),
                    fh: Some(git_s_fh),
                    ..Default::default()
                },
            ),
            Err(errno::EBADF),
            "ftruncate on nlink==1 O_RDONLY GitProtected/Passthrough fd must fail with EBADF"
        );
        assert_eq!(fs::read(&git_single).unwrap(), b"keep-git-1");
        view.release_handle(10, 1000, git_s_fh).unwrap();

        drop(view);
        shared.shutdown();

        // 3. Pure Passthrough ViewSessionCore::new (nlink == 2 and nlink == 1).
        let pt_dir = tempfile::TempDir::new().unwrap();
        let pt_shared = pt_dir.path().join("shared.txt");
        let pt_peer = peer_dir.join("pt.peer");
        let pt_single = pt_dir.path().join("single.txt");
        fs::write(&pt_shared, b"keep-pt").unwrap();
        fs::hard_link(&pt_shared, &pt_peer).unwrap();
        fs::write(&pt_single, b"keep-pt-1").unwrap();

        let mut pt = ViewSessionCore::new(pt_dir.path().to_path_buf());
        let pt_attr = pt
            .lookup_op(ROOT_INODE_ID, OsStr::new("shared.txt"))
            .unwrap();
        let (pt_fh, _) = pt
            .open_existing(10, 1000, pt_attr.ino, open_flags::O_RDONLY)
            .unwrap();
        let orig_pt_ino = fs::metadata(&pt_shared).unwrap().ino();
        assert_eq!(fs::metadata(&pt_shared).unwrap().nlink(), 2);
        assert_eq!(
            pt.setattr_op(
                10,
                1000,
                pt_attr.ino,
                SetattrSpec {
                    size: Some(0),
                    fh: Some(pt_fh),
                    ..Default::default()
                },
            ),
            Err(errno::EBADF),
            "ftruncate on nlink==2 O_RDONLY pure Passthrough fd must fail with EBADF"
        );
        assert_eq!(fs::metadata(&pt_shared).unwrap().ino(), orig_pt_ino);
        assert_eq!(fs::metadata(&pt_shared).unwrap().nlink(), 2);
        assert_eq!(fs::read(&pt_shared).unwrap(), b"keep-pt");
        // Control: fchmod still succeeds.
        pt.setattr_op(
            10,
            1000,
            pt_attr.ino,
            SetattrSpec {
                mode: Some(0o640),
                fh: Some(pt_fh),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(fs::metadata(&pt_shared).unwrap().mode() & 0o777, 0o640);
        pt.release_handle(10, 1000, pt_fh).unwrap();

        let pt_s_attr = pt
            .lookup_op(ROOT_INODE_ID, OsStr::new("single.txt"))
            .unwrap();
        let (pt_s_fh, _) = pt
            .open_existing(10, 1000, pt_s_attr.ino, open_flags::O_RDONLY)
            .unwrap();
        assert_eq!(
            pt.setattr_op(
                10,
                1000,
                pt_s_attr.ino,
                SetattrSpec {
                    size: Some(0),
                    fh: Some(pt_s_fh),
                    ..Default::default()
                },
            ),
            Err(errno::EBADF),
            "ftruncate on nlink==1 O_RDONLY pure Passthrough fd must fail with EBADF"
        );
        assert_eq!(fs::read(&pt_single).unwrap(), b"keep-pt-1");
        pt.release_handle(10, 1000, pt_s_fh).unwrap();
    }
}
