//! Platform-independent intercepted VFS operations implemented on [`ViewSessionCore`] (§4.2, §5.3).

use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::coalesce::{DraftEvent, PathRoute};
use crate::concurrency::{
    LockKey, MultiLockGuard, TombstoneRecord, format_conflict_sidecar_rel,
    materialize_conflict_sidecar,
};
use crate::git_bridge::{
    classify_relevant_git_removal, classify_relevant_git_rename, is_relevant_git_file,
};
use crate::model::{
    ActorId, BranchId, ConcurrencyEventMeta, ConflictEventMeta, ConflictMode, ConflictStatus,
    ContentHash, EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind, RelPath, Seq,
    SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use crate::platform::{AttributedIdentity, BackingIo};
use crate::runtime::{ROOT_INODE_ID, SharedInodeTable};
use crate::staging::{PendingFileTime, STAGE_COPY_BUF, file_read_at, is_internal_promote_name};
use crate::wal_meta::Journal;

use super::backing::{
    LocalBackingIo, VfsAttr, VfsEntryKind, VfsErrno, apply_fd_utimens, apply_handle_setattr,
    apply_path_setattr, apply_path_utimens, capture_state_from_path, capture_tracked_state,
    check_chown_noop, create_exclusive_with_mode, create_lower_dir_with_mode, epoch_err_errno,
    errno, execute_lower_rename, io_errno, map_vfs_entry_kind, metadata_to_vfs_attr,
    metadata_uid_gid, open_flags, open_or_create_untracked, open_with_raw_flags, read_up_to_at,
    remove_lower_entry, validate_rename_flags, write_all_at,
};
use super::handles::{
    DirEntryInfo, HandleKind, OpenHandle, SetattrSpec, SetattrTarget, TrackedOpenMode,
    ViewSessionCore, clear_writable_dirty_flags, ensure_writable_staged, path_to_relpath,
    promote_staged_and_refresh_lower, record_writer_pid,
};
use super::{SharedInterceptRuntime, ViewInterceptContext, now_timestamp_ms, now_timestamp_ns};

#[cfg(unix)]
const EAGAIN_ERRNO: VfsErrno = libc::EAGAIN;
#[cfg(not(unix))]
const EAGAIN_ERRNO: VfsErrno = 11;

fn hash_staged_file(st: &crate::staging::StagedFile) -> io::Result<(ContentHash, u64)> {
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; STAGE_COPY_BUF];
    let mut offset = 0u64;
    loop {
        match file_read_at(st.file(), &mut buf, offset) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok((
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
        offset,
    ))
}

fn capture_runtime_tracked_state(
    abs: &Path,
    rel_path: &RelPath,
    shared: &SharedInterceptRuntime,
) -> io::Result<FileState> {
    capture_tracked_state(
        abs,
        rel_path,
        &shared.cas,
        &shared.engine,
        &shared.branch_id,
    )
}

fn record_readset_in_journal(
    ctx: &ViewInterceptContext,
    journal: &mut Journal,
    session_id: &SessionId,
    rel_path: &RelPath,
    hash: ContentHash,
    seq: Seq,
) -> crate::model::Result<()> {
    if !ctx.shared.concurrency.is_readset_recorded(
        session_id,
        &ctx.shared.branch_id,
        rel_path,
        hash,
    ) {
        journal.db().upsert_readset_entry(
            session_id,
            &ctx.shared.branch_id,
            rel_path,
            &hash,
            seq,
            now_timestamp_ns(),
        )?;
        ctx.shared.concurrency.mark_readset_recorded(
            session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
        );
    }
    Ok(())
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

enum TrackedCreateLock<'a> {
    Acquired(MultiLockGuard<'a>),
    Retry,
}

fn push_path_and_ancestors(keys: &mut Vec<LockKey>, rel_path: &RelPath) {
    keys.push(LockKey::Path(rel_path.clone()));
    let s = rel_path.as_str();
    for (idx, ch) in s.char_indices() {
        if ch == '/'
            && let Ok(ancestor) = RelPath::new(&s[..idx])
        {
            keys.push(LockKey::Path(ancestor));
        }
    }
}

fn path_and_inode_lock_keys(rel_path: &RelPath, ino: u64) -> Vec<LockKey> {
    let mut keys = vec![LockKey::Inode(ino)];
    push_path_and_ancestors(&mut keys, rel_path);
    keys
}

fn collect_create_lock_keys(parent: u64, rel_path: &RelPath) -> Vec<LockKey> {
    path_and_inode_lock_keys(rel_path, parent)
}

#[allow(clippy::too_many_arguments)]
fn promote_non_tracked_staged(
    staging: &crate::staging::StagingManager,
    fh: u64,
    abs: &Path,
    fsync_requested: bool,
    lower_file: &mut Option<File>,
    staged: &mut Option<crate::staging::StagedFile>,
    append_mode: bool,
    pending_mode: u32,
    pending_atime: &mut PendingFileTime,
    pending_mtime: &mut PendingFileTime,
    dirty: &mut bool,
    dirty_flag: &AtomicBool,
    is_new_file: &mut bool,
    create_count_pending: &mut bool,
    had_trunc: &mut bool,
    write_ops: &mut u32,
) -> std::result::Result<(), VfsErrno> {
    let st = ensure_writable_staged(
        staging,
        fh,
        lower_file.as_ref(),
        staged,
        append_mode,
        pending_mode,
        *pending_atime,
        *pending_mtime,
        false,
    )
    .map_err(|e| io_errno(&e))?;
    st.set_mode(pending_mode);
    promote_staged_and_refresh_lower(
        st,
        staging,
        abs,
        fsync_requested,
        pending_atime,
        pending_mtime,
        lower_file,
    )?;
    clear_writable_dirty_flags(
        dirty,
        dirty_flag,
        is_new_file,
        create_count_pending,
        had_trunc,
        write_ops,
    );
    Ok(())
}

impl ViewSessionCore {
    fn acquire_tracked_create_lock<'a>(
        &self,
        shared: &'a SharedInterceptRuntime,
        parent: u64,
        name: &OsStr,
        rel: &Path,
        rel_path: &RelPath,
    ) -> std::result::Result<TrackedCreateLock<'a>, VfsErrno> {
        let lock = shared
            .concurrency
            .acquire(collect_create_lock_keys(parent, rel_path));
        let Some(live_parent_rel) = self.inodes.get_live_rel(parent) else {
            return Err(errno::ENOENT);
        };
        let current_rel = live_parent_rel.join(name);
        if current_rel != rel {
            return Ok(TrackedCreateLock::Retry);
        }
        let (current_rel_path, current_route) = self.route_for(&current_rel)?;
        if !matches!(current_route, PathRoute::Tracked) || current_rel_path != *rel_path {
            return Ok(TrackedCreateLock::Retry);
        }
        shared.flush_path_or_prefix_errno(rel_path)?;
        Ok(TrackedCreateLock::Acquired(lock))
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
                audit_reason,
                concurrency,
                ..EventMeta::default()
            },
        };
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
                            mode: crate::staging::metadata_mode(meta),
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
        let fh = self.alloc_fh();
        self.insert_handle(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file },
            },
        );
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
        let ino = self.inodes.get_or_alloc(rel);
        self.bump_nlookup(ino);
        let fh = self.alloc_fh();
        self.insert_handle(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file },
            },
        );
        Ok((metadata_to_vfs_attr(ino, &meta), fh, did_create))
    }

    fn open_existing_tracked_ino(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        abs: &Path,
        rel_path: &RelPath,
        flags: i32,
    ) -> std::result::Result<OpenTrackedOutcome, VfsErrno> {
        let acc = flags & open_flags::O_ACCMODE;
        if acc == open_flags::O_RDONLY {
            let (file, committed_state, open_identity, active_cross_writers) = {
                let ctx = self.intercept.as_ref().expect("intercept checked");
                let _conc_lock = ctx
                    .shared
                    .concurrency
                    .acquire(path_and_inode_lock_keys(rel_path, ino));
                let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                    return Err(errno::ENOENT);
                };
                if live_rel != Path::new(rel_path.as_str()) {
                    return Ok(OpenTrackedOutcome::RelChanged);
                }
                ctx.on_external_access(rel_path, caller_pid, caller_uid)?;
                let committed_state = capture_runtime_tracked_state(abs, rel_path, &ctx.shared)
                    .map_err(|e| io_errno(&e))?;
                let file =
                    open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW)
                        .map_err(|e| io_errno(&e))?;
                let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                let active_cross_writers = ctx.shared.active_handles.active_cross_writers(
                    ino,
                    rel_path,
                    &open_identity.session_id,
                    &ctx.shared.inodes,
                );
                (file, committed_state, open_identity, active_cross_writers)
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
                        recorded_read: AtomicBool::new(false),
                    },
                },
            );
            Ok(OpenTrackedOutcome::Opened(
                fh,
                open_flags::VFS_FOPEN_DIRECT_IO,
            ))
        } else {
            let shared = Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
            let _conc_lock = shared
                .concurrency
                .acquire(path_and_inode_lock_keys(rel_path, ino));
            let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                return Err(errno::ENOENT);
            };
            if live_rel != Path::new(rel_path.as_str()) {
                return Ok(OpenTrackedOutcome::RelChanged);
            }
            let (before_state, open_identity) = {
                let ctx = self.intercept.as_ref().expect("intercept checked");
                let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                ctx.on_external_access_with_identity(rel_path, &open_identity)?;
                let before_state = capture_runtime_tracked_state(abs, rel_path, &ctx.shared)
                    .map_err(|e| io_errno(&e))?;
                (before_state, open_identity)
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
        let mode = before_state.mode;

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
                            && let Ok(cas_f) = shared.cas.open_object(&hash)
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
        let base_hash = before_state.content_hash;
        let base_exists = before_state.exists;
        let base_mode = before_state.exists.then_some(before_state.mode);
        let base_size = before_state.exists.then_some(before_state.size);

        self.insert_handle(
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
                    unlinked: false,
                    wrote_after_unlink: false,
                    owner_pid,
                    writer_pids: Vec::new(),
                    open_identity,
                },
            },
        );
        let reply_flags = if acc == open_flags::O_RDWR {
            0
        } else {
            open_flags::VFS_FOPEN_DIRECT_IO
        };
        Ok((fh, reply_flags))
    }

    /// Seals buffered staged/bypassed writes on `fh` to CAS, `lower_dir`, and the write coalescer.
    pub fn seal_handle_caller(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        self.seal_handle_caller_inner(caller_pid, caller_uid, fh, fsync_requested, false)
    }

    fn seal_handle_caller_inner(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
        is_release: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.seal_handle_caller_inner_with_lock(
            caller_pid,
            caller_uid,
            fh,
            fsync_requested,
            is_release,
            true,
        )
    }

    fn seal_handle_caller_inner_with_lock(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
        is_release: bool,
        acquire_conc_lock: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let Some(ctx) = self.intercept.as_ref() else {
            return if self.handles.contains_key(&fh) {
                Ok(())
            } else {
                Err(errno::EBADF)
            };
        };
        let shared = &ctx.shared;
        let Some(handle) = self.handles.get_mut(&fh) else {
            return Err(errno::EBADF);
        };
        let ino = handle.ino;

        enum SealAction {
            None,
            SyncLowerAndFlushTracked(RelPath),
            BypassSeal {
                matched_rule: String,
                group_prefix: RelPath,
                open_identity: AttributedIdentity,
            },
            GitObserve {
                open_identity: AttributedIdentity,
            },
            CommitImmediate(Box<WorkspaceEvent>),
        }

        let action = 'seal_retry: {
            for _attempt in 0..MAX_CREATE_RETRIES {
                let rel_opt = self.inodes.get_live_rel(ino);
                let fallback_rel_opt = self.inodes.get_rel(ino);
                let ino_is_live = self.inodes.is_live(ino);

                let resolved = match &mut handle.kind {
                    HandleKind::Passthrough { file } => {
                        if fsync_requested {
                            file.sync_all().map_err(|e| io_errno(&e))?;
                        }
                        if let Some(open_identity) = shared.take_dirty_git_passthrough(fh) {
                            SealAction::GitObserve { open_identity }
                        } else {
                            SealAction::None
                        }
                    }
                    HandleKind::TrackedReadOnly { file, .. } => {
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
                        dirty_flag,
                        detached,
                        unlinked_flag,
                        write_ops,
                        before_state,
                        opened_rel_path,
                        base_hash,
                        base_exists,
                        base_mode,
                        base_size,
                        conflict_rejected,
                        pending_mode,
                        pending_atime,
                        pending_mtime,
                        unlinked,
                        wrote_after_unlink,
                        open_identity,
                        ..
                    } => {
                        if detached.load(Ordering::Acquire) {
                            return Err(errno::ESTALE);
                        }
                        if *conflict_rejected {
                            if is_release {
                                clear_writable_dirty_flags(
                                    dirty,
                                    dirty_flag,
                                    is_new_file,
                                    create_count_pending,
                                    had_trunc,
                                    write_ops,
                                );
                                *wrote_after_unlink = false;
                                *pending_atime = PendingFileTime::Omit;
                                *pending_mtime = PendingFileTime::Omit;
                                SealAction::None
                            } else {
                                return Err(EAGAIN_ERRNO);
                            }
                        } else if *unlinked || unlinked_flag.load(Ordering::Acquire) || !ino_is_live
                        {
                            *unlinked = true;
                            unlinked_flag.store(true, Ordering::Release);
                            if !is_release {
                                // CONC-3: `flush_handle` on unlinked handles leaves `dirty`/`staged`
                                // intact when writes occurred after unlink, for `release_handle` to archive.
                                if *wrote_after_unlink {
                                    return Ok(());
                                }
                                clear_writable_dirty_flags(
                                    dirty,
                                    dirty_flag,
                                    is_new_file,
                                    create_count_pending,
                                    had_trunc,
                                    write_ops,
                                );
                                *pending_atime = PendingFileTime::Omit;
                                *pending_mtime = PendingFileTime::Omit;
                                SealAction::None
                            } else if *wrote_after_unlink
                                && (*dirty || *had_trunc || *is_new_file || staged.is_some())
                            {
                                if shared.engine.has_error() {
                                    return Err(errno::EIO);
                                }
                                let st = ensure_writable_staged(
                                    &shared.staging,
                                    fh,
                                    lower_file.as_ref(),
                                    staged,
                                    *append_mode,
                                    *pending_mode,
                                    *pending_atime,
                                    *pending_mtime,
                                    false,
                                )
                                .map_err(|e| io_errno(&e))?;
                                st.set_mode(*pending_mode);
                                let outcome =
                                    st.store_in_cas(&shared.cas).map_err(|_| errno::EIO)?;
                                let orphan_rel = fallback_rel_opt
                                    .as_deref()
                                    .and_then(|p| path_to_relpath(p).ok())
                                    .filter(|rp| !rp.is_root())
                                    .unwrap_or_else(|| opened_rel_path.clone());
                                let after_state = FileState {
                                    exists: false,
                                    kind: Some(FileKind::File),
                                    size: outcome.size,
                                    mode: st.mode(),
                                    content_hash: Some(outcome.hash),
                                };
                                let coalesced_count = (*write_ops).max(1);
                                let prev_before =
                                    std::mem::replace(before_state, after_state.clone());
                                clear_writable_dirty_flags(
                                    dirty,
                                    dirty_flag,
                                    is_new_file,
                                    create_count_pending,
                                    had_trunc,
                                    write_ops,
                                );
                                *wrote_after_unlink = false;
                                *pending_atime = PendingFileTime::Omit;
                                *pending_mtime = PendingFileTime::Omit;
                                let ident = ctx.resolve_with_handle(
                                    caller_pid,
                                    caller_uid,
                                    Some(open_identity),
                                );
                                let ev = DraftEvent {
                                    timestamp_ns: now_timestamp_ns(),
                                    actor_id: ident.actor_id,
                                    session_id: ident.session_id,
                                    tool: ident.tool,
                                    trust_level: ident.trust_level,
                                    evidence: ident.evidence,
                                    op: OpKind::Write,
                                    branch_id: shared.branch_id.clone(),
                                    rel_path: orphan_rel,
                                    dst_path: None,
                                    inode_id: InodeId(ino),
                                    before_state: prev_before,
                                    after_state,
                                    meta: EventMeta {
                                        coalesced_count,
                                        audit_reason: Some(
                                            "OrphanedWriteAfterUnlink:PathTombstone".to_string(),
                                        ),
                                        concurrency: Some(ConcurrencyEventMeta {
                                            path_tombstone: true,
                                            orphaned_write_after_unlink: true,
                                            ..Default::default()
                                        }),
                                        ..EventMeta::default()
                                    },
                                }
                                .into_workspace_event();
                                SealAction::CommitImmediate(Box::new(ev))
                            } else {
                                clear_writable_dirty_flags(
                                    dirty,
                                    dirty_flag,
                                    is_new_file,
                                    create_count_pending,
                                    had_trunc,
                                    write_ops,
                                );
                                *wrote_after_unlink = false;
                                *pending_atime = PendingFileTime::Omit;
                                *pending_mtime = PendingFileTime::Omit;
                                SealAction::None
                            }
                        } else if !*dirty && !*is_new_file {
                            if fsync_requested
                                && let Some(rel) = rel_opt
                                && let Ok(rel_path) = path_to_relpath(&rel)
                                && matches!(shared.route(&rel_path), PathRoute::Tracked)
                            {
                                SealAction::SyncLowerAndFlushTracked(rel_path)
                            } else {
                                SealAction::None
                            }
                        } else {
                            if shared.engine.has_error() {
                                return Err(errno::EIO);
                            }
                            let Some(rel) = rel_opt else {
                                return Err(errno::ENOENT);
                            };
                            let rel_path = path_to_relpath(&rel)?;
                            let route = shared.route(&rel_path);
                            let abs = self.lower_dir.join(&rel);

                            match route {
                                PathRoute::Tracked => {
                                    let _conc_lock = if acquire_conc_lock {
                                        let mut lock_keys =
                                            path_and_inode_lock_keys(&rel_path, ino);
                                        if !opened_rel_path.is_root()
                                            && *opened_rel_path != rel_path
                                        {
                                            lock_keys.push(LockKey::Path(opened_rel_path.clone()));
                                        }
                                        let lock = shared.concurrency.acquire(lock_keys);
                                        match self.inodes.get_live_rel(ino) {
                                            Some(live_rel) if live_rel == rel => Some(lock),
                                            _ => {
                                                drop(lock);
                                                std::thread::yield_now();
                                                continue;
                                            }
                                        }
                                    } else {
                                        None
                                    };

                                    let ident = ctx.resolve_with_handle(
                                        caller_pid,
                                        caller_uid,
                                        Some(open_identity),
                                    );
                                    ctx.on_external_access_with_identity(&rel_path, &ident)?;
                                    let prev_state =
                                        capture_runtime_tracked_state(&abs, &rel_path, shared)
                                            .map_err(|e| io_errno(&e))?;

                                    let st = ensure_writable_staged(
                                        &shared.staging,
                                        fh,
                                        lower_file.as_ref(),
                                        staged,
                                        *append_mode,
                                        *pending_mode,
                                        *pending_atime,
                                        *pending_mtime,
                                        false,
                                    )
                                    .map_err(|e| io_errno(&e))?;
                                    st.set_mode(*pending_mode);

                                    let (curr_hash, _) =
                                        hash_staged_file(st).map_err(|e| io_errno(&e))?;
                                    let state_diverged = prev_state.exists != *base_exists
                                        || prev_state.content_hash != *base_hash;

                                    let mut conflict_status = ConflictStatus::None;
                                    let mut conflict_meta = None;
                                    let mut conflict_reason = None;

                                    if state_diverged {
                                        shared.flush_path_or_prefix_errno(&rel_path)?;
                                        let last_writer = shared
                                            .engine
                                            .with_journal_mut(false, |j| {
                                                j.db().last_writer_for_path(
                                                    &shared.branch_id,
                                                    &rel_path,
                                                )
                                            })
                                            .map_err(|_| errno::EIO)?;
                                        let is_cross_session = last_writer.as_ref().is_none_or(
                                            |(prev_actor, prev_sess, _)| {
                                                (prev_actor, prev_sess)
                                                    != (&ident.actor_id, &ident.session_id)
                                            },
                                        );
                                        if is_cross_session
                                            && (!prev_state.exists
                                                || prev_state.content_hash != Some(curr_hash))
                                        {
                                            match shared.concurrency.conflict_mode() {
                                                ConflictMode::Reject => {
                                                    *conflict_rejected = true;
                                                    return Err(EAGAIN_ERRNO);
                                                }
                                                ConflictMode::Sidecar => {
                                                    let (prev_actor, prev_session) =
                                                        match last_writer {
                                                            Some((a, s, _)) => (a, s),
                                                            None => (
                                                                ActorId::new("user:local"),
                                                                SessionId::new("unknown"),
                                                            ),
                                                        };
                                                    let sidecar_rel = if prev_state.exists {
                                                        let sc = format_conflict_sidecar_rel(
                                                            &self.lower_dir,
                                                            &rel_path,
                                                            &prev_session,
                                                            now_timestamp_ms(),
                                                        )
                                                        .map_err(|e| epoch_err_errno(&e))?;
                                                        materialize_conflict_sidecar(
                                                            &self.lower_dir,
                                                            &rel_path,
                                                            &sc,
                                                            &shared.cas,
                                                            &prev_state,
                                                        )
                                                        .map_err(|e| epoch_err_errno(&e))?;
                                                        Some(sc)
                                                    } else {
                                                        None
                                                    };
                                                    let base_opt = if *base_exists {
                                                        *base_hash
                                                    } else {
                                                        None
                                                    };
                                                    conflict_status =
                                                        ConflictStatus::WriteWriteConflict {
                                                            base: base_opt,
                                                            prev: prev_state.content_hash,
                                                            curr: Some(curr_hash),
                                                        };
                                                    conflict_reason = Some(match &sidecar_rel {
                                                        Some(sc) => format!(
                                                            "write-write conflict on {} (sidecar={})",
                                                            rel_path, sc
                                                        ),
                                                        None => {
                                                            format!(
                                                                "write-write conflict on {}",
                                                                rel_path
                                                            )
                                                        }
                                                    });
                                                    conflict_meta = Some(ConflictEventMeta {
                                                        conflict_id: None,
                                                        mode: ConflictMode::Sidecar,
                                                        base_hash: base_opt,
                                                        prev_hash: prev_state.content_hash,
                                                        curr_hash: Some(curr_hash),
                                                        base_mode: *base_mode,
                                                        base_size: *base_size,
                                                        prev_mode: prev_state
                                                            .exists
                                                            .then_some(prev_state.mode),
                                                        prev_size: prev_state
                                                            .exists
                                                            .then_some(prev_state.size),
                                                        curr_mode: Some(st.mode()),
                                                        curr_size: Some(st.len()),
                                                        prev_actor: Some(prev_actor),
                                                        prev_session: Some(prev_session),
                                                        sidecar_path: sidecar_rel,
                                                    });
                                                }
                                            }
                                        }
                                    }

                                    let outcome =
                                        st.store_in_cas(&shared.cas).map_err(|_| errno::EIO)?;
                                    promote_staged_and_refresh_lower(
                                        st,
                                        &shared.staging,
                                        &abs,
                                        fsync_requested,
                                        pending_atime,
                                        pending_mtime,
                                        lower_file,
                                    )?;

                                    let after_state = FileState {
                                        exists: true,
                                        kind: Some(FileKind::File),
                                        size: outcome.size,
                                        mode: st.mode(),
                                        content_hash: Some(outcome.hash),
                                    };
                                    let op = if *is_new_file && !prev_state.exists {
                                        OpKind::Create
                                    } else if *had_trunc && *write_ops == 0 {
                                        OpKind::Truncate
                                    } else {
                                        OpKind::Write
                                    };
                                    let coalesced_count = (*write_ops).max(1);
                                    let absorb_create_unit =
                                        *create_count_pending && conflict_meta.is_none();

                                    let was_moved =
                                        !opened_rel_path.is_root() && *opened_rel_path != rel_path;
                                    let mut concurrency_meta = None;
                                    let mut audit_reason = conflict_reason;
                                    if was_moved {
                                        let moved_tag = format!("InodeMovedTo({rel_path})");
                                        audit_reason = Some(match audit_reason {
                                            Some(existing) => format!("{existing}; {moved_tag}"),
                                            None => moved_tag,
                                        });
                                        concurrency_meta = Some(ConcurrencyEventMeta {
                                            moved_from_path: Some(opened_rel_path.clone()),
                                            moved_to_path: Some(rel_path.clone()),
                                            ..Default::default()
                                        });
                                        *opened_rel_path = rel_path.clone();
                                    }

                                    *before_state = after_state.clone();
                                    *base_hash = after_state.content_hash;
                                    *base_exists = true;
                                    *base_mode = Some(after_state.mode);
                                    *base_size = Some(after_state.size);
                                    *conflict_rejected = false;

                                    clear_writable_dirty_flags(
                                        dirty,
                                        dirty_flag,
                                        is_new_file,
                                        create_count_pending,
                                        had_trunc,
                                        write_ops,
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
                                        before_state: prev_state,
                                        after_state,
                                        meta: EventMeta {
                                            coalesced_count,
                                            conflict_status,
                                            audit_reason,
                                            conflict: conflict_meta,
                                            concurrency: concurrency_meta,
                                            ..EventMeta::default()
                                        },
                                    };

                                    if draft.meta.conflict.is_some() {
                                        shared.flush_path_or_prefix_errno(&rel_path)?;
                                        shared.commit_events_errno(vec![
                                            draft.into_workspace_event(),
                                        ])?;
                                        if rel_path.as_str() == ".epochfsignore" {
                                            shared.reload_router();
                                        }
                                        SealAction::None
                                    } else {
                                        shared.submit_write_with_create_flag_errno(
                                            draft,
                                            absorb_create_unit,
                                        )?;
                                        if fsync_requested {
                                            shared.flush_path_or_prefix_errno(&rel_path)?;
                                        }
                                        if rel_path.as_str() == ".epochfsignore" {
                                            shared.reload_router();
                                        }
                                        SealAction::None
                                    }
                                }
                                PathRoute::Bypassed { .. } | PathRoute::GitProtected => {
                                    promote_non_tracked_staged(
                                        &shared.staging,
                                        fh,
                                        &abs,
                                        fsync_requested,
                                        lower_file,
                                        staged,
                                        *append_mode,
                                        *pending_mode,
                                        pending_atime,
                                        pending_mtime,
                                        dirty,
                                        dirty_flag,
                                        is_new_file,
                                        create_count_pending,
                                        had_trunc,
                                        write_ops,
                                    )?;
                                    if let PathRoute::Bypassed {
                                        matched_rule,
                                        group_prefix,
                                    } = route
                                    {
                                        SealAction::BypassSeal {
                                            matched_rule,
                                            group_prefix,
                                            open_identity: open_identity.clone(),
                                        }
                                    } else {
                                        SealAction::None
                                    }
                                }
                            }
                        }
                    }
                };
                break 'seal_retry resolved;
            }
            return Err(EAGAIN_ERRNO);
        };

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
                Some(&open_identity),
                &matched_rule,
            ),
            SealAction::GitObserve { open_identity } => {
                ctx.observe_git_change(caller_pid, caller_uid, Some(&open_identity), false)
            }
            SealAction::CommitImmediate(ev) => shared.commit_events_errno(vec![*ev]),
        }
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
            let (rel_path, _route) = self.route_for(&rel)?;
            let mut lock_keys = Vec::new();
            if parent != ROOT_INODE_ID {
                lock_keys.push(LockKey::Inode(parent));
            }
            push_path_and_ancestors(&mut lock_keys, &rel_path);
            let _conc_lock = shared.concurrency.acquire(lock_keys);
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
            return Ok(metadata_to_vfs_attr(ino, &meta));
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
        if fh.is_none()
            && let Some(handle) = self.find_open_staged_handle_for_pid(ino, caller_pid)
        {
            self.stat_handle(ino, handle)
        } else {
            self.stat_ino_or_fh(ino, fh)
        }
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let eff_mode = (mode & !umask) & 0o7777;
        let Some(shared) = barrier.as_ref().map(Arc::clone) else {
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
        for _attempt in 0..MAX_CREATE_RETRIES {
            let (rel, abs) = self.resolve_child(parent, name)?;
            let (rel_path, route) = self.route_for(&rel)?;
            let _conc_lock = if matches!(route, PathRoute::Tracked) {
                match self.acquire_tracked_create_lock(&shared, parent, name, &rel, &rel_path)? {
                    TrackedCreateLock::Acquired(lock) => Some(lock),
                    TrackedCreateLock::Retry => {
                        std::thread::yield_now();
                        continue;
                    }
                }
            } else {
                None
            };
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
        }
        Err(EAGAIN_ERRNO)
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let Some(shared) = barrier.as_ref().map(Arc::clone) else {
            let (rel, abs) = self.resolve_child(parent, link_name)?;
            LocalBackingIo
                .symlink(target, &abs)
                .map_err(|e| epoch_err_errno(&e))?;
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) => {
                    let _ = fs::remove_file(&abs);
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
        for _attempt in 0..MAX_CREATE_RETRIES {
            let (rel, abs) = self.resolve_child(parent, link_name)?;
            let (rel_path, route) = self.route_for(&rel)?;
            let _conc_lock = if matches!(route, PathRoute::Tracked) {
                match self
                    .acquire_tracked_create_lock(&shared, parent, link_name, &rel, &rel_path)?
                {
                    TrackedCreateLock::Acquired(lock) => Some(lock),
                    TrackedCreateLock::Retry => {
                        std::thread::yield_now();
                        continue;
                    }
                }
            } else {
                None
            };
            shared
                .backing
                .symlink(target, &abs)
                .map_err(|e| epoch_err_errno(&e))?;
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) => {
                    let _ = fs::remove_file(&abs);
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
        }
        Err(EAGAIN_ERRNO)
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let Some(shared) = barrier.as_ref().map(Arc::clone) else {
            let (rel, abs) = self.resolve_child(parent, name)?;
            remove_lower_entry(&abs, is_dir, None)?;
            self.inodes.remove_path(&rel);
            return Ok(());
        };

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
                    lock_keys.push(LockKey::Inode(parent));
                }
                if let Some(ino) = pre_existing_ino {
                    lock_keys.push(LockKey::Inode(ino));
                }
                for (entry_ino, entry_path) in &prefix_entries {
                    lock_keys.push(LockKey::Inode(*entry_ino));
                    if let Ok(rp) = path_to_relpath(entry_path) {
                        lock_keys.push(LockKey::Path(rp));
                    }
                }

                let conc_lock = shared.concurrency.acquire(lock_keys);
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
                self.inodes.remove_path(&rel);
                if let Some(ctx) = self.intercept.as_ref()
                    && let Some(is_rebase_dir_removal) =
                        classify_relevant_git_removal(&rel_path, is_dir)
                {
                    ctx.observe_git_change(caller_pid, caller_uid, None, is_rebase_dir_removal)?;
                }
                Ok(())
            }
            PathRoute::Bypassed {
                matched_rule,
                group_prefix,
            } => {
                remove_lower_entry(&abs, is_dir, Some(shared.backing.as_ref()))?;
                self.inodes.remove_path(&rel);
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
                shared.flush_path_or_prefix_errno(&rel_path)?;
                let before_state = capture_runtime_tracked_state(&abs, &rel_path, &shared)
                    .map_err(|e| io_errno(&e))?;
                let branch_id = shared.branch_id.clone();

                remove_lower_entry(&abs, is_dir, Some(shared.backing.as_ref()))?;

                let removed_ino = self.inodes.remove_path(&rel).unwrap_or(0);
                if !is_dir && removed_ino != 0 {
                    self.mark_unlinked_handles(removed_ino);
                    shared.active_handles.mark_ino_unlinked(removed_ino);
                    let ident = self
                        .intercept
                        .as_ref()
                        .expect("intercept checked")
                        .resolve_caller(caller_pid, caller_uid);
                    shared.concurrency.record_unlink_tombstone(TombstoneRecord {
                        branch_id: branch_id.clone(),
                        rel_path: rel_path.clone(),
                        unlinked_ino: removed_ino,
                        actor_id: ident.actor_id,
                        session_id: ident.session_id,
                        unlinked_at_ns: now_timestamp_ns(),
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
                self.commit_metadata_event(
                    caller_pid,
                    caller_uid,
                    removed_ino,
                    op,
                    branch_id,
                    rel_path.clone(),
                    before_state,
                    FileState::default(),
                    audit_reason,
                    concurrency,
                )?;
                drop(_conc_lock);
                if !is_dir && rel_path.as_str() == ".epochfsignore" {
                    shared.reload_router();
                }
                Ok(())
            }
        }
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let Some(shared) = barrier.as_ref().map(Arc::clone) else {
            let (old_rel, old_abs) = self.resolve_child(parent, name)?;
            let (new_rel, new_abs) = self.resolve_child(newparent, newname)?;
            let exchange = execute_lower_rename(&old_abs, &new_abs, flags, None)?;
            self.inodes.rename(&old_rel, &new_rel, exchange);
            return Ok(());
        };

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
                    lock_keys.push(LockKey::Inode(parent));
                }
                if newparent != ROOT_INODE_ID {
                    lock_keys.push(LockKey::Inode(newparent));
                }
                for (entry_ino, entry_path) in old_prefix.iter().chain(new_prefix.iter()) {
                    lock_keys.push(LockKey::Inode(*entry_ino));
                    if let Ok(rp) = path_to_relpath(entry_path) {
                        lock_keys.push(LockKey::Path(rp));
                    }
                }

                let conc_lock = shared.concurrency.acquire(lock_keys);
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

        let (old_before, new_before) = {
            if matches!(old_route, PathRoute::Tracked) {
                shared.flush_path_or_prefix_errno(&old_rel_path)?;
            }
            if matches!(new_route, PathRoute::Tracked) {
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

        let overwritten = self.inodes.rename(&old_rel, &new_rel, exchange);
        for ino in overwritten {
            self.mark_unlinked_handles(ino);
            shared.active_handles.mark_ino_unlinked(ino);
        }
        if !exchange && matches!(new_route, PathRoute::Tracked) {
            shared
                .concurrency
                .clear_tombstones_for_paths(&shared.branch_id, std::slice::from_ref(&new_rel_path));
        }

        let ts = now_timestamp_ns();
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
            let git_ident = git_rename.map(|_| ident.clone());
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
                ctx.record_bypass_write(group_prefix, caller_pid, caller_uid, None, &matched_rule)?;
            }
            if let (Some(is_rebase_dir_removal), Some(ident)) = (git_rename, git_ident) {
                shared.observe_git_change(ident, is_rebase_dir_removal)?;
            }
        }

        if (old_rel_path.as_str() == ".epochfsignore" || new_rel_path.as_str() == ".epochfsignore")
            && let Some(ctx) = self.intercept.as_ref()
        {
            ctx.shared.reload_router();
        }

        Ok(())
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        self.open_existing_inner(caller_pid, caller_uid, ino, flags)
    }

    fn open_existing_inner(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        flags: i32,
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
                    let fh = self.open_passthrough_handle(ino, &abs, flags)?;
                    if let Some(ctx) = self.intercept.as_ref()
                        && is_relevant_git_file(&rel_path)
                        && ((flags & open_flags::O_ACCMODE) != open_flags::O_RDONLY
                            || (flags & open_flags::O_TRUNC) != 0)
                    {
                        let open_identity = ctx.resolve_caller(caller_pid, caller_uid);
                        ctx.shared.register_git_passthrough(
                            fh,
                            (flags & open_flags::O_TRUNC) != 0,
                            open_identity,
                        );
                    }
                    return Ok((fh, 0));
                }
                PathRoute::Bypassed {
                    matched_rule,
                    group_prefix,
                } => {
                    let file =
                        open_with_raw_flags(&abs, flags, None, 0).map_err(|e| io_errno(&e))?;
                    let dirty = (flags & open_flags::O_TRUNC) != 0;
                    let open_identity = self
                        .intercept
                        .as_ref()
                        .expect("intercept checked")
                        .resolve_caller(caller_pid, caller_uid);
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
                    return Ok((fh, 0));
                }
                PathRoute::Tracked => {
                    match self.open_existing_tracked_ino(
                        caller_pid, caller_uid, ino, &abs, &rel_path, flags,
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let eff_mode = (mode & !umask) & 0o7777;

        let Some(shared) = barrier.as_ref().map(Arc::clone) else {
            let (rel, abs) = self.resolve_child(parent, name)?;
            let (attr, fh, _) = self.create_passthrough_handle(rel, &abs, flags, eff_mode)?;
            return Ok((attr, fh, 0));
        };

        for _attempt in 0..MAX_CREATE_RETRIES {
            let (rel, abs) = self.resolve_child(parent, name)?;
            let (rel_path, route) = self.route_for(&rel)?;
            match route {
                PathRoute::GitProtected => {
                    let (attr, fh, did_create) =
                        self.create_passthrough_handle(rel, &abs, flags, eff_mode)?;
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
                    return Ok((attr, fh, 0));
                }
                PathRoute::Bypassed {
                    matched_rule,
                    group_prefix,
                } => {
                    let (file, meta, did_create) = open_or_create_untracked(&abs, flags, eff_mode)
                        .map_err(|e| io_errno(&e))?;
                    let ino = self.inodes.get_or_alloc(rel);
                    self.bump_nlookup(ino);
                    let open_identity = self
                        .intercept
                        .as_ref()
                        .expect("intercept checked")
                        .resolve_caller(caller_pid, caller_uid);
                    let fh = self.alloc_fh();
                    if (did_create || (flags & open_flags::O_TRUNC) != 0)
                        && let Some(ctx) = self.intercept.as_ref()
                        && let Err(err) = ctx.record_bypass_write(
                            group_prefix.clone(),
                            caller_pid,
                            caller_uid,
                            Some(&open_identity),
                            &matched_rule,
                        )
                    {
                        drop(file);
                        if did_create {
                            let _ = fs::remove_file(&abs);
                            self.rollback_created_lookup(ino);
                        } else {
                            self.undo_lookup(ino);
                        }
                        return Err(err);
                    }
                    self.insert_handle(
                        fh,
                        OpenHandle {
                            ino,
                            kind: HandleKind::Bypassed {
                                file,
                                matched_rule,
                                group_prefix,
                                dirty: false,
                                owner_pid: caller_pid,
                                writer_pids: Vec::new(),
                                open_identity,
                            },
                        },
                    );
                    return Ok((metadata_to_vfs_attr(ino, &meta), fh, 0));
                }
                PathRoute::Tracked => {
                    let create_flags = flags & !open_flags::O_TRUNC;
                    let conc_lock = match self
                        .acquire_tracked_create_lock(&shared, parent, name, &rel, &rel_path)?
                    {
                        TrackedCreateLock::Acquired(lock) => lock,
                        TrackedCreateLock::Retry => {
                            std::thread::yield_now();
                            continue;
                        }
                    };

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
                            let created_mode = crate::staging::metadata_mode(&meta);
                            let (empty_outcome, open_identity) = {
                                let ctx = self.intercept.as_ref().expect("intercept checked");
                                let o = match ctx.shared.cas.put_bytes(b"") {
                                    Ok(o) => o,
                                    Err(_) => {
                                        let _ = fs::remove_file(&abs);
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
                                    let _ = fs::remove_file(&abs);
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
                            {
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
                                        audit_reason,
                                        concurrency,
                                        ..EventMeta::default()
                                    },
                                };
                                if let Err(err) = shared.submit_write_errno(create_draft) {
                                    if let Some(h) = self.remove_handle(fh)
                                        && let HandleKind::TrackedWritable {
                                            staged: Some(st), ..
                                        } = h.kind
                                    {
                                        let _ = fs::remove_file(st.path());
                                    }
                                    let _ = fs::remove_file(&abs);
                                    self.rollback_created_lookup(ino);
                                    return Err(err);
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
                                caller_pid, caller_uid, ino, &abs, &rel_path, flags,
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
    }

    /// Reads up to `size` bytes at `offset` from open handle `fh`.
    pub fn read_handle(
        &self,
        fh: u64,
        offset: i64,
        size: u32,
    ) -> std::result::Result<Vec<u8>, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        let Some(handle) = self.handles.get(&fh) else {
            return Err(errno::EBADF);
        };
        match &handle.kind {
            HandleKind::TrackedWritable { detached, .. } if detached.load(Ordering::Acquire) => {
                Err(errno::ESTALE)
            }
            HandleKind::TrackedWritable {
                staged: Some(st), ..
            } => st.read_at(offset as u64, size).map_err(|e| io_errno(&e)),
            HandleKind::TrackedWritable {
                staged: None,
                lower_file: Some(file),
                dirty_flag,
                had_trunc,
                base_exists,
                base_hash,
                opened_rel_path,
                open_identity,
                ..
            } => {
                let bytes = read_up_to_at(file, offset as u64, size)?;
                // Best-effort ReadSet capture on O_RDWR handles: O_RDWR is not opened with
                // `FOPEN_DIRECT_IO` (reply_flags=0), so the kernel page cache may serve
                // subsequent reads without invoking `read_handle`.
                if !dirty_flag.load(Ordering::Acquire)
                    && !*had_trunc
                    && *base_exists
                    && !opened_rel_path.is_root()
                    && let Some(hash) = *base_hash
                    && let Some(ctx) = self.intercept.as_ref()
                    && !ctx.shared.concurrency.is_readset_recorded(
                        &open_identity.session_id,
                        &ctx.shared.branch_id,
                        opened_rel_path,
                        hash,
                    )
                {
                    ctx.shared
                        .engine
                        .with_journal_mut(false, |journal| {
                            let seq = journal
                                .db()
                                .max_seq_for_branch(&ctx.shared.branch_id)?
                                .unwrap_or(0);
                            record_readset_in_journal(
                                ctx,
                                journal,
                                &open_identity.session_id,
                                opened_rel_path,
                                hash,
                                seq,
                            )
                        })
                        .map_err(|_| errno::EIO)?;
                }
                Ok(bytes)
            }
            HandleKind::Passthrough { file } | HandleKind::Bypassed { file, .. } => {
                read_up_to_at(file, offset as u64, size)
            }
            HandleKind::TrackedReadOnly {
                file,
                rel_path,
                committed_state,
                open_identity,
                active_cross_writers,
                recorded_read,
            } => {
                let bytes = read_up_to_at(file, offset as u64, size)?;
                if !recorded_read.load(Ordering::Acquire)
                    && let Some(ctx) = self.intercept.as_ref()
                    && let Some(hash) = committed_state.content_hash
                {
                    let need_readset = !ctx.shared.concurrency.is_readset_recorded(
                        &open_identity.session_id,
                        &ctx.shared.branch_id,
                        rel_path,
                        hash,
                    );
                    let need_read_ev = !active_cross_writers.is_empty()
                        && !ctx.shared.concurrency.is_concurrent_read_event_emitted(
                            &open_identity.session_id,
                            &ctx.shared.branch_id,
                            rel_path,
                            hash,
                        );
                    if need_readset || need_read_ev {
                        let journal_res = ctx.shared.engine.with_journal_mut(false, |journal| {
                            let emit_read_ev = need_read_ev
                                && !ctx.shared.concurrency.is_concurrent_read_event_emitted(
                                    &open_identity.session_id,
                                    &ctx.shared.branch_id,
                                    rel_path,
                                    hash,
                                );
                            let seq = if emit_read_ev {
                                let ev = DraftEvent {
                                    timestamp_ns: now_timestamp_ns(),
                                    actor_id: open_identity.actor_id.clone(),
                                    session_id: open_identity.session_id.clone(),
                                    tool: open_identity.tool.clone(),
                                    trust_level: open_identity.trust_level,
                                    evidence: open_identity.evidence,
                                    op: OpKind::Read,
                                    branch_id: ctx.shared.branch_id.clone(),
                                    rel_path: rel_path.clone(),
                                    dst_path: None,
                                    inode_id: InodeId(handle.ino),
                                    before_state: committed_state.clone(),
                                    after_state: committed_state.clone(),
                                    meta: EventMeta {
                                        coalesced_count: 1,
                                        audit_reason: Some("concurrent_active_writer".to_string()),
                                        concurrency: Some(ConcurrencyEventMeta {
                                            concurrent_active_writer: true,
                                            active_writers: active_cross_writers.clone(),
                                            ..Default::default()
                                        }),
                                        ..EventMeta::default()
                                    },
                                }
                                .into_workspace_event();
                                let receipt = journal.commit(vec![ev])?;
                                ctx.shared.concurrency.mark_concurrent_read_event_emitted(
                                    &open_identity.session_id,
                                    &ctx.shared.branch_id,
                                    rel_path,
                                    hash,
                                );
                                receipt.seqs[0]
                            } else {
                                journal
                                    .db()
                                    .max_seq_for_branch(&ctx.shared.branch_id)?
                                    .unwrap_or(0)
                            };
                            if need_readset {
                                record_readset_in_journal(
                                    ctx,
                                    journal,
                                    &open_identity.session_id,
                                    rel_path,
                                    hash,
                                    seq,
                                )?;
                            }
                            Ok(())
                        });
                        journal_res.map_err(|_| errno::EIO)?;
                    }
                    recorded_read.store(true, Ordering::Release);
                }
                Ok(bytes)
            }
            HandleKind::TrackedWritable {
                staged: None,
                lower_file: None,
                ..
            } => Err(errno::EBADF),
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
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let Some(handle) = self.handles.get_mut(&fh) else {
            return Err(errno::EBADF);
        };
        let ino_is_live = self.inodes.is_live(handle.ino);
        match &mut handle.kind {
            HandleKind::Passthrough { file } => {
                let written = write_all_at(file, offset as u64, data)?;
                if let Some(ctx) = self.intercept.as_ref() {
                    ctx.shared.mark_git_passthrough_dirty(fh);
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
                Ok(written)
            }
            HandleKind::TrackedReadOnly { .. } => Err(errno::EBADF),
            HandleKind::TrackedWritable {
                lower_file,
                staged,
                append_mode,
                dirty,
                dirty_flag,
                detached,
                unlinked_flag,
                unlinked,
                wrote_after_unlink,
                conflict_rejected,
                write_ops,
                pending_mode,
                pending_atime,
                pending_mtime,
                writer_pids,
                ..
            } => {
                if detached.load(Ordering::Acquire) {
                    return Err(errno::ESTALE);
                }
                if *unlinked || unlinked_flag.load(Ordering::Acquire) || !ino_is_live {
                    *unlinked = true;
                    unlinked_flag.store(true, Ordering::Release);
                    *wrote_after_unlink = true;
                }
                let Some(ctx) = self.intercept.as_ref() else {
                    return Err(errno::EIO);
                };
                let st = ensure_writable_staged(
                    &ctx.shared.staging,
                    fh,
                    lower_file.as_ref(),
                    staged,
                    *append_mode,
                    *pending_mode,
                    *pending_atime,
                    *pending_mtime,
                    false,
                )
                .map_err(|e| io_errno(&e))?;
                let written = st.write_at(offset as u64, data).map_err(|e| io_errno(&e))?;
                record_writer_pid(writer_pids, caller_pid);
                *dirty = true;
                dirty_flag.store(true, Ordering::Release);
                *conflict_rejected = false;
                *write_ops = write_ops.saturating_add(1);
                if written > 0 {
                    *pending_mtime = PendingFileTime::Omit;
                }
                Ok(written as u32)
            }
        }
    }

    /// Flushes `fh` on descriptor `close()` when `caller_pid` is the opener or an active writer.
    pub fn flush_handle(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let Some(handle) = self.handles.get(&fh) else {
            return Err(errno::EBADF);
        };
        if let HandleKind::TrackedWritable { detached, .. } = &handle.kind
            && detached.load(Ordering::Acquire)
        {
            return Err(errno::ESTALE);
        }
        if handle.kind.should_flush(caller_pid) {
            self.seal_handle_caller_inner(caller_pid, caller_uid, fh, false, false)?;
        }
        Ok(())
    }

    /// Seals and removes `fh` when the kernel drops the last open file description.
    pub fn release_handle(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        let is_detached = matches!(
            self.handles.get(&fh).map(|h| &h.kind),
            Some(HandleKind::TrackedWritable { detached, .. }) if detached.load(Ordering::Acquire)
        );
        if is_detached {
            if let Some(mut removed) = self.remove_handle(fh)
                && let HandleKind::TrackedWritable { staged, .. } = &mut removed.kind
                && let Some(st) = staged.take()
            {
                let _ = st.discard();
            }
            return Ok(());
        }
        let seal_res = self.seal_handle_caller_inner(caller_pid, caller_uid, fh, false, true);
        self.remove_handle(fh);
        if let Some(ctx) = self.intercept.as_ref() {
            ctx.shared.unregister_git_passthrough(fh);
        }
        seal_res
    }

    /// Flushes and `fsync`s `fh` (promoting staged bytes + immediately flushing coalescer drafts).
    pub fn fsync_handle(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        datasync: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        if self.intercept.is_some() {
            return self.seal_handle_caller_inner(caller_pid, caller_uid, fh, true, false);
        }
        let Some(handle) = self.handles.get(&fh) else {
            return Err(errno::EBADF);
        };
        let Some(file) = handle.raw_lower_file() else {
            return Err(errno::EBADF);
        };
        if datasync {
            file.sync_data().map_err(|e| io_errno(&e))
        } else {
            file.sync_all().map_err(|e| io_errno(&e))
        }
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
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());

        if self.intercept.is_none() {
            let target = self.resolve_setattr_target(ino, fh)?;
            let meta = match &target {
                SetattrTarget::Handle(file) => {
                    let cur = file.metadata().map_err(|e| io_errno(&e))?;
                    let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                    check_chown_noop(cur_uid, cur_gid, uid, gid)?;
                    apply_handle_setattr(file, mode, size, atime, mtime)?;
                    file.metadata().map_err(|e| io_errno(&e))?
                }
                SetattrTarget::Path(abs) => {
                    let cur = fs::symlink_metadata(abs).map_err(|e| io_errno(&e))?;
                    let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                    check_chown_noop(cur_uid, cur_gid, uid, gid)?;
                    apply_path_setattr(abs, mode, size, atime, mtime, None)?;
                    fs::symlink_metadata(abs).map_err(|e| io_errno(&e))?
                }
            };
            return Ok(metadata_to_vfs_attr(ino, &meta));
        }

        let effective_fh = if fh.is_some() {
            fh
        } else {
            let path_exists = match self.resolve_abs(ino) {
                Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                    Ok(_) => true,
                    Err(e) if io_errno(&e) == errno::ENOENT => false,
                    Err(e) => return Err(io_errno(&e)),
                },
                Err(e) if e == errno::ENOENT => false,
                Err(err) => return Err(err),
            };
            if path_exists {
                None
            } else {
                Some(self.find_open_handle_id(ino).ok_or(errno::ENOENT)?)
            }
        };

        if let Some(id) = effective_fh {
            return self.setattr_by_handle_id(caller_pid, caller_uid, ino, id, spec);
        }

        // Path-based setattr (fh = None)
        for attempt in 0..MAX_CREATE_RETRIES {
            let Some(rel) = self.inodes.get_live_rel(ino) else {
                return self.setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec);
            };
            let (rel_path, route) = self.route_for(&rel)?;
            match route {
                PathRoute::Tracked => {
                    let shared =
                        Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
                    let _conc_lock = shared
                        .concurrency
                        .acquire(path_and_inode_lock_keys(&rel_path, ino));
                    let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                        drop(_conc_lock);
                        return self.setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec);
                    };
                    if live_rel != rel {
                        drop(_conc_lock);
                        std::thread::yield_now();
                        continue;
                    }
                    let abs = self.lower_dir.join(&rel);
                    let cur = match fs::symlink_metadata(&abs) {
                        Ok(m) => m,
                        Err(e) if io_errno(&e) == errno::ENOENT => {
                            drop(_conc_lock);
                            if attempt + 1 < MAX_CREATE_RETRIES && self.inodes.is_live(ino) {
                                std::thread::yield_now();
                                continue;
                            }
                            return self
                                .setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec);
                        }
                        Err(e) => return Err(io_errno(&e)),
                    };
                    let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                    check_chown_noop(cur_uid, cur_gid, uid, gid)?;

                    let caller_identity =
                        (mode.is_some() || size.is_some() || has_any_time).then(|| {
                            self.intercept
                                .as_ref()
                                .expect("intercept checked")
                                .resolve_caller(caller_pid, caller_uid)
                        });
                    if let Some(ref caller_identity) = caller_identity {
                        let dirty_fhs: Vec<u64> = self
                            .handles
                            .iter()
                            .filter_map(|(&open_fh, h)| {
                                (h.ino == ino
                                    && matches!(
                                        &h.kind,
                                        HandleKind::TrackedWritable {
                                            dirty: true,
                                            detached,
                                            open_identity,
                                            ..
                                        } if !detached.load(Ordering::Acquire)
                                            && open_identity.actor_id == caller_identity.actor_id
                                            && open_identity.session_id
                                                == caller_identity.session_id
                                    ))
                                .then_some(open_fh)
                            })
                            .collect();
                        for open_fh in dirty_fhs {
                            // `_conc_lock` is already held on `[Path(rel_path), Inode(ino)]`,
                            // so skip `concurrency.acquire` to avoid same-thread deadlock.
                            self.seal_handle_caller_inner_with_lock(
                                caller_pid, caller_uid, open_fh, false, false, false,
                            )?;
                        }
                    }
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
                        apply_path_utimens(&abs, atime, mtime)?;
                        None
                    };
                    if let Some(ref caller_identity) = caller_identity {
                        self.refresh_open_handles_after_path_setattr(
                            ino,
                            &abs,
                            &shared,
                            caller_identity,
                            mode,
                            size,
                            atime,
                            mtime,
                            updated_after_state.as_ref(),
                        );
                    }
                    let meta = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                    return Ok(metadata_to_vfs_attr(ino, &meta));
                }
                PathRoute::GitProtected | PathRoute::Bypassed { .. } => {
                    let abs = self.lower_dir.join(&rel);
                    let meta_res = (|| -> std::result::Result<fs::Metadata, VfsErrno> {
                        let cur = fs::symlink_metadata(&abs).map_err(|e| io_errno(&e))?;
                        let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                        check_chown_noop(cur_uid, cur_gid, uid, gid)?;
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
                            return self
                                .setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec);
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
                    return Ok(metadata_to_vfs_attr(ino, &meta));
                }
            }
        }
        Err(EAGAIN_ERRNO)
    }

    fn setattr_unlinked_fallback(
        &mut self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        spec: SetattrSpec,
    ) -> std::result::Result<VfsAttr, VfsErrno> {
        if let Some(open_id) = self.find_open_handle_id(ino) {
            self.setattr_by_handle_id(caller_pid, caller_uid, ino, open_id, spec)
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

        if let Some(handle) = self.handles.get(&id)
            && let HandleKind::TrackedWritable { detached, .. } = &handle.kind
            && detached.load(Ordering::Acquire)
        {
            return Err(errno::ESTALE);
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
        {
            let ctx = self.intercept.as_ref().expect("intercept checked");
            let shared = &ctx.shared;
            let Some(handle) = self.handles.get_mut(&id) else {
                return Err(errno::EBADF);
            };
            match &mut handle.kind {
                HandleKind::Passthrough { file } => {
                    apply_handle_setattr(file, mode, size, atime, mtime)?;
                    if size.is_some()
                        && let Some(ctx) = self.intercept.as_ref()
                    {
                        ctx.shared.mark_git_passthrough_dirty(id);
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
                    apply_handle_setattr(file, mode, size, atime, mtime)?;
                    if mode.is_some() || size.is_some() || has_any_time {
                        record_writer_pid(writer_pids, caller_pid);
                    }
                    if mode.is_some() || size.is_some() {
                        bypass_record = Some((
                            matched_rule.clone(),
                            group_prefix.clone(),
                            Some(open_identity.clone()),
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
                            let Some(rel) = self.inodes.get_live_rel(ino) else {
                                apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                completed = true;
                                break;
                            };
                            let rel_path = path_to_relpath(&rel)?;
                            let _conc_lock = shared
                                .concurrency
                                .acquire(path_and_inode_lock_keys(&rel_path, ino));
                            let Some(live_rel) = self.inodes.get_live_rel(ino) else {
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
                                    let abs = self.lower_dir.join(&rel);
                                    shared.flush_path_or_prefix_errno(&rel_path)?;
                                    let before_state =
                                        capture_runtime_tracked_state(&abs, &rel_path, shared)
                                            .map_err(|e| io_errno(&e))?;
                                    apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                    if before_state.exists {
                                        let after_state =
                                            capture_runtime_tracked_state(&abs, &rel_path, shared)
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
                                    drop(_conc_lock);
                                    apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                    bypass_record = Some((matched_rule, group_prefix, None));
                                    completed = true;
                                    break;
                                }
                                PathRoute::GitProtected => {
                                    drop(_conc_lock);
                                    apply_handle_setattr(file, Some(m), None, atime, mtime)?;
                                    completed = true;
                                    break;
                                }
                            }
                        }
                        if !completed {
                            return Err(EAGAIN_ERRNO);
                        }
                    } else {
                        apply_fd_utimens(file, atime, mtime)?;
                    }
                }
                HandleKind::TrackedWritable {
                    lower_file,
                    staged,
                    append_mode,
                    is_new_file,
                    create_count_pending,
                    dirty,
                    dirty_flag,
                    detached,
                    unlinked_flag,
                    unlinked,
                    wrote_after_unlink,
                    conflict_rejected,
                    write_ops,
                    pending_mode,
                    pending_atime,
                    pending_mtime,
                    writer_pids,
                    ..
                } => {
                    if detached.load(Ordering::Acquire) {
                        return Err(errno::ESTALE);
                    }
                    if mode.is_some() || size.is_some() {
                        let now_unlinked = *unlinked
                            || unlinked_flag.load(Ordering::Acquire)
                            || !self.inodes.is_live(ino);
                        if now_unlinked {
                            *unlinked = true;
                            unlinked_flag.store(true, Ordering::Release);
                            if size.is_some() && !*is_new_file && !*create_count_pending {
                                *wrote_after_unlink = true;
                            }
                        }
                        let st = ensure_writable_staged(
                            &shared.staging,
                            id,
                            lower_file.as_ref(),
                            staged,
                            *append_mode,
                            *pending_mode,
                            *pending_atime,
                            *pending_mtime,
                            size == Some(0),
                        )
                        .map_err(|e| io_errno(&e))?;
                        if let Some(m) = mode {
                            *pending_mode = m & 0o7777;
                            st.set_mode(*pending_mode);
                            *dirty = true;
                            dirty_flag.store(true, Ordering::Release);
                            *conflict_rejected = false;
                        }
                        if let Some(new_size) = size {
                            st.set_len(new_size).map_err(|e| io_errno(&e))?;
                            *dirty = true;
                            dirty_flag.store(true, Ordering::Release);
                            *conflict_rejected = false;
                            *write_ops = write_ops.saturating_add(1);
                            *pending_mtime = PendingFileTime::Omit;
                        }
                    }
                    if has_any_time {
                        if atime.is_some() {
                            *pending_atime = atime;
                        }
                        if mtime.is_some() {
                            *pending_mtime = mtime;
                        }
                        if let Some(st) = staged.as_ref() {
                            apply_fd_utimens(st.file(), atime, mtime)?;
                        } else if let Some(lf) = lower_file.as_ref() {
                            apply_fd_utimens(lf, atime, mtime)?;
                        }
                    }
                    if mode.is_some() || size.is_some() || has_any_time {
                        record_writer_pid(writer_pids, caller_pid);
                    }
                }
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
        self.stat_ino_or_fh(ino, Some(id))
    }

    #[allow(clippy::too_many_arguments)]
    fn refresh_open_handles_after_path_setattr(
        &mut self,
        ino: u64,
        abs: &Path,
        shared: &SharedInterceptRuntime,
        caller_identity: &AttributedIdentity,
        mode: Option<u32>,
        size: Option<u64>,
        atime: PendingFileTime,
        mtime: PendingFileTime,
        updated_after_state: Option<&FileState>,
    ) {
        for (&open_fh, h) in &mut self.handles {
            if h.ino == ino
                && let HandleKind::TrackedWritable {
                    lower_file,
                    staged,
                    append_mode,
                    dirty,
                    dirty_flag,
                    detached,
                    open_identity,
                    before_state,
                    base_hash,
                    base_exists,
                    base_mode,
                    base_size,
                    pending_mode,
                    pending_atime,
                    pending_mtime,
                    ..
                } = &mut h.kind
                && !detached.load(Ordering::Acquire)
            {
                let same_session = open_identity.actor_id == caller_identity.actor_id
                    && open_identity.session_id == caller_identity.session_id;
                if same_session {
                    if let Some(new_after) = updated_after_state {
                        *before_state = new_after.clone();
                        *base_hash = new_after.content_hash;
                        *base_exists = new_after.exists;
                        *base_mode = new_after.exists.then_some(new_after.mode);
                        *base_size = new_after.exists.then_some(new_after.size);
                    }
                    if let Some(m) = mode {
                        *pending_mode = m & 0o7777;
                        if let Some(st) = staged.as_mut() {
                            st.set_mode(*pending_mode);
                        }
                    }
                    if size.is_some() {
                        *lower_file = open_with_raw_flags(
                            abs,
                            open_flags::O_RDONLY,
                            None,
                            open_flags::O_NOFOLLOW,
                        )
                        .ok();
                        if let Some(st) = staged.take() {
                            let _ = st.discard();
                        }
                        if lower_file.is_none() {
                            if let Some(new_after) = updated_after_state {
                                *staged = rematerialize_unreadable_truncated_stage(
                                    shared,
                                    open_fh,
                                    *append_mode,
                                    *pending_mode,
                                    new_after,
                                );
                            }
                            *dirty = false;
                            dirty_flag.store(false, Ordering::Release);
                        }
                        if mtime.is_omit() {
                            *pending_mtime = PendingFileTime::Omit;
                        }
                    }
                    if atime.is_some() {
                        *pending_atime = atime;
                    }
                    if mtime.is_some() {
                        *pending_mtime = mtime;
                    }
                    if (atime.is_some() || mtime.is_some())
                        && let Some(st) = staged.as_ref()
                        && let Err(e) = apply_fd_utimens(st.file(), atime, mtime)
                    {
                        eprintln!(
                            "epochfs: failed to update timestamps on staged handle {open_fh}: {e}"
                        );
                    }
                }
            }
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

    /// Releases cached directory entries associated with `fh`.
    pub fn releasedir_op(&mut self, fh: u64) {
        self.dir_handles.remove(&fh);
    }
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
        && let Ok(cas_f) = shared.cas.open_object(&hash)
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
fn collect_moved_dir_children(
    inodes: &SharedInodeTable,
    shared: &SharedInterceptRuntime,
    dir_rel: &Path,
    dir_abs: &Path,
    ts: i64,
    actor_id: &ActorId,
    session_id: &SessionId,
    tool: &ToolContext,
    trust_level: TrustLevel,
    evidence: EvidenceSource,
    events_to_commit: &mut Vec<WorkspaceEvent>,
    bypass_ops: &mut Vec<(String, RelPath)>,
) -> std::result::Result<(), VfsErrno> {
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

#[allow(dead_code)]
fn _keep_file_import_used(_f: &File) {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, UNIX_EPOCH};

    use crate::cas::CasStore;
    use crate::intercept::InterceptConfig;
    use crate::model::{ContentHash, Result as CoreResult};
    use crate::platform::AttributionProbe;
    use crate::staging::apply_file_times;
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
                kind: HandleKind::Passthrough { file: file_a },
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
                    recorded_read: AtomicBool::new(false),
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
            if let HandleKind::TrackedWritable {
                lower_file,
                staged,
                dirty,
                dirty_flag,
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
                dirty_flag.store(true, Ordering::Release);
                *pending_mtime = pft;
                apply_file_times(st.file(), PendingFileTime::Omit, *pending_mtime).unwrap();
                *staged = Some(st);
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
}
