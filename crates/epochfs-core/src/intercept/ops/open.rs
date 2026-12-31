//! Opening and creating files: passthrough, tracked read-only, and tracked writable handles.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::{fs, io};

use crate::coalesce::{DraftEvent, PathRoute};
use crate::git_bridge::{is_relevant_git_file, virtualized_worktree_dot_git_bytes};
use crate::intercept::SharedInterceptRuntime;
use crate::intercept::backing::{
    VfsAttr, VfsErrno, advise_sequential_read, capture_tracked_state_with_head, commit_errno,
    create_exclusive_with_mode, errno, io_errno, metadata_to_vfs_attr, open_flags,
    open_or_create_untracked, open_with_raw_flags,
};
use crate::intercept::handles::{
    HandleKind, OpenHandle, SetattrSpec, TrackedOpenMode, TrackedWritableState, ViewSessionCore,
    WriterPids, path_to_relpath,
};
use crate::model::{
    ConcurrencyEventMeta, EventMeta, FileKind, FileState, InodeId, OpKind, RelPath,
};
use crate::platform::AttributedIdentity;
use crate::staging::{PendingFileTime, is_internal_promote_name, metadata_mode};

use super::read::record_tracked_readonly_read;
use super::{
    CacheInvalidationBatch, CreateLock, EAGAIN_ERRNO, MAX_CREATE_RETRIES,
    capture_runtime_tracked_state, path_and_inode_lock_keys,
};

enum OpenTrackedOutcome {
    Opened(u64, u32),
    RelChanged,
}

impl ViewSessionCore {
    /// Applies the truncation of `open(O_RDONLY | O_TRUNC)` to tracked file `ino`, as native Linux
    /// filesystems do. The returned handle is then an ordinary read-only one. Write permission is
    /// the platform adapter's check, as for every open (the kernel demands it for `O_TRUNC`).
    ///
    /// The caller holds the restore barrier and no path or inode lock.
    fn truncate_for_read_only_open(
        &self,
        (caller_pid, caller_uid): (u32, u32),
        ino: u64,
        abs: &Path,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<(), VfsErrno> {
        // An open that is going to fail must not truncate.
        open_with_raw_flags(abs, open_flags::O_RDONLY, None, open_flags::O_NOFOLLOW)
            .map_err(|e| io_errno(&e))?;
        let shared = Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
        let spec = SetattrSpec {
            size: Some(0),
            ..SetattrSpec::default()
        };
        self.setattr_intercepted(&shared, caller_pid, caller_uid, ino, spec, inval)
            .map(drop)
    }

    fn open_passthrough_handle(
        &self,
        ino: u64,
        abs: &Path,
        flags: i32,
    ) -> std::result::Result<u64, VfsErrno> {
        let file = open_with_raw_flags(abs, flags, None, 0).map_err(|e| io_errno(&e))?;
        let dirty = (flags & open_flags::O_TRUNC) != 0;
        let fh = self.alloc_fh();
        self.insert_handle_with_access(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file, dirty },
            },
            false,
            (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY,
        );
        Ok(fh)
    }

    fn create_passthrough_handle(
        &self,
        rel: PathBuf,
        abs: &Path,
        flags: i32,
        eff_mode: u32,
    ) -> std::result::Result<(VfsAttr, u64, bool), VfsErrno> {
        let (file, meta, did_create) =
            open_or_create_untracked(abs, flags, eff_mode).map_err(|e| io_errno(&e))?;
        let dirty = did_create || (flags & open_flags::O_TRUNC) != 0;
        let ino = self.inodes.get_or_alloc(rel);
        self.bump_nlookup(ino);
        let fh = self.alloc_fh();
        self.insert_handle_with_access(
            fh,
            OpenHandle {
                ino,
                kind: HandleKind::Passthrough { file, dirty },
            },
            false,
            (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY,
        );
        Ok((metadata_to_vfs_attr(ino, &meta), fh, did_create))
    }

    fn open_existing_tracked_ino(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        abs: &Path,
        rel_path: &RelPath,
        flags: i32,
    ) -> std::result::Result<OpenTrackedOutcome, VfsErrno> {
        let acc = flags & open_flags::O_ACCMODE;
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
            let is_streaming_large = committed_state.size
                > self
                    .intercept
                    .as_ref()
                    .expect("intercept checked")
                    .shared
                    .cas
                    .config()
                    .large_file_threshold;
            let fh = self.alloc_fh();
            let cache_conflict = self.insert_handle_checked(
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
                !has_active_writer && !is_streaming_large,
            );
            // Keep FOPEN_DIRECT_IO if an unsealed writer exists, if another open O_RDONLY handle
            // on this view holds a different snapshot hash for `ino`, or for oversized streaming
            // blobs (> large_file_threshold, default 64 MiB) so Linux FUSE issues full 1 MiB
            // FUSE_MAX_PAGES reads instead of double-caching via 128 KiB readahead chunks.
            let reply_flags = if has_active_writer || cache_conflict || is_streaming_large {
                open_flags::VFS_FOPEN_DIRECT_IO
            } else {
                open_flags::VFS_FOPEN_KEEP_CACHE
            };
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
        &self,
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
        &self,
        ino: u64,
        abs: &Path,
        flags: i32,
        open_mode: TrackedOpenMode,
        before_state: FileState,
        owner_pid: u32,
        open_identity: AttributedIdentity,
    ) -> std::result::Result<(u64, u32), VfsErrno> {
        let fh = self.alloc_fh();
        let reply_flags = self.insert_tracked_writable(
            fh,
            ino,
            abs,
            flags,
            open_mode,
            before_state,
            owner_pid,
            open_identity,
        )?;
        Ok((fh, reply_flags))
    }

    /// Puts a tracked writable handle on the existing file `ino` in the place of handle `fh`. The
    /// caller holds the session and path locks of an open for writing.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn replace_with_tracked_writable(
        &self,
        fh: u64,
        ino: u64,
        abs: &Path,
        flags: i32,
        before_state: FileState,
        owner_pid: u32,
        open_identity: AttributedIdentity,
    ) -> std::result::Result<(), VfsErrno> {
        self.insert_tracked_writable(
            fh,
            ino,
            abs,
            flags,
            TrackedOpenMode::Existing,
            before_state,
            owner_pid,
            open_identity,
        )
        .map(drop)
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_tracked_writable(
        &self,
        fh: u64,
        ino: u64,
        abs: &Path,
        flags: i32,
        open_mode: TrackedOpenMode,
        before_state: FileState,
        owner_pid: u32,
        open_identity: AttributedIdentity,
    ) -> std::result::Result<u32, VfsErrno> {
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

        let cache_conflict = self.insert_handle_checked(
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
                    last_write_pid: None,
                    writer_pids: WriterPids::default(),
                    open_identity,
                })),
            },
            acc == open_flags::O_RDWR,
        );
        // Retain buffered O_RDWR (including MAP_SHARED) when no snapshot is open.
        // Otherwise buffered writes would expose staged bytes to a retained reader through
        // the shared kernel page cache before the writer has even called fsync.
        let reply_flags = if acc == open_flags::O_RDWR && !cache_conflict {
            0
        } else {
            open_flags::VFS_FOPEN_DIRECT_IO
        };
        Ok(reply_flags)
    }

    /// Opens an existing file at `ino` with `flags`, returning `(fh, open_reply_flags)`.
    pub fn open_existing(
        &self,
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
        &self,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
        mut flags: i32,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<(u64, u32), VfsErrno> {
        const MAX_RENAME_RETRIES: usize = 64;

        if let Some(ctx) = self.intercept.as_ref()
            && opens_for_change(flags)
        {
            ctx.shared.ensure_accepts_changes()?;
        }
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
                    let is_ro = (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY
                        && (flags & open_flags::O_TRUNC) == 0;
                    let fh = self.open_passthrough_handle(ino, &abs, flags)?;
                    let truncated = (flags & open_flags::O_TRUNC) != 0;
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
                    let file =
                        open_with_raw_flags(&abs, flags, None, 0).map_err(|e| io_errno(&e))?;
                    let dirty = (flags & open_flags::O_TRUNC) != 0;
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
                    self.insert_handle_with_access(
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
                        false,
                        (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY,
                    );
                    let reply_flags = if is_ro {
                        open_flags::VFS_FOPEN_KEEP_CACHE
                    } else {
                        0
                    };
                    return Ok((fh, reply_flags));
                }
                PathRoute::Tracked => {
                    if truncates_read_only(flags) {
                        match self.truncate_for_read_only_open(
                            (caller_pid, caller_uid),
                            ino,
                            &abs,
                            inval,
                        ) {
                            Ok(()) => flags &= !open_flags::O_TRUNC,
                            // Renamed since `resolve_abs`: retry at the new path.
                            Err(errno::ENOENT)
                                if self.inodes.get_live_rel(ino).is_some_and(|now| now != rel) =>
                            {
                                std::thread::yield_now();
                                continue;
                            }
                            Err(err) => return Err(err),
                        }
                    }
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
        &self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        mut flags: i32,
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
                        self.insert_handle_with_access(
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
                            false,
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
                                        Err(e) => {
                                            self.undo_lower_create(&abs, false);
                                            self.rollback_created_lookup(ino);
                                            return Err(commit_errno(&e));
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
                                        self.undo_lower_create(&abs, false);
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
                                        if let Some(tw) = self.remove_handle(fh)
                                            && let Some(st) = tw.staged
                                        {
                                            let _ = fs::remove_file(st.path());
                                        }
                                        self.undo_lower_create(&abs, false);
                                        self.rollback_created_lookup(ino);
                                        return Err(err);
                                    }
                                }
                                if let Some(handle) = self.handles.get_shared_writable(fh)
                                    && let Some(tw) = handle.lock_slot().as_deref_mut()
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
                                let ino = self.inodes.get_or_alloc_ref(&rel);
                                self.bump_nlookup(ino);
                                let truncated = if truncates_read_only(flags) {
                                    self.truncate_for_read_only_open(
                                        (caller_pid, caller_uid),
                                        ino,
                                        &abs,
                                        &mut inval,
                                    )
                                } else {
                                    Ok(())
                                };
                                if truncated.is_ok() && truncates_read_only(flags) {
                                    flags &= !open_flags::O_TRUNC;
                                }
                                let opened = truncated.and_then(|()| {
                                    self.open_existing_tracked_ino(
                                        caller_pid, caller_uid, ino, &abs, &rel_path, flags,
                                    )
                                });
                                let (fh, reply_flags) = match opened {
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
}

fn opens_for_change(flags: i32) -> bool {
    (flags & open_flags::O_ACCMODE) != open_flags::O_RDONLY || (flags & open_flags::O_TRUNC) != 0
}

fn truncates_read_only(flags: i32) -> bool {
    (flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY && (flags & open_flags::O_TRUNC) != 0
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
