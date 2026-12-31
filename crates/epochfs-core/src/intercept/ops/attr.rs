//! `getattr` / `setattr`, including truncate, chmod, and timestamp updates.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::{fs, io};

use crate::coalesce::PathRoute;
use crate::concurrency::MultiLockGuard;
use crate::git_bridge::{is_relevant_git_file, virtualized_worktree_dot_git_bytes};
use crate::intercept::backing::{
    VfsAttr, VfsEntryKind, VfsErrno, apply_fd_utimens, apply_handle_setattr, apply_path_setattr,
    apply_path_utimens, check_chown_noop, epoch_err_errno, errno, io_errno, metadata_to_vfs_attr,
    metadata_uid_gid, open_flags, open_with_raw_flags,
};
use crate::intercept::handles::{
    HandleEntry, HandleKind, SetattrSpec, SetattrTarget, TrackedWritableState, ViewSessionCore,
    path_to_relpath, record_writer_pid,
};
use crate::intercept::{SharedInterceptRuntime, ViewInterceptContext};
use crate::model::{BranchId, ContentHash, FileKind, FileState, OpKind, RelPath};
use crate::platform::AttributedIdentity;
use crate::staging::PendingFileTime;

use super::seal::{rematerialize_unreadable_truncated_stage, seal_shared_tracked_slot};
use super::{
    CacheInvalidationBatch, EAGAIN_ERRNO, MAX_CREATE_RETRIES, capture_runtime_tracked_state,
    path_and_inode_lock_keys,
};

impl ViewSessionCore {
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

    /// Applies `setattr` (`chmod`, `truncate`, `utimens`, no-op `chown` check) against `ino` or `spec.fh`.
    pub fn setattr_op(
        &self,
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
            let will_mutate = mode.is_some() || size.is_some() || has_any_time;
            let handle_abs = if fh.is_some() && will_mutate {
                self.resolve_abs(ino).ok().map(|(_, p)| p)
            } else {
                None
            };
            let target = self.resolve_setattr_target(ino, fh)?;
            let meta = match &target {
                SetattrTarget::Handle(handle) => {
                    let mut handle = handle.write();
                    let HandleKind::Passthrough { file, .. } = &mut handle.kind else {
                        return Err(errno::EBADF);
                    };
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
                        if fh.is_some()
                            && let Some(reopened) = reopen_broken_link_fd(&abs, file)
                        {
                            *file = reopened;
                        }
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
            return Ok(metadata_to_vfs_attr(ino, &meta));
        };

        let mut inval = CacheInvalidationBatch::default();
        let res = {
            let _restore_guard = shared.read_restore_barrier();
            self.setattr_intercepted(&shared, caller_pid, caller_uid, ino, spec, &mut inval)
        };
        inval.dispatch(&shared);
        res
    }

    /// [`Self::setattr_op`] on an intercepted view; the caller holds the restore barrier.
    pub(super) fn setattr_intercepted(
        &self,
        shared: &Arc<SharedInterceptRuntime>,
        caller_pid: u32,
        caller_uid: u32,
        ino: u64,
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
            fh,
        } = spec;
        let has_any_time = atime.is_some() || mtime.is_some();
        if mode.is_some() || size.is_some() || has_any_time {
            shared.ensure_accepts_changes()?;
        }

        if let Some(id) = fh {
            let attr = self.setattr_by_handle_id(caller_pid, caller_uid, ino, id, spec, inval)?;
            inval.push_inode(Some(&self.view_id), ino);
            return Ok(attr);
        }

        // Path-based setattr (fh = None)
        for attempt in 0..MAX_CREATE_RETRIES {
            let Some(rel) = self.inodes.get_live_rel(ino) else {
                let attr =
                    self.setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec, inval)?;
                inval.push_inode(Some(&self.view_id), ino);
                return Ok(attr);
            };
            let (rel_path, route) = self.route_for(&rel)?;
            match route {
                PathRoute::Tracked => {
                    let caller_identity =
                        (mode.is_some() || size.is_some() || has_any_time).then(|| {
                            self.intercept
                                .as_ref()
                                .expect("intercept checked")
                                .resolve_caller(caller_pid, caller_uid)
                        });
                    let _session_lock = caller_identity.as_ref().map(|ident| {
                        shared
                            .session_inode_locks
                            .acquire(ino, &ident.actor_id, &ident.session_id)
                    });
                    let _conc_lock = shared
                        .concurrency
                        .acquire_with_modes(path_and_inode_lock_keys(&rel_path, ino));
                    let Some(live_rel) = self.inodes.get_live_rel(ino) else {
                        drop(_conc_lock);
                        drop(_session_lock);
                        let attr = self
                            .setattr_unlinked_fallback(caller_pid, caller_uid, ino, spec, inval)?;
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
                                caller_pid, caller_uid, ino, spec, inval,
                            )?;
                            inval.push_inode(Some(&self.view_id), ino);
                            return Ok(attr);
                        }
                        Err(e) => return Err(io_errno(&e)),
                    };
                    let (cur_uid, cur_gid) = metadata_uid_gid(&cur);
                    check_chown_noop(cur_uid, cur_gid, uid, gid)?;

                    if let Some(ref caller_identity) = caller_identity {
                        let mut dirty_entries: Vec<_> = shared
                            .active_handles
                            .snapshot()
                            .into_iter()
                            .filter(|entry| {
                                entry.ino == ino
                                    && !entry.detached.load(Ordering::Acquire)
                                    && !entry.unlinked.load(Ordering::Acquire)
                                    && entry.open_identity.actor_id == caller_identity.actor_id
                                    && entry.open_identity.session_id == caller_identity.session_id
                            })
                            .collect();
                        dirty_entries.sort_by_key(|e| e.fh);
                        for entry in dirty_entries {
                            let writer = entry
                                .state
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .as_deref()
                                .filter(|tw| tw.dirty && !tw.is_detached())
                                .map(|tw| tw.last_write_pid.unwrap_or(caller_pid));
                            if let Some(writer_pid) = writer {
                                // `_conc_lock` is already held on `[Path(rel_path), Inode(ino)]`,
                                // so skip `concurrency.acquire` to avoid same-thread deadlock.
                                let entry_ctx = ViewInterceptContext {
                                    view_id: entry.view_id,
                                    shared: Arc::clone(shared),
                                };
                                seal_shared_tracked_slot(
                                    &entry.state,
                                    &entry_ctx,
                                    (writer_pid, caller_uid),
                                    (entry.fh, entry.ino),
                                    (false, false, false),
                                    inval,
                                )?;
                            }
                        }
                    }
                    let mut broke_link = false;
                    let updated_after_state = if mode.is_some() || size.is_some() {
                        let (before_state, after_state, branch_id) = {
                            shared.flush_path_or_prefix_errno(&rel_path)?;
                            let before_state =
                                capture_runtime_tracked_state(&abs, &rel_path, shared)
                                    .map_err(|e| io_errno(&e))?;
                            shared.ensure_accepts_changes()?;
                            let changed = (|| -> std::result::Result<FileState, VfsErrno> {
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
                                        shared,
                                        before_state.content_hash,
                                    )?;
                                    apply_path_setattr(
                                        &abs,
                                        Some(m),
                                        None,
                                        atime,
                                        mtime,
                                        Some(shared.backing.as_ref()),
                                    )?;
                                    (None, m & 0o7777)
                                } else {
                                    (None, before_state.mode)
                                };
                                Ok(if let Some(outcome) = trunc_outcome {
                                    apply_path_utimens(&abs, atime, mtime)?;
                                    FileState {
                                        exists: true,
                                        kind: Some(FileKind::File),
                                        size: outcome.size,
                                        mode: target_mode,
                                        content_hash: Some(outcome.hash),
                                    }
                                } else {
                                    capture_runtime_tracked_state(&abs, &rel_path, shared)
                                        .map_err(|e| io_errno(&e))?
                                })
                            })();
                            let after_state = changed.inspect_err(|_| {
                                shared.mark_diverged_if_changed(&abs, &rel_path, &before_state);
                            })?;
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
                            broke_link =
                                break_tracked_hardlink_if_shared(&abs, &rel_path, shared, None)?;
                        }
                        apply_path_utimens(&abs, atime, mtime)?;
                        None
                    };
                    if let Some(ref caller_identity) = caller_identity {
                        refresh_open_handles_after_path_setattr_shared(
                            ino,
                            &abs,
                            shared,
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
                                caller_pid, caller_uid, ino, spec, inval,
                            )?;
                            inval.push_inode(Some(&self.view_id), ino);
                            return Ok(attr);
                        }
                        Err(err) => return Err(err),
                    };
                    if let Some(mode) = mode {
                        set_mode_of_open_handles(shared, ino, mode);
                    }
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
    }

    fn setattr_unlinked_fallback(
        &self,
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
        &self,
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

        let shared = Arc::clone(&self.intercept.as_ref().expect("intercept checked").shared);
        if mode.is_some() || size.is_some() || has_any_time {
            self.adopt_moved_handle(caller_pid, caller_uid, id)?;
        }
        let _session_lock = self.lock_handle_session_inode(Some(&shared), id);
        let entry = self.handles.get(id).ok_or(errno::EBADF)?;
        if let HandleEntry::SharedWritable(h) = &entry
            && h.lock_slot()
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
        if let HandleEntry::SharedWritable(h) = &entry {
            let slot = &h.slot;
            let mut updated_times_by_path = false;
            if mode.is_none() && size.is_none() && has_any_time {
                // A retained clean stage is a cache only. Change the committed file,
                // not the cache. On Windows the read descriptor lacks WRITE_ATTRIBUTES.
                let needs_path = slot
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_deref()
                    .is_some_and(|tw| {
                        !tw.is_unlinked()
                            && !tw.dirty
                            && !tw.is_new_file
                            && (cfg!(windows)
                                || tw.staged.is_some()
                                || tw
                                    .lower_file
                                    .as_ref()
                                    .and_then(|lf| lf.metadata().ok())
                                    .is_some_and(|m| crate::fsutil::metadata_nlink(&m) > 1))
                    });
                if needs_path {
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
                        let broke_link =
                            break_tracked_hardlink_if_shared(&abs, &rel_path, &shared, None)?;
                        apply_path_utimens(&abs, atime, mtime)?;
                        if broke_link {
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
                            {
                                if reopened.is_none() {
                                    stat_by_path_after_break = true;
                                }
                                tw.lower_file = reopened;
                            }
                        }
                        updated_times_by_path = true;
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
                    tw.last_write_pid = Some(caller_pid);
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
            }
            if has_any_time && !updated_times_by_path {
                if let Some(st) = tw.staged.as_mut() {
                    st.ensure_exclusive().map_err(|e| io_errno(&e))?;
                    apply_fd_utimens(st.file(), atime, mtime)?;
                } else if tw.is_unlinked() || !ino_is_live {
                    tw.ensure_staged(&shared.staging, id, false)
                        .map_err(|e| io_errno(&e))?;
                    if let Some(st) = tw.staged.as_ref() {
                        apply_fd_utimens(st.file(), atime, mtime)?;
                    }
                } else if let Some(lf) = tw.lower_file.as_ref() {
                    apply_fd_utimens(lf, atime, mtime)?;
                }
            }
            if mode.is_some() || size.is_some() || has_any_time {
                tw.writer_pids.record(caller_pid);
            }
        } else if let HandleEntry::Local(handle) = &entry {
            let inodes = Arc::clone(&self.inodes);
            let lower_dir = self.lower_dir.clone();
            let local = handle;
            let mut handle = local.write();
            if !self.handles.is_local(id, local) {
                // Adopted by another thread in the meantime.
                drop(handle);
                return self.setattr_by_handle_id(caller_pid, caller_uid, ino, id, spec, inval);
            }
            match &mut handle.kind {
                HandleKind::Passthrough { file, .. } => {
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
                                    shared.ensure_accepts_changes()?;
                                    let changed =
                                        (|| -> std::result::Result<FileState, VfsErrno> {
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
                                                apply_handle_setattr(
                                                    file,
                                                    Some(m),
                                                    None,
                                                    atime,
                                                    mtime,
                                                )?;
                                            }
                                            capture_runtime_tracked_state(&abs, &rel_path, &shared)
                                                .map_err(|e| io_errno(&e))
                                        })();
                                    let after_state = changed.inspect_err(|_| {
                                        shared.mark_diverged_if_changed(
                                            &abs,
                                            &rel_path,
                                            &before_state,
                                        );
                                    })?;
                                    if before_state.exists {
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
                HandleKind::TrackedWritable(_) => {
                    unreachable!("handled via SharedWritable above")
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
        if stat_by_path_after_break {
            self.stat_ino_or_fh(ino, None)
        } else {
            self.stat_ino_or_fh(ino, Some(id))
        }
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

/// Handles that were opened while the file had a tracked name replace the file when they are sealed,
/// so they have to know its new mode.
fn set_mode_of_open_handles(shared: &SharedInterceptRuntime, ino: u64, mode: u32) {
    for entry in shared.active_handles.snapshot() {
        if entry.ino != ino || entry.detached.load(Ordering::Acquire) {
            continue;
        }
        let mut guard = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tw) = guard.as_deref_mut() {
            tw.pending_mode = mode & 0o7777;
            if let Some(staged) = tw.staged.as_mut() {
                staged.set_mode(tw.pending_mode);
            }
        }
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
