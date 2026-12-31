//! Handle writes, flush, release, and fsync.

use std::sync::Arc;

use crate::intercept::backing::{
    VfsErrno, commit_errno, errno, io_errno, sync_file_compat, write_all_at,
};
use crate::intercept::handles::{
    HandleEntry, HandleKind, TrackedWritableState, ViewSessionCore, record_writer_pid,
};
use crate::staging::PendingFileTime;

use super::CacheInvalidationBatch;

impl ViewSessionCore {
    /// Writes `data` at `offset` into open handle `fh`, returning the byte count written.
    pub fn write_handle(
        &self,
        caller_pid: u32,
        fh: u64,
        offset: i64,
        data: &[u8],
    ) -> std::result::Result<u32, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<u32, VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            if let Some(ref shared) = barrier {
                shared.ensure_accepts_changes()?;
            }
            loop {
                self.adopt_moved_handle(caller_pid, 0, fh)?;
                let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                self.seal_dirty_sibling_writers(fh, &mut inval);
                let handle = match self.handles.get(fh).ok_or(errno::EBADF)? {
                    HandleEntry::Local(h) => h,
                    HandleEntry::SharedWritable(h) => {
                        let ino_is_live = self.inodes.is_live(h.ino);
                        let Some(ctx) = self.intercept.as_ref() else {
                            return Err(errno::EIO);
                        };
                        let mut guard = h.lock_slot();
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
                        tw.writer_pids.record(caller_pid);
                        tw.mark_dirty();
                        tw.write_ops = tw.write_ops.saturating_add(1);
                        if written > 0 {
                            tw.last_write_pid = Some(caller_pid);
                            tw.pending_mtime = PendingFileTime::Omit;
                        }
                        return Ok(written as u32);
                    }
                };
                let local = handle;
                let mut handle = local.write();
                if !self.handles.is_local(fh, &local) {
                    // Adopted by another thread in the meantime.
                    continue;
                }
                let handle_ino = handle.ino;
                return match &mut handle.kind {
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
                    HandleKind::TrackedWritable(_) => {
                        unreachable!("handled via SharedWritable above")
                    }
                };
            }
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    /// Flushes `fh` on descriptor `close()` when `caller_pid` is the opener or an active writer.
    pub fn flush_handle(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        self.flush_handle_with_status(caller_pid, caller_uid, fh)
            .map(|_| ())
    }

    /// Like [`Self::flush_handle`], returning whether the caller ran the seal path.
    /// A different process closing a duplicated descriptor may succeed without sealing.
    /// Keep the adapter's dirty marker in that case. A successful seal does not rule out
    /// a concurrent write after the session lock was dropped.
    pub fn flush_handle_with_status(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<bool, VfsErrno> {
        if self
            .handles
            .get_local(fh)
            .is_some_and(|h| h.is_tracked_read_only())
        {
            if let Some(ctx) = self.intercept.as_ref()
                && ctx.shared.is_linked_worktree_mode()
            {
                let _restore_guard = ctx.shared.read_restore_barrier();
                self.poll_linked_worktree_git(caller_pid, caller_uid)?;
            }
            return Ok(false);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<bool, VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            let should_flush = {
                let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                let should_flush = match self.handles.get(fh).ok_or(errno::EBADF)? {
                    HandleEntry::SharedWritable(h) => {
                        let guard = h.lock_slot();
                        let tw = guard.as_deref().ok_or(errno::EBADF)?;
                        if tw.is_detached() {
                            return Err(errno::ESTALE);
                        }
                        h.belongs_to(caller_pid)
                    }
                    HandleEntry::Local(h) => h.read().kind.should_flush(caller_pid),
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
            Ok(should_flush)
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }

    /// Seals and removes `fh` when the kernel drops the last open file description.
    pub fn release_handle(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        if self
            .handles
            .get_local(fh)
            .is_some_and(|h| h.is_tracked_read_only())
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
                let is_detached = self.handles.get_shared_writable(fh).is_some_and(|h| {
                    h.lock_slot()
                        .as_deref()
                        .is_some_and(TrackedWritableState::is_detached)
                });
                if is_detached {
                    if let Some(mut tw) = self.remove_handle(fh)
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
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        datasync: bool,
    ) -> std::result::Result<(), VfsErrno> {
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let mut inval = CacheInvalidationBatch::default();
        let res = (|| -> std::result::Result<(), VfsErrno> {
            let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
            if let Some(ref shared) = barrier {
                {
                    let _session_lock = self.lock_handle_session_inode(barrier.as_ref(), fh);
                    if let Some(h) = self.handles.get_shared_writable(fh)
                        && let Some(tw) = h.lock_slot().as_deref_mut()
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
                    .map_err(|e| commit_errno(&e))?;
                return Ok(());
            }
            let handle = self.handles.get_local(fh).ok_or(errno::EBADF)?;
            let read_only = handle.read_only;
            let handle = handle.write();
            let live_abs = self
                .inodes
                .get_live_rel(handle.ino)
                .map(|r| self.lower_dir.join(r));
            let Some(file) = handle.raw_lower_file() else {
                return Err(errno::EBADF);
            };
            sync_file_compat(file, live_abs.as_deref(), datasync, read_only, true)
                .map_err(|e| io_errno(&e))
        })();
        if let Some(ref shared) = barrier {
            inval.dispatch(shared);
        }
        res
    }
}
