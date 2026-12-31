//! Handles whose file was renamed from an untracked name to a tracked one while they were open.
//!
//! A handle on a bypassed or `.git` path writes straight to `lower_dir`. Once its file has a
//! tracked name, such a write would never reach the history, and could reach other branches through
//! a hard link. So the next change through the handle turns it into an ordinary tracked writable
//! handle, and a change that was already on its way is recorded when the handle is sealed.

use std::io;
use std::path::Path;

use crate::coalesce::{DraftEvent, PathRoute};
use crate::fsutil::open_unsearchable_parents;
use crate::intercept::ViewInterceptContext;
use crate::intercept::backing::{VfsErrno, capture_imported_state, errno, io_errno, open_flags};
use crate::intercept::handles::{HandleKind, ViewSessionCore, path_to_relpath};
use crate::model::{FileKind, FileState, InodeId, OpKind, RelPath};
use crate::platform::AttributedIdentity;

use super::{EAGAIN_ERRNO, MAX_CREATE_RETRIES, path_and_inode_lock_keys};

impl ViewSessionCore {
    /// Makes `fh` a tracked writable handle if it is an untracked one on a file that has a tracked
    /// name by now. Call before changing a file through `fh`, with the restore barrier and no other
    /// lock.
    pub(super) fn adopt_moved_handle(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
    ) -> std::result::Result<(), VfsErrno> {
        let (Some(ctx), Some(local)) = (self.intercept.as_ref(), self.handles.get_local(fh)) else {
            return Ok(());
        };
        if tracked_name(ctx, local.ino).is_none() {
            return Ok(());
        }
        let identity = match &local.read().kind {
            HandleKind::Bypassed {
                open_identity: Some(identity),
                ..
            } => identity.clone(),
            HandleKind::Bypassed { .. } | HandleKind::Passthrough { .. } => {
                ctx.resolve_caller(caller_pid, caller_uid)
            }
            HandleKind::TrackedReadOnly { .. } | HandleKind::TrackedWritable(_) => return Ok(()),
        };

        let shared = &ctx.shared;
        let _session_lock =
            shared
                .session_inode_locks
                .acquire(local.ino, &identity.actor_id, &identity.session_id);
        let mut handle = local.write();
        if !self.handles.is_local(fh, &local) {
            // Another thread was faster.
            return Ok(());
        }
        let (file, dirty, owner_pid) = match &mut handle.kind {
            HandleKind::Bypassed {
                file,
                dirty,
                owner_pid,
                ..
            } => (file, dirty, *owner_pid),
            HandleKind::Passthrough { file, dirty } => (file, dirty, caller_pid),
            HandleKind::TrackedReadOnly { .. } | HandleKind::TrackedWritable(_) => return Ok(()),
        };
        let flags = status_flags(file);
        if flags & open_flags::O_ACCMODE == open_flags::O_RDONLY {
            return Ok(());
        }
        if *dirty {
            record_in_place_change(ctx, local.ino, file, &identity)?;
            *dirty = false;
        }
        for _ in 0..MAX_CREATE_RETRIES {
            let Some(rel_path) = tracked_name(ctx, local.ino) else {
                return Ok(());
            };
            let _conc_lock = shared
                .concurrency
                .acquire_with_modes(path_and_inode_lock_keys(&rel_path, local.ino));
            if tracked_name(ctx, local.ino).as_ref() != Some(&rel_path) {
                std::thread::yield_now();
                continue;
            }
            let abs = shared.lower_dir.join(rel_path.as_str());
            let _dirs = open_unsearchable_parents(&shared.lower_dir, Path::new(rel_path.as_str()));
            ensure_same_file(file, &abs)?;
            ctx.on_external_access_with_identity(&rel_path, &identity)?;
            let before = super::capture_runtime_tracked_state(&abs, &rel_path, shared)
                .map_err(|e| io_errno(&e))?;
            self.replace_with_tracked_writable(
                fh,
                local.ino,
                &abs,
                flags & (open_flags::O_ACCMODE | open_flags::O_APPEND),
                before,
                owner_pid,
                identity,
            )?;
            shared.unregister_git_passthrough(fh);
            return Ok(());
        }
        Err(EAGAIN_ERRNO)
    }
}

/// The name of `ino` if it is tracked.
pub(super) fn tracked_name(ctx: &ViewInterceptContext, ino: u64) -> Option<RelPath> {
    let rel_path = path_to_relpath(&ctx.shared.inodes.get_live_rel(ino)?).ok()?;
    matches!(ctx.shared.route(&rel_path), PathRoute::Tracked).then_some(rel_path)
}

/// Commits the current content of tracked file `ino`, which was changed in place through `file`.
/// The caller holds no path or inode lock.
pub(super) fn record_in_place_change(
    ctx: &ViewInterceptContext,
    ino: u64,
    file: &std::fs::File,
    identity: &AttributedIdentity,
) -> std::result::Result<(), VfsErrno> {
    let shared = &ctx.shared;
    for _ in 0..MAX_CREATE_RETRIES {
        let Some(rel_path) = tracked_name(ctx, ino) else {
            return Ok(());
        };
        let _conc_lock = shared
            .concurrency
            .acquire_with_modes(path_and_inode_lock_keys(&rel_path, ino));
        if tracked_name(ctx, ino).as_ref() != Some(&rel_path) {
            std::thread::yield_now();
            continue;
        }
        let abs = shared.lower_dir.join(rel_path.as_str());
        let _dirs = open_unsearchable_parents(&shared.lower_dir, Path::new(rel_path.as_str()));
        ensure_same_file(file, &abs)?;
        shared.flush_path_or_prefix_errno(&rel_path)?;
        let before = shared
            .engine
            .with_journal_mut(false, |j| {
                j.db().get_tree_entry(&shared.branch_id, &rel_path)
            })
            .map_err(|_| errno::EIO)?
            .map(|entry| FileState {
                exists: true,
                kind: Some(entry.kind),
                size: entry.size,
                mode: entry.mode,
                content_hash: entry.content_hash,
            })
            .unwrap_or_default();
        shared.tracked_hash_cache.remove(&abs);
        let after = capture_imported_state(&abs, &shared.cas)
            .inspect_err(|_| {
                // The write has already reached lower, even if this is the last release.
                shared.engine.mark_lower_diverged(&format!(
                    "in-place write to '{rel_path}' could not be stored"
                ));
            })
            .map_err(|e| io_errno(&e))?;
        if after == before || after.kind != Some(FileKind::File) {
            return Ok(());
        }
        let event = DraftEvent::from_identity(
            identity,
            if before.exists {
                OpKind::Write
            } else {
                OpKind::Create
            },
            shared.branch_id.clone(),
            rel_path,
            InodeId(ino),
            before,
            after,
        )
        .into_workspace_event();
        return shared.commit_events_errno(vec![event]);
    }
    Err(EAGAIN_ERRNO)
}

/// Fails with `ESTALE` if `abs` is not the file behind `file`. Writes through such a handle went
/// into a file that has no name any more, so nobody must be told that they were saved.
fn ensure_same_file(file: &std::fs::File, abs: &Path) -> std::result::Result<(), VfsErrno> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let same = || -> io::Result<bool> {
            let (ours, named) = (file.metadata()?, std::fs::symlink_metadata(abs)?);
            Ok((ours.dev(), ours.ino()) == (named.dev(), named.ino()))
        };
        if !same().map_err(|e| io_errno(&e))? {
            return Err(errno::ESTALE);
        }
    }
    #[cfg(not(unix))]
    let _ = (file, abs, io::ErrorKind::Other);
    Ok(())
}

#[cfg(unix)]
fn status_flags(file: &std::fs::File) -> i32 {
    use std::os::fd::AsRawFd;
    // SAFETY: `F_GETFL` only reads the status flags of a descriptor that is open.
    unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) }
}

/// Without a way to ask, assume that the handle may write: it is only used for changes.
#[cfg(not(unix))]
const fn status_flags(_file: &std::fs::File) -> i32 {
    open_flags::O_RDWR
}
