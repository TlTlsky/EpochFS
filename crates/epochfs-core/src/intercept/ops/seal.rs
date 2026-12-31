//! Sealing tracked writable handles: conflict resolution, atomic promote, and event commit.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::{fs, io};

use crate::coalesce::{DraftEvent, PathRoute};
use crate::concurrency::{format_conflict_sidecar_rel, materialize_conflict_sidecar};
use crate::fsutil::hash_file_blake3;
use crate::intercept::backing::{
    VfsErrno, commit_errno, epoch_err_errno, errno, io_errno, open_flags, open_with_raw_flags,
    sync_file_compat,
};
use crate::intercept::handles::{
    HandleEntry, HandleKind, SharedWritableSlot, TrackedWritableState, ViewSessionCore,
    path_to_relpath,
};
use crate::intercept::{SharedInterceptRuntime, ViewInterceptContext, now_unix_ms};
use crate::model::{
    ActorId, ConcurrencyEventMeta, ConflictEventMeta, ConflictMode, ConflictStatus, ContentHash,
    EventMeta, FileKind, FileState, InodeId, OpKind, RelPath, SessionId, WorkspaceEvent,
};
use crate::platform::AttributedIdentity;
use crate::runtime::{ROOT_INODE_ID, SharedInodeTable};
use crate::staging::{PendingFileTime, apply_file_times};

use super::moved::{record_in_place_change, tracked_name};
use super::{
    CacheInvalidationBatch, EAGAIN_ERRNO, MAX_CREATE_RETRIES, capture_runtime_tracked_state,
    path_and_inode_lock_keys, push_path_and_ancestors,
};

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

impl ViewSessionCore {
    /// Seals buffered staged/bypassed writes on `fh` to CAS, `lower_dir`, and the write coalescer.
    pub fn seal_handle_caller(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
    ) -> std::result::Result<(), VfsErrno> {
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

    pub(super) fn seal_handle_caller_inner(
        &self,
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
        &self,
        caller_pid: u32,
        caller_uid: u32,
        fh: u64,
        fsync_requested: bool,
        is_release: bool,
        acquire_conc_lock: bool,
        inval: &mut CacheInvalidationBatch,
    ) -> std::result::Result<(), VfsErrno> {
        let Some(ctx) = self.intercept.as_ref().cloned() else {
            return if self.handles.contains_key(&fh) {
                Ok(())
            } else {
                Err(errno::EBADF)
            };
        };
        let handle = match self.handles.get(fh).ok_or(errno::EBADF)? {
            HandleEntry::Local(h) => h,
            HandleEntry::SharedWritable(h) => {
                return seal_shared_tracked_slot(
                    &h.slot,
                    &ctx,
                    (caller_pid, caller_uid),
                    (fh, h.ino),
                    (fsync_requested, is_release, acquire_conc_lock),
                    inval,
                );
            }
        };

        let shared = &ctx.shared;
        let inodes = Arc::clone(&self.inodes);
        let ino = handle.ino;
        let read_only = handle.read_only;
        let mut handle = handle.write();

        let live_abs = inodes
            .get_live_rel(ino)
            .map(|rel| shared.lower_dir.join(rel));
        // Written before the file got its tracked name, or while it got it.
        let moved = match &mut handle.kind {
            HandleKind::Passthrough { file, dirty } if *dirty => Some((file, dirty, None)),
            HandleKind::Bypassed {
                file,
                dirty,
                open_identity,
                ..
            } if *dirty => Some((file, dirty, open_identity.as_ref())),
            _ => None,
        };
        if let Some((file, dirty, open_identity)) = moved
            && tracked_name(&ctx, ino).is_some()
        {
            if fsync_requested {
                sync_file_compat(file, live_abs.as_deref(), false, read_only, true)
                    .map_err(|e| io_errno(&e))?;
            }
            let identity = ctx.resolve_with_handle(caller_pid, caller_uid, open_identity);
            record_in_place_change(&ctx, ino, file, &identity)?;
            *dirty = false;
            inval.push_inode(Some(&ctx.view_id), ino);
            shared.unregister_git_passthrough(fh);
            return Ok(());
        }
        let action = match &mut handle.kind {
            HandleKind::Passthrough { file, dirty } => {
                if fsync_requested {
                    sync_file_compat(file, live_abs.as_deref(), false, read_only, true)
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
                    sync_file_compat(file, live_abs.as_deref(), false, read_only, true)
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
                            sync_file_compat(&live_f, Some(&live_abs), false, true, false)
                                .map_err(|e| io_errno(&e))?;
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
                    sync_file_compat(file, live_abs.as_deref(), false, read_only, true)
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

        drop(handle);
        execute_seal_action(&ctx, (caller_pid, caller_uid), action)
    }

    /// Seals unsealed writes buffered on other same-session `TrackedWritable` handles of the
    /// same inode across all views on this branch before `fh` mutates it, so per-handle staging
    /// preserves the order in which writes were issued (as on a native filesystem where all
    /// descriptors share one inode) instead of handle close order (#5, #14). The sealed siblings'
    /// committed state then becomes `fh`'s merge baseline via
    /// [`refresh_sibling_handles_after_seal_shared`]. Failures are left for the sibling's own
    /// `flush`/`fsync`/`release` to report.
    pub(super) fn seal_dirty_sibling_writers(&self, fh: u64, inval: &mut CacheInvalidationBatch) {
        let Some(shared) = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared)) else {
            return;
        };
        let Some(handle) = self.handles.get_shared_writable(fh) else {
            return;
        };
        let ino = handle.ino;
        if !self.inodes.is_live(ino) {
            return;
        }
        let (actor_id, session_id) = {
            let guard = handle.lock_slot();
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
            .sibling_candidates(ino)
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
                other.last_write_pid.unwrap_or(other.owner_pid)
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
}

pub(super) fn rematerialize_unreadable_truncated_stage(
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
        .sibling_candidates(ino)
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

pub(super) fn seal_shared_tracked_slot(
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
        let _dirs = rel_opt
            .as_deref()
            .map(|rel| crate::fsutil::open_unsearchable_parents(lower_dir, rel));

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
                        let pending_parent_fsync = tw.pending_parent_fsync;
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
                                pending_parent_fsync,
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

        let sealing = shared.sealing_paths.enter(&rel_path, ino);
        let mut promoted = None;
        let (res, pending_parent_fsync) = {
            let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
            let tw = guard.as_deref_mut().ok_or(errno::EBADF)?;
            if tw.is_detached()
                || tw.conflict_rejected
                || tw.is_unlinked()
                || (!tw.dirty && !tw.is_new_file)
            {
                drop(guard);
                drop(sealing);
                drop(_conc_lock);
                continue;
            }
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
            (res, tw.pending_parent_fsync)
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
                pending_parent_fsync,
            );
        }
        drop(sealing);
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
        let outcome = st.store_in_cas(&shared.cas).map_err(|e| commit_errno(&e))?;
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
    if !is_cross_session {
        return Ok((ConflictStatus::None, None, None));
    }
    // Only a possible cross-session conflict needs the digest before storage or promotion.
    let staged = tw.staged.as_ref().ok_or(errno::EIO)?;
    let (curr_hash, curr_size) = hash_file_blake3(staged.file()).map_err(|e| io_errno(&e))?;
    let curr_mode = staged.mode();
    if prev_state.exists && prev_state.content_hash == Some(curr_hash) {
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

    let (conflict_status, conflict_meta, conflict_reason) =
        resolve_tracked_write_conflict(tw, lower_dir, shared, rel_path, &ident, &prev_state)?;

    let was_moved = !tw.opened_rel_path.is_root() && tw.opened_rel_path != *rel_path;
    let can_defer_cas =
        !fsync_requested && !tw.explicit_fsynced && conflict_meta.is_none() && !was_moved;

    let st = tw.staged.as_mut().ok_or(errno::EIO)?;
    let (curr_mode, after_size) = (st.mode(), st.len());
    let (after_hash, deferred_cas, dir_sync_res) = if can_defer_cas {
        let pending = if after_size == 0 {
            shared.cas.put_bytes(b"").map_err(|e| commit_errno(&e))?;
            None
        } else if !shared
            .cas
            .stores_size(after_size)
            .map_err(|e| commit_errno(&e))?
        {
            None
        } else {
            Some(
                shared
                    .staging
                    .prepare_deferred_snapshot(st, rel_path)
                    .map_err(|e| io_errno(&e))?,
            )
        };
        // Hash the exact bytes copied to the new lower file. The deferred writer still
        // checks the digest of the pending snapshot before committing the WAL batch.
        let mut hasher = blake3::Hasher::new();
        shared.ensure_accepts_changes()?;
        let sync = tw.promote_staged_and_refresh_lower(
            &shared.staging,
            abs,
            fsync_requested,
            Some(&mut hasher),
        )?;
        let hash = ContentHash::from_bytes(*hasher.finalize().as_bytes());
        (hash, pending.map(|p| p.bind(hash, after_size)), sync)
    } else {
        // Immediate ingestion already hashes its input, including chunked and hash-only files.
        let outcome = st.store_in_cas(&shared.cas).map_err(|e| commit_errno(&e))?;
        if outcome.size != after_size {
            return Err(errno::EIO);
        }
        shared.ensure_accepts_changes()?;
        let sync =
            tw.promote_staged_and_refresh_lower(&shared.staging, abs, fsync_requested, None)?;
        (outcome.hash, None, sync)
    };
    if tw.lower_file.is_some()
        && after_size >= 1024 * 1024
        && let Some(st) = tw.staged.take()
    {
        // Release large promoted staging files immediately so subsequent FUSE_RELEASE doesn't
        // occupy a FUSE worker unlinking a multi-MiB temp file.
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
