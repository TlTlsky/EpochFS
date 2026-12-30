//! Namespace operations: lookup, mkdir, symlink, unlink/rmdir, and rename.

use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::coalesce::{DraftEvent, PathRoute};
use crate::concurrency::{LockKey, LockMode, TombstoneRecord};
use crate::git_bridge::{
    classify_relevant_git_removal, classify_relevant_git_rename, virtualized_worktree_dot_git_bytes,
};
use crate::intercept::backing::{
    LocalBackingIo, VfsAttr, VfsErrno, capture_state_from_path, create_lower_dir_with_mode,
    epoch_err_errno, errno, execute_lower_rename, io_errno, metadata_to_vfs_attr,
    remove_lower_entry, validate_rename_flags,
};
use crate::intercept::handles::{ViewSessionCore, path_to_relpath};
use crate::intercept::{SharedInterceptRuntime, now_unix_ns};
use crate::model::{
    ConcurrencyEventMeta, EventMeta, FileKind, FileState, InodeId, OpKind, RelPath, WorkspaceEvent,
};
use crate::platform::{AttributedIdentity, BackingIo};
use crate::runtime::{ROOT_INODE_ID, SharedInodeTable};
use crate::staging::{is_internal_promote_name, metadata_mode};

use super::{
    CacheInvalidationBatch, CreateLock, EAGAIN_ERRNO, MAX_CREATE_RETRIES,
    capture_runtime_tracked_state, push_path_and_ancestors,
};

fn sorted_prefix_entries(inodes: &SharedInodeTable, prefix: &Path) -> Vec<(u64, PathBuf)> {
    let mut entries = inodes.collect_prefix_entries(prefix);
    entries.sort();
    entries
}

impl ViewSessionCore {
    /// Removes a `lower_dir` entry whose creation could not be recorded; if that fails too, asks
    /// the next mount to realign.
    pub(super) fn undo_lower_create(&self, abs: &Path, is_dir: bool) {
        if let Err(err) = remove_lower_entry(abs, is_dir, None)
            && err != errno::ENOENT
            && let Some(ctx) = self.intercept.as_ref()
        {
            ctx.shared.engine.mark_lower_diverged(&format!(
                "cannot remove unrecorded '{}' (errno {err})",
                abs.display()
            ));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_created_node(
        &self,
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

        if let Some(ctx) = self.intercept.as_ref() {
            let (rel_path, route) = match self.route_for(&rel) {
                Ok(v) => v,
                Err(err) => {
                    self.undo_lower_create(abs, is_dir);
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
                    if let Err(err) = ctx.record_bypass_write(
                        group_prefix,
                        caller_pid,
                        caller_uid,
                        None,
                        &matched_rule,
                    ) {
                        self.undo_lower_create(abs, is_dir);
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
                        match capture_state_from_path(abs, Some(&ctx.shared.cas)) {
                            Ok(s) => s,
                            Err(e) => {
                                self.undo_lower_create(abs, is_dir);
                                self.rollback_created_lookup(ino);
                                return Err(io_errno(&e));
                            }
                        }
                    };
                    let branch_id = ctx.shared.branch_id.clone();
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
                        self.undo_lower_create(abs, is_dir);
                        self.rollback_created_lookup(ino);
                        return Err(err);
                    }
                }
            }
        }

        Ok(metadata_to_vfs_attr(ino, meta))
    }

    /// Resolves a child entry under `parent`, incrementing `nlookup` and returning its [`VfsAttr`].
    pub fn lookup_op(&self, parent: u64, name: &OsStr) -> std::result::Result<VfsAttr, VfsErrno> {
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
            if let Some(found) = shared.sealing_paths.with_sealing_ino(&rel_path, |ino| {
                if self.inodes.get_live_rel(parent).as_ref() != Some(&parent_rel) {
                    return None;
                }
                let meta = fs::symlink_metadata(&abs).ok()?;
                self.bump_nlookup(ino);
                Some(metadata_to_vfs_attr(ino, &meta))
            }) && let Some(attr) = found
            {
                return Ok(attr);
            }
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
    pub fn forget_op(&self, ino: u64, nlookup: u64) {
        self.release_nlookup(ino, nlookup);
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
        &self,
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
        &self,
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
                        self.undo_lower_create(&abs, false);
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
        &self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        is_dir: bool,
    ) -> std::result::Result<(), VfsErrno> {
        self.remove_entry_op_as(caller_pid, caller_uid, parent, name, is_dir, None)
    }

    /// Like [`Self::remove_entry_op`], but attributes the removal to `identity` when `Some`
    /// instead of probing `caller_pid` against this view.
    ///
    /// For platforms that defer a delete past the request (Windows delete-pending), where the
    /// thread performing the removal is not the requester and the requester may have exited.
    pub fn remove_entry_op_as(
        &self,
        caller_pid: u32,
        caller_uid: u32,
        parent: u64,
        name: &OsStr,
        is_dir: bool,
        identity: Option<&AttributedIdentity>,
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
            shared.ensure_accepts_changes()?;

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
                        match identity {
                            Some(ident) => {
                                shared.observe_git_change(ident.clone(), is_rebase_dir_removal)?;
                            }
                            None => ctx.observe_git_change(
                                caller_pid,
                                caller_uid,
                                None,
                                is_rebase_dir_removal,
                            )?,
                        }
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
                        match identity {
                            Some(ident) => shared
                                .engine
                                .record_bypass_event(
                                    shared.branch_id.clone(),
                                    group_prefix,
                                    ident.clone(),
                                    now_unix_ns(),
                                    &matched_rule,
                                )
                                .map_err(|_| errno::EIO)?,
                            None => ctx.record_bypass_write(
                                group_prefix,
                                caller_pid,
                                caller_uid,
                                None,
                                &matched_rule,
                            )?,
                        }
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

                    shared.ensure_accepts_changes()?;
                    remove_lower_entry(&abs, is_dir, Some(shared.backing.as_ref()))?;

                    let removed_ino = self.inodes.remove_path(&rel).unwrap_or(0);
                    inval.push_entry(Some(&self.view_id), parent, name);
                    if removed_ino != ROOT_INODE_ID {
                        inval.push_inode(Some(&self.view_id), removed_ino);
                    }
                    let ident = identity.cloned().unwrap_or_else(|| {
                        self.intercept
                            .as_ref()
                            .expect("intercept checked")
                            .resolve_caller(caller_pid, caller_uid)
                    });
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
                            && (self.handles.has_ino(removed_ino)
                                || (!shared.active_handles.is_empty()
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
        &self,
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

            shared.ensure_accepts_changes()?;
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
            // Until everything below the new name is recorded.
            let mut _dirs = Vec::new();
            if matches!(new_route, PathRoute::Tracked) && !matches!(old_route, PathRoute::Tracked) {
                _dirs = crate::fsutil::open_unreadable_dirs_below(&old_abs);
                ensure_recordable_tree(&old_abs, &new_rel)?;
            }

            shared.ensure_accepts_changes()?;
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

            // From here `lower_dir` holds the rename: any exit before its events are committed
            // leaves the two out of step.
            let mut unrecorded = UnrecordedRename {
                shared: &shared,
                old: &old_rel_path,
                new: &new_rel_path,
                armed: matches!(old_route, PathRoute::Tracked)
                    || matches!(new_route, PathRoute::Tracked),
            };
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
                unrecorded.armed = false;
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
}

/// Asks the next mount to realign `lower_dir` if dropped while a completed `lower_dir` rename
/// still has no committed event.
struct UnrecordedRename<'a> {
    shared: &'a SharedInterceptRuntime,
    old: &'a RelPath,
    new: &'a RelPath,
    armed: bool,
}

impl Drop for UnrecordedRename<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.shared.engine.mark_lower_diverged(&format!(
                "rename '{}' -> '{}' has no committed event",
                self.old, self.new
            ));
        }
    }
}

/// Checks, before an untracked tree is renamed to the tracked path `new_rel`, that every entry
/// below it has a name that can be recorded.
fn ensure_recordable_tree(old_abs: &Path, new_rel: &Path) -> std::result::Result<(), VfsErrno> {
    let meta = fs::symlink_metadata(old_abs).map_err(|e| io_errno(&e))?;
    if !meta.file_type().is_dir() {
        return Ok(());
    }
    for item in fs::read_dir(old_abs).map_err(|e| io_errno(&e))? {
        let name = item.map_err(|e| io_errno(&e))?.file_name();
        let child_rel = new_rel.join(&name);
        path_to_relpath(&child_rel)?;
        ensure_recordable_tree(&old_abs.join(&name), &child_rel)?;
    }
    Ok(())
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
