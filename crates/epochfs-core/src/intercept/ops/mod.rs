//! Platform-independent intercepted VFS operations implemented on [`ViewSessionCore`].

mod attr;
mod dir;
mod namespace;
mod open;
mod read;
mod seal;
#[cfg(test)]
mod tests;
mod write;

use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::sync::Arc;

use super::SharedInterceptRuntime;
use super::backing::{CacheTier, VfsErrno, capture_tracked_state_cached, errno};
use super::handles::{SessionInodeGuard, ViewSessionCore, path_to_relpath};
use crate::coalesce::{DraftEvent, PathRoute};
use crate::concurrency::{LockKey, LockMode, MultiLockGuard};
use crate::model::{
    BranchId, ConcurrencyEventMeta, EventMeta, FileState, InodeId, OpKind, RelPath,
};
use crate::platform::CacheInvalidationOp;

#[cfg(unix)]
const EAGAIN_ERRNO: VfsErrno = libc::EAGAIN;
#[cfg(not(unix))]
const EAGAIN_ERRNO: VfsErrno = 11;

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

impl SharedInterceptRuntime {
    /// Refuses a change with `EROFS` once a failed commit has halted the engine, like ext4 after
    /// it aborts its journal and remounts read-only.
    ///
    /// Every operation that changes `lower_dir` calls this before touching it; those that flush
    /// or hash first call it again right before the change. A commit failing on another thread
    /// after the last call is covered by [`crate::runtime::EngineState::lower_realign_reason`].
    fn ensure_accepts_changes(&self) -> std::result::Result<(), VfsErrno> {
        if self.engine.has_error() {
            return Err(errno::EROFS);
        }
        Ok(())
    }

    /// After a failed operation on a tracked path that commits no event: if `abs` no longer looks
    /// like `before`, asks the next mount to realign `lower_dir`.
    fn mark_diverged_if_changed(&self, abs: &Path, rel_path: &RelPath, before: &FileState) {
        let unchanged =
            capture_runtime_tracked_state(abs, rel_path, self).is_ok_and(|now| now == *before);
        if !unchanged {
            self.engine
                .mark_lower_diverged(&format!("'{rel_path}' changed without a committed event"));
        }
    }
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
        shared.ensure_accepts_changes()?;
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
            shared.ensure_accepts_changes()?;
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
        let Some(rel) = self.inodes.get_live_rel(ino) else {
            return CacheTier::Volatile;
        };
        self.cache_tier_for_rel(&rel)
    }

    pub(crate) fn cache_tier_for_rel(&self, rel: &Path) -> CacheTier {
        if let Some(ctx) = self.intercept.as_ref()
            && ctx.shared.has_open_conflict_in_dir(rel)
        {
            return CacheTier::Volatile;
        }
        let Ok(rel_path) = path_to_relpath(rel) else {
            return CacheTier::Volatile;
        };
        let s = rel_path.as_str();
        let name = s.rsplit('/').next().unwrap_or(s);
        if name.ends_with(".lock") || name.contains(".epochfs-conflict.") {
            return CacheTier::Volatile;
        }
        if matches!(
            s,
            ".epochfsignore"
                | ".git"
                | ".git/HEAD"
                | ".git/index"
                | ".git/packed-refs"
                | ".git/refs"
        ) || s.starts_with(".git/refs/")
        {
            return CacheTier::Volatile;
        }
        if let Some(git_rest) = s.strip_prefix(".git/") {
            if !git_rest.contains('/') && git_rest.ends_with("_HEAD") {
                return CacheTier::Volatile;
            }
            if git_rest.starts_with("objects/") {
                return CacheTier::Stable;
            }
            return CacheTier::Normal;
        }
        if let Some(ctx) = self.intercept.as_ref() {
            match ctx.shared.route(&rel_path) {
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
}
