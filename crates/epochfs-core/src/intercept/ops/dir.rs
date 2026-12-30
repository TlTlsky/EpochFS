//! Directory handles, `readdir` / `readdirplus`, and `fsyncdir`.

use std::ffi::{OsStr, OsString};
use std::sync::Arc;
use std::{fs, io};

use crate::coalesce::PathRoute;
use crate::git_bridge::virtualized_worktree_dot_git_bytes;
#[cfg(not(unix))]
use crate::intercept::backing::epoch_err_errno;
#[cfg(unix)]
use crate::intercept::backing::open_flags;
#[cfg(unix)]
use crate::intercept::backing::open_with_raw_flags;
use crate::intercept::backing::{
    CacheTier, VfsAttr, VfsEntryKind, VfsErrno, commit_errno, errno, io_errno, map_vfs_entry_kind,
    metadata_to_vfs_attr,
};
use crate::intercept::handles::{DirEntryInfo, ViewSessionCore, path_to_relpath};
use crate::runtime::ROOT_INODE_ID;
use crate::staging::is_internal_promote_name;

impl ViewSessionCore {
    /// Synchronizes directory `ino` / `fh` on disk and flushes pending write-coalescer drafts
    /// (including deferred CAS snapshots) and [`crate::runtime::PendingReadSetBuffer`] entries.
    pub fn fsyncdir_op(
        &self,
        ino: u64,
        fh: u64,
        datasync: bool,
    ) -> std::result::Result<(), VfsErrno> {
        if self.dir_handle(fh).is_none() {
            return Err(errno::EBADF);
        }
        let barrier = self.intercept.as_ref().map(|ctx| Arc::clone(&ctx.shared));
        let _restore_guard = barrier.as_ref().map(|s| s.read_restore_barrier());
        if !self.inodes.is_live(ino) {
            // Removed while it was open: it is empty, so there is nothing to make durable.
            return Ok(());
        }
        let (rel, abs) = self.resolve_abs(ino)?;
        if let Some(ref shared) = barrier {
            let rel_path = path_to_relpath(&rel)?;
            if !matches!(shared.route(&rel_path), PathRoute::GitProtected) {
                shared.flush_path_or_prefix_errno(&rel_path)?;
            }
            shared
                .flush_pending_readsets_sync()
                .map_err(|e| commit_errno(&e))?;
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

    /// Enumerates `.`, `..`, and non-internal children of directory `ino` without inserting unpinned inodes.
    pub fn read_dir_entries(&self, ino: u64) -> std::result::Result<Vec<DirEntryInfo>, VfsErrno> {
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
    pub fn opendir_op(&self, ino: u64) -> std::result::Result<u64, VfsErrno> {
        let entries = self.read_dir_entries(ino)?;
        let fh = self.alloc_fh();
        self.insert_dir_handle(fh, entries);
        Ok(fh)
    }

    /// Streams directory entries starting at `offset` to `visit(ino, next_offset, kind, name)`,
    /// stopping early if `visit` returns `true` (buffer full).
    pub fn readdir_op<F>(
        &self,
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
        let entries = match self.dir_handle(fh) {
            Some(cached) => cached,
            None => Arc::new(self.read_dir_entries(ino)?),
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
        &self,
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
    ///
    /// An entry with `nlink == 0` stands for a file whose attributes cannot be read. Only its kind
    /// is real, and it must not be cached. Its inode number is new each time, so that these
    /// attributes never reach the inode of a file that somebody has open.
    pub fn readdirplus_with_tier<F>(
        &self,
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

        let entries = match self.dir_handle(fh) {
            Some(cached) => cached,
            None => Arc::new(self.read_dir_entries(ino)?),
        };
        let has_writers = caller_pid != 0 && !self.handles.is_empty();
        let dir_still_live = self.inodes.get_live_rel(ino).as_deref() == Some(dir_rel.as_path());
        {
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
                if is_internal_promote_name(&entry.name.to_string_lossy()) {
                    continue;
                }
                if !dir_still_live {
                    break;
                }
                let child_rel = dir_rel.join(&entry.name);
                let child_abs = self.lower_dir.join(&child_rel);
                let meta = match fs::symlink_metadata(&child_abs) {
                    Ok(m) => m,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                        // A directory may be readable but not searchable: names can be listed,
                        // files cannot be examined.
                        let attr = unknown_attr(self.inodes.alloc_unnamed(), entry.kind, &dir_meta);
                        if visit(next_off, &entry.name, &attr, CacheTier::Volatile) {
                            break;
                        }
                        continue;
                    }
                    Err(e) => return Err(io_errno(&e)),
                };
                let child_ino = self.inodes.get_or_alloc(child_rel.clone());
                let mut attr = if has_writers
                    && let Some(staged_res) =
                        self.stat_open_staged_handle_for_pid(child_ino, caller_pid)
                {
                    staged_res?
                } else {
                    metadata_to_vfs_attr(child_ino, &meta)
                };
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
                    self.cache_tier_for_rel(&child_rel)
                } else {
                    CacheTier::Normal
                };
                if visit(next_off, &entry.name, &attr, tier) {
                    // Reply buffer full: kernel did NOT link this entry, so do NOT bump nlookup.
                    break;
                }
                self.bump_nlookup(child_ino);
            }
        }
        Ok(())
    }

    /// Releases cached directory entries associated with `fh`.
    pub fn releasedir_op(&self, fh: u64) {
        self.remove_dir_handle(fh);
    }
}

fn unknown_attr(ino: u64, kind: VfsEntryKind, dir_meta: &fs::Metadata) -> VfsAttr {
    VfsAttr {
        kind,
        perm: 0,
        size: 0,
        blocks: 0,
        nlink: 0,
        rdev: 0,
        ..metadata_to_vfs_attr(ino, dir_meta)
    }
}
