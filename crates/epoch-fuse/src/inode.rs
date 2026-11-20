use std::collections::{BTreeSet, HashMap};
use std::ffi::{OsStr, OsString};
use std::fs::Metadata;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::RwLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{FileAttr, FileType, FUSE_ROOT_ID};

/// Internal EpochFS metadata directory hidden at the root of the FUSE mountpoint.
pub const INTERNAL_EPOCH_DIR: &str = ".epoch";

/// Converts Unix `(secs, nsec)` timestamps into `std::time::SystemTime`.
pub fn system_time_from_unix(secs: i64, nsec: i64) -> SystemTime {
    let nanos = nsec.clamp(0, 999_999_999) as u32;
    if secs >= 0 {
        UNIX_EPOCH + Duration::new(secs as u64, nanos)
    } else {
        let abs_secs = secs.unsigned_abs();
        UNIX_EPOCH
            .checked_sub(Duration::from_secs(abs_secs))
            .map(|t| t + Duration::from_nanos(u64::from(nanos)))
            .unwrap_or(UNIX_EPOCH)
    }
}

/// Converts host `std::fs::Metadata` into a `fuser::FileAttr` using the FUSE inode number.
pub fn metadata_to_file_attr(ino: u64, meta: &Metadata) -> FileAttr {
    let ft = meta.file_type();
    let kind = if ft.is_dir() {
        FileType::Directory
    } else if ft.is_symlink() {
        FileType::Symlink
    } else if ft.is_file() {
        FileType::RegularFile
    } else {
        match meta.mode() & libc::S_IFMT {
            libc::S_IFIFO => FileType::NamedPipe,
            libc::S_IFCHR => FileType::CharDevice,
            libc::S_IFBLK => FileType::BlockDevice,
            libc::S_IFSOCK => FileType::Socket,
            _ => FileType::RegularFile,
        }
    };

    FileAttr {
        ino,
        size: meta.size(),
        blocks: meta.blocks(),
        atime: system_time_from_unix(meta.atime(), meta.atime_nsec()),
        mtime: system_time_from_unix(meta.mtime(), meta.mtime_nsec()),
        ctime: system_time_from_unix(meta.ctime(), meta.ctime_nsec()),
        crtime: UNIX_EPOCH,
        kind,
        perm: (meta.mode() & 0o7777) as u16,
        nlink: meta.nlink() as u32,
        uid: meta.uid(),
        gid: meta.gid(),
        rdev: meta.rdev() as u32,
        blksize: meta.blksize() as u32,
        flags: 0,
    }
}

/// Returns `true` if `(parent_ino, name)` targets the reserved root `.epoch` directory.
pub fn is_hidden_internal_name(parent_ino: u64, name: &OsStr) -> bool {
    parent_ino == FUSE_ROOT_ID && name == OsStr::new(INTERNAL_EPOCH_DIR)
}

/// Returns `true` if `rel_path` starts with the reserved `.epoch` directory.
pub fn is_hidden_rel_path(rel_path: &Path) -> bool {
    matches!(
        rel_path.components().next(),
        Some(Component::Normal(c)) if c == OsStr::new(INTERNAL_EPOCH_DIR)
    )
}

/// Validates a single directory entry component from FUSE (`lookup`, `create`, `rename`, etc.).
pub fn validate_entry_name(name: &OsStr) -> Result<(), libc::c_int> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.contains(&b'/') || bytes.contains(&0) {
        return Err(libc::EINVAL);
    }
    Ok(())
}

/// Metadata tracked for an active FUSE inode.
#[derive(Debug, Clone)]
pub struct InodeMeta {
    pub ino: u64,
    pub dev_ino: (u64, u64),
    pub rel_path: PathBuf,
    pub aliases: BTreeSet<PathBuf>,
    pub nlookup: u64,
    pub unlinked: bool,
}

#[derive(Debug)]
struct InodeTableInner {
    next_ino: u64,
    inodes: HashMap<u64, InodeMeta>,
    path_to_ino: HashMap<PathBuf, u64>,
    dev_ino_to_ino: HashMap<(u64, u64), u64>,
}

/// Thread-safe bidirectional table mapping FUSE `ino: u64` <-> workspace-relative paths & `(st_dev, st_ino)`.
#[derive(Debug)]
pub struct InodeTable {
    backing_root: PathBuf,
    inner: RwLock<InodeTableInner>,
}

impl InodeTable {
    /// Initializes an `InodeTable` rooted at `backing_root` with `FUSE_ROOT_ID` (`1`).
    pub fn new(backing_root: impl AsRef<Path>) -> std::io::Result<Self> {
        let root_path = backing_root.as_ref().canonicalize()?;
        let root_meta = std::fs::symlink_metadata(&root_path)?;
        let root_dev_ino = (root_meta.dev(), root_meta.ino());

        let mut aliases = BTreeSet::new();
        aliases.insert(PathBuf::new());

        let mut inodes = HashMap::new();
        inodes.insert(
            FUSE_ROOT_ID,
            InodeMeta {
                ino: FUSE_ROOT_ID,
                dev_ino: root_dev_ino,
                rel_path: PathBuf::new(),
                aliases,
                nlookup: 1,
                unlinked: false,
            },
        );

        let mut path_to_ino = HashMap::new();
        path_to_ino.insert(PathBuf::new(), FUSE_ROOT_ID);

        let mut dev_ino_to_ino = HashMap::new();
        dev_ino_to_ino.insert(root_dev_ino, FUSE_ROOT_ID);

        Ok(Self {
            backing_root: root_path,
            inner: RwLock::new(InodeTableInner {
                next_ino: FUSE_ROOT_ID + 1,
                inodes,
                path_to_ino,
                dev_ino_to_ino,
            }),
        })
    }

    pub fn backing_root(&self) -> &Path {
        &self.backing_root
    }

    /// Converts a workspace-relative path to an absolute backing filesystem path.
    pub fn host_path(&self, rel_path: &Path) -> PathBuf {
        if rel_path.as_os_str().is_empty() {
            self.backing_root.clone()
        } else {
            self.backing_root.join(rel_path)
        }
    }

    /// Returns the primary relative path and `unlinked` flag for `ino`.
    pub fn get_path_info(&self, ino: u64) -> Option<(PathBuf, bool)> {
        let guard = self.inner.read().expect("inode table read lock poisoned");
        guard
            .inodes
            .get(&ino)
            .map(|meta| (meta.rel_path.clone(), meta.unlinked))
    }

    /// Returns all known workspace-relative hard-link aliases (sorted) and `dev_ino` for `ino`.
    pub fn get_aliases_and_dev_ino(&self, ino: u64) -> Option<(Vec<PathBuf>, (u64, u64), bool)> {
        let guard = self.inner.read().expect("inode table read lock poisoned");
        let meta = guard.inodes.get(&ino)?;
        let aliases: Vec<PathBuf> = meta.aliases.iter().cloned().collect();
        Some((aliases, meta.dev_ino, meta.unlinked))
    }

    /// Records `rel_path` as an alias of `ino` if `(dev, ino)` matches (discovered via `/proc/<pid>/fd`).
    pub fn record_discovered_alias(&self, ino: u64, rel_path: &Path, dev_ino: (u64, u64)) {
        let mut guard = self.inner.write().expect("inode table write lock poisoned");
        if let Some(entry) = guard.inodes.get_mut(&ino) {
            if entry.dev_ino == dev_ino && !entry.unlinked {
                entry.aliases.insert(rel_path.to_path_buf());
                guard.path_to_ino.insert(rel_path.to_path_buf(), ino);
            }
        }
    }

    /// Returns the absolute host path for `ino` if it exists and is not unlinked.
    pub fn host_path_for_ino(&self, ino: u64) -> Option<PathBuf> {
        let (rel, unlinked) = self.get_path_info(ino)?;
        if unlinked {
            None
        } else {
            Some(self.host_path(&rel))
        }
    }

    /// Returns a child relative path given a parent inode and component name.
    pub fn child_rel_path(&self, parent: u64, name: &OsStr) -> Result<PathBuf, libc::c_int> {
        validate_entry_name(name)?;
        if is_hidden_internal_name(parent, name) {
            return Err(libc::EACCES);
        }
        let guard = self.inner.read().expect("inode table read lock poisoned");
        let parent_meta = guard.inodes.get(&parent).ok_or(libc::ENOENT)?;
        if parent_meta.unlinked {
            return Err(libc::ENOENT);
        }
        let rel = if parent_meta.rel_path.as_os_str().is_empty() {
            PathBuf::from(name)
        } else {
            parent_meta.rel_path.join(name)
        };
        if is_hidden_rel_path(&rel) {
            return Err(libc::ENOENT);
        }
        Ok(rel)
    }

    /// Returns the best known parent FUSE inode for `ino` (for `readdir` `".."`).
    pub fn parent_ino(&self, ino: u64) -> u64 {
        if ino == FUSE_ROOT_ID {
            return FUSE_ROOT_ID;
        }
        let guard = self.inner.read().expect("inode table read lock poisoned");
        let Some(meta) = guard.inodes.get(&ino) else {
            return FUSE_ROOT_ID;
        };
        let Some(parent_rel) = meta.rel_path.parent() else {
            return FUSE_ROOT_ID;
        };
        guard
            .path_to_ino
            .get(parent_rel)
            .copied()
            .unwrap_or(FUSE_ROOT_ID)
    }

    /// Looks up a child relative path, registering/reusing its FUSE inode and incrementing `nlookup`.
    pub fn register_lookup(&self, rel_path: &Path, meta: &Metadata) -> u64 {
        let dev_ino = (meta.dev(), meta.ino());
        let mut guard = self.inner.write().expect("inode table write lock poisoned");
        Self::upsert_entry_locked(&mut guard, rel_path, dev_ino, true)
    }

    /// Registers a hard link to an existing FUSE `ino` at `new_rel_path` and increments `nlookup`.
    pub fn register_link(&self, ino: u64, new_rel_path: &Path, meta: &Metadata) -> u64 {
        let dev_ino = (meta.dev(), meta.ino());
        let mut guard = self.inner.write().expect("inode table write lock poisoned");
        if let Some(old_at_dst) = guard.path_to_ino.insert(new_rel_path.to_path_buf(), ino) {
            if old_at_dst != ino {
                Self::detach_alias_locked(&mut guard, old_at_dst, new_rel_path);
            }
        }
        if let Some(entry) = guard.inodes.get_mut(&ino) {
            entry.dev_ino = dev_ino;
            entry.aliases.insert(new_rel_path.to_path_buf());
            if entry.unlinked {
                entry.rel_path = new_rel_path.to_path_buf();
                entry.unlinked = false;
            }
            entry.nlookup = entry.nlookup.saturating_add(1);
            guard.dev_ino_to_ino.insert(dev_ino, ino);
            return ino;
        }
        Self::upsert_entry_locked(&mut guard, new_rel_path, dev_ino, true)
    }

    /// Resolves a FUSE inode hint for `readdir` without modifying `nlookup`.
    pub fn peek_ino_for_readdir(&self, rel_path: &Path, meta: &Metadata) -> u64 {
        let dev_ino = (meta.dev(), meta.ino());
        let guard = self.inner.read().expect("inode table read lock poisoned");
        if let Some(&ino) = guard.path_to_ino.get(rel_path) {
            return ino;
        }
        if let Some(&ino) = guard.dev_ino_to_ino.get(&dev_ino) {
            return ino;
        }
        meta.ino().max(FUSE_ROOT_ID + 1)
    }

    /// Decrements `nlookup` for `ino` and evicts non-root inodes when `nlookup` reaches 0.
    pub fn forget(&self, ino: u64, nlookup: u64) {
        if ino == FUSE_ROOT_ID {
            return;
        }
        let mut guard = self.inner.write().expect("inode table write lock poisoned");
        let should_evict = match guard.inodes.get_mut(&ino) {
            Some(meta) => {
                meta.nlookup = meta.nlookup.saturating_sub(nlookup);
                meta.nlookup == 0
            }
            None => false,
        };
        if should_evict {
            if let Some(removed) = guard.inodes.remove(&ino) {
                for alias in &removed.aliases {
                    if guard.path_to_ino.get(alias).copied() == Some(ino) {
                        guard.path_to_ino.remove(alias);
                    }
                }
                if guard.dev_ino_to_ino.get(&removed.dev_ino).copied() == Some(ino) {
                    guard.dev_ino_to_ino.remove(&removed.dev_ino);
                }
            }
        }
    }

    /// Marks `rel_path` as unlinked (called after host `unlink`/`rmdir` succeeds).
    pub fn mark_unlinked(&self, rel_path: &Path) {
        let mut guard = self.inner.write().expect("inode table write lock poisoned");
        if let Some(ino) = guard.path_to_ino.remove(rel_path) {
            Self::detach_alias_locked(&mut guard, ino, rel_path);
        }
    }

    /// Resolves paths and performs a synchronized host `renameat2` + `InodeTable` path/subtree remap.
    pub fn rename_with_host(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
    ) -> Result<(PathBuf, PathBuf), libc::c_int> {
        validate_entry_name(name)?;
        validate_entry_name(newname)?;
        if is_hidden_internal_name(parent, name) || is_hidden_internal_name(newparent, newname) {
            return Err(libc::EACCES);
        }

        let allowed_mask = libc::RENAME_NOREPLACE | libc::RENAME_EXCHANGE;
        if (flags & !allowed_mask) != 0 {
            return Err(libc::EINVAL);
        }
        if (flags & libc::RENAME_NOREPLACE) != 0 && (flags & libc::RENAME_EXCHANGE) != 0 {
            return Err(libc::EINVAL);
        }

        let mut guard = self.inner.write().expect("inode table write lock poisoned");
        let src_parent_meta = guard.inodes.get(&parent).ok_or(libc::ENOENT)?.clone();
        let dst_parent_meta = guard.inodes.get(&newparent).ok_or(libc::ENOENT)?.clone();
        if src_parent_meta.unlinked || dst_parent_meta.unlinked {
            return Err(libc::ENOENT);
        }

        let src_rel = join_rel(&src_parent_meta.rel_path, name);
        let dst_rel = join_rel(&dst_parent_meta.rel_path, newname);
        if is_hidden_rel_path(&src_rel) || is_hidden_rel_path(&dst_rel) {
            return Err(libc::EACCES);
        }

        let src_host = self.host_path(&src_rel);
        let dst_host = self.host_path(&dst_rel);
        let src_c = path_to_cstring(&src_host)?;
        let dst_c = path_to_cstring(&dst_host)?;

        let rc = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                src_c.as_ptr(),
                libc::AT_FDCWD,
                dst_c.as_ptr(),
                flags,
            )
        };
        if rc != 0 {
            let err = std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO);
            return Err(err);
        }

        if src_rel == dst_rel {
            return Ok((src_rel, dst_rel));
        }

        if (flags & libc::RENAME_EXCHANGE) != 0 {
            Self::remap_exchange_locked(&mut guard, &src_rel, &dst_rel);
        } else {
            Self::remap_replace_locked(&mut guard, &src_rel, &dst_rel);
        }

        Ok((src_rel, dst_rel))
    }

    fn upsert_entry_locked(
        guard: &mut InodeTableInner,
        rel_path: &Path,
        dev_ino: (u64, u64),
        increment_lookup: bool,
    ) -> u64 {
        let existing_ino = guard.dev_ino_to_ino.get(&dev_ino).copied();

        // If `rel_path` previously pointed to a different inode, detach it cleanly.
        if let Some(prev_ino) = guard.path_to_ino.get(rel_path).copied() {
            if Some(prev_ino) != existing_ino {
                guard.path_to_ino.remove(rel_path);
                Self::detach_alias_locked(guard, prev_ino, rel_path);
            }
        }

        if let Some(ino) = existing_ino {
            guard.path_to_ino.insert(rel_path.to_path_buf(), ino);
            if let Some(entry) = guard.inodes.get_mut(&ino) {
                entry.aliases.insert(rel_path.to_path_buf());
                if entry.unlinked || entry.rel_path.as_os_str().is_empty() {
                    entry.rel_path = rel_path.to_path_buf();
                }
                entry.unlinked = false;
                if increment_lookup {
                    entry.nlookup = entry.nlookup.saturating_add(1);
                }
                return ino;
            }
        }

        let ino = guard.next_ino;
        guard.next_ino = guard.next_ino.saturating_add(1);

        let mut aliases = BTreeSet::new();
        aliases.insert(rel_path.to_path_buf());

        guard.inodes.insert(
            ino,
            InodeMeta {
                ino,
                dev_ino,
                rel_path: rel_path.to_path_buf(),
                aliases,
                nlookup: if increment_lookup { 1 } else { 0 },
                unlinked: false,
            },
        );
        guard.path_to_ino.insert(rel_path.to_path_buf(), ino);
        guard.dev_ino_to_ino.insert(dev_ino, ino);
        ino
    }

    fn detach_alias_locked(guard: &mut InodeTableInner, ino: u64, rel_path: &Path) {
        if ino == FUSE_ROOT_ID {
            return;
        }
        let Some(entry) = guard.inodes.get_mut(&ino) else {
            return;
        };
        entry.aliases.remove(rel_path);
        if entry.aliases.is_empty() {
            entry.unlinked = true;
            let dev_ino = entry.dev_ino;
            if guard.dev_ino_to_ino.get(&dev_ino).copied() == Some(ino) {
                guard.dev_ino_to_ino.remove(&dev_ino);
            }
        } else if entry.rel_path == rel_path {
            if let Some(next_primary) = entry.aliases.iter().next().cloned() {
                entry.rel_path = next_primary;
            }
        }
    }

    fn remap_replace_locked(guard: &mut InodeTableInner, src_rel: &Path, dst_rel: &Path) {
        // Detach any existing nodes at or underneath `dst_rel` (overwritten file or empty dir).
        let dst_victims: Vec<(PathBuf, u64)> = guard
            .path_to_ino
            .iter()
            .filter(|(p, _)| p.starts_with(dst_rel))
            .map(|(p, &ino)| (p.clone(), ino))
            .collect();

        for (victim_path, victim_ino) in dst_victims {
            guard.path_to_ino.remove(&victim_path);
            Self::detach_alias_locked(guard, victim_ino, &victim_path);
        }

        // Collect all nodes under `src_rel` (file itself or directory subtree) and move to `dst_rel`.
        let src_nodes: Vec<(PathBuf, u64)> = guard
            .path_to_ino
            .iter()
            .filter(|(p, _)| p.starts_with(src_rel))
            .map(|(p, &ino)| (p.clone(), ino))
            .collect();

        for (old_p, _) in &src_nodes {
            guard.path_to_ino.remove(old_p);
        }

        for (old_p, node_ino) in src_nodes {
            let new_p = rebase_path(&old_p, src_rel, dst_rel);
            guard.path_to_ino.insert(new_p.clone(), node_ino);
            if let Some(meta) = guard.inodes.get_mut(&node_ino) {
                meta.aliases.remove(&old_p);
                meta.aliases.insert(new_p.clone());
                if meta.rel_path == old_p {
                    meta.rel_path = new_p;
                }
            }
        }
    }

    fn remap_exchange_locked(guard: &mut InodeTableInner, src_rel: &Path, dst_rel: &Path) {
        let src_nodes: Vec<(PathBuf, u64)> = guard
            .path_to_ino
            .iter()
            .filter(|(p, _)| p.starts_with(src_rel))
            .map(|(p, &ino)| (p.clone(), ino))
            .collect();
        let dst_nodes: Vec<(PathBuf, u64)> = guard
            .path_to_ino
            .iter()
            .filter(|(p, _)| p.starts_with(dst_rel))
            .map(|(p, &ino)| (p.clone(), ino))
            .collect();

        for (p, _) in src_nodes.iter().chain(dst_nodes.iter()) {
            guard.path_to_ino.remove(p);
        }

        for (old_p, node_ino) in src_nodes {
            let new_p = rebase_path(&old_p, src_rel, dst_rel);
            guard.path_to_ino.insert(new_p.clone(), node_ino);
            if let Some(meta) = guard.inodes.get_mut(&node_ino) {
                meta.aliases.remove(&old_p);
                meta.aliases.insert(new_p.clone());
                if meta.rel_path == old_p {
                    meta.rel_path = new_p;
                }
            }
        }

        for (old_p, node_ino) in dst_nodes {
            let new_p = rebase_path(&old_p, dst_rel, src_rel);
            guard.path_to_ino.insert(new_p.clone(), node_ino);
            if let Some(meta) = guard.inodes.get_mut(&node_ino) {
                meta.aliases.remove(&old_p);
                meta.aliases.insert(new_p.clone());
                if meta.rel_path == old_p {
                    meta.rel_path = new_p;
                }
            }
        }
    }

    /// Returns a snapshot count of tracked inodes (for diagnostics/tests).
    pub fn len(&self) -> usize {
        self.inner
            .read()
            .expect("inode table read lock")
            .inodes
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn join_rel(parent: &Path, name: &OsStr) -> PathBuf {
    if parent.as_os_str().is_empty() {
        PathBuf::from(name)
    } else {
        parent.join(name)
    }
}

fn rebase_path(path: &Path, from_prefix: &Path, to_prefix: &Path) -> PathBuf {
    match path.strip_prefix(from_prefix) {
        Ok(suffix) if suffix.as_os_str().is_empty() => to_prefix.to_path_buf(),
        Ok(suffix) => to_prefix.join(suffix),
        Err(_) => to_prefix.to_path_buf(),
    }
}

/// Converts a host path to a `CString` for raw `libc` calls.
pub fn path_to_cstring(path: &Path) -> Result<std::ffi::CString, libc::c_int> {
    std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| libc::EINVAL)
}

/// Helper converting `OsStr` to `String` lossily for telemetry/audit fields.
pub fn rel_path_to_string(rel: &Path) -> String {
    if rel.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        rel.to_string_lossy().into_owned()
    }
}

/// Helper returning `OsString` for child names safely.
pub fn os_name_clone(name: &OsStr) -> OsString {
    name.to_os_string()
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn inode_table_maps_root_and_forgets_safely() {
        let dir = tempdir().unwrap();
        let file_path = dir.path().join("hello.txt");
        std::fs::write(&file_path, b"hi").unwrap();

        let table = InodeTable::new(dir.path()).unwrap();
        assert_eq!(
            table.host_path_for_ino(FUSE_ROOT_ID),
            Some(dir.path().canonicalize().unwrap())
        );

        let meta = std::fs::symlink_metadata(&file_path).unwrap();
        let ino = table.register_lookup(Path::new("hello.txt"), &meta);
        assert!(ino > FUSE_ROOT_ID);
        assert_eq!(
            table.get_path_info(ino),
            Some((PathBuf::from("hello.txt"), false))
        );

        // Multiple lookups increment nlookup; partial forget keeps inode alive.
        let ino2 = table.register_lookup(Path::new("hello.txt"), &meta);
        assert_eq!(ino, ino2);
        table.forget(ino, 1);
        assert!(table.get_path_info(ino).is_some());

        // Final forget evicts child, never root.
        table.forget(ino, 1);
        assert!(table.get_path_info(ino).is_none());
        table.forget(FUSE_ROOT_ID, 100);
        assert!(table.get_path_info(FUSE_ROOT_ID).is_some());
    }

    #[test]
    fn inode_table_rename_updates_nested_subdirectories_and_overwrite() {
        let dir = tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("src/sub")).unwrap();
        std::fs::write(dir.path().join("src/sub/main.rs"), b"fn main() {}").unwrap();
        std::fs::write(dir.path().join("target.txt"), b"old").unwrap();
        std::fs::write(dir.path().join("target.lock"), b"new").unwrap();

        let table = InodeTable::new(dir.path()).unwrap();
        let src_ino = table.register_lookup(
            Path::new("src"),
            &std::fs::symlink_metadata(dir.path().join("src")).unwrap(),
        );
        let sub_ino = table.register_lookup(
            Path::new("src/sub"),
            &std::fs::symlink_metadata(dir.path().join("src/sub")).unwrap(),
        );
        let file_ino = table.register_lookup(
            Path::new("src/sub/main.rs"),
            &std::fs::symlink_metadata(dir.path().join("src/sub/main.rs")).unwrap(),
        );

        // Rename `src` -> `renamed_src`
        table
            .rename_with_host(
                FUSE_ROOT_ID,
                OsStr::new("src"),
                FUSE_ROOT_ID,
                OsStr::new("renamed_src"),
                0,
            )
            .unwrap();

        assert_eq!(
            table.get_path_info(src_ino),
            Some((PathBuf::from("renamed_src"), false))
        );
        assert_eq!(
            table.get_path_info(sub_ino),
            Some((PathBuf::from("renamed_src/sub"), false))
        );
        assert_eq!(
            table.get_path_info(file_ino),
            Some((PathBuf::from("renamed_src/sub/main.rs"), false))
        );

        // Atomic overwrite rename: target.lock -> target.txt
        let old_target_ino = table.register_lookup(
            Path::new("target.txt"),
            &std::fs::symlink_metadata(dir.path().join("target.txt")).unwrap(),
        );
        let lock_ino = table.register_lookup(
            Path::new("target.lock"),
            &std::fs::symlink_metadata(dir.path().join("target.lock")).unwrap(),
        );
        table
            .rename_with_host(
                FUSE_ROOT_ID,
                OsStr::new("target.lock"),
                FUSE_ROOT_ID,
                OsStr::new("target.txt"),
                0,
            )
            .unwrap();

        assert_eq!(
            table.get_path_info(lock_ino),
            Some((PathBuf::from("target.txt"), false))
        );
        assert_eq!(
            table.get_path_info(old_target_ino),
            Some((PathBuf::from("target.txt"), true))
        );

        // RENAME_NOREPLACE fails with EEXIST when destination already exists.
        std::fs::write(dir.path().join("other.txt"), b"other").unwrap();
        let err = table
            .rename_with_host(
                FUSE_ROOT_ID,
                OsStr::new("other.txt"),
                FUSE_ROOT_ID,
                OsStr::new("target.txt"),
                libc::RENAME_NOREPLACE,
            )
            .unwrap_err();
        assert_eq!(err, libc::EEXIST);

        // RENAME_EXCHANGE swaps paths in both host and InodeTable.
        let other_ino = table.register_lookup(
            Path::new("other.txt"),
            &std::fs::symlink_metadata(dir.path().join("other.txt")).unwrap(),
        );
        table
            .rename_with_host(
                FUSE_ROOT_ID,
                OsStr::new("other.txt"),
                FUSE_ROOT_ID,
                OsStr::new("target.txt"),
                libc::RENAME_EXCHANGE,
            )
            .unwrap();
        assert_eq!(
            table.get_path_info(other_ino),
            Some((PathBuf::from("target.txt"), false))
        );
        assert_eq!(
            table.get_path_info(lock_ino),
            Some((PathBuf::from("other.txt"), false))
        );
    }

    #[test]
    fn epoch_internal_directory_is_isolated() {
        let dir = tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".epoch")).unwrap();
        let table = InodeTable::new(dir.path()).unwrap();

        assert!(is_hidden_internal_name(FUSE_ROOT_ID, OsStr::new(".epoch")));
        assert!(!is_hidden_internal_name(2, OsStr::new(".epoch")));
        assert_eq!(
            table.child_rel_path(FUSE_ROOT_ID, OsStr::new(".epoch")),
            Err(libc::EACCES)
        );
    }
}
