//! `lost+found` quarantine of recovered bytes.

use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, RelPath, Result, TxId};
use crate::staging::PromoteTmpGuard;

use super::lower_sync::crash_point;
use super::{DIR_MODE, FILE_MODE, os_str_bytes};

const STREAM_BUF_SIZE: usize = 64 * 1024;

/// Single quarantined item recorded in `state_dir/lost+found/<recovery_id>/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostFoundItem {
    pub kind: String,
    pub original_path: String,
    pub branch: String,
    pub size: u64,
    pub blake3: ContentHash,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_id: Option<TxId>,
}

/// Manifest written atomically to `state_dir/lost+found/<recovery_id>/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostFoundManifest {
    pub recovery_id: String,
    pub branch: String,
    pub created_ns: i64,
    pub items: Vec<LostFoundItem>,
}

pub(super) fn quarantine_lower_entry(
    work_dir: &Path,
    rel_path: &RelPath,
    reason: &str,
    large_file_threshold: u64,
    lost_found: &mut LostFoundRecorder,
) -> Result<()> {
    let abs = work_dir.join(rel_path.as_str());
    let meta = fs::symlink_metadata(&abs)?;
    if meta.file_type().is_symlink() {
        let target = fs::read_link(&abs)?;
        let bytes = os_str_bytes(target.as_os_str());
        lost_found.quarantine_bytes_to(
            "lower",
            rel_path.as_str(),
            bytes,
            "lower_dirty",
            rel_path.as_str(),
            reason,
        )
    } else if meta.is_file() && meta.len() > large_file_threshold {
        lost_found.quarantine_large_file(
            &abs,
            "lower",
            rel_path.as_str(),
            "lower_dirty",
            rel_path.as_str(),
            reason,
        )
    } else if meta.is_file() {
        lost_found.quarantine_copy_file(
            &abs,
            "lower",
            rel_path.as_str(),
            "lower_dirty",
            rel_path.as_str(),
            reason,
        )
    } else {
        Ok(())
    }
}

pub(super) struct LostFoundRecorder {
    base_dir: PathBuf,
    recovery_id: String,
    branch: String,
    tx_id: Option<TxId>,
    created: bool,
    items: Vec<LostFoundItem>,
}

impl LostFoundRecorder {
    pub(super) fn new(
        state_dir: &Path,
        recovery_id: &str,
        branch_id: &BranchId,
        tx_id: Option<TxId>,
    ) -> Self {
        Self {
            base_dir: state_dir.join("lost+found").join(recovery_id),
            recovery_id: recovery_id.to_string(),
            branch: branch_id.as_str().to_string(),
            tx_id,
            created: false,
            items: Vec::new(),
        }
    }

    pub(super) fn recovery_id(&self) -> &str {
        &self.recovery_id
    }

    pub(super) fn dir_path_string(&self) -> Option<String> {
        self.created.then(|| self.base_dir.display().to_string())
    }

    fn ensure_root(&mut self) -> Result<()> {
        if !self.created {
            if let Some(parent) = self.base_dir.parent() {
                fsutil::ensure_private_dir(parent, DIR_MODE)?;
            }
            fsutil::ensure_private_dir(&self.base_dir, DIR_MODE)?;
            self.created = true;
        }
        Ok(())
    }

    fn ensure_dest_parent(&mut self, subdir: &str, rel_path: &str) -> Result<PathBuf> {
        self.ensure_root()?;
        let sub_root = self.base_dir.join(subdir);
        fsutil::ensure_private_dir(&sub_root, DIR_MODE)?;
        let dst = sub_root.join(rel_path);
        if let Some(parent) = dst.parent() {
            ensure_private_dir_tree(&sub_root, parent)?;
        }
        Ok(dst)
    }

    fn quarantine_copy_file(
        &mut self,
        src: &Path,
        subdir: &str,
        rel_path: &str,
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        let dst = self.ensure_dest_parent(subdir, rel_path)?;
        let (size, blake3) = copy_private_file(src, &dst)?;
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size,
            blake3,
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        Ok(())
    }

    /// Moves a large file instead of copying it, so that recoveries interrupted again and again do
    /// not each leave another full copy. The manifest is written before the move: at any crash
    /// the bytes are either still at `src` or listed in `lost+found`. If a move is impossible or
    /// would preserve a hardlink, sync a private copy and its manifest before unlinking `src`.
    fn quarantine_large_file(
        &mut self,
        src: &Path,
        subdir: &str,
        rel_path: &str,
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        if fsutil::has_single_link(src, &fs::symlink_metadata(src)?) {
            let dst = self.ensure_dest_parent(subdir, rel_path)?;
            let (blake3, size) = fsutil::hash_path_blake3(src)?;
            self.items.push(LostFoundItem {
                kind: kind.to_string(),
                original_path: original_path.to_string(),
                branch: self.branch.clone(),
                size,
                blake3,
                reason: reason.to_string(),
                tx_id: self.tx_id,
            });
            self.write_manifest()?;
            crash_point()?;
            if fs::rename(src, &dst).is_ok() {
                crash_point()?;
                fsutil::set_path_mode(&dst, FILE_MODE)?;
                for dir in [dst.parent(), src.parent()].into_iter().flatten() {
                    fsutil::fsync_dir(dir)?;
                }
                return Ok(());
            }
            self.items.pop();
        }
        self.quarantine_copy_file(src, subdir, rel_path, kind, original_path, reason)?;
        self.write_manifest()?;
        // Retaining the source until materialization would make each interrupted
        // recovery copy this large file again. Drop only the work tree's name.
        let parent = src
            .parent()
            .ok_or_else(|| EpochError::Storage("missing source parent".into()))?;
        {
            let _guard = fsutil::TempWritableDirGuard::acquire(parent)?;
            fsutil::remove_if_exists(src)?;
        }
        fsutil::fsync_dir(parent)
    }

    pub(super) fn quarantine_move_file(
        &mut self,
        src: &Path,
        subdir: &str,
        rel_path: &str,
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        let dst = self.ensure_dest_parent(subdir, rel_path)?;
        // A crash between linking an undo backup and replacing the original leaves
        // both names on the same inode. Renaming the backup alone would let changes
        // to the recovered file (including chmod) affect the live original.
        let copy_then_unlink = || -> Result<_> {
            let digest = copy_private_file(src, &dst)?;
            fsutil::remove_if_exists(src)?;
            Ok(digest)
        };
        let (size, blake3) = if fsutil::has_single_link(src, &fs::symlink_metadata(src)?) {
            let (hash, size) = fsutil::hash_path_blake3(src)?;
            if fs::rename(src, &dst).is_ok() {
                fsutil::set_path_mode(&dst, FILE_MODE)?;
                if let Some(parent) = dst.parent() {
                    fsutil::fsync_dir(parent)?;
                }
                (size, hash)
            } else {
                copy_then_unlink()?
            }
        } else {
            copy_then_unlink()?
        };
        if let Some(parent) = src.parent() {
            fsutil::fsync_dir(parent)?;
        }
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size,
            blake3,
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        crash_point()
    }

    /// Finds a quarantined file holding exactly the bytes `hash`, left by this or any earlier
    /// recovery. Directories without a manifest count too: they come from interrupted recoveries.
    pub(super) fn find_content(&self, hash: &ContentHash, size: u64) -> Result<Option<PathBuf>> {
        let mut dirs: Vec<PathBuf> = self
            .base_dir
            .parent()
            .map(Path::to_path_buf)
            .into_iter()
            .collect();
        while let Some(dir) = dirs.pop() {
            if !fsutil::is_real_dir(&dir)? {
                continue;
            }
            for entry in fs::read_dir(&dir)? {
                let path = entry?.path();
                let meta = fs::symlink_metadata(&path)?;
                if meta.is_dir() {
                    dirs.push(path);
                } else if meta.is_file()
                    && meta.len() == size
                    && fsutil::hash_path_blake3(&path)?.0 == *hash
                {
                    return Ok(Some(path));
                }
            }
        }
        Ok(None)
    }

    /// Drops the manifest entry of a file that was moved from `path` back into the work tree.
    pub(super) fn forget(&mut self, path: &Path, hash: &ContentHash) -> Result<()> {
        let drop_one = |items: &mut Vec<LostFoundItem>| {
            if let Some(i) = items.iter().position(|it| it.blake3 == *hash) {
                items.remove(i);
            }
        };
        let Some(root) = self.base_dir.parent() else {
            return Ok(());
        };
        let Some(id) = path.strip_prefix(root).ok().and_then(|p| p.iter().next()) else {
            return Ok(());
        };
        let dir = root.join(id);
        if dir == self.base_dir {
            drop_one(&mut self.items);
        }
        let manifest_path = dir.join("manifest.json");
        if !fsutil::is_regular_file(&manifest_path)? {
            return Ok(());
        }
        let mut manifest: LostFoundManifest = serde_json::from_slice(&fs::read(&manifest_path)?)?;
        drop_one(&mut manifest.items);
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        fsutil::write_private_file_atomic(&manifest_path, &bytes, FILE_MODE)
    }

    pub(super) fn quarantine_bytes_to(
        &mut self,
        subdir: &str,
        rel_path: &str,
        bytes: &[u8],
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        let dst = self.ensure_dest_parent(subdir, rel_path)?;
        fsutil::write_private_file_atomic(&dst, bytes, FILE_MODE)?;
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size: bytes.len() as u64,
            blake3: ContentHash::of(bytes),
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        Ok(())
    }

    pub(super) fn write_manifest(&mut self) -> Result<()> {
        if self.items.is_empty() {
            return Ok(());
        }
        self.ensure_root()?;
        let manifest = LostFoundManifest {
            recovery_id: self.recovery_id.clone(),
            branch: self.branch.clone(),
            created_ns: fsutil::now_unix_ns(),
            items: self.items.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let manifest_path = self.base_dir.join("manifest.json");
        fsutil::write_private_file_atomic(&manifest_path, &bytes, FILE_MODE)
    }
}

fn ensure_private_dir_tree(root: &Path, target: &Path) -> Result<()> {
    let rel = target
        .strip_prefix(root)
        .map_err(|_| EpochError::Storage("lost+found path escaped root".into()))?;
    let mut cur = root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        fsutil::ensure_private_dir(&cur, DIR_MODE)?;
    }
    Ok(())
}

pub(super) fn copy_private_file(src: &Path, dst: &Path) -> Result<(u64, ContentHash)> {
    let mut ropts = OpenOptions::new();
    ropts.read(true);
    fsutil::open_nofollow(&mut ropts);
    let mut in_file = ropts.open(src)?;

    let mut wopts = OpenOptions::new();
    wopts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        wopts.mode(FILE_MODE);
    }
    fsutil::open_nofollow(&mut wopts);
    let mut out_file = wopts.open(dst)?;
    // Only clean up a file we created. A failed copy must leave the source intact.
    let mut cleanup = PromoteTmpGuard {
        path: Some(dst.to_path_buf()),
    };

    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; STREAM_BUF_SIZE];
    let mut total = 0u64;
    loop {
        let n = in_file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        out_file.write_all(&buf[..n])?;
        total += n as u64;
    }
    fsutil::set_file_mode(&out_file, FILE_MODE)?;
    out_file.sync_all()?;
    if let Some(parent) = dst.parent() {
        fsutil::fsync_dir(parent)?;
    }
    cleanup.path = None;
    Ok((
        total,
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
    ))
}
