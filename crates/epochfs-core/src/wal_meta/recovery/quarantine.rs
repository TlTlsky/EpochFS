//! `lost+found` quarantine of recovered bytes.

use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, RelPath, Result, TxId};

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
        let (hash, size) = fsutil::hash_path_blake3(src)?;
        match fs::rename(src, &dst) {
            Ok(()) => {
                fsutil::set_path_mode(&dst, FILE_MODE)?;
                if let Some(parent) = dst.parent() {
                    let _ = fsutil::fsync_dir(parent);
                }
            }
            Err(_) => {
                copy_private_file(src, &dst)?;
                fsutil::remove_if_exists(src)?;
            }
        }
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size,
            blake3: hash,
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        Ok(())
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

fn copy_private_file(src: &Path, dst: &Path) -> Result<(u64, ContentHash)> {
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
        let _ = fsutil::fsync_dir(parent);
    }
    Ok((
        total,
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
    ))
}
