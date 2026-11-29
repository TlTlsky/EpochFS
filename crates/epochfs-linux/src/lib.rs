//! Linux platform adapter for EpochFS (pure-Rust `fuser` VFS bridge and `/proc` attribution).

pub mod fuse_fs;
pub mod mount;
pub mod proc_probe;
pub mod staging;

use std::path::{Path, PathBuf};

use epochfs_core::intercept::LocalBackingIo;
use epochfs_core::model::{FileState, Result};
use epochfs_core::platform::BackingIo;

/// Linux [`BackingIo`] adapter delegating to [`LocalBackingIo`] (§4.4.1).
#[derive(Debug, Default, Clone, Copy)]
pub struct LinuxBackingIo(pub LocalBackingIo);

impl BackingIo for LinuxBackingIo {
    fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        self.0.read_file(path)
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: u32) -> Result<()> {
        self.0.write_atomic(path, data, mode)
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.0.rename(from, to)
    }

    fn promote_staged(&self, staged: &Path, target: &Path) -> Result<()> {
        self.0.promote_staged(staged, target)
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        self.0.remove_file(path)
    }

    fn mkdir_all(&self, path: &Path, mode: u32) -> Result<()> {
        self.0.mkdir_all(path, mode)
    }

    fn symlink(&self, target: &Path, link: &Path) -> Result<()> {
        self.0.symlink(target, link)
    }

    fn read_link(&self, path: &Path) -> Result<PathBuf> {
        self.0.read_link(path)
    }

    fn set_mode(&self, path: &Path, mode: u32) -> Result<()> {
        self.0.set_mode(path, mode)
    }

    fn metadata(&self, path: &Path) -> Result<FileState> {
        self.0.metadata(path)
    }
}
