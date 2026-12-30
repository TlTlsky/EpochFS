//! Linux platform adapter for EpochFS (pure-Rust `fuser` VFS bridge and `/proc` attribution).

mod cache;
pub mod fuse_fs;
pub mod mount;
pub mod proc_probe;
mod release_fence;
mod request_turns;
pub mod staging;

/// Linux [`epochfs_core::platform::BackingIo`] adapter alias for [`epochfs_core::intercept::LocalBackingIo`].
pub type LinuxBackingIo = epochfs_core::intercept::LocalBackingIo;
