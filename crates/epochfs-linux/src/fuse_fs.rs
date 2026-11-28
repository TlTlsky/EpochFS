//! Day 2–3 (§7.1): Pure-Rust `fuser::Filesystem` synchronous VFS callback bridge.

/// FUSE filesystem skeleton verifying pure-Rust `fuser` compilation without `libfuse`.
#[derive(Debug, Default)]
pub struct EpochFuseFs;

impl EpochFuseFs {
    /// Creates a new skeleton `EpochFuseFs` instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl fuser::Filesystem for EpochFuseFs {}
