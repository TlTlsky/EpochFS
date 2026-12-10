//! Platform-independent core engine for EpochFS.

pub mod cas;
pub mod failpoint;
mod fsutil;
pub mod git_bridge;
pub mod model;
pub mod platform;
pub mod security_gc;

pub use fsutil::ensure_private_dir;
pub use platform::{AttributionProbe, BackingIo, LauncherRuntime, VfsSessionHost};
