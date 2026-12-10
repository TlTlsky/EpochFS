//! Platform-independent core engine for EpochFS.

pub mod failpoint;
mod fsutil;
pub mod model;
pub mod platform;

pub use fsutil::ensure_private_dir;
pub use platform::{AttributionProbe, BackingIo, LauncherRuntime, VfsSessionHost};
