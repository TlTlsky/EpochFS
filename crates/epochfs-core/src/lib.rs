//! Platform-independent core engine for EpochFS.

pub mod attribution;
pub mod cas;
mod chunk;
pub mod coalesce;
pub mod concurrency;
pub mod failpoint;
mod fsutil;
pub mod git_bridge;
pub mod intercept;
pub mod merge;
pub mod model;
pub mod platform;
pub mod read_source;
pub mod readset;
pub mod runtime;
pub mod security_gc;
pub mod staging;
pub mod version;
pub mod wal_meta;
pub mod workspace;

pub use fsutil::{
    ensure_private_dir, hash_file_blake3, now_unix_ms, now_unix_ns, write_private_file_atomic,
};
pub use intercept::LocalBackingIo;
pub use platform::{
    AttributionProbe, BackingIo, KernelCacheInvalidator, LauncherRuntime, NoopCacheInvalidator,
    VfsSessionHost,
};
