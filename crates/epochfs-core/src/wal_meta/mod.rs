//! Day 1–2 & Day 7 (§7.1): Binary CRC32C WAL frames, SQLite WAL index (`meta.db`), crash recovery, and `fsck`.
//!
//! Day 2 adds `sqlite.rs` for the SQLite WAL metadata index.

mod frame;

pub use frame::*;
