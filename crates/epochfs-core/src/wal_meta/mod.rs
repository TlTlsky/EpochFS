//! Day 1–2 & Day 7 (§7.1): Binary CRC32C WAL frames, SQLite WAL index (`meta.db`), crash recovery, and `fsck`.
//!
//! Day 1 provides `frame.rs` (binary CRC32C WAL frames); Day 2 adds `sqlite.rs` (`MetaDb`) and
//! `journal.rs` (`Journal` WAL -> SQLite durability pipeline).

mod frame;
mod journal;
pub mod recovery;
mod sqlite;

pub use frame::*;
pub use journal::*;
pub use recovery::*;
pub use sqlite::*;
