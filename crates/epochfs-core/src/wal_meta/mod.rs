//! Binary CRC32C WAL frames, SQLite WAL index (`meta.db`), crash recovery, and `fsck`.
//!
//! provides `frame.rs` (binary CRC32C WAL frames); adds `sqlite.rs` (`MetaDb`) and
//! `journal.rs` (`Journal` WAL -> SQLite durability pipeline).

mod frame;
mod journal;
pub mod recovery;
mod repair;
#[cfg(test)]
mod s2_1_tests;
mod sqlite;
#[cfg(test)]
mod tree_root;
#[cfg(test)]
mod unwind;

pub use frame::*;
pub use journal::*;
pub use recovery::*;
pub use repair::*;
pub use sqlite::*;
