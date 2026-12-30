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
#[cfg(test)]
mod s2_4_tests;
mod sqlite;
mod tree_root;
mod unwind;

pub use frame::*;
pub use journal::*;
pub use recovery::*;
pub use repair::*;
pub use sqlite::*;
pub(crate) use tree_root::tree_root_of_entries;
