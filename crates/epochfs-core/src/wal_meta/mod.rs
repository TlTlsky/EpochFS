//! Binary CRC32C WAL frames, SQLite WAL index (`meta.db`), crash recovery, and `fsck`.
//!
//! provides `frame.rs` (binary CRC32C WAL frames); adds `sqlite.rs` (`MetaDb`) and
//! `journal.rs` (`Journal` WAL -> SQLite durability pipeline).

mod frame;
mod journal;
mod migrate;
pub mod recovery;
mod repair;
#[cfg(test)]
mod s2_1_tests;
#[cfg(test)]
mod s2_4_log_tests;
#[cfg(test)]
mod s2_4_tests;
mod segment;
mod snapshot;
mod sqlite;
mod tree_root;
mod unwind;

pub use frame::*;
pub use journal::*;
pub use migrate::{MigrateReport, drop_v2_backup, migrate_to_v2, migrate_to_v3, restore_v2_backup};
pub(crate) use migrate::{lock_branches_except, note_purged_in_v2_backup, v2_backup_references};
pub use recovery::*;
pub use repair::*;
pub use segment::{FileDigest, Manifest, ManifestState, SnapshotRef, V2Backup};
pub use snapshot::{SnapshotJob, SnapshotReport, rebuild_damaged_meta_db};
pub use sqlite::*;
pub(crate) use tree_root::tree_root_of_entries;
