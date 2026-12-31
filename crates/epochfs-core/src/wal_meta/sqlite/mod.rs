//! SQLite WAL metadata index (`meta.db`) and event serialization.

mod claims;
mod events;
mod history;
mod readset;
mod schema;
mod tombstones;
mod tree;
mod unstored;

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::model::{EpochError, Result};

pub use readset::{ReadBatch, ReadsetGap};
pub use schema::{EphemeralDbGuard, FormatVersion, ReadsetGapReason};
pub(crate) use schema::{is_newer_version_error, newer_version_error};
pub use tombstones::{CasTombstone, TombstoneReason};
pub(crate) use unstored::mark_unstored;
pub use unstored::record_unstored_from_history;

/// Materialized SQLite WAL index (`meta.db`) backing fast event queries and future tables.
pub struct MetaDb {
    conn: Connection,
    db_path: Option<PathBuf>,
    /// Private temporary copy backing `conn` (see [`MetaDb::open_read_only_offline`]); dropped after `conn`.
    _snapshot: Option<EphemeralDbGuard>,
}

impl MetaDb {
    /// Returns the canonical filesystem path of this `meta.db`, or `None` for in-memory instances.
    #[must_use]
    pub(crate) fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }

    /// Returns a reference to the underlying `rusqlite` connection.
    #[must_use]
    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Runs `read` so that all its queries see the same state, whatever other processes commit.
    pub(crate) fn read_consistently<T>(&self, read: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        // Inside of a transaction that is so already.
        let _tx = if self.conn.is_autocommit() {
            Some(self.conn.unchecked_transaction()?)
        } else {
            None
        };
        read(self)
    }

    fn table_exists(&self, table: &str) -> Result<bool> {
        table_exists_conn(&self.conn, table)
    }

    fn get_kv(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT value FROM meta_kv WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()?)
    }
}

fn enum_to_str<T: Serialize>(v: &T) -> Result<String> {
    match serde_json::to_value(v)? {
        serde_json::Value::String(s) => Ok(s),
        other => Err(EpochError::Storage(format!(
            "expected unit enum string, got {other}"
        ))),
    }
}

fn str_to_enum<T: DeserializeOwned>(s: &str) -> Result<T> {
    Ok(serde_json::from_value(serde_json::Value::String(
        s.to_owned(),
    ))?)
}

fn to_i64(val: u64, label: &str) -> Result<i64> {
    i64::try_from(val).map_err(|_| EpochError::Storage(format!("{label} exceeds i64::MAX: {val}")))
}

fn from_i64(val: i64, label: &str) -> Result<u64> {
    u64::try_from(val).map_err(|_| EpochError::Storage(format!("negative {label}: {val}")))
}

fn to_u32(val: i64) -> Result<u32> {
    u32::try_from(val).map_err(|_| EpochError::Storage(format!("pid/ppid out of range: {val}")))
}

fn table_exists_conn(conn: &Connection, table: &str) -> Result<bool> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![table],
        |r| r.get(0),
    )?;
    Ok(count > 0)
}

fn table_columns_conn(conn: &Connection, table: &str) -> Result<HashSet<String>> {
    if !table
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(EpochError::InvalidArgument(format!(
            "invalid table name '{table}'"
        )));
    }
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
    rows.map(|r| r.map_err(EpochError::from)).collect()
}

#[cfg(test)]
mod consistent_read_tests {
    use super::*;

    #[test]
    fn commits_of_others_stay_invisible_until_the_read_is_over() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("meta.db");
        let (reader, writer) = (MetaDb::open(&path).unwrap(), MetaDb::open(&path).unwrap());
        let count = |db: &MetaDb| -> i64 {
            db.conn()
                .query_row("SELECT count(*) FROM meta_kv", [], |r| r.get(0))
                .unwrap()
        };
        let before = count(&reader);
        reader
            .read_consistently(|db| {
                assert_eq!(count(db), before);
                writer
                    .conn()
                    .execute("INSERT INTO meta_kv(key, value) VALUES ('k', 'v')", [])
                    .unwrap();
                assert_eq!(count(db), before);
                db.read_consistently(|db| {
                    assert_eq!(count(db), before);
                    Ok(())
                })
            })
            .unwrap();
        assert_eq!(count(&reader), before + 1);
    }
}
