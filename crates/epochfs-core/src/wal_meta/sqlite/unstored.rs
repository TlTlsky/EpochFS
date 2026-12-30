//! Contents that were left out of CAS on purpose (`unstored_content`, format v3), and the size limit
//! that decides so.

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::cas::{CasStore, DEFAULT_LARGE_FILE_THRESHOLD};
use crate::model::{
    ContentHash, EpochError, FileKind, FileState, OpKind, Result, UnstoredReason, WorkspaceEvent,
};
use crate::version::TreeEntry;

use super::events::events_after_conn;
use super::{MetaDb, enum_to_str, table_exists_conn, to_i64};

const LARGE_FILE_LIMIT_KEY: &str = "large_file_limit";

impl MetaDb {
    /// Largest file, in bytes, whose content is stored; `None` means no limit.
    pub fn large_file_limit(&self) -> Result<Option<u64>> {
        self.get_kv(LARGE_FILE_LIMIT_KEY)?
            .map(|raw| {
                raw.parse().map_err(|_| {
                    EpochError::Storage(format!("invalid {LARGE_FILE_LIMIT_KEY} '{raw}'"))
                })
            })
            .transpose()
    }

    /// Sets the limit for files written from now on. The caller must make sure that no process has
    /// the workspace mounted: a daemon reads the limit once.
    ///
    /// Files up to [`DEFAULT_LARGE_FILE_THRESHOLD`] are always stored, so a lower limit is refused.
    pub fn set_large_file_limit(&mut self, limit: Option<u64>) -> Result<()> {
        if limit.is_some_and(|l| l < DEFAULT_LARGE_FILE_THRESHOLD) {
            return Err(EpochError::InvalidArgument(format!(
                "the large-file limit cannot be below {DEFAULT_LARGE_FILE_THRESHOLD} bytes"
            )));
        }
        self.durable_tx(|tx| {
            match limit {
                Some(limit) => tx.execute(
                    "INSERT INTO meta_kv (key, value) VALUES (?1, ?2) \
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![LARGE_FILE_LIMIT_KEY, limit.to_string()],
                )?,
                None => tx.execute(
                    "DELETE FROM meta_kv WHERE key = ?1",
                    params![LARGE_FILE_LIMIT_KEY],
                )?,
            };
            Ok(())
        })
    }

    /// Whether `hash` is recorded as left out of CAS on purpose. It may have been stored since.
    pub fn is_unstored(&self, hash: &ContentHash) -> Result<bool> {
        if !self.table_exists("unstored_content")? {
            return Ok(false);
        }
        Ok(self
            .conn
            .prepare_cached("SELECT 1 FROM unstored_content WHERE hash = ?1")?
            .query_row(params![hash.to_hex()], |_| Ok(()))
            .optional()?
            .is_some())
    }

    /// Records baseline entries, which have no event, whose size is above the limit.
    pub(crate) fn record_unstored_baseline(&self, entries: &[TreeEntry]) -> Result<()> {
        let Some(limit) = self.large_file_limit()? else {
            return Ok(());
        };
        for entry in entries {
            if entry.kind == FileKind::File
                && entry.size > limit
                && let Some(hash) = entry.content_hash
            {
                insert_unstored(&self.conn, &hash, entry.size, UnstoredReason::SizeLimit)?;
            }
        }
        Ok(())
    }
}

/// Marks an event whose new content is above `limit`, just before it is written to the WAL.
pub(crate) fn mark_unstored(ev: &mut WorkspaceEvent, limit: u64) {
    if matches!(ev.op, OpKind::Create | OpKind::Write | OpKind::Truncate)
        && ev.after_state.kind == Some(FileKind::File)
        && ev.after_state.size > limit
    {
        ev.meta.unstored = Some(UnstoredReason::SizeLimit);
    }
}

/// Applies the mark set by [`mark_unstored`].
pub(super) fn apply_unstored(tx: &Transaction<'_>, ev: &WorkspaceEvent) -> Result<()> {
    match (ev.meta.unstored, ev.after_state.content_hash) {
        (Some(reason), Some(hash)) if table_exists_conn(tx, "unstored_content")? => {
            insert_unstored(tx, &hash, ev.after_state.size, reason)
        }
        _ => Ok(()),
    }
}

/// Records every file content above the v2 threshold that the tree or an event refers to and that
/// `cas` does not hold: a v2 workspace kept only the hash of those. The migration must call this in its commit transaction,
/// after `unstored_content` was created; it is harmless to repeat.
pub fn record_unstored_from_history(tx: &Transaction<'_>, cas: &CasStore) -> Result<()> {
    let record = |hash: Option<ContentHash>, size: u64| match hash {
        Some(hash) if size > DEFAULT_LARGE_FILE_THRESHOLD && !cas.contains(&hash) => {
            insert_unstored(tx, &hash, size, UnstoredReason::FormatV2)
        }
        _ => Ok(()),
    };
    let record_state = |state: &FileState| match state.kind {
        Some(FileKind::File) => record(state.content_hash, state.size),
        _ => Ok(()),
    };
    {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT blake3, size FROM tree_entries \
             WHERE kind = ?1 AND size > ?2 AND blake3 IS NOT NULL",
        )?;
        let mut rows = stmt.query(params![
            enum_to_str(&FileKind::File)?,
            to_i64(DEFAULT_LARGE_FILE_THRESHOLD, "threshold")?
        ])?;
        while let Some(row) = rows.next()? {
            let hex: String = row.get(0)?;
            record(Some(hex.parse()?), super::from_i64(row.get(1)?, "size")?)?;
        }
    }
    let mut after = 0;
    loop {
        let batch = events_after_conn(tx, after, 1000)?;
        let Some(last) = batch.last() else {
            break;
        };
        after = last.seq;
        for ev in &batch {
            record_state(&ev.before_state)?;
            record_state(&ev.after_state)?;
            for delta in ev.meta.tree_deltas(ev.op).unwrap_or_default() {
                for snap in [&delta.before, &delta.after].into_iter().flatten() {
                    if snap.kind == FileKind::File {
                        record(snap.content_hash, snap.size)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn insert_unstored(
    conn: &Connection,
    hash: &ContentHash,
    size: u64,
    reason: UnstoredReason,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT OR IGNORE INTO unstored_content (hash, size, reason) VALUES (?1, ?2, ?3)",
    )?
    .execute(params![
        hash.to_hex(),
        to_i64(size, "size")?,
        enum_to_str(&reason)?
    ])?;
    Ok(())
}
