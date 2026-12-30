//! CAS tombstones and purge scrubbing.

use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;

use rusqlite::{OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};

use crate::model::{ContentHash, EpochError, EventMeta, RelPath, Result, Seq};

use crate::security_gc::purge::PendingPurge;

use super::{MetaDb, from_i64, table_exists_conn, to_i64};

/// Reason a CAS object was removed and recorded in `cas_tombstones`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TombstoneReason {
    Gc,
    Purge,
}

impl TombstoneReason {
    /// Returns the canonical lowercase string (`"gc"` or `"purge"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gc => "gc",
            Self::Purge => "purge",
        }
    }
}

impl fmt::Display for TombstoneReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TombstoneReason {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "gc" => Ok(Self::Gc),
            "purge" => Ok(Self::Purge),
            other => Err(EpochError::Storage(format!(
                "invalid cas_tombstones reason '{other}'"
            ))),
        }
    }
}

/// Tombstone record stored in `cas_tombstones` for objects removed by `gc` or `purge`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CasTombstone {
    pub hash: ContentHash,
    pub reason: TombstoneReason,
    pub rel_path: Option<String>,
    pub seq: Option<Seq>,
    pub created_ns: i64,
}

impl MetaDb {
    /// Inserts or updates a `cas_tombstones` entry (preserving `'purge'` precedence over `'gc'`).
    pub fn insert_tombstone(
        &self,
        hash: &ContentHash,
        reason: TombstoneReason,
        rel_path: Option<&RelPath>,
        seq: Option<Seq>,
        created_ns: i64,
    ) -> Result<()> {
        let rel_str = rel_path.map(RelPath::as_str);
        let seq_i64 = seq.map(|s| to_i64(s, "seq")).transpose()?;
        self.conn
            .execute(
                "INSERT INTO cas_tombstones (hash, reason, rel_path, seq, created_ns) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(hash) DO UPDATE SET \
                   reason = CASE WHEN cas_tombstones.reason = 'purge' THEN 'purge' ELSE excluded.reason END, \
                   rel_path = COALESCE(excluded.rel_path, cas_tombstones.rel_path), \
                   seq = COALESCE(excluded.seq, cas_tombstones.seq), \
                   created_ns = excluded.created_ns",
                params![hash.to_hex(), reason.as_str(), rel_str, seq_i64, created_ns],
            )?;
        Ok(())
    }

    /// The purge that was started but is not known to be finished, v3 only.
    pub(crate) fn pending_purge(&self) -> Result<Option<PendingPurge>> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM meta_kv WHERE key = 'purge_pending'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        raw.map(|raw| Ok(serde_json::from_str(&raw)?)).transpose()
    }

    /// Records or forgets a purge in progress, durably.
    pub(crate) fn set_pending_purge(&mut self, pending: Option<&PendingPurge>) -> Result<()> {
        let json = pending.map(serde_json::to_string).transpose()?;
        self.durable_tx(|tx| {
            tx.execute("DELETE FROM meta_kv WHERE key = 'purge_pending'", [])?;
            if let Some(json) = json {
                tx.execute(
                    "INSERT INTO meta_kv (key, value) VALUES ('purge_pending', ?1)",
                    params![json],
                )?;
            }
            Ok(())
        })
    }

    /// Returns `true` if `hash` is recorded in `cas_tombstones`.
    pub fn is_tombstoned(&self, hash: &ContentHash) -> Result<bool> {
        if !self.table_exists("cas_tombstones")? {
            return Ok(false);
        }
        let found: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM cas_tombstones WHERE hash = ?1 LIMIT 1",
                params![hash.to_hex()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Fetches a single `cas_tombstones` row by `hash`.
    pub fn get_tombstone(&self, hash: &ContentHash) -> Result<Option<CasTombstone>> {
        if !self.table_exists("cas_tombstones")? {
            return Ok(None);
        }
        self.conn
            .query_row(
                "SELECT hash, reason, rel_path, seq, created_ns FROM cas_tombstones WHERE hash = ?1",
                params![hash.to_hex()],
                |r| Ok(decode_tombstone_row(r)),
            )
            .optional()?
            .transpose()
    }

    /// Lists all `cas_tombstones` rows ordered by `created_ns ASC, hash ASC`.
    pub fn list_tombstones(&self) -> Result<Vec<CasTombstone>> {
        if !self.table_exists("cas_tombstones")? {
            return Ok(Vec::new());
        }
        let mut stmt = self
            .conn
            .prepare(
                "SELECT hash, reason, rel_path, seq, created_ns FROM cas_tombstones ORDER BY created_ns ASC, hash ASC",
            )?;
        let rows = stmt.query_map([], |r| Ok(decode_tombstone_row(r)))?;
        rows.map(|r| r?).collect()
    }

    /// Returns the set of all tombstoned `ContentHash`es in `cas_tombstones`.
    pub fn tombstoned_hash_set(&self) -> Result<HashSet<ContentHash>> {
        if !self.table_exists("cas_tombstones")? {
            return Ok(HashSet::new());
        }
        let mut stmt = self.conn.prepare("SELECT hash FROM cas_tombstones")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut set = HashSet::new();
        for row in rows {
            let hex = row?;
            set.insert(ContentHash::from_str(&hex)?);
        }
        Ok(set)
    }

    /// Scrubs `meta.audit_reason` on `events` referencing `rel_path` (with `PRAGMA secure_delete = ON`)
    /// and removes `readsets` rows for `rel_path`, returning the number of event rows scrubbed.
    pub fn scrub_purged_path(&self, rel_path: &RelPath) -> Result<usize> {
        self.conn.execute_batch("PRAGMA secure_delete = ON;")?;
        let tx = self.conn.unchecked_transaction()?;
        let path_str = rel_path.as_str();
        let rows: Vec<(i64, String)> = {
            let mut stmt =
                tx.prepare("SELECT seq, meta FROM events WHERE rel_path = ?1 OR dst_path = ?1")?;
            let mapped = stmt.query_map(params![path_str], |r| Ok((r.get(0)?, r.get(1)?)))?;
            mapped.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut scrubbed = 0usize;
        {
            let mut upd = tx.prepare_cached("UPDATE events SET meta = ?1 WHERE seq = ?2")?;
            for (seq, meta_raw) in rows {
                let mut meta: EventMeta = serde_json::from_str(&meta_raw)?;
                meta.audit_reason = Some("[PURGED]".to_string());
                let new_meta = serde_json::to_string(&meta)?;
                upd.execute(params![new_meta, seq])?;
                scrubbed += 1;
            }
        }
        if table_exists_conn(&tx, "readsets")? {
            tx.execute(
                "DELETE FROM readsets WHERE rel_path = ?1",
                params![path_str],
            )?;
        }
        tx.commit()?;
        Ok(scrubbed)
    }
}

fn decode_tombstone_row(row: &Row<'_>) -> Result<CasTombstone> {
    let hash_hex: String = row.get(0)?;
    let reason_raw: String = row.get(1)?;
    let rel_path: Option<String> = row.get(2)?;
    let seq_raw: Option<i64> = row.get(3)?;
    let created_ns: i64 = row.get(4)?;
    Ok(CasTombstone {
        hash: ContentHash::from_str(&hash_hex)?,
        reason: TombstoneReason::from_str(&reason_raw)?,
        rel_path,
        seq: seq_raw.map(|v| from_i64(v, "seq")).transpose()?,
        created_ns,
    })
}
