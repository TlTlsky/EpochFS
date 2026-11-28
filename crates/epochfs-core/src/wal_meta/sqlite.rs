//! Day 2 (§5.2, §5.3.1, §5.6.1): SQLite WAL metadata index (`meta.db`) and event serialization.

use std::{
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::Path,
};

use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::fsutil;
use crate::model::{
    ActorId, BranchId, EpochError, InodeId, RelPath, Result, Seq, SessionId, ToolContext, TxId,
    WorkspaceEvent,
};
use crate::wal_meta::frame::{ScanReport, decode_event};

const SCHEMA_VERSION: &str = "1";
const DB_FILE_MODE: u32 = 0o600;
const DIR_MODE: u32 = 0o700;
const PRAGMAS_SQL: &str = "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;";

const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS meta_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY, tx_id INTEGER NOT NULL, timestamp_ns INTEGER NOT NULL, actor_id TEXT NOT NULL, session_id TEXT NOT NULL, tool_name TEXT NOT NULL, pid INTEGER, ppid INTEGER, exe_basename TEXT, trust_level TEXT NOT NULL, evidence TEXT NOT NULL, op TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, dst_path TEXT, inode_id INTEGER NOT NULL, before_state TEXT NOT NULL, after_state TEXT NOT NULL, meta TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_events_branch_path_seq ON events(branch_id, rel_path, seq);
CREATE INDEX IF NOT EXISTS idx_events_actor_session_seq ON events(actor_id, session_id, seq);
CREATE INDEX IF NOT EXISTS idx_events_tx_id ON events(tx_id);
CREATE TABLE IF NOT EXISTS tree_entries (branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, kind TEXT NOT NULL, mode INTEGER NOT NULL, size INTEGER NOT NULL, blake3 TEXT, updated_seq INTEGER NOT NULL, PRIMARY KEY(branch_id, rel_path));
CREATE TABLE IF NOT EXISTS checkpoints (cp_id INTEGER PRIMARY KEY, name TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, tree_root TEXT NOT NULL, in_flight_handles TEXT NOT NULL DEFAULT '[]', note TEXT, created_ns INTEGER NOT NULL, UNIQUE(branch_id, name));
CREATE TABLE IF NOT EXISTS readsets (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, content_hash TEXT NOT NULL, first_seq INTEGER NOT NULL, last_read_ns INTEGER NOT NULL, PRIMARY KEY(session_id, branch_id, rel_path, content_hash));
CREATE TABLE IF NOT EXISTS claims (claim_id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL, summary TEXT NOT NULL, deps TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Fresh','Stale')), created_seq INTEGER NOT NULL, stale_reason TEXT);";

const INSERT_EVENT_SQL: &str = "INSERT INTO events (seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)";
const SELECT_EVENTS_SQL: &str = "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE seq > ?1 ORDER BY seq ASC LIMIT ?2";

/// Materialized SQLite WAL index (`meta.db`) backing fast event queries and future Day 3–8 tables.
pub struct MetaDb {
    conn: Connection,
}

impl MetaDb {
    /// Opens or creates `meta.db`, enforces mode `0600`, configures WAL PRAGMAs, and initializes schema.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(parent) = parent {
            fsutil::ensure_private_dir(parent, DIR_MODE)?;
        }
        match fs::symlink_metadata(path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "meta.db path must be a regular non-symlink file: {}",
                    path.display()
                )));
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {
                precreate_private_db_file(path, parent)?;
            }
            Err(e) => return Err(EpochError::Io(e)),
        }

        let conn = Connection::open(path).map_err(storage_err)?;
        fsutil::set_path_mode(path, DB_FILE_MODE)?;
        conn.execute_batch(PRAGMAS_SQL).map_err(storage_err)?;
        conn.execute_batch(SCHEMA_SQL).map_err(storage_err)?;
        conn.execute(
            "INSERT OR IGNORE INTO meta_kv(key, value) VALUES ('schema_version', ?1)",
            params![SCHEMA_VERSION],
        )
        .map_err(storage_err)?;

        let db = Self { conn };
        let ver = db.schema_version()?;
        if ver != SCHEMA_VERSION {
            return Err(EpochError::Storage(format!(
                "unsupported meta.db schema_version '{ver}', expected '{SCHEMA_VERSION}'"
            )));
        }
        Ok(db)
    }

    /// Returns a reference to the underlying `rusqlite` connection.
    #[must_use]
    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Returns the stored `schema_version` from `meta_kv`.
    pub fn schema_version(&self) -> Result<String> {
        self.get_kv("schema_version")?
            .ok_or_else(|| EpochError::Storage("meta_kv missing schema_version".into()))
    }

    /// Returns the total number of rows in `events`.
    pub fn event_count(&self) -> Result<u64> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .map_err(storage_err)?;
        from_i64(count, "event_count")
    }

    /// Returns the maximum `seq` in `events`, or `None` if empty.
    pub fn max_seq(&self) -> Result<Option<Seq>> {
        let val: Option<i64> = self
            .conn
            .query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))
            .map_err(storage_err)?;
        val.map(|v| from_i64(v, "max_seq")).transpose()
    }

    /// Returns the last WAL `tx_id` materialized into SQLite (`meta_kv['last_applied_tx']`).
    pub fn last_applied_tx(&self) -> Result<Option<TxId>> {
        self.get_kv("last_applied_tx")?
            .map(|raw| {
                raw.parse::<TxId>().map_err(|e| {
                    EpochError::Storage(format!("invalid last_applied_tx '{raw}': {e}"))
                })
            })
            .transpose()
    }

    /// Atomically inserts `events` and updates `last_applied_tx` inside a single `BEGIN IMMEDIATE` tx.
    pub fn insert_tx(&mut self, tx_id: TxId, events: &[WorkspaceEvent]) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_err)?;
        {
            let mut stmt = tx.prepare_cached(INSERT_EVENT_SQL).map_err(storage_err)?;
            for ev in events {
                stmt.execute(params![
                    to_i64(ev.seq, "seq")?,
                    to_i64(ev.tx_id, "tx_id")?,
                    ev.timestamp_ns,
                    ev.actor_id.as_str(),
                    ev.session_id.as_str(),
                    ev.tool.tool_name.as_str(),
                    i64::from(ev.tool.pid),
                    i64::from(ev.tool.ppid),
                    ev.tool.exe_basename.as_str(),
                    enum_to_str(&ev.trust_level)?,
                    enum_to_str(&ev.evidence)?,
                    enum_to_str(&ev.op)?,
                    ev.branch_id.as_str(),
                    ev.rel_path.as_str(),
                    ev.dst_path.as_ref().map(RelPath::as_str),
                    to_i64(ev.inode_id.0, "inode_id")?,
                    serde_json::to_string(&ev.before_state)?,
                    serde_json::to_string(&ev.after_state)?,
                    serde_json::to_string(&ev.meta)?,
                ])
                .map_err(storage_err)?;
            }
        }
        let prev: Option<String> = tx
            .query_row(
                "SELECT value FROM meta_kv WHERE key = 'last_applied_tx'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage_err)?;
        let new_last = match prev {
            Some(raw) => {
                let old = raw.parse::<TxId>().map_err(|e| {
                    EpochError::Storage(format!("invalid last_applied_tx '{raw}': {e}"))
                })?;
                old.max(tx_id)
            }
            None => tx_id,
        };
        tx.execute(
            "INSERT INTO meta_kv(key, value) VALUES ('last_applied_tx', ?1) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![new_last.to_string()],
        )
        .map_err(storage_err)?;
        tx.commit().map_err(storage_err)
    }

    /// Replays committed WAL transactions missing from `events` in commit order (idempotent).
    pub fn apply_committed(&mut self, report: &ScanReport) -> Result<usize> {
        let mut applied = 0usize;
        for (tx_id, payloads) in report.committed_tx_payloads() {
            if tx_exists_in_events(&self.conn, tx_id)? {
                continue;
            }
            let events = payloads
                .iter()
                .map(|bytes| {
                    decode_event(bytes).map_err(|e| {
                        EpochError::Storage(format!(
                            "undecodable WAL event payload in tx {tx_id}: {e}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            self.insert_tx(tx_id, &events)?;
            applied += 1;
        }
        Ok(applied)
    }

    /// Reads `schema_version`, `event_count`, `max_seq`, and unmaterialized tx count read-only.
    pub(crate) fn inspect_read_only(
        path: &Path,
        committed_txs: &[TxId],
    ) -> Result<(Option<String>, u64, Option<Seq>, usize)> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(storage_err)?;
        let db = Self { conn };
        let schema_version = db.get_kv("schema_version")?;
        let event_count = db.event_count()?;
        let max_seq = db.max_seq()?;
        let mut unmaterialized = 0usize;
        for &tx_id in committed_txs {
            if !tx_exists_in_events(&db.conn, tx_id)? {
                unmaterialized += 1;
            }
        }
        Ok((schema_version, event_count, max_seq, unmaterialized))
    }

    /// Queries up to `limit` events with `seq > after_seq`, ordered by `seq ASC`.
    pub fn events_after(&self, after_seq: Seq, limit: usize) -> Result<Vec<WorkspaceEvent>> {
        let mut stmt = self.conn.prepare(SELECT_EVENTS_SQL).map_err(storage_err)?;
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = stmt
            .query_map(params![to_i64(after_seq, "after_seq")?, limit_i64], |r| {
                Ok(decode_row(r))
            })
            .map_err(storage_err)?;
        rows.map(|r| r.map_err(storage_err)?).collect()
    }

    fn get_kv(&self, key: &str) -> Result<Option<String>> {
        self.conn
            .query_row(
                "SELECT value FROM meta_kv WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage_err)
    }
}

fn decode_row(row: &Row<'_>) -> Result<WorkspaceEvent> {
    let col = |i: usize| -> Result<String> { row.get(i).map_err(storage_err) };
    let pid: Option<i64> = row.get(6).map_err(storage_err)?;
    let ppid: Option<i64> = row.get(7).map_err(storage_err)?;
    let exe: Option<String> = row.get(8).map_err(storage_err)?;
    let dst: Option<String> = row.get(14).map_err(storage_err)?;
    Ok(WorkspaceEvent {
        seq: from_i64(row.get(0).map_err(storage_err)?, "seq")?,
        tx_id: from_i64(row.get(1).map_err(storage_err)?, "tx_id")?,
        timestamp_ns: row.get(2).map_err(storage_err)?,
        actor_id: ActorId::new(col(3)?),
        session_id: SessionId::new(col(4)?),
        tool: ToolContext {
            tool_name: col(5)?,
            pid: pid.map(to_u32).transpose()?.unwrap_or(0),
            ppid: ppid.map(to_u32).transpose()?.unwrap_or(0),
            exe_basename: exe.unwrap_or_default(),
        },
        trust_level: str_to_enum(&col(9)?)?,
        evidence: str_to_enum(&col(10)?)?,
        op: str_to_enum(&col(11)?)?,
        branch_id: BranchId::new(col(12)?),
        rel_path: RelPath::parse_or_root(&col(13)?)?,
        dst_path: dst.as_deref().map(RelPath::parse_or_root).transpose()?,
        inode_id: InodeId(from_i64(row.get(15).map_err(storage_err)?, "inode_id")?),
        before_state: serde_json::from_str(&col(16)?)?,
        after_state: serde_json::from_str(&col(17)?)?,
        meta: serde_json::from_str(&col(18)?)?,
    })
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

fn precreate_private_db_file(path: &Path, parent: Option<&Path>) -> Result<()> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(DB_FILE_MODE);
    }
    fsutil::open_nofollow(&mut opts);
    match opts.open(path) {
        Ok(file) => {
            fsutil::set_file_mode(&file, DB_FILE_MODE)?;
            fsutil::fsync_dir(parent.unwrap_or_else(|| Path::new(".")))?;
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
            let meta = fs::symlink_metadata(path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(EpochError::Storage(format!(
                    "meta.db path must be a regular non-symlink file: {}",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

fn tx_exists_in_events(conn: &Connection, tx_id: TxId) -> Result<bool> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM events WHERE tx_id = ?1 LIMIT 1",
            params![to_i64(tx_id, "tx_id")?],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage_err)?;
    Ok(exists.is_some())
}

fn storage_err(err: rusqlite::Error) -> EpochError {
    EpochError::Storage(err.to_string())
}
