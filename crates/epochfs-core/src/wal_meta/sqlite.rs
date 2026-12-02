//! Day 2 (§5.2, §5.3.1, §5.6.1): SQLite WAL metadata index (`meta.db`) and event serialization.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::Path,
    str::FromStr,
    time::Duration,
};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Row, Transaction, TransactionBehavior, params,
    params_from_iter, types::Value,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::fsutil;
use crate::model::{
    ActorId, BranchId, BranchRecord, CheckpointRecord, ConflictKeepStrategy, ConflictRecord,
    ConflictStatus, ConflictStatusFilter, ContentHash, EpochError, EventMeta, FileKind, FileState,
    InFlightHandleInfo, InodeId, OpKind, ReadSetEntry, RelPath, Result, Seq, SessionId,
    ToolContext, TreeItemSnapshot, TxId, WorkspaceEvent,
};
use crate::version::{HistoryFilter, HistoryFilterExt, TreeEntry};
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
CREATE TABLE IF NOT EXISTS branches (branch_id TEXT PRIMARY KEY, parent_branch TEXT, parent_seq INTEGER, fork_event_seq INTEGER NOT NULL, head_tree_root TEXT NOT NULL, created_ns INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS readsets (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, content_hash TEXT NOT NULL, first_seq INTEGER NOT NULL, last_read_ns INTEGER NOT NULL, PRIMARY KEY(session_id, branch_id, rel_path, content_hash));
CREATE TABLE IF NOT EXISTS claims (claim_id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL, summary TEXT NOT NULL, deps TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Fresh','Stale')), created_seq INTEGER NOT NULL, stale_reason TEXT);
CREATE TABLE IF NOT EXISTS conflicts (conflict_id TEXT PRIMARY KEY, branch_id TEXT NOT NULL, event_seq INTEGER NOT NULL, rel_path TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Open','Resolved')), base_hash TEXT, prev_hash TEXT, curr_hash TEXT, base_mode INTEGER, base_size INTEGER, prev_mode INTEGER, prev_size INTEGER, curr_mode INTEGER, curr_size INTEGER, prev_actor TEXT, prev_session TEXT, curr_actor TEXT NOT NULL, curr_session TEXT NOT NULL, sidecar_path TEXT, created_ns INTEGER NOT NULL, resolved_seq INTEGER, resolved_strategy TEXT, resolved_ns INTEGER);
CREATE INDEX IF NOT EXISTS idx_conflicts_branch_status ON conflicts(branch_id, status, event_seq);";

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

    /// Opens an existing `meta.db` read-only with a 5s busy timeout so readers never block or mutate WAL/schema.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        match fs::symlink_metadata(path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "meta.db path must be a regular non-symlink file: {}",
                    path.display()
                )));
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return Err(EpochError::NotFound(format!(
                    "meta.db not found: {}",
                    path.display()
                )));
            }
            Err(e) => return Err(EpochError::Io(e)),
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(storage_err)?;
        conn.busy_timeout(Duration::from_millis(5000))
            .map_err(storage_err)?;
        Ok(Self { conn })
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

    /// Returns `true` if `tx_id` is already materialized in `events`.
    pub fn tx_exists(&self, tx_id: TxId) -> Result<bool> {
        tx_exists_in_events(&self.conn, tx_id)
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
        for ev in events {
            apply_tree_event(&tx, ev)?;
        }
        let mut touched_branches: BTreeSet<String> = BTreeSet::new();
        for ev in events {
            if ev.branch_id.as_str() != "main" {
                touched_branches.insert(ev.branch_id.as_str().to_owned());
            }
        }
        for b in touched_branches {
            let b_id = BranchId::new(&b);
            if get_branch_row_conn(&tx, &b_id)?.is_some() {
                let root = compute_tree_root_conn(&tx, &b_id)?;
                tx.execute(
                    "UPDATE branches SET head_tree_root = ?1 WHERE branch_id = ?2",
                    params![root.to_hex(), b],
                )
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
        let db = Self::open_read_only(path)?;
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

    /// Replaces all `tree_entries` for `branch_id` with `entries` inside a single `BEGIN IMMEDIATE` tx.
    pub fn replace_baseline_entries(
        &mut self,
        branch_id: &BranchId,
        entries: &[TreeEntry],
    ) -> Result<usize> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_err)?;
        tx.execute(
            "DELETE FROM tree_entries WHERE branch_id = ?1",
            params![branch_id.as_str()],
        )
        .map_err(storage_err)?;
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )
                .map_err(storage_err)?;
            for entry in entries {
                if &entry.branch_id != branch_id {
                    return Err(EpochError::InvalidArgument(format!(
                        "baseline entry branch '{}' does not match target '{}'",
                        entry.branch_id, branch_id
                    )));
                }
                let hash_hex = entry.content_hash.as_ref().map(ContentHash::to_hex);
                stmt.execute(params![
                    branch_id.as_str(),
                    entry.rel_path.as_str(),
                    enum_to_str(&entry.kind)?,
                    i64::from(entry.mode),
                    to_i64(entry.size, "size")?,
                    hash_hex.as_deref(),
                    to_i64(entry.updated_seq, "updated_seq")?,
                ])
                .map_err(storage_err)?;
            }
        }
        tx.commit().map_err(storage_err)?;
        Ok(entries.len())
    }

    /// Fetches a single materialized tree entry for `(branch_id, rel_path)`.
    pub fn get_tree_entry(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<Option<TreeEntry>> {
        self.conn
            .query_row(
                "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                params![branch_id.as_str(), rel_path.as_str()],
                |r| Ok(decode_tree_entry_row(r)),
            )
            .optional()
            .map_err(storage_err)?
            .transpose()
    }

    /// Lists all materialized tree entries for `branch_id` ordered by `rel_path ASC`.
    pub fn list_tree_entries(&self, branch_id: &BranchId) -> Result<Vec<TreeEntry>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
            )
            .map_err(storage_err)?;
        let rows = stmt
            .query_map(params![branch_id.as_str()], |r| {
                Ok(decode_tree_entry_row(r))
            })
            .map_err(storage_err)?;
        rows.map(|r| r.map_err(storage_err)?).collect()
    }

    /// Computes the canonical BLAKE3 logical tree root hash for `branch_id`.
    pub fn compute_tree_root(&self, branch_id: &BranchId) -> Result<ContentHash> {
        compute_tree_root_conn(&self.conn, branch_id)
    }

    /// Reconstructs the logical tree of `branch_id` at `target_seq` by unwinding events with `seq > target_seq`.
    pub fn reconstruct_tree_at_seq(
        &self,
        branch_id: &BranchId,
        target_seq: Seq,
    ) -> Result<Vec<TreeEntry>> {
        reconstruct_tree_at_seq_conn(&self.conn, branch_id, target_seq, None)
    }

    /// Returns the maximum `seq` in `events` for `branch_id`, or `None` if no events exist on that branch.
    pub fn max_seq_for_branch(&self, branch_id: &BranchId) -> Result<Option<Seq>> {
        let val: Option<i64> = self
            .conn
            .query_row(
                "SELECT MAX(seq) FROM events WHERE branch_id = ?1",
                params![branch_id.as_str()],
                |r| r.get(0),
            )
            .map_err(storage_err)?;
        val.map(|v| from_i64(v, "max_seq")).transpose()
    }

    /// Fetches a checkpoint by `(branch_id, name)`.
    pub fn get_checkpoint(
        &self,
        branch_id: &BranchId,
        name: &str,
    ) -> Result<Option<CheckpointRecord>> {
        get_checkpoint_conn(&self.conn, branch_id, name)
    }

    /// Resolves a checkpoint by `name` on `branch_id`, walking ancestor branches up to their `parent_seq`.
    pub fn resolve_checkpoint_with_ancestors(
        &self,
        branch_id: &BranchId,
        name: &str,
    ) -> Result<Option<CheckpointRecord>> {
        let mut cur_branch = branch_id.clone();
        let mut max_ancestor_seq: Option<Seq> = None;
        let mut visited: HashSet<String> = HashSet::new();

        loop {
            if !visited.insert(cur_branch.as_str().to_owned()) {
                return Err(EpochError::Storage(format!(
                    "branch ancestry cycle detected at '{}'",
                    cur_branch
                )));
            }
            if let Some(cp) = get_checkpoint_conn(&self.conn, &cur_branch, name)?
                && max_ancestor_seq.is_none_or(|limit| cp.seq <= limit)
            {
                return Ok(Some(cp));
            }
            if cur_branch.as_str() == "main" {
                return Ok(None);
            }
            let Some(branch_rec) = get_branch_row_conn(&self.conn, &cur_branch)? else {
                return Ok(None);
            };
            let (Some(parent), Some(parent_seq)) =
                (branch_rec.parent_branch, branch_rec.parent_seq)
            else {
                return Ok(None);
            };
            max_ancestor_seq = Some(match max_ancestor_seq {
                Some(prev) => prev.min(parent_seq),
                None => parent_seq,
            });
            cur_branch = parent;
        }
    }

    /// Lists checkpoints (all branches if `branch_id` is `None`, or filtered by `branch_id`), ordered by `seq ASC, cp_id ASC`.
    pub fn list_checkpoints(&self, branch_id: Option<&BranchId>) -> Result<Vec<CheckpointRecord>> {
        if let Some(branch) = branch_id {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints WHERE branch_id = ?1 ORDER BY seq ASC, cp_id ASC",
                )
                .map_err(storage_err)?;
            let rows = stmt
                .query_map(params![branch.as_str()], |r| Ok(decode_checkpoint_row(r)))
                .map_err(storage_err)?;
            rows.map(|r| r.map_err(storage_err)?).collect()
        } else {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints ORDER BY seq ASC, cp_id ASC",
                )
                .map_err(storage_err)?;
            let rows = stmt
                .query_map([], |r| Ok(decode_checkpoint_row(r)))
                .map_err(storage_err)?;
            rows.map(|r| r.map_err(storage_err)?).collect()
        }
    }

    /// Fetches a branch record by `branch_id` (synthesizing `"main"` if not explicitly stored).
    pub fn get_branch(&self, branch_id: &BranchId) -> Result<Option<BranchRecord>> {
        if let Some(rec) = get_branch_row_conn(&self.conn, branch_id)? {
            return Ok(Some(rec));
        }
        if branch_id.as_str() == "main" {
            return Ok(Some(synthesize_main_branch(&self.conn)?));
        }
        Ok(None)
    }

    /// Lists all workspace branches with synthesized `"main"` first followed by `branches` ordered by `fork_event_seq ASC`.
    pub fn list_branches(&self) -> Result<Vec<BranchRecord>> {
        let mut out = vec![synthesize_main_branch(&self.conn)?];
        let mut stmt = self
            .conn
            .prepare(
                "SELECT branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns FROM branches WHERE branch_id != 'main' ORDER BY fork_event_seq ASC",
            )
            .map_err(storage_err)?;
        let rows = stmt
            .query_map([], |r| Ok(decode_branch_row(r)))
            .map_err(storage_err)?;
        for row in rows {
            out.push(row.map_err(storage_err)??);
        }
        Ok(out)
    }

    /// Queries event history newest-first (`ORDER BY seq DESC LIMIT limit`, default `50` when `limit == 0`).
    pub fn query_history(&self, filter: &HistoryFilter) -> Result<Vec<WorkspaceEvent>> {
        self.query_history_ext(&HistoryFilterExt::from(filter.clone()))
    }

    /// Queries event history newest-first with extended `op`, `since_seq`, and `until_seq` filters.
    pub fn query_history_ext(&self, filter: &HistoryFilterExt) -> Result<Vec<WorkspaceEvent>> {
        let mut sql = String::from(
            "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events",
        );
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<Value> = Vec::new();

        if let Some(ref branch) = filter.branch {
            args.push(Value::Text(branch.clone()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        }
        if let Some(ref path) = filter.path {
            args.push(Value::Text(path.as_str().to_owned()));
            let idx = args.len();
            clauses.push(format!("(rel_path = ?{idx} OR dst_path = ?{idx})"));
        }
        if let Some(ref actor) = filter.actor {
            args.push(Value::Text(actor.clone()));
            clauses.push(format!("actor_id = ?{}", args.len()));
        }
        if let Some(ref session) = filter.session {
            args.push(Value::Text(session.clone()));
            clauses.push(format!("session_id = ?{}", args.len()));
        }
        if let Some(op) = filter.op {
            args.push(Value::Text(enum_to_str(&op)?));
            clauses.push(format!("op = ?{}", args.len()));
        }
        if let Some(since_seq) = filter.since_seq {
            args.push(Value::Integer(to_i64(since_seq, "since_seq")?));
            clauses.push(format!("seq >= ?{}", args.len()));
        }
        if let Some(until_seq) = filter.until_seq {
            args.push(Value::Integer(to_i64(until_seq, "until_seq")?));
            clauses.push(format!("seq <= ?{}", args.len()));
        }

        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        let limit = if filter.limit == 0 { 50 } else { filter.limit };
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        args.push(Value::Integer(limit_i64));
        sql.push_str(&format!(" ORDER BY seq DESC LIMIT ?{}", args.len()));

        let mut stmt = self.conn.prepare(&sql).map_err(storage_err)?;
        let rows = stmt
            .query_map(params_from_iter(args.iter()), |r| Ok(decode_row(r)))
            .map_err(storage_err)?;
        rows.map(|r| r.map_err(storage_err)?).collect()
    }

    /// Lists recorded conflicts filtered by optional `branch_id`, `status`, and `path`, ordered by `event_seq ASC`.
    pub fn list_conflicts(
        &self,
        branch_id: Option<&BranchId>,
        status: ConflictStatusFilter,
        path: Option<&RelPath>,
    ) -> Result<Vec<ConflictRecord>> {
        if !self.table_exists("conflicts")? {
            return Ok(Vec::new());
        }
        let mut sql = String::from(
            "SELECT conflict_id, branch_id, event_seq, rel_path, status, base_hash, prev_hash, curr_hash, base_mode, base_size, prev_mode, prev_size, curr_mode, curr_size, prev_actor, prev_session, curr_actor, curr_session, sidecar_path, created_ns, resolved_seq, resolved_strategy, resolved_ns FROM conflicts",
        );
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<Value> = Vec::new();

        if let Some(branch) = branch_id {
            args.push(Value::Text(branch.as_str().to_owned()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        }
        match status {
            ConflictStatusFilter::Open => clauses.push("status = 'Open'".to_string()),
            ConflictStatusFilter::Resolved => clauses.push("status = 'Resolved'".to_string()),
            ConflictStatusFilter::All => {}
        }
        if let Some(rel) = path {
            args.push(Value::Text(rel.as_str().to_owned()));
            clauses.push(format!("rel_path = ?{}", args.len()));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY event_seq ASC, conflict_id ASC");

        let mut stmt = self.conn.prepare(&sql).map_err(storage_err)?;
        let rows = stmt
            .query_map(params_from_iter(args.iter()), |r| {
                Ok(decode_conflict_row(r))
            })
            .map_err(storage_err)?;
        rows.map(|r| r.map_err(storage_err)?).collect()
    }

    /// Fetches a conflict record on `branch_id` by `conflict_id`, `@seq:<n>`, or bare `<n>` (`event_seq`).
    pub fn get_conflict_by_id_or_seq(
        &self,
        branch_id: &BranchId,
        selector: &str,
    ) -> Result<Option<ConflictRecord>> {
        const SELECT_SQL: &str = "SELECT conflict_id, branch_id, event_seq, rel_path, status, base_hash, prev_hash, curr_hash, base_mode, base_size, prev_mode, prev_size, curr_mode, curr_size, prev_actor, prev_session, curr_actor, curr_session, sidecar_path, created_ns, resolved_seq, resolved_strategy, resolved_ns FROM conflicts";
        let trimmed = selector.trim();
        if trimmed.is_empty() {
            return Err(EpochError::InvalidArgument(
                "conflict selector must not be empty".into(),
            ));
        }
        if let Some(seq_raw) = trimmed.strip_prefix("@seq:") {
            let seq = seq_raw.parse::<Seq>().map_err(|_| {
                EpochError::InvalidArgument(format!(
                    "invalid conflict sequence selector '{trimmed}'"
                ))
            })?;
            if !self.table_exists("conflicts")? {
                return Ok(None);
            }
            return self
                .conn
                .query_row(
                    &format!("{SELECT_SQL} WHERE branch_id = ?1 AND event_seq = ?2 LIMIT 1"),
                    params![branch_id.as_str(), to_i64(seq, "event_seq")?],
                    |r| Ok(decode_conflict_row(r)),
                )
                .optional()
                .map_err(storage_err)?
                .transpose();
        }
        if !self.table_exists("conflicts")? {
            return Ok(None);
        }
        if let Ok(seq) = trimmed.parse::<Seq>() {
            return self
                .conn
                .query_row(
                    &format!(
                        "{SELECT_SQL} WHERE branch_id = ?1 AND (conflict_id = ?2 OR event_seq = ?3) LIMIT 1"
                    ),
                    params![branch_id.as_str(), trimmed, to_i64(seq, "event_seq")?],
                    |r| Ok(decode_conflict_row(r)),
                )
                .optional()
                .map_err(storage_err)?
                .transpose();
        }
        self.conn
            .query_row(
                &format!("{SELECT_SQL} WHERE branch_id = ?1 AND conflict_id = ?2 LIMIT 1"),
                params![branch_id.as_str(), trimmed],
                |r| Ok(decode_conflict_row(r)),
            )
            .optional()
            .map_err(storage_err)?
            .transpose()
    }

    /// Returns the most recent writer `(actor_id, session_id, seq)` that produced a live state for `(branch_id, rel_path)`.
    pub fn last_writer_for_path(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<Option<(ActorId, SessionId, Seq)>> {
        if let Some(entry) = self.get_tree_entry(branch_id, rel_path)? {
            if entry.updated_seq == 0 {
                return Ok(None);
            }
            let row = self
                .conn
                .query_row(
                    "SELECT actor_id, session_id, seq FROM events WHERE seq = ?1",
                    params![to_i64(entry.updated_seq, "updated_seq")?],
                    |r| {
                        let actor_raw: String = r.get(0)?;
                        let session_raw: String = r.get(1)?;
                        let seq_raw: i64 = r.get(2)?;
                        Ok((actor_raw, session_raw, seq_raw))
                    },
                )
                .optional()
                .map_err(storage_err)?;
            return match row {
                Some((actor_raw, session_raw, seq_raw)) => Ok(Some((
                    ActorId::new(actor_raw),
                    SessionId::new(session_raw),
                    from_i64(seq_raw, "seq")?,
                ))),
                None => Ok(None),
            };
        }

        let rel_str = rel_path.as_str();
        let mut stmt = self
            .conn
            .prepare(
                "SELECT actor_id, session_id, seq, op, rel_path, dst_path, after_state, meta FROM events \
                 WHERE branch_id = ?1 AND (rel_path = ?2 OR dst_path = ?2) \
                 AND op IN ('Create', 'Write', 'Truncate', 'Rename', 'Chmod', 'Symlink', 'Restore', 'Unlink', 'Rmdir') \
                 ORDER BY seq DESC",
            )
            .map_err(storage_err)?;
        let mut rows = stmt
            .query(params![branch_id.as_str(), rel_str])
            .map_err(storage_err)?;
        while let Some(row) = rows.next().map_err(storage_err)? {
            let actor_raw: String = row.get(0).map_err(storage_err)?;
            let session_raw: String = row.get(1).map_err(storage_err)?;
            let seq = from_i64(row.get(2).map_err(storage_err)?, "seq")?;
            let op_raw: String = row.get(3).map_err(storage_err)?;
            let row_rel_path: String = row.get(4).map_err(storage_err)?;
            let dst_path: Option<String> = row.get(5).map_err(storage_err)?;
            let after_raw: String = row.get(6).map_err(storage_err)?;
            let meta_raw: String = row.get(7).map_err(storage_err)?;

            if matches!(op_raw.as_str(), "Unlink" | "Rmdir") && row_rel_path == rel_str {
                return Ok(None);
            }
            let after_state: FileState = serde_json::from_str(&after_raw)?;
            if matches!(op_raw.as_str(), "Create" | "Write" | "Truncate") && !after_state.exists {
                continue;
            }
            if op_raw == "Rename" {
                let meta: EventMeta = serde_json::from_str(&meta_raw)?;
                if row_rel_path == rel_str
                    && dst_path.as_deref() != Some(rel_str)
                    && meta.audit_reason.as_deref() != Some("rename_exchange")
                {
                    continue;
                }
            }
            return Ok(Some((
                ActorId::new(actor_raw),
                SessionId::new(session_raw),
                seq,
            )));
        }
        Ok(None)
    }

    /// Inserts or refreshes a `(session_id, branch_id, rel_path, content_hash)` entry in `readsets`.
    pub fn upsert_readset_entry(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: &ContentHash,
        first_seq: Seq,
        last_read_ns: i64,
    ) -> Result<()> {
        self.conn
            .execute(
                "INSERT INTO readsets (session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 ON CONFLICT(session_id, branch_id, rel_path, content_hash) \
                 DO UPDATE SET last_read_ns = MAX(readsets.last_read_ns, excluded.last_read_ns)",
                params![
                    session_id.as_str(),
                    branch_id.as_str(),
                    rel_path.as_str(),
                    content_hash.to_hex(),
                    to_i64(first_seq, "first_seq")?,
                    last_read_ns,
                ],
            )
            .map_err(storage_err)?;
        Ok(())
    }

    /// Lists materialized `readsets` entries filtered by optional `session_id` and `branch_id`.
    pub fn list_readset(
        &self,
        session_id: Option<&SessionId>,
        branch_id: Option<&BranchId>,
    ) -> Result<Vec<ReadSetEntry>> {
        if !self.table_exists("readsets")? {
            return Ok(Vec::new());
        }
        let mut sql = String::from(
            "SELECT session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns FROM readsets",
        );
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<Value> = Vec::new();
        if let Some(sess) = session_id {
            args.push(Value::Text(sess.as_str().to_owned()));
            clauses.push(format!("session_id = ?{}", args.len()));
        }
        if let Some(branch) = branch_id {
            args.push(Value::Text(branch.as_str().to_owned()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY first_seq ASC, rel_path ASC, session_id ASC");

        let mut stmt = self.conn.prepare(&sql).map_err(storage_err)?;
        let rows = stmt
            .query_map(params_from_iter(args.iter()), |r| Ok(decode_readset_row(r)))
            .map_err(storage_err)?;
        rows.map(|r| r.map_err(storage_err)?).collect()
    }

    fn table_exists(&self, table: &str) -> Result<bool> {
        let count: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
                params![table],
                |r| r.get(0),
            )
            .map_err(storage_err)?;
        Ok(count > 0)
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

#[derive(Debug)]
struct TreeDescendantRow {
    rel_path: String,
    kind: String,
    mode: i64,
    size: i64,
    blake3: Option<String>,
}

fn dir_bounds(dir: &str) -> (String, String) {
    (format!("{dir}/"), format!("{dir}0"))
}

fn upsert_tree_entry(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    rel_path: &RelPath,
    default_kind: FileKind,
    state: &FileState,
    seq: Seq,
) -> Result<()> {
    if rel_path.is_root() {
        return Ok(());
    }
    let kind = state.kind.unwrap_or(default_kind);
    let blake3_hex = state.content_hash.as_ref().map(ContentHash::to_hex);
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(branch_id, rel_path) DO UPDATE SET
               kind = excluded.kind,
               mode = excluded.mode,
               size = excluded.size,
               blake3 = excluded.blake3,
               updated_seq = excluded.updated_seq",
        )
        .map_err(storage_err)?;
    stmt.execute(params![
        branch_id.as_str(),
        rel_path.as_str(),
        enum_to_str(&kind)?,
        i64::from(state.mode),
        to_i64(state.size, "size")?,
        blake3_hex.as_deref(),
        to_i64(seq, "seq")?,
    ])
    .map_err(storage_err)?;
    Ok(())
}

fn delete_path_and_descendants(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    path: &RelPath,
) -> Result<()> {
    let p = path.as_str();
    let (slash, zero) = dir_bounds(p);
    let mut stmt = tx
        .prepare_cached(
            "DELETE FROM tree_entries WHERE branch_id = ?1 AND (rel_path = ?2 OR (rel_path > ?3 AND rel_path < ?4))",
        )
        .map_err(storage_err)?;
    stmt.execute(params![branch_id.as_str(), p, slash, zero])
        .map_err(storage_err)?;
    Ok(())
}

fn load_descendants(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    dir: &RelPath,
) -> Result<Vec<TreeDescendantRow>> {
    let (slash, zero) = dir_bounds(dir.as_str());
    let mut stmt = tx
        .prepare_cached(
            "SELECT rel_path, kind, mode, size, blake3 FROM tree_entries WHERE branch_id = ?1 AND rel_path > ?2 AND rel_path < ?3",
        )
        .map_err(storage_err)?;
    let rows = stmt
        .query_map(params![branch_id.as_str(), slash, zero], |r| {
            Ok(TreeDescendantRow {
                rel_path: r.get(0)?,
                kind: r.get(1)?,
                mode: r.get(2)?,
                size: r.get(3)?,
                blake3: r.get(4)?,
            })
        })
        .map_err(storage_err)?;
    rows.map(|r| r.map_err(storage_err)).collect()
}

fn insert_rewritten_descendants(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    old_prefix: &RelPath,
    new_prefix: &RelPath,
    rows: &[TreeDescendantRow],
    seq: Seq,
) -> Result<()> {
    let old_slash = format!("{}/", old_prefix.as_str());
    let seq_i64 = to_i64(seq, "seq")?;
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .map_err(storage_err)?;
    for row in rows {
        let suffix = row.rel_path.strip_prefix(&old_slash).ok_or_else(|| {
            EpochError::Storage(format!(
                "descendant '{}' missing prefix '{}'",
                row.rel_path, old_slash
            ))
        })?;
        let rewritten = format!("{}/{suffix}", new_prefix.as_str());
        stmt.execute(params![
            branch_id.as_str(),
            rewritten,
            row.kind,
            row.mode,
            row.size,
            row.blake3.as_deref(),
            seq_i64,
        ])
        .map_err(storage_err)?;
    }
    Ok(())
}

fn apply_tree_event(tx: &Transaction<'_>, ev: &WorkspaceEvent) -> Result<()> {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if ev.after_state.exists && !ev.rel_path.is_root() {
                let default_kind = match ev.op {
                    OpKind::Mkdir => FileKind::Dir,
                    OpKind::Symlink => FileKind::Symlink,
                    _ => FileKind::File,
                };
                upsert_tree_entry(
                    tx,
                    &ev.branch_id,
                    &ev.rel_path,
                    default_kind,
                    &ev.after_state,
                    ev.seq,
                )?;
            }
        }
        OpKind::Unlink => {
            if !ev.rel_path.is_root() {
                let mut stmt = tx
                    .prepare_cached(
                        "DELETE FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                    )
                    .map_err(storage_err)?;
                stmt.execute(params![ev.branch_id.as_str(), ev.rel_path.as_str()])
                    .map_err(storage_err)?;
            }
        }
        OpKind::Rmdir => {
            if !ev.rel_path.is_root() {
                delete_path_and_descendants(tx, &ev.branch_id, &ev.rel_path)?;
            }
        }
        OpKind::Rename => {
            let dst = ev.dst_path.as_ref().ok_or_else(|| {
                EpochError::InvalidArgument("Rename event missing dst_path".into())
            })?;
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *dst {
                    if ev.after_state.exists && !dst.is_root() {
                        upsert_tree_entry(
                            tx,
                            &ev.branch_id,
                            dst,
                            FileKind::File,
                            &ev.after_state,
                            ev.seq,
                        )?;
                    }
                    return Ok(());
                }
                let old_desc = load_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                let dst_desc = load_descendants(tx, &ev.branch_id, dst)?;
                delete_path_and_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                delete_path_and_descendants(tx, &ev.branch_id, dst)?;
                insert_rewritten_descendants(
                    tx,
                    &ev.branch_id,
                    &ev.rel_path,
                    dst,
                    &old_desc,
                    ev.seq,
                )?;
                insert_rewritten_descendants(
                    tx,
                    &ev.branch_id,
                    dst,
                    &ev.rel_path,
                    &dst_desc,
                    ev.seq,
                )?;
                if ev.before_state.exists && !ev.rel_path.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        &ev.rel_path,
                        FileKind::File,
                        &ev.before_state,
                        ev.seq,
                    )?;
                }
                if ev.after_state.exists && !dst.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        dst,
                        FileKind::File,
                        &ev.after_state,
                        ev.seq,
                    )?;
                }
            } else if ev.rel_path == *dst {
                if ev.after_state.exists && !dst.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        dst,
                        FileKind::File,
                        &ev.after_state,
                        ev.seq,
                    )?;
                }
            } else {
                let old_desc = load_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                delete_path_and_descendants(tx, &ev.branch_id, dst)?;
                delete_path_and_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                insert_rewritten_descendants(
                    tx,
                    &ev.branch_id,
                    &ev.rel_path,
                    dst,
                    &old_desc,
                    ev.seq,
                )?;
                if ev.after_state.exists && !dst.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        dst,
                        FileKind::File,
                        &ev.after_state,
                        ev.seq,
                    )?;
                }
            }
        }
        OpKind::Checkpoint => {
            if let Some(ref cm) = ev.meta.checkpoint {
                let tree_root = compute_tree_root_conn(tx, &ev.branch_id)?;
                let in_flight = serde_json::to_string(&cm.in_flight_handles)?;
                tx.execute(
                    "INSERT INTO checkpoints (name, branch_id, seq, tree_root, in_flight_handles, note, created_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        cm.name.as_str(),
                        ev.branch_id.as_str(),
                        to_i64(ev.seq, "seq")?,
                        tree_root.to_hex(),
                        in_flight,
                        cm.note.as_deref(),
                        ev.timestamp_ns,
                    ],
                )
                .map_err(storage_err)?;
            }
        }
        OpKind::Restore => {
            if let Some(ref rm) = ev.meta.restore {
                for delta in &rm.deltas {
                    if delta.rel_path.is_root() {
                        continue;
                    }
                    if let Some(ref after) = delta.after {
                        upsert_tree_entry_snapshot(
                            tx,
                            &ev.branch_id,
                            &delta.rel_path,
                            after,
                            ev.seq,
                        )?;
                    } else {
                        let mut stmt = tx
                            .prepare_cached(
                                "DELETE FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                            )
                            .map_err(storage_err)?;
                        stmt.execute(params![ev.branch_id.as_str(), delta.rel_path.as_str()])
                            .map_err(storage_err)?;
                    }
                }
            }
            if let Some(ref res) = ev.meta.conflict_resolution {
                tx.execute(
                    "UPDATE conflicts SET status = 'Resolved', resolved_seq = ?1, resolved_strategy = ?2, resolved_ns = ?3 WHERE conflict_id = ?4",
                    params![
                        to_i64(ev.seq, "resolved_seq")?,
                        res.strategy.as_str(),
                        ev.timestamp_ns,
                        res.conflict_id.as_str(),
                    ],
                )
                .map_err(storage_err)?;
            }
        }
        OpKind::Fork => {
            if let Some(ref fm) = ev.meta.fork {
                let entries = reconstruct_tree_at_seq_conn(
                    tx,
                    &fm.parent_branch,
                    fm.parent_seq,
                    Some(ev.seq),
                )?;
                tx.execute(
                    "DELETE FROM tree_entries WHERE branch_id = ?1",
                    params![ev.branch_id.as_str()],
                )
                .map_err(storage_err)?;
                {
                    let mut stmt = tx
                        .prepare_cached(
                            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        )
                        .map_err(storage_err)?;
                    let seq_i64 = to_i64(ev.seq, "seq")?;
                    for entry in &entries {
                        let hash_hex = entry.content_hash.as_ref().map(ContentHash::to_hex);
                        stmt.execute(params![
                            ev.branch_id.as_str(),
                            entry.rel_path.as_str(),
                            enum_to_str(&entry.kind)?,
                            i64::from(entry.mode),
                            to_i64(entry.size, "size")?,
                            hash_hex.as_deref(),
                            seq_i64,
                        ])
                        .map_err(storage_err)?;
                    }
                }
                let head_tree_root = compute_tree_root_conn(tx, &ev.branch_id)?;
                tx.execute(
                    "INSERT INTO branches (branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        ev.branch_id.as_str(),
                        fm.parent_branch.as_str(),
                        to_i64(fm.parent_seq, "parent_seq")?,
                        to_i64(ev.seq, "fork_event_seq")?,
                        head_tree_root.to_hex(),
                        ev.timestamp_ns,
                    ],
                )
                .map_err(storage_err)?;
            }
        }
        OpKind::Read | OpKind::BypassWrite | OpKind::GitTransition | OpKind::RecoverySync => {}
    }
    if matches!(
        ev.meta.conflict_status,
        ConflictStatus::WriteWriteConflict { .. }
    ) || ev.meta.conflict.is_some()
    {
        insert_conflict_record(tx, ev)?;
    }
    Ok(())
}

fn insert_conflict_record(tx: &Transaction<'_>, ev: &WorkspaceEvent) -> Result<()> {
    let (base_from_status, prev_from_status, curr_from_status) = match &ev.meta.conflict_status {
        ConflictStatus::WriteWriteConflict { base, prev, curr } => (*base, *prev, *curr),
        ConflictStatus::None => (None, None, None),
    };
    let cm = ev.meta.conflict.as_ref();
    let conflict_id = cm
        .and_then(|c| c.conflict_id.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("cfl-{}", ev.seq));
    let base_hash = cm.and_then(|c| c.base_hash).or(base_from_status);
    let prev_hash = cm.and_then(|c| c.prev_hash).or(prev_from_status);
    let curr_hash = cm
        .and_then(|c| c.curr_hash)
        .or(curr_from_status)
        .or(ev.after_state.content_hash);
    let base_mode = cm.and_then(|c| c.base_mode);
    let base_size = cm.and_then(|c| c.base_size);
    let prev_mode = cm
        .and_then(|c| c.prev_mode)
        .or(ev.before_state.exists.then_some(ev.before_state.mode));
    let prev_size = cm
        .and_then(|c| c.prev_size)
        .or(ev.before_state.exists.then_some(ev.before_state.size));
    let curr_mode = cm
        .and_then(|c| c.curr_mode)
        .or(ev.after_state.exists.then_some(ev.after_state.mode));
    let curr_size = cm
        .and_then(|c| c.curr_size)
        .or(ev.after_state.exists.then_some(ev.after_state.size));
    let prev_actor = cm.and_then(|c| c.prev_actor.as_ref().map(ActorId::as_str));
    let prev_session = cm.and_then(|c| c.prev_session.as_ref().map(SessionId::as_str));
    let sidecar_path = cm.and_then(|c| c.sidecar_path.as_ref().map(RelPath::as_str));

    tx.execute(
        "INSERT INTO conflicts (conflict_id, branch_id, event_seq, rel_path, status, base_hash, prev_hash, curr_hash, base_mode, base_size, prev_mode, prev_size, curr_mode, curr_size, prev_actor, prev_session, curr_actor, curr_session, sidecar_path, created_ns) \
         VALUES (?1, ?2, ?3, ?4, 'Open', ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19) \
         ON CONFLICT(conflict_id) DO NOTHING",
        params![
            conflict_id,
            ev.branch_id.as_str(),
            to_i64(ev.seq, "event_seq")?,
            ev.rel_path.as_str(),
            base_hash.as_ref().map(ContentHash::to_hex),
            prev_hash.as_ref().map(ContentHash::to_hex),
            curr_hash.as_ref().map(ContentHash::to_hex),
            base_mode.map(i64::from),
            base_size.map(|s| to_i64(s, "base_size")).transpose()?,
            prev_mode.map(i64::from),
            prev_size.map(|s| to_i64(s, "prev_size")).transpose()?,
            curr_mode.map(i64::from),
            curr_size.map(|s| to_i64(s, "curr_size")).transpose()?,
            prev_actor,
            prev_session,
            ev.actor_id.as_str(),
            ev.session_id.as_str(),
            sidecar_path,
            ev.timestamp_ns,
        ],
    )
    .map_err(storage_err)?;
    Ok(())
}

fn upsert_tree_entry_snapshot(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    rel_path: &RelPath,
    snap: &TreeItemSnapshot,
    seq: Seq,
) -> Result<()> {
    let blake3_hex = snap.content_hash.as_ref().map(ContentHash::to_hex);
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(branch_id, rel_path) DO UPDATE SET
               kind = excluded.kind,
               mode = excluded.mode,
               size = excluded.size,
               blake3 = excluded.blake3,
               updated_seq = excluded.updated_seq",
        )
        .map_err(storage_err)?;
    stmt.execute(params![
        branch_id.as_str(),
        rel_path.as_str(),
        enum_to_str(&snap.kind)?,
        i64::from(snap.mode),
        to_i64(snap.size, "size")?,
        blake3_hex.as_deref(),
        to_i64(seq, "seq")?,
    ])
    .map_err(storage_err)?;
    Ok(())
}

fn compute_tree_root_conn(conn: &Connection, branch_id: &BranchId) -> Result<ContentHash> {
    let mut stmt = conn
        .prepare(
            "SELECT rel_path, kind, mode, blake3 FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
        )
        .map_err(storage_err)?;
    let mut rows = stmt
        .query(params![branch_id.as_str()])
        .map_err(storage_err)?;
    let mut hasher = blake3::Hasher::new();
    let mut count = 0usize;
    while let Some(row) = rows.next().map_err(storage_err)? {
        let rel_path: String = row.get(0).map_err(storage_err)?;
        let kind_str: String = row.get(1).map_err(storage_err)?;
        let mode = to_u32(row.get(2).map_err(storage_err)?)?;
        let blake3_hex: Option<String> = row.get(3).map_err(storage_err)?;
        let blake3_or_empty = blake3_hex.as_deref().unwrap_or("");
        let record = format!("{rel_path}\0{kind_str}\0{mode:o}\0{blake3_or_empty}\n");
        hasher.update(record.as_bytes());
        count += 1;
    }
    if count == 0 {
        return Ok(ContentHash::of(b""));
    }
    Ok(ContentHash::from_bytes(*hasher.finalize().as_bytes()))
}

fn get_checkpoint_conn(
    conn: &Connection,
    branch_id: &BranchId,
    name: &str,
) -> Result<Option<CheckpointRecord>> {
    conn.query_row(
        "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints WHERE branch_id = ?1 AND name = ?2",
        params![branch_id.as_str(), name],
        |r| Ok(decode_checkpoint_row(r)),
    )
    .optional()
    .map_err(storage_err)?
    .transpose()
}

fn decode_checkpoint_row(row: &Row<'_>) -> Result<CheckpointRecord> {
    let cp_id: i64 = row.get(0).map_err(storage_err)?;
    let name: String = row.get(1).map_err(storage_err)?;
    let branch_id: String = row.get(2).map_err(storage_err)?;
    let seq = from_i64(row.get(3).map_err(storage_err)?, "seq")?;
    let tree_root_hex: String = row.get(4).map_err(storage_err)?;
    let handles_raw: String = row.get(5).map_err(storage_err)?;
    let note: Option<String> = row.get(6).map_err(storage_err)?;
    let created_ns: i64 = row.get(7).map_err(storage_err)?;

    let in_flight_handles: Vec<InFlightHandleInfo> = serde_json::from_str(&handles_raw)?;
    Ok(CheckpointRecord {
        cp_id,
        name,
        branch_id: BranchId::new(branch_id),
        seq,
        tree_root: ContentHash::from_str(&tree_root_hex)?,
        in_flight_handles,
        note,
        created_ns,
    })
}

fn get_branch_row_conn(conn: &Connection, branch_id: &BranchId) -> Result<Option<BranchRecord>> {
    conn.query_row(
        "SELECT branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns FROM branches WHERE branch_id = ?1",
        params![branch_id.as_str()],
        |r| Ok(decode_branch_row(r)),
    )
    .optional()
    .map_err(storage_err)?
    .transpose()
}

fn decode_branch_row(row: &Row<'_>) -> Result<BranchRecord> {
    let branch_id: String = row.get(0).map_err(storage_err)?;
    let parent_branch: Option<String> = row.get(1).map_err(storage_err)?;
    let parent_seq: Option<i64> = row.get(2).map_err(storage_err)?;
    let fork_event_seq = from_i64(row.get(3).map_err(storage_err)?, "fork_event_seq")?;
    let head_tree_root_hex: String = row.get(4).map_err(storage_err)?;
    let created_ns: i64 = row.get(5).map_err(storage_err)?;

    Ok(BranchRecord {
        branch_id: BranchId::new(branch_id),
        parent_branch: parent_branch.map(BranchId::new),
        parent_seq: parent_seq.map(|v| from_i64(v, "parent_seq")).transpose()?,
        fork_event_seq,
        head_tree_root: ContentHash::from_str(&head_tree_root_hex)?,
        created_ns,
    })
}

fn synthesize_main_branch(conn: &Connection) -> Result<BranchRecord> {
    let main_id = BranchId::new("main");
    let head_tree_root = compute_tree_root_conn(conn, &main_id)?;
    let created_ns: Option<i64> = conn
        .query_row(
            "SELECT MIN(timestamp_ns) FROM events WHERE branch_id = 'main'",
            [],
            |r| r.get(0),
        )
        .map_err(storage_err)?;
    Ok(BranchRecord {
        branch_id: main_id,
        parent_branch: None,
        parent_seq: None,
        fork_event_seq: 0,
        head_tree_root,
        created_ns: created_ns.unwrap_or(0),
    })
}

fn reconstruct_tree_at_seq_conn(
    conn: &Connection,
    branch_id: &BranchId,
    target_seq: Seq,
    max_bound_seq: Option<Seq>,
) -> Result<Vec<TreeEntry>> {
    let max_seq: Option<i64> = if let Some(bound) = max_bound_seq {
        conn.query_row(
            "SELECT MAX(seq) FROM events WHERE seq <= ?1",
            params![to_i64(bound, "bound_seq")?],
            |r| r.get(0),
        )
        .map_err(storage_err)?
    } else {
        conn.query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))
            .map_err(storage_err)?
    };
    let max_seq = max_seq.map(|v| from_i64(v, "max_seq")).transpose()?;
    if target_seq > 0 && max_seq.is_none_or(|m| target_seq > m) {
        return Err(EpochError::NotFound(format!(
            "target sequence {target_seq} is out of range (max_seq={max_seq:?})"
        )));
    }

    if branch_id.as_str() != "main" {
        let branch_rec = get_branch_row_conn(conn, branch_id)?
            .ok_or_else(|| EpochError::NotFound(format!("branch '{}' not found", branch_id)))?;
        if let (Some(parent_branch), Some(parent_seq)) =
            (&branch_rec.parent_branch, branch_rec.parent_seq)
        {
            if target_seq <= parent_seq {
                return reconstruct_tree_at_seq_conn(
                    conn,
                    parent_branch,
                    target_seq,
                    max_bound_seq,
                );
            }
            if target_seq < branch_rec.fork_event_seq {
                return Err(EpochError::InvalidArgument(format!(
                    "target sequence {target_seq} lies between parent_seq {parent_seq} and fork_event_seq {} on branch '{}'",
                    branch_rec.fork_event_seq, branch_id
                )));
            }
        }
    }

    let mut map: BTreeMap<RelPath, TreeEntry> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare(
                "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1",
            )
            .map_err(storage_err)?;
        let rows = stmt
            .query_map(params![branch_id.as_str()], |r| {
                Ok(decode_tree_entry_row(r))
            })
            .map_err(storage_err)?;
        for row in rows {
            let entry = row.map_err(storage_err)??;
            map.insert(entry.rel_path.clone(), entry);
        }
    }

    let events: Vec<WorkspaceEvent> = {
        let target_i64 = to_i64(target_seq, "target_seq")?;
        if let Some(bound) = max_bound_seq {
            let bound_i64 = to_i64(bound, "bound_seq")?;
            let mut stmt = conn
                .prepare(
                    "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 AND seq <= ?3 ORDER BY seq DESC",
                )
                .map_err(storage_err)?;
            let rows = stmt
                .query_map(params![branch_id.as_str(), target_i64, bound_i64], |r| {
                    Ok(decode_row(r))
                })
                .map_err(storage_err)?;
            rows.map(|r| r.map_err(storage_err)?)
                .collect::<Result<Vec<_>>>()?
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 ORDER BY seq DESC",
                )
                .map_err(storage_err)?;
            let rows = stmt
                .query_map(params![branch_id.as_str(), target_i64], |r| {
                    Ok(decode_row(r))
                })
                .map_err(storage_err)?;
            rows.map(|r| r.map_err(storage_err)?)
                .collect::<Result<Vec<_>>>()?
        }
    };

    for ev in &events {
        unwind_tree_event(&mut map, branch_id, ev)?;
    }

    Ok(map.into_values().collect())
}

fn entry_from_file_state(
    branch_id: &BranchId,
    rel_path: &RelPath,
    default_kind: FileKind,
    state: &FileState,
    updated_seq: Seq,
) -> TreeEntry {
    TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rel_path.clone(),
        kind: state.kind.unwrap_or(default_kind),
        mode: state.mode,
        size: state.size,
        content_hash: state.content_hash,
        updated_seq,
    }
}

fn entry_from_snapshot(
    branch_id: &BranchId,
    rel_path: &RelPath,
    snap: &TreeItemSnapshot,
    updated_seq: Seq,
) -> TreeEntry {
    TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rel_path.clone(),
        kind: snap.kind,
        mode: snap.mode,
        size: snap.size,
        content_hash: snap.content_hash,
        updated_seq,
    }
}

fn extract_descendants(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    prefix: &RelPath,
) -> Vec<(String, TreeEntry)> {
    let slash = format!("{}/", prefix.as_str());
    let keys: Vec<RelPath> = map
        .keys()
        .filter(|k| k.as_str().starts_with(&slash))
        .cloned()
        .collect();
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(entry) = map.remove(&key)
            && let Some(suffix) = key.as_str().strip_prefix(&slash)
        {
            out.push((suffix.to_owned(), entry));
        }
    }
    out
}

fn insert_descendants(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    new_prefix: &RelPath,
    items: Vec<(String, TreeEntry)>,
) -> Result<()> {
    for (suffix, mut entry) in items {
        let new_rel = RelPath::new(&format!("{}/{}", new_prefix.as_str(), suffix))?;
        entry.rel_path = new_rel.clone();
        map.insert(new_rel, entry);
    }
    Ok(())
}

fn unwind_tree_event(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    branch_id: &BranchId,
    ev: &WorkspaceEvent,
) -> Result<()> {
    let prev_seq = ev.seq.saturating_sub(1);
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if matches!(ev.op, OpKind::Create | OpKind::Write | OpKind::Truncate)
                && !ev.after_state.exists
            {
                return Ok(());
            }
            if !ev.rel_path.is_root() {
                if ev.before_state.exists {
                    let default_kind = match ev.op {
                        OpKind::Mkdir => FileKind::Dir,
                        OpKind::Symlink => FileKind::Symlink,
                        _ => FileKind::File,
                    };
                    map.insert(
                        ev.rel_path.clone(),
                        entry_from_file_state(
                            branch_id,
                            &ev.rel_path,
                            default_kind,
                            &ev.before_state,
                            prev_seq,
                        ),
                    );
                } else {
                    map.remove(&ev.rel_path);
                }
            }
        }
        OpKind::Unlink | OpKind::Rmdir => {
            if !ev.rel_path.is_root() && ev.before_state.exists {
                let default_kind = if ev.op == OpKind::Rmdir {
                    FileKind::Dir
                } else {
                    FileKind::File
                };
                map.insert(
                    ev.rel_path.clone(),
                    entry_from_file_state(
                        branch_id,
                        &ev.rel_path,
                        default_kind,
                        &ev.before_state,
                        prev_seq,
                    ),
                );
            }
        }
        OpKind::Rename => {
            let dst = ev.dst_path.as_ref().ok_or_else(|| {
                EpochError::InvalidArgument("Rename event missing dst_path".into())
            })?;
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *dst {
                    if ev.before_state.exists && !ev.rel_path.is_root() {
                        map.insert(
                            ev.rel_path.clone(),
                            entry_from_file_state(
                                branch_id,
                                &ev.rel_path,
                                FileKind::File,
                                &ev.before_state,
                                prev_seq,
                            ),
                        );
                    }
                    return Ok(());
                }
                let src_desc = extract_descendants(map, &ev.rel_path);
                let dst_desc = extract_descendants(map, dst);
                let src_entry = map.remove(&ev.rel_path);
                let dst_entry = map.remove(dst);

                if let Some(mut e) = dst_entry {
                    e.rel_path = ev.rel_path.clone();
                    map.insert(ev.rel_path.clone(), e);
                }
                if let Some(mut e) = src_entry {
                    e.rel_path = dst.clone();
                    map.insert(dst.clone(), e);
                }
                insert_descendants(map, &ev.rel_path, dst_desc)?;
                insert_descendants(map, dst, src_desc)?;
            } else if ev.rel_path == *dst {
                if ev.before_state.exists && !ev.rel_path.is_root() {
                    map.insert(
                        ev.rel_path.clone(),
                        entry_from_file_state(
                            branch_id,
                            &ev.rel_path,
                            FileKind::File,
                            &ev.before_state,
                            prev_seq,
                        ),
                    );
                }
            } else {
                let moved_desc = extract_descendants(map, dst);
                map.remove(dst);
                let _ = extract_descendants(map, &ev.rel_path);
                map.remove(&ev.rel_path);
                insert_descendants(map, &ev.rel_path, moved_desc)?;

                if ev.after_state.exists && !ev.rel_path.is_root() {
                    map.insert(
                        ev.rel_path.clone(),
                        entry_from_file_state(
                            branch_id,
                            &ev.rel_path,
                            FileKind::File,
                            &ev.after_state,
                            prev_seq,
                        ),
                    );
                }
                if ev.before_state.exists && !dst.is_root() {
                    map.insert(
                        dst.clone(),
                        entry_from_file_state(
                            branch_id,
                            dst,
                            FileKind::File,
                            &ev.before_state,
                            prev_seq,
                        ),
                    );
                }
            }
        }
        OpKind::Restore => {
            if let Some(ref rm) = ev.meta.restore {
                for delta in &rm.deltas {
                    if delta.rel_path.is_root() {
                        continue;
                    }
                    if let Some(ref before) = delta.before {
                        map.insert(
                            delta.rel_path.clone(),
                            entry_from_snapshot(branch_id, &delta.rel_path, before, prev_seq),
                        );
                    } else {
                        map.remove(&delta.rel_path);
                    }
                }
            }
        }
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::GitTransition
        | OpKind::RecoverySync => {}
    }
    Ok(())
}

fn decode_tree_entry_row(row: &Row<'_>) -> Result<TreeEntry> {
    let branch: String = row.get(0).map_err(storage_err)?;
    let rel_raw: String = row.get(1).map_err(storage_err)?;
    let kind_raw: String = row.get(2).map_err(storage_err)?;
    let mode = to_u32(row.get(3).map_err(storage_err)?)?;
    let size = from_i64(row.get(4).map_err(storage_err)?, "size")?;
    let blake3_raw: Option<String> = row.get(5).map_err(storage_err)?;
    let updated_seq = from_i64(row.get(6).map_err(storage_err)?, "updated_seq")?;

    Ok(TreeEntry {
        branch_id: BranchId::new(branch),
        rel_path: RelPath::parse_or_root(&rel_raw)?,
        kind: str_to_enum(&kind_raw)?,
        mode,
        size,
        content_hash: blake3_raw
            .as_deref()
            .map(ContentHash::from_str)
            .transpose()?,
        updated_seq,
    })
}

fn decode_conflict_row(row: &Row<'_>) -> Result<ConflictRecord> {
    let parse_opt_hash = |col: usize| -> Result<Option<ContentHash>> {
        let raw: Option<String> = row.get(col).map_err(storage_err)?;
        raw.as_deref().map(ContentHash::from_str).transpose()
    };
    let parse_opt_mode = |col: usize| -> Result<Option<u32>> {
        let raw: Option<i64> = row.get(col).map_err(storage_err)?;
        raw.map(to_u32).transpose()
    };
    let parse_opt_size = |col: usize, label: &str| -> Result<Option<u64>> {
        let raw: Option<i64> = row.get(col).map_err(storage_err)?;
        raw.map(|v| from_i64(v, label)).transpose()
    };

    let conflict_id: String = row.get(0).map_err(storage_err)?;
    let branch_id: String = row.get(1).map_err(storage_err)?;
    let event_seq = from_i64(row.get(2).map_err(storage_err)?, "event_seq")?;
    let rel_raw: String = row.get(3).map_err(storage_err)?;
    let status: String = row.get(4).map_err(storage_err)?;
    let prev_actor: Option<String> = row.get(14).map_err(storage_err)?;
    let prev_session: Option<String> = row.get(15).map_err(storage_err)?;
    let curr_actor: String = row.get(16).map_err(storage_err)?;
    let curr_session: String = row.get(17).map_err(storage_err)?;
    let sidecar_raw: Option<String> = row.get(18).map_err(storage_err)?;
    let created_ns: i64 = row.get(19).map_err(storage_err)?;
    let resolved_seq: Option<i64> = row.get(20).map_err(storage_err)?;
    let resolved_strategy_raw: Option<String> = row.get(21).map_err(storage_err)?;
    let resolved_ns: Option<i64> = row.get(22).map_err(storage_err)?;

    Ok(ConflictRecord {
        conflict_id,
        branch_id: BranchId::new(branch_id),
        event_seq,
        rel_path: RelPath::parse_or_root(&rel_raw)?,
        status,
        base_hash: parse_opt_hash(5)?,
        prev_hash: parse_opt_hash(6)?,
        curr_hash: parse_opt_hash(7)?,
        base_mode: parse_opt_mode(8)?,
        base_size: parse_opt_size(9, "base_size")?,
        prev_mode: parse_opt_mode(10)?,
        prev_size: parse_opt_size(11, "prev_size")?,
        curr_mode: parse_opt_mode(12)?,
        curr_size: parse_opt_size(13, "curr_size")?,
        prev_actor: prev_actor.map(ActorId::new),
        prev_session: prev_session.map(SessionId::new),
        curr_actor: ActorId::new(curr_actor),
        curr_session: SessionId::new(curr_session),
        sidecar_path: sidecar_raw.as_deref().map(RelPath::new).transpose()?,
        created_ns,
        resolved_seq: resolved_seq
            .map(|v| from_i64(v, "resolved_seq"))
            .transpose()?,
        resolved_strategy: resolved_strategy_raw
            .as_deref()
            .map(ConflictKeepStrategy::from_str)
            .transpose()?,
        resolved_ns,
    })
}

fn decode_readset_row(row: &Row<'_>) -> Result<ReadSetEntry> {
    let session_id: String = row.get(0).map_err(storage_err)?;
    let branch_id: String = row.get(1).map_err(storage_err)?;
    let rel_raw: String = row.get(2).map_err(storage_err)?;
    let hash_hex: String = row.get(3).map_err(storage_err)?;
    let first_seq = from_i64(row.get(4).map_err(storage_err)?, "first_seq")?;
    let last_read_ns: i64 = row.get(5).map_err(storage_err)?;

    Ok(ReadSetEntry {
        session_id: SessionId::new(session_id),
        branch_id: BranchId::new(branch_id),
        rel_path: RelPath::new(&rel_raw)?,
        content_hash: ContentHash::from_str(&hash_hex)?,
        first_seq,
        last_read_ns,
    })
}
