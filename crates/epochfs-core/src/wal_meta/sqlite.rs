//! SQLite WAL metadata index (`meta.db`) and event serialization.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt,
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Row, Transaction, TransactionBehavior, params,
    params_from_iter, types::Value,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::fsutil;
use crate::model::{
    ActorId, BranchId, BranchRecord, CheckpointRecord, ConflictKeepStrategy, ConflictRecord,
    ConflictStatus, ConflictStatusFilter, ContentHash, EpochError, EventMeta, FileKind, FileState,
    InFlightHandleInfo, InodeId, OpKind, ReadSetEntry, RelPath, Result, Seq, SessionId,
    ToolContext, TreeDeltaEntry, TreeItemSnapshot, TrustLevel, TxId, WorkspaceEvent,
};
use crate::readset::{
    COVERAGE_NOTE, ClaimDependency, ClaimFilter, ClaimKind, ClaimRecord, ClaimStatus,
    ClaimVerifyReport, CulpritInfo, RegisterClaim, StaleCause, StaleReason, build_stale_reason,
    collapse_latest_per_path,
};
use crate::version::{HistoryFilter, HistoryFilterExt, TreeEntry};
use crate::wal_meta::frame::{ScanReport, decode_event};

const SCHEMA_VERSION: &str = "2";
const DB_FILE_MODE: u32 = 0o600;
const DIR_MODE: u32 = 0o700;
// `synchronous=NORMAL`: `wal.log` (fsynced before every `CommitReceipt`, replayed idempotently on
// `Journal::open`) is the single durability source of truth for events, so `meta.db` skips its own fsync.
const PRAGMAS_SQL: &str = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA temp_store=MEMORY; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;";
const STMT_CACHE_CAPACITY: usize = 64;

const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS meta_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY, tx_id INTEGER NOT NULL, timestamp_ns INTEGER NOT NULL, actor_id TEXT NOT NULL, session_id TEXT NOT NULL, tool_name TEXT NOT NULL, pid INTEGER, ppid INTEGER, exe_basename TEXT, trust_level TEXT NOT NULL, evidence TEXT NOT NULL, op TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, dst_path TEXT, inode_id INTEGER NOT NULL, before_state TEXT NOT NULL, after_state TEXT NOT NULL, meta TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_events_branch_path_seq ON events(branch_id, rel_path, seq);
CREATE INDEX IF NOT EXISTS idx_events_actor_session_seq ON events(actor_id, session_id, seq);
CREATE INDEX IF NOT EXISTS idx_events_tx_id ON events(tx_id);
CREATE TABLE IF NOT EXISTS tree_entries (branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, kind TEXT NOT NULL, mode INTEGER NOT NULL, size INTEGER NOT NULL, blake3 TEXT, updated_seq INTEGER NOT NULL, PRIMARY KEY(branch_id, rel_path));
CREATE TABLE IF NOT EXISTS checkpoints (cp_id INTEGER PRIMARY KEY, name TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, tree_root TEXT NOT NULL, in_flight_handles TEXT NOT NULL DEFAULT '[]', note TEXT, created_ns INTEGER NOT NULL, UNIQUE(branch_id, name));
CREATE TABLE IF NOT EXISTS branches (branch_id TEXT PRIMARY KEY, parent_branch TEXT, parent_seq INTEGER, fork_event_seq INTEGER NOT NULL, head_tree_root TEXT NOT NULL, created_ns INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS readsets (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, content_hash TEXT NOT NULL, first_seq INTEGER NOT NULL, last_read_ns INTEGER NOT NULL, actor_id TEXT NOT NULL DEFAULT '', last_tool_name TEXT NOT NULL DEFAULT '', trust_level TEXT NOT NULL DEFAULT 'L1', PRIMARY KEY(session_id, branch_id, rel_path, content_hash));
CREATE TABLE IF NOT EXISTS claims (claim_id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL, summary TEXT NOT NULL, deps TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Fresh','Stale')), created_seq INTEGER NOT NULL, stale_reason TEXT, branch_id TEXT NOT NULL DEFAULT 'main', actor_id TEXT NOT NULL DEFAULT '', created_ns INTEGER NOT NULL DEFAULT 0, stale_seq INTEGER);
CREATE TABLE IF NOT EXISTS claim_deps (claim_id INTEGER NOT NULL REFERENCES claims(claim_id) ON DELETE CASCADE, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, bound_hash TEXT NOT NULL, bound_seq INTEGER NOT NULL, PRIMARY KEY(claim_id, rel_path));
CREATE TABLE IF NOT EXISTS conflicts (conflict_id TEXT PRIMARY KEY, branch_id TEXT NOT NULL, event_seq INTEGER NOT NULL, rel_path TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('Open','Resolved')), base_hash TEXT, prev_hash TEXT, curr_hash TEXT, base_mode INTEGER, base_size INTEGER, prev_mode INTEGER, prev_size INTEGER, curr_mode INTEGER, curr_size INTEGER, prev_actor TEXT, prev_session TEXT, curr_actor TEXT NOT NULL, curr_session TEXT NOT NULL, sidecar_path TEXT, created_ns INTEGER NOT NULL, resolved_seq INTEGER, resolved_strategy TEXT, resolved_ns INTEGER);
CREATE INDEX IF NOT EXISTS idx_conflicts_branch_status ON conflicts(branch_id, status, event_seq);
CREATE TABLE IF NOT EXISTS cas_tombstones (hash TEXT PRIMARY KEY, reason TEXT NOT NULL CHECK(reason IN ('gc','purge')), rel_path TEXT, seq INTEGER, created_ns INTEGER NOT NULL);";

const UPSERT_READSET_V2_SQL: &str = "\
INSERT INTO readsets (
    session_id, branch_id, rel_path, content_hash,
    first_seq, last_read_ns, actor_id, last_tool_name, trust_level
) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
ON CONFLICT(session_id, branch_id, rel_path, content_hash) DO UPDATE SET
    first_seq = MIN(readsets.first_seq, excluded.first_seq),
    last_read_ns = MAX(readsets.last_read_ns, excluded.last_read_ns),
    actor_id = CASE WHEN excluded.actor_id != '' THEN excluded.actor_id ELSE readsets.actor_id END,
    last_tool_name = CASE WHEN excluded.last_tool_name != '' THEN excluded.last_tool_name ELSE readsets.last_tool_name END,
    trust_level = excluded.trust_level";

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

const INSERT_EVENT_SQL: &str = "INSERT INTO events (seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)";
const SELECT_EVENTS_SQL: &str = "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE seq > ?1 ORDER BY seq ASC LIMIT ?2";

/// Materialized SQLite WAL index (`meta.db`) backing fast event queries and future tables.
pub struct MetaDb {
    conn: Connection,
    db_path: Option<PathBuf>,
    /// Private temporary copy backing `conn` (see [`MetaDb::open_read_only_offline`]); dropped after `conn`.
    _snapshot: Option<EphemeralDbGuard>,
}

/// RAII cleanup guard removing the private temporary directory backing an ephemeral [`MetaDb`].
pub struct EphemeralDbGuard {
    dir: std::path::PathBuf,
}

impl Drop for EphemeralDbGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl EphemeralDbGuard {
    /// Creates a fresh private (`0700`) directory under the system temp dir.
    fn create() -> Result<Self> {
        static EPHEMERAL_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let base = std::env::temp_dir();
        let pid = std::process::id();
        loop {
            let seq = EPHEMERAL_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let ns = fsutil::now_unix_ns();
            let cand = base.join(format!("epochfs-fsck-ephemeral-{pid}-{ns}-{seq}"));
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(DIR_MODE);
            }
            match builder.create(&cand) {
                Ok(()) => {
                    let guard = Self { dir: cand };
                    fsutil::set_path_mode(&guard.dir, DIR_MODE)?;
                    return Ok(guard);
                }
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(EpochError::Io(e)),
            }
        }
    }
}

impl MetaDb {
    /// Opens an initialized in-memory `MetaDb` (used for read-only `fsck --check-only` replay when `meta.db` is absent).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("PRAGMA foreign_keys=ON;")?;
        conn.execute_batch(SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO meta_kv(key, value) VALUES ('schema_version', ?1)",
            params![SCHEMA_VERSION],
        )?;
        Ok(Self {
            conn,
            db_path: None,
            _snapshot: None,
        })
    }

    /// Snapshots this `MetaDb` (reading through `meta.db-wal` if present) into an isolated `0700`/`0600`
    /// temporary SQLite file outside `state_dir` via `VACUUM INTO`, leaving the source `meta.db` untouched.
    pub fn clone_to_ephemeral(&self) -> Result<(Self, EphemeralDbGuard)> {
        let guard = EphemeralDbGuard::create()?;
        let dst_path = guard.dir.join("meta.db");
        let dst_str = dst_path.to_str().ok_or_else(|| {
            EpochError::Storage(format!(
                "non-UTF-8 temporary path for ephemeral meta.db: {}",
                dst_path.display()
            ))
        })?;
        self.conn.execute("VACUUM INTO ?1", params![dst_str])?;
        let db = Self::open(&dst_path)?;
        Ok((db, guard))
    }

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

        let mut conn = Connection::open(path)?;
        fsutil::set_path_mode(path, DB_FILE_MODE)?;
        conn.execute_batch(PRAGMAS_SQL)?;
        conn.set_prepared_statement_cache_capacity(STMT_CACHE_CAPACITY);
        conn.execute_batch(SCHEMA_SQL)?;
        migrate_claims_schema(&conn)?;
        conn.execute(
            "INSERT OR IGNORE INTO meta_kv(key, value) VALUES ('schema_version', ?1)",
            params![SCHEMA_VERSION],
        )?;
        migrate_readsets_v2_schema(&mut conn)?;

        let db_path = Some(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
        let db = Self {
            conn,
            db_path,
            _snapshot: None,
        };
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
        ensure_existing_db_file(path)?;
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(Duration::from_millis(5000))?;
        let db_path = Some(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
        Ok(Self {
            conn,
            db_path,
            _snapshot: None,
        })
    }

    /// Opens an existing `meta.db` for strictly read-only offline inspection (`fsck --check-only`).
    ///
    /// A plain read-only connection to a WAL-mode database still has to create `meta.db-wal`/`-shm`,
    /// which fails in a non-writable state directory and leaves auxiliary files behind otherwise.
    /// When no non-empty `meta.db-wal` exists, the main file already holds every committed page, so it
    /// is opened with `immutable=1` (no locking, no auxiliary files). A non-empty `meta.db-wal` may hold
    /// committed pages not yet checkpointed: `meta.db` and `meta.db-wal` are then copied into a private
    /// temporary directory and read from there, so SQLite's WAL recovery never rewrites `meta.db-shm`
    /// in `state_dir` (and works without it). Callers must ensure no writer is active (offline only).
    pub fn open_read_only_offline(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        ensure_existing_db_file(path)?;
        let mut wal_name = path.as_os_str().to_os_string();
        wal_name.push("-wal");
        let wal_has_frames = match fs::symlink_metadata(Path::new(&wal_name)) {
            Ok(m) => m.len() > 0,
            Err(e) if e.kind() == ErrorKind::NotFound => false,
            Err(e) => return Err(EpochError::Io(e)),
        };
        let db_path = Some(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
        if wal_has_frames {
            let snapshot = EphemeralDbGuard::create()?;
            let copy = snapshot.dir.join("meta.db");
            fs::copy(path, &copy)?;
            fs::copy(Path::new(&wal_name), snapshot.dir.join("meta.db-wal"))?;
            let conn = Connection::open_with_flags(&copy, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            return Ok(Self {
                conn,
                db_path,
                _snapshot: Some(snapshot),
            });
        }
        let conn = Connection::open_with_flags(
            immutable_read_only_uri(path)?,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
        )?;
        Ok(Self {
            conn,
            db_path,
            _snapshot: None,
        })
    }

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

    /// Returns the stored `schema_version` from `meta_kv`.
    pub fn schema_version(&self) -> Result<String> {
        self.get_kv("schema_version")?
            .ok_or_else(|| EpochError::Storage("meta_kv missing schema_version".into()))
    }

    /// Returns the total number of rows in `events`.
    pub fn event_count(&self) -> Result<u64> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
        from_i64(count, "event_count")
    }

    /// Returns the maximum `seq` in `events`, or `None` if empty.
    pub fn max_seq(&self) -> Result<Option<Seq>> {
        let val: Option<i64> = self
            .conn
            .query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))?;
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
        self.insert_tx_slices(&[(tx_id, events)])
    }

    /// Materializes several WAL transactions (in order) inside a single `BEGIN IMMEDIATE` tx,
    /// with per-tx event/tree/claim semantics identical to calling [`Self::insert_tx`] for each.
    pub fn insert_tx_batch(&mut self, txs: &[(TxId, Vec<WorkspaceEvent>)]) -> Result<()> {
        let slices: Vec<(TxId, &[WorkspaceEvent])> =
            txs.iter().map(|(id, evs)| (*id, evs.as_slice())).collect();
        self.insert_tx_slices(&slices)
    }

    fn insert_tx_slices(&mut self, txs: &[(TxId, &[WorkspaceEvent])]) -> Result<()> {
        if txs.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut touched_branches: BTreeSet<&str> = BTreeSet::new();
        for &(_, events) in txs {
            insert_events_tx(&tx, events)?;
            touched_branches.extend(
                events
                    .iter()
                    .map(|ev| ev.branch_id.as_str())
                    .filter(|b| *b != "main"),
            );
        }
        for b in touched_branches {
            let b_id = BranchId::new(b);
            if get_branch_row_conn(&tx, &b_id)?.is_some() {
                let root = compute_tree_root_conn(&tx, &b_id)?;
                tx.prepare_cached("UPDATE branches SET head_tree_root = ?1 WHERE branch_id = ?2")?
                    .execute(params![root.to_hex(), b])?;
            }
        }
        let max_tx = txs.iter().map(|(id, _)| *id).max().unwrap_or_default();
        let prev: Option<String> = tx
            .prepare_cached("SELECT value FROM meta_kv WHERE key = 'last_applied_tx'")?
            .query_row([], |r| r.get(0))
            .optional()?;
        let new_last = match prev {
            Some(raw) => {
                let old = raw.parse::<TxId>().map_err(|e| {
                    EpochError::Storage(format!("invalid last_applied_tx '{raw}': {e}"))
                })?;
                old.max(max_tx)
            }
            None => max_tx,
        };
        tx.prepare_cached(
            "INSERT INTO meta_kv(key, value) VALUES ('last_applied_tx', ?1) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )?
        .execute(params![new_last.to_string()])?;
        Ok(tx.commit()?)
    }

    /// Replays committed WAL transactions missing from `events` in commit order (idempotent).
    pub fn apply_committed(&mut self, report: &ScanReport) -> Result<usize> {
        let mut missing = Vec::new();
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
            missing.push((tx_id, events));
        }
        self.insert_tx_batch(&missing)?;
        Ok(missing.len())
    }

    /// Returns `true` if `branch_id` has at least one materialized tree entry (`O(1)` index probe).
    pub fn has_any_tree_entries(&self, branch_id: &BranchId) -> Result<bool> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM tree_entries WHERE branch_id = ?1 LIMIT 1)",
            )?
            .query_row(params![branch_id.as_str()], |r| r.get(0))?)
    }

    /// Runs `PRAGMA wal_checkpoint(TRUNCATE)` so `meta.db-wal` is folded into `meta.db` and emptied.
    ///
    /// Returns [`EpochError::Conflict`] when another connection keeps the checkpoint from completing.
    pub fn checkpoint_wal_truncate(&self) -> Result<()> {
        let busy: i64 = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        if busy != 0 {
            return Err(EpochError::Conflict(
                "meta.db WAL checkpoint blocked by another connection".into(),
            ));
        }
        Ok(())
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
        let mut stmt = self.conn.prepare_cached(SELECT_EVENTS_SQL)?;
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = stmt.query_map(params![to_i64(after_seq, "after_seq")?, limit_i64], |r| {
            Ok(decode_row(r))
        })?;
        rows.map(|r| r?).collect()
    }

    /// Replaces all `tree_entries` for `branch_id` with `entries` inside a single `BEGIN IMMEDIATE` tx.
    pub fn replace_baseline_entries(
        &mut self,
        branch_id: &BranchId,
        entries: &[TreeEntry],
    ) -> Result<usize> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM tree_entries WHERE branch_id = ?1",
            params![branch_id.as_str()],
        )?;
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )?;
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
                ])?;
            }
        }
        tx.commit()?;
        Ok(entries.len())
    }

    /// Fetches a single materialized tree entry for `(branch_id, rel_path)`.
    pub fn get_tree_entry(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<Option<TreeEntry>> {
        get_tree_entry_conn(&self.conn, branch_id, rel_path)
    }

    /// Lists all materialized tree entries for `branch_id` ordered by `rel_path ASC`.
    pub fn list_tree_entries(&self, branch_id: &BranchId) -> Result<Vec<TreeEntry>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
            )?;
        let rows = stmt.query_map(params![branch_id.as_str()], |r| {
            Ok(decode_tree_entry_row(r))
        })?;
        rows.map(|r| r?).collect()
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
        max_seq_for_branch_conn(&self.conn, branch_id)
    }

    /// Returns the `seq` of the `nth` newest event (`nth >= 1`, `ORDER BY seq DESC`), scoped to
    /// `branch_id` if `Some`, or across all branches if `None`. Returns `None` when `nth == 0` or
    /// fewer than `nth` events exist in that scope.
    pub fn nth_latest_event_seq(
        &self,
        branch_id: Option<&BranchId>,
        nth: u64,
    ) -> Result<Option<Seq>> {
        let Some(offset_u64) = nth.checked_sub(1) else {
            return Ok(None);
        };
        let Ok(offset_i64) = i64::try_from(offset_u64) else {
            return Ok(None);
        };
        let raw: Option<i64> = match branch_id {
            Some(branch) => self
                .conn
                .prepare_cached(
                    "SELECT seq FROM events WHERE branch_id = ?1 ORDER BY seq DESC LIMIT 1 OFFSET ?2",
                )?
                .query_row(params![branch.as_str(), offset_i64], |r| r.get(0))
                .optional()?,
            None => self
                .conn
                .prepare_cached("SELECT seq FROM events ORDER BY seq DESC LIMIT 1 OFFSET ?1")?
                .query_row(params![offset_i64], |r| r.get(0))
                .optional()?,
        };
        raw.map(|v| from_i64(v, "seq")).transpose()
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
                )?;
            let rows =
                stmt.query_map(params![branch.as_str()], |r| Ok(decode_checkpoint_row(r)))?;
            rows.map(|r| r?).collect()
        } else {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints ORDER BY seq ASC, cp_id ASC",
                )?;
            let rows = stmt.query_map([], |r| Ok(decode_checkpoint_row(r)))?;
            rows.map(|r| r?).collect()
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
            )?;
        let rows = stmt.query_map([], |r| Ok(decode_branch_row(r)))?;
        for row in rows {
            out.push(row??);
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

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args.iter()), |r| Ok(decode_row(r)))?;
        rows.map(|r| r?).collect()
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

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args.iter()), |r| {
            Ok(decode_conflict_row(r))
        })?;
        rows.map(|r| r?).collect()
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
                .optional()?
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
                .optional()?
                .transpose();
        }
        self.conn
            .query_row(
                &format!("{SELECT_SQL} WHERE branch_id = ?1 AND conflict_id = ?2 LIMIT 1"),
                params![branch_id.as_str(), trimmed],
                |r| Ok(decode_conflict_row(r)),
            )
            .optional()?
            .transpose()
    }

    /// Returns the most recent writer `(actor_id, session_id, seq)` that produced a live state for `(branch_id, rel_path)`.
    pub fn last_writer_for_path(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<Option<(ActorId, SessionId, Seq)>> {
        last_writer_for_path_conn(&self.conn, branch_id, rel_path)
    }

    /// Resolves the culprit event that invalidated `path` away from `bound_hash` after `bound_seq`.
    pub fn find_culprit_for_dep(
        &self,
        branch_id: &BranchId,
        path: &RelPath,
        bound_hash: &ContentHash,
        bound_seq: Seq,
    ) -> Result<Option<CulpritInfo>> {
        find_culprit_for_dep_conn(&self.conn, branch_id, path, bound_hash, bound_seq)
    }

    /// Finds the earliest mutating event on `branch_id` with `seq > since_seq` that diverged
    /// `path` away from `(FileKind::File, bound_hash)` (even if a later write reverted bytes back).
    pub fn find_intervening_mutation_for_dep(
        &self,
        branch_id: &BranchId,
        path: &RelPath,
        bound_hash: &ContentHash,
        since_seq: Seq,
    ) -> Result<Option<(StaleCause, CulpritInfo)>> {
        find_intervening_mutation_conn(&self.conn, branch_id, path, bound_hash, since_seq)
    }

    pub(crate) fn register_claim_tx(
        &mut self,
        req: &RegisterClaim,
        normalized_paths: Option<&[RelPath]>,
        created_ns: i64,
    ) -> Result<ClaimRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let readset_entries = list_readset_conn(&tx, Some(&req.session_id), Some(&req.branch_id))?;
        let latest = collapse_latest_per_path(readset_entries);

        let dependencies: Vec<ClaimDependency> = match normalized_paths {
            None => {
                if latest.is_empty() {
                    return Err(EpochError::InvalidArgument(format!(
                        "session '{}' has an empty ReadSet on branch '{}'; read files through the mount first",
                        req.session_id, req.branch_id
                    )));
                }
                latest
                    .into_values()
                    .map(|e| ClaimDependency {
                        rel_path: e.rel_path,
                        bound_hash: e.content_hash,
                        bound_seq: e.first_seq,
                    })
                    .collect()
            }
            Some(paths) => {
                let mut deps = Vec::with_capacity(paths.len());
                for p in paths {
                    let Some(entry) = latest.get(p) else {
                        return Err(EpochError::InvalidArgument(format!(
                            "path '{p}' is not in session ReadSet; read it through the mount first"
                        )));
                    };
                    deps.push(ClaimDependency {
                        rel_path: entry.rel_path.clone(),
                        bound_hash: entry.content_hash,
                        bound_seq: entry.first_seq,
                    });
                }
                deps
            }
        };

        let created_seq = max_seq_for_branch_conn(&tx, &req.branch_id)?.unwrap_or(0);
        let mut stale_reasons = Vec::new();
        for dep in &dependencies {
            if let Some(reason) = check_dep_conn(
                &tx,
                &req.branch_id,
                &dep.rel_path,
                dep.bound_hash,
                dep.bound_seq,
                None,
            )? {
                stale_reasons.push(reason);
            }
        }

        let (status, stale_seq, stale_reason_json) = if stale_reasons.is_empty() {
            (ClaimStatus::Fresh, None, None)
        } else {
            let s_seq = stale_reasons
                .iter()
                .filter_map(|r| r.changed_at_seq)
                .max()
                .unwrap_or(created_seq);
            (
                ClaimStatus::Stale,
                Some(s_seq),
                Some(serde_json::to_string(&stale_reasons)?),
            )
        };

        let deps_json = serde_json::to_string(&dependencies)?;
        let actor_str = req.actor_id.as_ref().map_or("", ActorId::as_str);
        tx.execute(
            "INSERT INTO claims (session_id, kind, summary, deps, status, created_seq, stale_reason, branch_id, actor_id, created_ns, stale_seq) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                req.session_id.as_str(),
                req.kind.as_str(),
                req.summary.as_str(),
                deps_json,
                status.as_str(),
                to_i64(created_seq, "created_seq")?,
                stale_reason_json.as_deref(),
                req.branch_id.as_str(),
                actor_str,
                created_ns,
                stale_seq.map(|s| to_i64(s, "stale_seq")).transpose()?,
            ],
        )?;
        let claim_id = u64::try_from(tx.last_insert_rowid())
            .map_err(|_| EpochError::Storage("negative claim_id".into()))?;

        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO claim_deps (claim_id, branch_id, rel_path, bound_hash, bound_seq) VALUES (?1, ?2, ?3, ?4, ?5)",
                )?;
            let cid_i64 = to_i64(claim_id, "claim_id")?;
            for dep in &dependencies {
                stmt.execute(params![
                    cid_i64,
                    req.branch_id.as_str(),
                    dep.rel_path.as_str(),
                    dep.bound_hash.to_hex(),
                    to_i64(dep.bound_seq, "bound_seq")?,
                ])?;
            }
        }

        tx.commit()?;
        Ok(ClaimRecord {
            claim_id,
            display_id: format!("clm-{claim_id}"),
            branch_id: req.branch_id.clone(),
            session_id: req.session_id.clone(),
            actor_id: req.actor_id.clone().filter(|a| !a.as_str().is_empty()),
            kind: req.kind,
            summary: req.summary.clone(),
            dependencies,
            status,
            created_seq,
            created_ns,
            stale_seq,
            stale_reasons,
        })
    }

    pub(crate) fn verify_claims_tx(
        &mut self,
        filter: &ClaimFilter,
    ) -> Result<Vec<ClaimVerifyReport>> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let claims = list_claims_conn(&tx, filter)?;
        if !filter.ids.is_empty() {
            let found_ids: HashSet<u64> = claims.iter().map(|c| c.claim_id).collect();
            for &id in &filter.ids {
                if !found_ids.contains(&id) {
                    return Err(EpochError::NotFound(format!("claim clm-{id} not found")));
                }
            }
        }

        let mut reports = Vec::with_capacity(claims.len());
        for claim in claims {
            let stored_status = claim.status;
            let (status, stale_reasons) = if stored_status == ClaimStatus::Stale {
                (ClaimStatus::Stale, claim.stale_reasons)
            } else {
                let mut reasons = Vec::new();
                for dep in &claim.dependencies {
                    if let Some(reason) = check_dep_conn(
                        &tx,
                        &claim.branch_id,
                        &dep.rel_path,
                        dep.bound_hash,
                        dep.bound_seq,
                        Some(dep.bound_seq.max(claim.created_seq)),
                    )? {
                        reasons.push(reason);
                    }
                }
                if reasons.is_empty() {
                    (ClaimStatus::Fresh, Vec::new())
                } else {
                    let branch_max = max_seq_for_branch_conn(&tx, &claim.branch_id)?.unwrap_or(0);
                    let stale_seq = reasons
                        .iter()
                        .filter_map(|r| r.changed_at_seq)
                        .max()
                        .unwrap_or(branch_max);
                    let reasons_json = serde_json::to_string(&reasons)?;
                    tx.execute(
                        "UPDATE claims SET status = 'Stale', stale_seq = ?1, stale_reason = ?2 WHERE claim_id = ?3 AND status = 'Fresh'",
                        params![
                            to_i64(stale_seq, "stale_seq")?,
                            reasons_json,
                            to_i64(claim.claim_id, "claim_id")?,
                        ],
                    )?;
                    (ClaimStatus::Stale, reasons)
                }
            };

            reports.push(ClaimVerifyReport {
                claim_id: claim.claim_id,
                display_id: claim.display_id,
                kind: claim.kind,
                summary: claim.summary,
                session_id: claim.session_id,
                branch_id: claim.branch_id,
                status,
                stored_status,
                covered_dependencies_count: claim.dependencies.len(),
                stale_reasons,
                coverage_note: COVERAGE_NOTE.to_string(),
            });
        }

        tx.commit()?;
        Ok(reports)
    }

    pub(crate) fn list_claims_ro(&self, filter: &ClaimFilter) -> Result<Vec<ClaimRecord>> {
        list_claims_conn(&self.conn, filter)
    }

    /// Inserts or refreshes a `(session_id, branch_id, rel_path, content_hash)` entry in `readsets`,
    /// guaranteeing monotonic `last_read_ns` advancement across content transitions (such as `A -> B -> A`)
    /// even under coarse or identical clock ticks.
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
                 VALUES ( \
                   ?1, ?2, ?3, ?4, ?5, \
                   MAX(?6, ( \
                     SELECT CASE \
                       WHEN MAX(last_read_ns) IS NULL THEN ?6 \
                       WHEN MAX(last_read_ns) < 9223372036854775807 THEN MAX(last_read_ns) + 1 \
                       ELSE 9223372036854775807 \
                     END \
                     FROM readsets \
                     WHERE session_id = ?1 AND branch_id = ?2 AND rel_path = ?3 AND content_hash != ?4 \
                   )) \
                 ) \
                 ON CONFLICT(session_id, branch_id, rel_path, content_hash) \
                 DO UPDATE SET \
                   first_seq = MIN(readsets.first_seq, excluded.first_seq), \
                   last_read_ns = MAX(readsets.last_read_ns, excluded.last_read_ns)",
                params![
                    session_id.as_str(),
                    branch_id.as_str(),
                    rel_path.as_str(),
                    content_hash.to_hex(),
                    to_i64(first_seq, "first_seq")?,
                    last_read_ns,
                ],
            )?;
        Ok(())
    }

    /// Batch-upserts `entries` into `readsets` inside a single SQLite `BEGIN IMMEDIATE` transaction
    /// using a cached prepared `UPSERT` statement.
    pub fn batch_upsert_readset_entries(&self, entries: &[ReadSetEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(UPSERT_READSET_V2_SQL)?;
            for entry in entries {
                stmt.execute(params![
                    entry.session_id.as_str(),
                    entry.branch_id.as_str(),
                    entry.rel_path.as_str(),
                    entry.content_hash.to_hex(),
                    to_i64(entry.first_seq, "first_seq")?,
                    entry.last_read_ns,
                    entry.actor_id.as_str(),
                    entry.last_tool_name.as_str(),
                    enum_to_str(&entry.trust_level)?,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Returns the maximum `last_read_ns` currently stored in `readsets`, or `0` if empty.
    pub(crate) fn max_readset_last_read_ns(&self) -> Result<i64> {
        if !self.table_exists("readsets")? {
            return Ok(0);
        }
        let max_ns: Option<i64> =
            self.conn
                .query_row("SELECT MAX(last_read_ns) FROM readsets", [], |r| r.get(0))?;
        Ok(max_ns.unwrap_or(0))
    }

    /// Returns a map of `branch_id -> MAX(seq)` across all committed rows in `events`.
    pub(crate) fn branch_max_seqs(&self) -> Result<HashMap<BranchId, Seq>> {
        if !self.table_exists("events")? {
            return Ok(HashMap::new());
        }
        let mut stmt = self
            .conn
            .prepare("SELECT branch_id, MAX(seq) FROM events GROUP BY branch_id")?;
        let rows = stmt.query_map([], |r| {
            let b: String = r.get(0)?;
            let s: i64 = r.get(1)?;
            Ok((b, s))
        })?;
        let mut out = HashMap::new();
        for row in rows {
            let (b, s) = row?;
            out.insert(BranchId::new(b), from_i64(s, "max_seq")?);
        }
        Ok(out)
    }

    /// Lists materialized `readsets` entries filtered by optional `session_id` and `branch_id`.
    pub fn list_readset(
        &self,
        session_id: Option<&SessionId>,
        branch_id: Option<&BranchId>,
    ) -> Result<Vec<ReadSetEntry>> {
        list_readset_conn(&self.conn, session_id, branch_id)
    }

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

    /// Lists all `(rel_path, bound_hash)` pairs recorded in `claim_deps`.
    pub fn list_all_claim_dep_hashes(&self) -> Result<Vec<(String, ContentHash)>> {
        if !self.table_exists("claim_deps")? {
            return Ok(Vec::new());
        }
        let mut stmt = self
            .conn
            .prepare("SELECT rel_path, bound_hash FROM claim_deps")?;
        let rows = stmt.query_map([], |r| {
            let rel: String = r.get(0)?;
            let hex: String = r.get(1)?;
            Ok((rel, hex))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (rel, hex) = row?;
            out.push((rel, ContentHash::from_str(&hex)?));
        }
        Ok(out)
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

    /// Physically overwrites freed SQLite pages via `secure_delete = ON`, `VACUUM`, and
    /// `PRAGMA wal_checkpoint(TRUNCATE)` so deleted/scrubbed strings do not linger in `meta.db` or its WAL.
    pub fn secure_vacuum_and_checkpoint(&self) -> Result<()> {
        self.conn
            .execute_batch("PRAGMA secure_delete = ON; VACUUM; PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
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

fn decode_row(row: &Row<'_>) -> Result<WorkspaceEvent> {
    let col = |i: usize| -> Result<String> { Ok(row.get(i)?) };
    let pid: Option<i64> = row.get(6)?;
    let ppid: Option<i64> = row.get(7)?;
    let exe: Option<String> = row.get(8)?;
    let dst: Option<String> = row.get(14)?;
    Ok(WorkspaceEvent {
        seq: from_i64(row.get(0)?, "seq")?,
        tx_id: from_i64(row.get(1)?, "tx_id")?,
        timestamp_ns: row.get(2)?,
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
        inode_id: InodeId(from_i64(row.get(15)?, "inode_id")?),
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

/// Ensures `path` names an existing regular non-symlink `meta.db` file.
fn ensure_existing_db_file(path: &Path) -> Result<()> {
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
    Ok(())
}

/// Builds a `file:` URI opening `path` read-only with `immutable=1` (percent-encoding reserved bytes).
fn immutable_read_only_uri(path: &Path) -> Result<String> {
    #[cfg(unix)]
    let raw: Vec<u8> = {
        use std::os::unix::ffi::OsStrExt;
        path.as_os_str().as_bytes().to_vec()
    };
    #[cfg(not(unix))]
    let raw: Vec<u8> = path
        .to_str()
        .ok_or_else(|| EpochError::Storage(format!("non-UTF-8 meta.db path: {}", path.display())))?
        .replace('\\', "/")
        .into_bytes();
    let mut encoded = String::with_capacity(raw.len() + 8);
    for b in raw {
        if b.is_ascii_alphanumeric() || b"-._~/:".contains(&b) {
            encoded.push(char::from(b));
        } else {
            encoded.push_str(&format!("%{b:02X}"));
        }
    }
    // Absolute paths get an empty authority (`file:///abs`, `file:///C:/x`); relative stay `file:rel`.
    let prefix = if encoded.starts_with('/') {
        "file://"
    } else if path.is_absolute() {
        "file:///"
    } else {
        "file:"
    };
    Ok(format!("{prefix}{encoded}?mode=ro&immutable=1"))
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

/// Inserts one WAL tx's `events`, applies them to `tree_entries`, and marks stale claims.
fn insert_events_tx(tx: &Transaction<'_>, events: &[WorkspaceEvent]) -> Result<()> {
    {
        let mut stmt = tx.prepare_cached(INSERT_EVENT_SQL)?;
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
            ])?;
        }
    }
    for ev in events {
        apply_tree_event(tx, ev)?;
    }
    mark_stale_claims_for_tx(tx, events)
}

fn tx_exists_in_events(conn: &Connection, tx_id: TxId) -> Result<bool> {
    let exists: Option<i64> = conn
        .prepare_cached("SELECT 1 FROM events WHERE tx_id = ?1 LIMIT 1")?
        .query_row(params![to_i64(tx_id, "tx_id")?], |r| r.get(0))
        .optional()?;
    Ok(exists.is_some())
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
        )?;
    stmt.execute(params![
        branch_id.as_str(),
        rel_path.as_str(),
        enum_to_str(&kind)?,
        i64::from(state.mode),
        to_i64(state.size, "size")?,
        blake3_hex.as_deref(),
        to_i64(seq, "seq")?,
    ])?;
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
        )?;
    stmt.execute(params![branch_id.as_str(), p, slash, zero])?;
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
        )?;
    let rows = stmt.query_map(params![branch_id.as_str(), slash, zero], |r| {
        Ok(TreeDescendantRow {
            rel_path: r.get(0)?,
            kind: r.get(1)?,
            mode: r.get(2)?,
            size: r.get(3)?,
            blake3: r.get(4)?,
        })
    })?;
    rows.map(|r| r.map_err(EpochError::from)).collect()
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
        )?;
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
        ])?;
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
                let mut stmt = tx.prepare_cached(
                    "DELETE FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                )?;
                stmt.execute(params![ev.branch_id.as_str(), ev.rel_path.as_str()])?;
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
                )?;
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
                        let mut stmt = tx.prepare_cached(
                            "DELETE FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                        )?;
                        stmt.execute(params![ev.branch_id.as_str(), delta.rel_path.as_str()])?;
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
                )?;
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
                )?;
                {
                    let mut stmt = tx
                        .prepare_cached(
                            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        )?;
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
                        ])?;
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
                )?;
            }
        }
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::GitTransition
        | OpKind::RecoverySync
        | OpKind::Purge => {}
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
    )?;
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
        )?;
    stmt.execute(params![
        branch_id.as_str(),
        rel_path.as_str(),
        enum_to_str(&snap.kind)?,
        i64::from(snap.mode),
        to_i64(snap.size, "size")?,
        blake3_hex.as_deref(),
        to_i64(seq, "seq")?,
    ])?;
    Ok(())
}

fn compute_tree_root_conn(conn: &Connection, branch_id: &BranchId) -> Result<ContentHash> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT rel_path, kind, mode, blake3 FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
        )?;
    let mut rows = stmt.query(params![branch_id.as_str()])?;
    let mut hasher = blake3::Hasher::new();
    let mut count = 0usize;
    while let Some(row) = rows.next()? {
        let rel_path: String = row.get(0)?;
        let kind_str: String = row.get(1)?;
        let mode = to_u32(row.get(2)?)?;
        let blake3_hex: Option<String> = row.get(3)?;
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
    .optional()?
    .transpose()
}

fn decode_checkpoint_row(row: &Row<'_>) -> Result<CheckpointRecord> {
    let cp_id: i64 = row.get(0)?;
    let name: String = row.get(1)?;
    let branch_id: String = row.get(2)?;
    let seq = from_i64(row.get(3)?, "seq")?;
    let tree_root_hex: String = row.get(4)?;
    let handles_raw: String = row.get(5)?;
    let note: Option<String> = row.get(6)?;
    let created_ns: i64 = row.get(7)?;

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
    conn.prepare_cached(
        "SELECT branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns FROM branches WHERE branch_id = ?1",
    )?
    .query_row(params![branch_id.as_str()], |r| Ok(decode_branch_row(r)))
    .optional()?
    .transpose()
}

fn decode_branch_row(row: &Row<'_>) -> Result<BranchRecord> {
    let branch_id: String = row.get(0)?;
    let parent_branch: Option<String> = row.get(1)?;
    let parent_seq: Option<i64> = row.get(2)?;
    let fork_event_seq = from_i64(row.get(3)?, "fork_event_seq")?;
    let head_tree_root_hex: String = row.get(4)?;
    let created_ns: i64 = row.get(5)?;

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
    let created_ns: Option<i64> = conn.query_row(
        "SELECT MIN(timestamp_ns) FROM events WHERE branch_id = 'main'",
        [],
        |r| r.get(0),
    )?;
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
        )?
    } else {
        conn.query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))?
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
            )?;
        let rows = stmt.query_map(params![branch_id.as_str()], |r| {
            Ok(decode_tree_entry_row(r))
        })?;
        for row in rows {
            let entry = row??;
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
                )?;
            let rows = stmt.query_map(params![branch_id.as_str(), target_i64, bound_i64], |r| {
                Ok(decode_row(r))
            })?;
            rows.map(|r| r?).collect::<Result<Vec<_>>>()?
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 ORDER BY seq DESC",
                )?;
            let rows = stmt.query_map(params![branch_id.as_str(), target_i64], |r| {
                Ok(decode_row(r))
            })?;
            rows.map(|r| r?).collect::<Result<Vec<_>>>()?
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
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
    Ok(())
}

fn decode_tree_entry_row(row: &Row<'_>) -> Result<TreeEntry> {
    let branch: String = row.get(0)?;
    let rel_raw: String = row.get(1)?;
    let kind_raw: String = row.get(2)?;
    let mode = to_u32(row.get(3)?)?;
    let size = from_i64(row.get(4)?, "size")?;
    let blake3_raw: Option<String> = row.get(5)?;
    let updated_seq = from_i64(row.get(6)?, "updated_seq")?;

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
        let raw: Option<String> = row.get(col)?;
        raw.as_deref().map(ContentHash::from_str).transpose()
    };
    let parse_opt_mode = |col: usize| -> Result<Option<u32>> {
        let raw: Option<i64> = row.get(col)?;
        raw.map(to_u32).transpose()
    };
    let parse_opt_size = |col: usize, label: &str| -> Result<Option<u64>> {
        let raw: Option<i64> = row.get(col)?;
        raw.map(|v| from_i64(v, label)).transpose()
    };

    let conflict_id: String = row.get(0)?;
    let branch_id: String = row.get(1)?;
    let event_seq = from_i64(row.get(2)?, "event_seq")?;
    let rel_raw: String = row.get(3)?;
    let status: String = row.get(4)?;
    let prev_actor: Option<String> = row.get(14)?;
    let prev_session: Option<String> = row.get(15)?;
    let curr_actor: String = row.get(16)?;
    let curr_session: String = row.get(17)?;
    let sidecar_raw: Option<String> = row.get(18)?;
    let created_ns: i64 = row.get(19)?;
    let resolved_seq: Option<i64> = row.get(20)?;
    let resolved_strategy_raw: Option<String> = row.get(21)?;
    let resolved_ns: Option<i64> = row.get(22)?;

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
    let session_id: String = row.get(0)?;
    let branch_id: String = row.get(1)?;
    let rel_raw: String = row.get(2)?;
    let hash_hex: String = row.get(3)?;
    let first_seq = from_i64(row.get(4)?, "first_seq")?;
    let last_read_ns: i64 = row.get(5)?;
    let actor_raw: String = row.get(6)?;
    let last_tool_name: String = row.get(7)?;
    let trust_raw: String = row.get(8)?;
    let trust_level = if trust_raw.trim().is_empty() {
        TrustLevel::L1
    } else {
        str_to_enum(&trust_raw)?
    };

    Ok(ReadSetEntry {
        session_id: SessionId::new(session_id),
        branch_id: BranchId::new(branch_id),
        rel_path: RelPath::new(&rel_raw)?,
        content_hash: ContentHash::from_str(&hash_hex)?,
        first_seq,
        last_read_ns,
        actor_id: ActorId::new(actor_raw),
        last_tool_name,
        trust_level,
    })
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

fn migrate_readsets_v2_schema(conn: &mut Connection) -> Result<()> {
    let stored_ver: Option<String> = conn
        .query_row(
            "SELECT value FROM meta_kv WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if !matches!(stored_ver.as_deref(), Some("1" | "2")) {
        return Ok(());
    }
    let initial_cols = table_columns_conn(conn, "readsets")?;
    let all_cols_present = initial_cols.contains("actor_id")
        && initial_cols.contains("last_tool_name")
        && initial_cols.contains("trust_level");
    if stored_ver.as_deref() == Some("2") && all_cols_present {
        return Ok(());
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let cols = table_columns_conn(&tx, "readsets")?;
    if !cols.contains("actor_id") {
        tx.execute(
            "ALTER TABLE readsets ADD COLUMN actor_id TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }
    if !cols.contains("last_tool_name") {
        tx.execute(
            "ALTER TABLE readsets ADD COLUMN last_tool_name TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }
    if !cols.contains("trust_level") {
        tx.execute(
            "ALTER TABLE readsets ADD COLUMN trust_level TEXT NOT NULL DEFAULT 'L1'",
            [],
        )?;
    }
    tx.execute(
        "UPDATE meta_kv SET value = '2' WHERE key = 'schema_version'",
        [],
    )?;
    tx.commit()?;
    Ok(())
}

fn migrate_claims_schema(conn: &Connection) -> Result<()> {
    let cols = table_columns_conn(conn, "claims")?;
    if !cols.contains("branch_id") {
        conn.execute(
            "ALTER TABLE claims ADD COLUMN branch_id TEXT NOT NULL DEFAULT 'main'",
            [],
        )?;
    }
    if !cols.contains("actor_id") {
        conn.execute(
            "ALTER TABLE claims ADD COLUMN actor_id TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }
    if !cols.contains("created_ns") {
        conn.execute(
            "ALTER TABLE claims ADD COLUMN created_ns INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !cols.contains("stale_seq") {
        conn.execute("ALTER TABLE claims ADD COLUMN stale_seq INTEGER", [])?;
    }
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS claim_deps (claim_id INTEGER NOT NULL REFERENCES claims(claim_id) ON DELETE CASCADE, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, bound_hash TEXT NOT NULL, bound_seq INTEGER NOT NULL, PRIMARY KEY(claim_id, rel_path));
         CREATE INDEX IF NOT EXISTS idx_claim_deps_branch_path ON claim_deps(branch_id, rel_path);
         CREATE INDEX IF NOT EXISTS idx_claims_branch_status ON claims(branch_id, status);",
    )?;
    backfill_claim_deps(conn)?;
    Ok(())
}

fn backfill_claim_deps(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT c.claim_id, c.branch_id, c.deps FROM claims c \
             WHERE NOT EXISTS (SELECT 1 FROM claim_deps d WHERE d.claim_id = c.claim_id)",
    )?;
    let rows: Vec<(i64, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = conn
        .prepare_cached(
            "INSERT OR IGNORE INTO claim_deps (claim_id, branch_id, rel_path, bound_hash, bound_seq) VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
    for (claim_id, branch_id, deps_raw) in rows {
        if let Ok(deps) = serde_json::from_str::<Vec<ClaimDependency>>(&deps_raw) {
            for dep in deps {
                insert.execute(params![
                    claim_id,
                    branch_id,
                    dep.rel_path.as_str(),
                    dep.bound_hash.to_hex(),
                    to_i64(dep.bound_seq, "bound_seq")?,
                ])?;
            }
        }
    }
    Ok(())
}

fn get_tree_entry_conn(
    conn: &Connection,
    branch_id: &BranchId,
    rel_path: &RelPath,
) -> Result<Option<TreeEntry>> {
    conn.prepare_cached(
        "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
    )?
    .query_row(params![branch_id.as_str(), rel_path.as_str()], |r| {
        Ok(decode_tree_entry_row(r))
    })
    .optional()?
    .transpose()
}

fn max_seq_for_branch_conn(conn: &Connection, branch_id: &BranchId) -> Result<Option<Seq>> {
    let val: Option<i64> = conn
        .prepare_cached("SELECT MAX(seq) FROM events WHERE branch_id = ?1")?
        .query_row(params![branch_id.as_str()], |r| r.get(0))?;
    val.map(|v| from_i64(v, "max_seq")).transpose()
}

fn last_writer_for_path_conn(
    conn: &Connection,
    branch_id: &BranchId,
    rel_path: &RelPath,
) -> Result<Option<(ActorId, SessionId, Seq)>> {
    if let Some(entry) = get_tree_entry_conn(conn, branch_id, rel_path)? {
        if entry.updated_seq == 0 {
            return Ok(None);
        }
        let row = conn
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
            .optional()?;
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
    let mut stmt = conn
        .prepare(
            "SELECT actor_id, session_id, seq, op, rel_path, dst_path, after_state, meta FROM events \
             WHERE branch_id = ?1 AND (rel_path = ?2 OR dst_path = ?2) \
             AND op IN ('Create', 'Write', 'Truncate', 'Rename', 'Chmod', 'Symlink', 'Restore', 'Unlink', 'Rmdir') \
             ORDER BY seq DESC",
        )?;
    let mut rows = stmt.query(params![branch_id.as_str(), rel_str])?;
    while let Some(row) = rows.next()? {
        let actor_raw: String = row.get(0)?;
        let session_raw: String = row.get(1)?;
        let seq = from_i64(row.get(2)?, "seq")?;
        let op_raw: String = row.get(3)?;
        let row_rel_path: String = row.get(4)?;
        let dst_path: Option<String> = row.get(5)?;
        let after_raw: String = row.get(6)?;
        let meta_raw: String = row.get(7)?;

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

fn list_readset_conn(
    conn: &Connection,
    session_id: Option<&SessionId>,
    branch_id: Option<&BranchId>,
) -> Result<Vec<ReadSetEntry>> {
    if !table_exists_conn(conn, "readsets")? {
        return Ok(Vec::new());
    }
    let cols = table_columns_conn(conn, "readsets")?;
    let actor_expr = if cols.contains("actor_id") {
        "actor_id"
    } else {
        "'' AS actor_id"
    };
    let tool_expr = if cols.contains("last_tool_name") {
        "last_tool_name"
    } else {
        "'' AS last_tool_name"
    };
    let trust_expr = if cols.contains("trust_level") {
        "trust_level"
    } else {
        "'L1' AS trust_level"
    };
    let mut sql = format!(
        "SELECT session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns, \
         {actor_expr}, {tool_expr}, {trust_expr} FROM readsets"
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

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(args.iter()), |r| Ok(decode_readset_row(r)))?;
    rows.map(|r| r?).collect()
}

fn is_dir_ancestor(ancestor: &RelPath, path: &RelPath) -> bool {
    !ancestor.is_root()
        && path
            .as_str()
            .strip_prefix(ancestor.as_str())
            .is_some_and(|rest| rest.starts_with('/'))
}

fn path_and_ancestors(path: &RelPath) -> Vec<String> {
    let mut out = Vec::new();
    if path.is_root() {
        return out;
    }
    let s = path.as_str();
    out.push(s.to_owned());
    let mut cur = s;
    while let Some(idx) = cur.rfind('/') {
        cur = &cur[..idx];
        if !cur.is_empty() {
            out.push(cur.to_owned());
        }
    }
    out
}

fn event_matches_dep_path(ev: &WorkspaceEvent, path: &RelPath) -> bool {
    if ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path) {
        return true;
    }
    if let Some(ref dst) = ev.dst_path
        && (dst == path || is_dir_ancestor(dst, path))
    {
        return true;
    }
    if let Some(ref rm) = ev.meta.restore
        && rm
            .deltas
            .iter()
            .any(|d| d.rel_path == *path || is_dir_ancestor(&d.rel_path, path))
    {
        return true;
    }
    false
}

fn culprit_from_event(ev: &WorkspaceEvent) -> CulpritInfo {
    CulpritInfo::from_parts(
        ev.actor_id.clone(),
        ev.session_id.clone(),
        ev.tool.tool_name.clone(),
        ev.seq,
        ev.op,
    )
}

fn classify_tree_entry_row(
    te_kind: Option<String>,
    te_blake3: Option<String>,
    bound_hash: &ContentHash,
) -> Result<Option<(StaleCause, Option<ContentHash>)>> {
    let current_hash = te_blake3
        .as_deref()
        .map(ContentHash::from_str)
        .transpose()?;
    match te_kind.as_deref() {
        None => Ok(Some((StaleCause::Deleted, None))),
        Some("File") => {
            if current_hash == Some(*bound_hash) {
                Ok(None)
            } else {
                Ok(Some((StaleCause::Modified, current_hash)))
            }
        }
        Some(_) => Ok(Some((StaleCause::NotAFile, current_hash))),
    }
}

fn check_dep_conn(
    conn: &Connection,
    branch_id: &BranchId,
    rel_path: &RelPath,
    bound_hash: ContentHash,
    bound_seq: Seq,
    intervening_since: Option<Seq>,
) -> Result<Option<StaleReason>> {
    let row: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT kind, blake3 FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
            params![branch_id.as_str(), rel_path.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (te_kind, te_blake3) = match row {
        Some((k, b)) => (Some(k), b),
        None => (None, None),
    };
    match classify_tree_entry_row(te_kind, te_blake3, &bound_hash)? {
        None => {
            if let Some(since_seq) = intervening_since
                && let Some((intervening_cause, culprit)) = find_intervening_mutation_conn(
                    conn,
                    branch_id,
                    rel_path,
                    &bound_hash,
                    since_seq,
                )?
            {
                return Ok(Some(build_stale_reason(
                    rel_path.clone(),
                    bound_hash,
                    Some(bound_hash),
                    intervening_cause,
                    Some(culprit),
                )));
            }
            Ok(None)
        }
        Some((cause, current_hash)) => {
            let culprit =
                find_culprit_for_dep_conn(conn, branch_id, rel_path, &bound_hash, bound_seq)?;
            Ok(Some(build_stale_reason(
                rel_path.clone(),
                bound_hash,
                current_hash,
                cause,
                culprit,
            )))
        }
    }
}

fn mark_stale_claims_for_tx(tx: &Transaction<'_>, events: &[WorkspaceEvent]) -> Result<()> {
    let mut by_branch: BTreeMap<&str, Vec<&WorkspaceEvent>> = BTreeMap::new();
    for ev in events {
        by_branch.entry(ev.branch_id.as_str()).or_default().push(ev);
    }

    for (branch_str, branch_events) in by_branch {
        let non_meta_events: Vec<&WorkspaceEvent> = branch_events
            .iter()
            .copied()
            .filter(|ev| !matches!(ev.op, OpKind::Read | OpKind::Checkpoint))
            .collect();
        if non_meta_events.is_empty() {
            continue;
        }

        let has_fresh: Option<i64> = tx
            .prepare_cached(
                "SELECT 1 FROM claims WHERE status = 'Fresh' AND branch_id = ?1 LIMIT 1",
            )?
            .query_row(params![branch_str], |r| r.get(0))
            .optional()?;
        if has_fresh.is_none() {
            continue;
        }

        let tx_max_seq = branch_events.iter().map(|e| e.seq).max().unwrap_or(0);
        let stale_seq_i64 = to_i64(tx_max_seq, "stale_seq")?;

        let mut stale_by_claim: BTreeMap<i64, Vec<StaleReason>> = BTreeMap::new();
        {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT c.claim_id, d.rel_path, d.bound_hash, te.kind, te.blake3 \
                     FROM claims c \
                     JOIN claim_deps d ON c.claim_id = d.claim_id \
                     LEFT JOIN tree_entries te ON te.branch_id = d.branch_id AND te.rel_path = d.rel_path \
                     WHERE c.status = 'Fresh' AND c.branch_id = ?1 \
                     ORDER BY c.claim_id ASC, d.rel_path ASC",
                )?;
            let mut rows = stmt.query(params![branch_str])?;
            while let Some(row) = rows.next()? {
                let claim_id: i64 = row.get(0)?;
                let rel_path_raw: String = row.get(1)?;
                let bound_hash_raw: String = row.get(2)?;
                let te_kind: Option<String> = row.get(3)?;
                let te_blake3: Option<String> = row.get(4)?;

                let bound_hash = ContentHash::from_str(&bound_hash_raw)?;
                let Some((cause, current_hash)) =
                    classify_tree_entry_row(te_kind, te_blake3, &bound_hash)?
                else {
                    continue;
                };
                let path = RelPath::new(&rel_path_raw)?;
                let culprit = non_meta_events
                    .iter()
                    .rev()
                    .copied()
                    .find(|ev| event_matches_dep_path(ev, &path))
                    .or_else(|| non_meta_events.last().copied())
                    .map(culprit_from_event);
                stale_by_claim
                    .entry(claim_id)
                    .or_default()
                    .push(build_stale_reason(
                        path,
                        bound_hash,
                        current_hash,
                        cause,
                        culprit,
                    ));
            }
        }

        if !stale_by_claim.is_empty() {
            let mut upd = tx
                .prepare_cached(
                    "UPDATE claims SET status = 'Stale', stale_seq = ?1, stale_reason = ?2 WHERE claim_id = ?3 AND status = 'Fresh'",
                )?;
            for (claim_id, reasons) in stale_by_claim {
                let reasons_json = serde_json::to_string(&reasons)?;
                upd.execute(params![stale_seq_i64, reasons_json, claim_id])?;
            }
        }
    }
    Ok(())
}

fn query_dep_candidate_events(
    conn: &Connection,
    branch_id: &BranchId,
    path: &RelPath,
    since_seq: Seq,
) -> Result<Vec<WorkspaceEvent>> {
    let candidates = path_and_ancestors(path);
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    let mut args: Vec<Value> = vec![
        Value::Text(branch_id.as_str().to_owned()),
        Value::Integer(to_i64(since_seq, "since_seq")?),
    ];
    let mut placeholders = Vec::with_capacity(candidates.len());
    for c in &candidates {
        args.push(Value::Text(c.clone()));
        placeholders.push(format!("?{}", args.len()));
    }
    let in_list = placeholders.join(", ");
    let sql = format!(
        "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta \
         FROM events \
         WHERE branch_id = ?1 AND seq > ?2 AND op NOT IN ('Read', 'Checkpoint', 'Fork', 'Purge') \
         AND (rel_path IN ({in_list}) OR dst_path IN ({in_list}) OR op = 'Restore') \
         ORDER BY seq ASC"
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(args.iter()), |r| Ok(decode_row(r)))?;
    rows.map(|r| r?).collect()
}

fn find_culprit_for_dep_conn(
    conn: &Connection,
    branch_id: &BranchId,
    path: &RelPath,
    bound_hash: &ContentHash,
    bound_seq: Seq,
) -> Result<Option<CulpritInfo>> {
    let events = query_dep_candidate_events(conn, branch_id, path, bound_seq)?;
    let mut candidate: Option<WorkspaceEvent> = None;
    for ev in &events {
        apply_event_to_culprit_state(ev, path, bound_hash, &mut candidate);
    }

    if let Some(ev) = candidate {
        return Ok(Some(culprit_from_event(&ev)));
    }

    if let Some((actor_id, session_id, seq)) = last_writer_for_path_conn(conn, branch_id, path)? {
        let meta_row: Option<(String, String)> = conn
            .query_row(
                "SELECT tool_name, op FROM events WHERE seq = ?1",
                params![to_i64(seq, "seq")?],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((tool_name, op_raw)) = meta_row {
            let op: OpKind = str_to_enum(&op_raw)?;
            return Ok(Some(CulpritInfo::from_parts(
                actor_id, session_id, tool_name, seq, op,
            )));
        }
    }

    Ok(None)
}

fn find_intervening_mutation_conn(
    conn: &Connection,
    branch_id: &BranchId,
    path: &RelPath,
    bound_hash: &ContentHash,
    since_seq: Seq,
) -> Result<Option<(StaleCause, CulpritInfo)>> {
    let events = query_dep_candidate_events(conn, branch_id, path, since_seq)?;
    for ev in &events {
        if let Some(cause) = event_diverges_dep_from_bound(ev, path, bound_hash) {
            return Ok(Some((cause, culprit_from_event(ev))));
        }
    }
    Ok(None)
}

fn state_diverges_from_bound(
    exists: bool,
    kind: FileKind,
    content_hash: Option<ContentHash>,
    bound_hash: &ContentHash,
) -> Option<StaleCause> {
    if !exists {
        Some(StaleCause::Deleted)
    } else if kind != FileKind::File {
        Some(StaleCause::NotAFile)
    } else if content_hash != Some(*bound_hash) {
        Some(StaleCause::Modified)
    } else {
        None
    }
}

fn event_diverges_dep_from_bound(
    ev: &WorkspaceEvent,
    path: &RelPath,
    bound_hash: &ContentHash,
) -> Option<StaleCause> {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if !ev.after_state.exists {
                return None;
            }
            let default_kind = match ev.op {
                OpKind::Mkdir => FileKind::Dir,
                OpKind::Symlink => FileKind::Symlink,
                _ => FileKind::File,
            };
            let kind = ev.after_state.kind.unwrap_or(default_kind);
            if ev.rel_path == *path {
                return state_diverges_from_bound(
                    ev.after_state.exists,
                    kind,
                    ev.after_state.content_hash,
                    bound_hash,
                );
            }
            if is_dir_ancestor(&ev.rel_path, path) && kind != FileKind::Dir {
                return Some(StaleCause::NotAFile);
            }
            None
        }
        OpKind::Unlink => (ev.rel_path == *path).then_some(StaleCause::Deleted),
        OpKind::Rmdir => (ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path))
            .then_some(StaleCause::Deleted),
        OpKind::Rename => {
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *path {
                    return state_diverges_from_bound(
                        ev.before_state.exists,
                        ev.before_state.kind.unwrap_or(FileKind::File),
                        ev.before_state.content_hash,
                        bound_hash,
                    );
                }
                if ev.dst_path.as_ref() == Some(path) {
                    return state_diverges_from_bound(
                        ev.after_state.exists,
                        ev.after_state.kind.unwrap_or(FileKind::File),
                        ev.after_state.content_hash,
                        bound_hash,
                    );
                }
            } else {
                if ev.dst_path.as_ref() == Some(path) {
                    return state_diverges_from_bound(
                        ev.after_state.exists,
                        ev.after_state.kind.unwrap_or(FileKind::File),
                        ev.after_state.content_hash,
                        bound_hash,
                    );
                }
                if ev.rel_path == *path {
                    return Some(StaleCause::Deleted);
                }
            }
            (is_dir_ancestor(&ev.rel_path, path)
                || ev
                    .dst_path
                    .as_ref()
                    .is_some_and(|d| is_dir_ancestor(d, path)))
            .then_some(StaleCause::Modified)
        }
        OpKind::Restore => {
            let rm = ev.meta.restore.as_ref()?;
            if let Some(delta) = rm.deltas.iter().find(|d| d.rel_path == *path) {
                return match &delta.after {
                    None => Some(StaleCause::Deleted),
                    Some(snap) => {
                        state_diverges_from_bound(true, snap.kind, snap.content_hash, bound_hash)
                    }
                };
            }
            rm.deltas
                .iter()
                .any(|d| restore_delta_affects_ancestor(d, path))
                .then_some(StaleCause::Modified)
        }
        OpKind::BypassWrite | OpKind::GitTransition | OpKind::RecoverySync => {
            (ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path))
                .then_some(StaleCause::Modified)
        }
        OpKind::Read | OpKind::Checkpoint | OpKind::Fork | OpKind::Purge => None,
    }
}

fn apply_event_to_culprit_state(
    ev: &WorkspaceEvent,
    path: &RelPath,
    bound_hash: &ContentHash,
    candidate: &mut Option<WorkspaceEvent>,
) {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if !ev.after_state.exists {
                return;
            }
            let default_kind = match ev.op {
                OpKind::Mkdir => FileKind::Dir,
                OpKind::Symlink => FileKind::Symlink,
                _ => FileKind::File,
            };
            let kind = ev.after_state.kind.unwrap_or(default_kind);
            if ev.rel_path == *path {
                if kind == FileKind::File && ev.after_state.content_hash == Some(*bound_hash) {
                    *candidate = None;
                } else if candidate.is_none() {
                    *candidate = Some(ev.clone());
                }
            } else if is_dir_ancestor(&ev.rel_path, path)
                && kind != FileKind::Dir
                && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Unlink => {
            if ev.rel_path == *path && candidate.is_none() {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Rmdir => {
            if (ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path)) && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Rename => {
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *path {
                    let kind = ev.before_state.kind.unwrap_or(FileKind::File);
                    if ev.before_state.exists
                        && kind == FileKind::File
                        && ev.before_state.content_hash == Some(*bound_hash)
                    {
                        *candidate = None;
                    } else if candidate.is_none() {
                        *candidate = Some(ev.clone());
                    }
                } else if ev.dst_path.as_ref() == Some(path) {
                    let kind = ev.after_state.kind.unwrap_or(FileKind::File);
                    if ev.after_state.exists
                        && kind == FileKind::File
                        && ev.after_state.content_hash == Some(*bound_hash)
                    {
                        *candidate = None;
                    } else if candidate.is_none() {
                        *candidate = Some(ev.clone());
                    }
                } else if (is_dir_ancestor(&ev.rel_path, path)
                    || ev
                        .dst_path
                        .as_ref()
                        .is_some_and(|d| is_dir_ancestor(d, path)))
                    && candidate.is_none()
                {
                    *candidate = Some(ev.clone());
                }
            } else if ev.dst_path.as_ref() == Some(path) {
                let kind = ev.after_state.kind.unwrap_or(FileKind::File);
                if ev.after_state.exists
                    && kind == FileKind::File
                    && ev.after_state.content_hash == Some(*bound_hash)
                {
                    *candidate = None;
                } else if candidate.is_none() {
                    *candidate = Some(ev.clone());
                }
            } else if (ev.rel_path == *path
                || is_dir_ancestor(&ev.rel_path, path)
                || ev
                    .dst_path
                    .as_ref()
                    .is_some_and(|d| is_dir_ancestor(d, path)))
                && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Restore => {
            if let Some(ref rm) = ev.meta.restore {
                if let Some(delta) = rm.deltas.iter().find(|d| d.rel_path == *path) {
                    match &delta.after {
                        Some(snap)
                            if snap.kind == FileKind::File
                                && snap.content_hash == Some(*bound_hash) =>
                        {
                            *candidate = None;
                        }
                        _ => {
                            if candidate.is_none() {
                                *candidate = Some(ev.clone());
                            }
                        }
                    }
                } else if rm
                    .deltas
                    .iter()
                    .any(|d| restore_delta_affects_ancestor(d, path))
                    && candidate.is_none()
                {
                    *candidate = Some(ev.clone());
                }
            }
        }
        OpKind::BypassWrite | OpKind::GitTransition | OpKind::RecoverySync => {
            if (ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path)) && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Read | OpKind::Checkpoint | OpKind::Fork | OpKind::Purge => {}
    }
}

fn restore_delta_affects_ancestor(delta: &TreeDeltaEntry, path: &RelPath) -> bool {
    is_dir_ancestor(&delta.rel_path, path)
        && delta
            .after
            .as_ref()
            .is_none_or(|snap| snap.kind != FileKind::Dir)
}

fn list_claims_conn(conn: &Connection, filter: &ClaimFilter) -> Result<Vec<ClaimRecord>> {
    if !table_exists_conn(conn, "claims")? {
        return Ok(Vec::new());
    }
    let cols = table_columns_conn(conn, "claims")?;
    let has_branch = cols.contains("branch_id");
    let has_actor = cols.contains("actor_id");
    let has_created_ns = cols.contains("created_ns");
    let has_stale_seq = cols.contains("stale_seq");
    let has_claim_deps = table_exists_conn(conn, "claim_deps")?;

    let branch_expr = if has_branch {
        "branch_id"
    } else {
        "'main' AS branch_id"
    };
    let actor_expr = if has_actor {
        "actor_id"
    } else {
        "'' AS actor_id"
    };
    let created_ns_expr = if has_created_ns {
        "created_ns"
    } else {
        "0 AS created_ns"
    };
    let stale_seq_expr = if has_stale_seq {
        "stale_seq"
    } else {
        "NULL AS stale_seq"
    };

    let mut sql = format!(
        "SELECT claim_id, session_id, kind, summary, deps, status, created_seq, stale_reason, \
         {branch_expr}, {actor_expr}, {created_ns_expr}, {stale_seq_expr} FROM claims"
    );
    let mut clauses: Vec<String> = Vec::new();
    let mut args: Vec<Value> = Vec::new();

    if let Some(ref branch) = filter.branch_id {
        if has_branch {
            args.push(Value::Text(branch.as_str().to_owned()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        } else if branch.as_str() != "main" {
            clauses.push("1 = 0".to_string());
        }
    }
    if let Some(ref session) = filter.session_id {
        args.push(Value::Text(session.as_str().to_owned()));
        clauses.push(format!("session_id = ?{}", args.len()));
    }
    if let Some(status) = filter.status {
        args.push(Value::Text(status.as_str().to_owned()));
        clauses.push(format!("status = ?{}", args.len()));
    }
    if !filter.ids.is_empty() {
        let mut ph = Vec::with_capacity(filter.ids.len());
        for &id in &filter.ids {
            args.push(Value::Integer(to_i64(id, "claim_id")?));
            ph.push(format!("?{}", args.len()));
        }
        clauses.push(format!("claim_id IN ({})", ph.join(", ")));
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY claim_id ASC");

    struct RawClaimRow {
        claim_id: i64,
        session_id: String,
        kind: String,
        summary: String,
        deps: String,
        status: String,
        created_seq: i64,
        stale_reason: Option<String>,
        branch_id: String,
        actor_id: String,
        created_ns: i64,
        stale_seq: Option<i64>,
    }

    let mut stmt = conn.prepare(&sql)?;
    let raw_rows: Vec<RawClaimRow> = stmt
        .query_map(params_from_iter(args.iter()), |r| {
            Ok(RawClaimRow {
                claim_id: r.get(0)?,
                session_id: r.get(1)?,
                kind: r.get(2)?,
                summary: r.get(3)?,
                deps: r.get(4)?,
                status: r.get(5)?,
                created_seq: r.get(6)?,
                stale_reason: r.get(7)?,
                branch_id: r.get(8)?,
                actor_id: r.get(9)?,
                created_ns: r.get(10)?,
                stale_seq: r.get(11)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let mut out = Vec::with_capacity(raw_rows.len());
    for row in raw_rows {
        let claim_id = from_i64(row.claim_id, "claim_id")?;
        let dependencies = if has_claim_deps {
            let mut dep_stmt = conn
                .prepare_cached(
                    "SELECT rel_path, bound_hash, bound_seq FROM claim_deps WHERE claim_id = ?1 ORDER BY rel_path ASC",
                )?;
            let dep_rows = dep_stmt.query_map(params![row.claim_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?;
            let mut deps = Vec::new();
            for dr in dep_rows {
                let (p, h, s) = dr?;
                deps.push(ClaimDependency {
                    rel_path: RelPath::new(&p)?,
                    bound_hash: ContentHash::from_str(&h)?,
                    bound_seq: from_i64(s, "bound_seq")?,
                });
            }
            if deps.is_empty() && !row.deps.trim().is_empty() {
                serde_json::from_str::<Vec<ClaimDependency>>(&row.deps).unwrap_or_default()
            } else {
                deps
            }
        } else if !row.deps.trim().is_empty() {
            serde_json::from_str::<Vec<ClaimDependency>>(&row.deps).unwrap_or_default()
        } else {
            Vec::new()
        };

        let stale_reasons = match row.stale_reason {
            Some(ref s) if !s.trim().is_empty() => serde_json::from_str::<Vec<StaleReason>>(s)?,
            _ => Vec::new(),
        };

        out.push(ClaimRecord {
            claim_id,
            display_id: format!("clm-{claim_id}"),
            branch_id: BranchId::new(row.branch_id),
            session_id: SessionId::new(row.session_id),
            actor_id: (!row.actor_id.is_empty()).then(|| ActorId::new(row.actor_id)),
            kind: ClaimKind::from_str(&row.kind)?,
            summary: row.summary,
            dependencies,
            status: ClaimStatus::from_str(&row.status)?,
            created_seq: from_i64(row.created_seq, "created_seq")?,
            created_ns: row.created_ns,
            stale_seq: row
                .stale_seq
                .map(|s| from_i64(s, "stale_seq"))
                .transpose()?,
            stale_reasons,
        });
    }
    Ok(out)
}
