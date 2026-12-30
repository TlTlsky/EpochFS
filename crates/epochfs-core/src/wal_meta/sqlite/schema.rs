//! Opening `meta.db`, schema definition, and in-place migrations.

use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;

use crate::cas::CasStore;
use crate::fsutil;
use crate::model::{EpochError, Result, Seq, TxId};
use crate::readset::ClaimDependency;

use super::events::tx_exists_in_events;
use crate::wal_meta::segment::v2_log_path;

use super::unstored::record_unstored_from_history;
use super::{MetaDb, table_columns_conn, table_exists_conn, to_i64};

/// On-disk format of a workspace, stored as `schema_version` in `meta.db`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FormatVersion {
    /// One append-only `wal/wal.log`. Version 1 databases are upgraded to this in place.
    V2,
    /// Log segments and snapshots under `wal/v3/`, see `docs/format-v3.md`.
    V3,
}

impl FormatVersion {
    /// Value of `meta_kv.schema_version`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V2 => "2",
            Self::V3 => "3",
        }
    }
}

/// Error for content that only a later release can interpret. Never report it as corruption:
/// `fsck` must not "repair" it.
pub(crate) fn newer_version_error(what: &str) -> EpochError {
    EpochError::Storage(format!("{what} {NEWER_VERSION}; please upgrade epochfs"))
}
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

/// Whether `err` comes from [`newer_version_error`].
pub(crate) fn is_newer_version_error(err: &EpochError) -> bool {
    matches!(err, EpochError::Storage(msg) if msg.contains(NEWER_VERSION))
}

const NEWER_VERSION: &str = "was written by a newer version of EpochFS";

/// Tables and columns that v3 adds. Columns need defaults: code that does not know them still inserts.
///
/// `readsets.sources` and `readset_lookups.sources` are [`ReadSources`](crate::model::ReadSources)
/// bits, `first_read_ns = 0` means unknown. A NULL `end_seq`/`end_ns` marks a gap that is still open.
const UPGRADE_TO_V3_SQL: &str = "\
ALTER TABLE readsets ADD COLUMN sources INTEGER NOT NULL DEFAULT 0;
ALTER TABLE readsets ADD COLUMN first_read_ns INTEGER NOT NULL DEFAULT 0;
CREATE TABLE readset_lookups (session_id TEXT NOT NULL, branch_id TEXT NOT NULL, rel_path TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('list','missing')), first_seq INTEGER NOT NULL, sources INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_id, branch_id, rel_path, kind));
CREATE TABLE readset_gaps (gap_id INTEGER PRIMARY KEY, branch_id TEXT NOT NULL, start_seq INTEGER NOT NULL, end_seq INTEGER, start_ns INTEGER NOT NULL, end_ns INTEGER, reason TEXT NOT NULL);
CREATE INDEX idx_readset_gaps_branch ON readset_gaps(branch_id, start_seq);
CREATE TABLE unstored_content (hash TEXT PRIMARY KEY, size INTEGER NOT NULL, reason TEXT NOT NULL);
CREATE INDEX idx_events_branch_seq ON events(branch_id, seq);
UPDATE meta_kv SET value = '3' WHERE key = 'schema_version';";

/// Exact inverse of [`UPGRADE_TO_V3_SQL`]; the content of what v3 added is lost.
const DOWNGRADE_TO_V2_SQL: &str = "\
DROP INDEX idx_events_branch_seq;
DROP TABLE unstored_content;
DROP TABLE readset_gaps;
DROP TABLE readset_lookups;
ALTER TABLE readsets DROP COLUMN first_read_ns;
ALTER TABLE readsets DROP COLUMN sources;
DELETE FROM meta_kv WHERE key IN ('snapshot_barrier', 'large_file_limit');
UPDATE meta_kv SET value = '2' WHERE key = 'schema_version';";

/// Why ReadSet records may be missing for a range of events (`readset_gaps.reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadsetGapReason {
    /// History from before the v3 migration, recorded without read sources.
    BeforeMigration,
    /// A daemon died with records in memory.
    UncleanShutdown,
    FlushFailed,
    /// `meta.db` was rebuilt from a snapshot.
    RebuiltFromSnapshot,
}

impl ReadsetGapReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeMigration => "before_migration",
            Self::UncleanShutdown => "unclean_shutdown",
            Self::FlushFailed => "flush_failed",
            Self::RebuiltFromSnapshot => "rebuilt_from_snapshot",
        }
    }

    pub(super) fn parse(raw: &str) -> Result<Self> {
        [
            Self::BeforeMigration,
            Self::UncleanShutdown,
            Self::FlushFailed,
            Self::RebuiltFromSnapshot,
        ]
        .into_iter()
        .find(|r| r.as_str() == raw)
        .ok_or_else(|| EpochError::Storage(format!("unknown readset gap reason '{raw}'")))
    }
}

/// Reads `schema_version` without changing anything; `None` for a database without one.
fn stored_format(conn: &Connection) -> Result<Option<FormatVersion>> {
    if !table_exists_conn(conn, "meta_kv")? {
        return Ok(None);
    }
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM meta_kv WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    match raw.as_deref() {
        None => Ok(None),
        Some("1" | "2") => Ok(Some(FormatVersion::V2)),
        Some("3") => Ok(Some(FormatVersion::V3)),
        Some(other) if other.parse::<u64>().is_ok_and(|v| v > 3) => Err(newer_version_error(
            &format!("meta.db with schema_version '{other}'"),
        )),
        Some(other) => Err(EpochError::Storage(format!(
            "unsupported meta.db schema_version '{other}'"
        ))),
    }
}

/// An empty `meta.db` next to a v3 log would hide that the old one is lost.
fn refuse_to_recreate_v3_db(state_dir: Option<&Path>) -> Result<()> {
    if fsutil::is_real_dir(&v2_log_path(state_dir.unwrap_or_else(|| Path::new("."))))? {
        return Err(EpochError::Storage(
            "meta.db of a format 3 workspace is missing; mount it or run `epochfs fsck` to rebuild it from the snapshot"
                .into(),
        ));
    }
    Ok(())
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
            params![FormatVersion::V2.as_str()],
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
        self.vacuum_into(&dst_path)?;
        let db = Self::open(&dst_path)?;
        Ok((db, guard))
    }

    /// Writes a compact copy of this database, as of now, to the new file `dst`.
    pub(crate) fn vacuum_into(&self, dst: &Path) -> Result<()> {
        let dst = dst.to_str().ok_or_else(|| {
            EpochError::Storage(format!(
                "non-UTF-8 path for a copy of meta.db: {}",
                dst.display()
            ))
        })?;
        self.conn.execute("VACUUM INTO ?1", params![dst])?;
        Ok(())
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
                refuse_to_recreate_v3_db(parent)?;
                precreate_private_db_file(path, parent)?;
            }
            Err(e) => return Err(EpochError::Io(e)),
        }

        let mut conn = Connection::open(path)?;
        fsutil::set_path_mode(path, DB_FILE_MODE)?;
        // Before any DDL: a database of another version must be refused or used as it is.
        conn.busy_timeout(Duration::from_millis(5000))?;
        let format = stored_format(&conn)?;
        conn.execute_batch(PRAGMAS_SQL)?;
        conn.set_prepared_statement_cache_capacity(STMT_CACHE_CAPACITY);
        if format != Some(FormatVersion::V3) {
            conn.execute_batch(SCHEMA_SQL)?;
            migrate_claims_schema(&conn)?;
            conn.execute(
                "INSERT OR IGNORE INTO meta_kv(key, value) VALUES ('schema_version', ?1)",
                params![FormatVersion::V2.as_str()],
            )?;
            migrate_readsets_v2_schema(&mut conn)?;
        }

        let db_path = Some(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
        Ok(Self {
            conn,
            db_path,
            _snapshot: None,
        })
    }

    /// Opens an existing `meta.db` read-only with a 5s busy timeout so readers never block or mutate WAL/schema.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        ensure_existing_db_file(path)?;
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(Duration::from_millis(5000))?;
        stored_format(&conn)?;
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
            stored_format(&conn)?;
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
        stored_format(&conn)?;
        Ok(Self {
            conn,
            db_path,
            _snapshot: None,
        })
    }

    /// Returns the stored `schema_version` from `meta_kv`.
    pub fn schema_version(&self) -> Result<String> {
        self.get_kv("schema_version")?
            .ok_or_else(|| EpochError::Storage("meta_kv missing schema_version".into()))
    }

    /// Returns the on-disk format of this database.
    pub fn format(&self) -> Result<FormatVersion> {
        stored_format(&self.conn)?
            .ok_or_else(|| EpochError::Storage("meta_kv missing schema_version".into()))
    }

    /// Adds the v3 tables and columns and sets `schema_version` to 3, in one durable transaction.
    ///
    /// This only changes `meta.db`. Migrating a workspace needs the steps in `docs/format-v3.md`.
    pub fn upgrade_schema_to_v3(&mut self, now_ns: i64) -> Result<()> {
        self.upgrade_schema_with(now_ns, |_| Ok(()))
    }

    /// [`Self::upgrade_schema_to_v3`] that also lists the large files that format 2 never stored.
    pub(crate) fn migrate_schema_to_v3(&mut self, now_ns: i64, cas: &CasStore) -> Result<()> {
        self.upgrade_schema_with(now_ns, |tx| record_unstored_from_history(tx, cas))
    }

    fn upgrade_schema_with(
        &mut self,
        now_ns: i64,
        fill: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<()>,
    ) -> Result<()> {
        self.durable_tx(|tx| {
            tx.execute_batch(UPGRADE_TO_V3_SQL)?;
            tx.execute(
                "INSERT INTO readset_gaps (branch_id, start_seq, end_seq, start_ns, end_ns, reason) \
                 SELECT b.branch_id, 0, COALESCE((SELECT MAX(seq) FROM events), 0), 0, ?1, ?2 \
                 FROM (SELECT 'main' AS branch_id UNION SELECT branch_id FROM branches) b",
                params![now_ns, ReadsetGapReason::BeforeMigration.as_str()],
            )?;
            fill(tx)
        })
    }

    /// Reverses [`Self::upgrade_schema_to_v3`] in one durable transaction.
    pub fn downgrade_schema_to_v2(&mut self) -> Result<()> {
        self.durable_tx(|tx| Ok(tx.execute_batch(DOWNGRADE_TO_V2_SQL)?))
    }

    /// Runs `f` in a transaction that is on stable storage when this returns, together with
    /// everything committed before it (`synchronous=NORMAL` alone does not guarantee that).
    pub(crate) fn durable_tx(
        &mut self,
        f: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<()>,
    ) -> Result<()> {
        self.conn.execute_batch("PRAGMA synchronous=FULL;")?;
        let res = (|| {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            f(&tx)?;
            Ok(tx.commit()?)
        })();
        self.conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
        res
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

    /// Physically overwrites freed SQLite pages via `secure_delete = ON`, `VACUUM`, and
    /// `PRAGMA wal_checkpoint(TRUNCATE)` so deleted/scrubbed strings do not linger in `meta.db` or its WAL.
    pub fn secure_vacuum_and_checkpoint(&self) -> Result<()> {
        self.conn
            .execute_batch("PRAGMA secure_delete = ON; VACUUM; PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
    }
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
