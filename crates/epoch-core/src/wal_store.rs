//! SQLite WAL metadata store (`zone_a`, `H-01` & `H-02` compliant).

use std::collections::HashMap;
use std::fs;
use std::os::unix::io::RawFd;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::fault_point;
use crate::traits::{EpochStorageEngine, KnowledgeInvalidator, ReadSetRecorder};
use crate::types::{
    now_ms, BlobHash, CasCompression, CasObjectMeta, ChangedFileChange, EntryKind, EpochError,
    EpochId, EpochKind, EpochRecord, EpochResult, EpochStatus, EpochTreeEntry, KnowledgeArtifact,
    KnowledgeDependency, KnowledgeStatus, MountGen, OpenFileContext, ReadSetEntry,
};
use crate::{SCHEMA_SQL, SCHEMA_VERSION};

/// Persistent SQLite WAL metadata engine managing `.epoch/meta.sqlite`.
#[derive(Debug)]
pub struct WalStore {
    db_path: PathBuf,
    conn: Mutex<Connection>,
    open_handles: Mutex<HashMap<u64, OpenFileContext>>,
}

impl WalStore {
    /// Opens or initializes the SQLite WAL database at `db_path`.
    pub fn open(db_path: impl AsRef<Path>) -> EpochResult<Self> {
        let db_path = db_path.as_ref().to_path_buf();
        if let Some(parent) = db_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let conn = Connection::open(&db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;
        conn.execute_batch(SCHEMA_SQL)?;

        let ts = to_i64(now_ms(), "timestamp")?;
        let schema_ver = SCHEMA_VERSION.to_string();
        conn.execute(
            "INSERT OR IGNORE INTO meta_kv (key, value, updated_at_ms)
             VALUES ('schema_version', ?1, ?2)",
            params![schema_ver, ts],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO meta_kv (key, value, updated_at_ms)
             VALUES ('mount_gen', '1', ?1)",
            params![ts],
        )?;

        Ok(Self {
            db_path,
            conn: Mutex::new(conn),
            open_handles: Mutex::new(HashMap::new()),
        })
    }

    /// Opens or initializes `<workspace_root>/.epoch/meta.sqlite`.
    pub fn open_in_workspace(workspace_root: impl AsRef<Path>) -> EpochResult<Self> {
        Self::open(workspace_root.as_ref().join(".epoch").join("meta.sqlite"))
    }

    /// Returns the filesystem path to `meta.sqlite`.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Runs a read/write closure while holding the store's SQLite connection lock.
    pub fn with_connection<T>(
        &self,
        f: impl FnOnce(&Connection) -> EpochResult<T>,
    ) -> EpochResult<T> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| EpochError::Internal("WalStore connection mutex poisoned".to_owned()))?;
        f(&conn)
    }

    /// Reads a value from `meta_kv`.
    pub fn get_meta_kv(&self, key: &str) -> EpochResult<Option<String>> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT value FROM meta_kv WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
        })
    }

    /// Sets or updates a key in `meta_kv`.
    pub fn set_meta_kv(&self, key: &str, value: &str) -> EpochResult<()> {
        let ts = to_i64(now_ms(), "timestamp")?;
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO meta_kv (key, value, updated_at_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at_ms = excluded.updated_at_ms",
                params![key, value, ts],
            )?;
            Ok(())
        })
    }

    /// Commits a new epoch inside a single `BEGIN IMMEDIATE` WAL transaction,
    /// executing `invalidator.invalidate_in_tx(&tx, epoch_id, changes)` BEFORE `COMMIT` (`H-02`).
    pub fn commit_epoch_with_invalidation(
        &self,
        kind: EpochKind,
        summary: &str,
        principal_id: &str,
        entries: &[EpochTreeEntry],
        changes: &[ChangedFileChange],
        invalidator: &dyn KnowledgeInvalidator,
    ) -> EpochResult<EpochRecord> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| EpochError::Internal("WalStore connection mutex poisoned".to_owned()))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let parent_epoch_id: Option<i64> = tx
            .query_row(
                "SELECT MAX(epoch_id) FROM epochs WHERE status = 'COMMITTED'",
                [],
                |row| row.get(0),
            )
            .optional()?
            .flatten();

        let next_epoch_i64: i64 = tx.query_row(
            "SELECT COALESCE(MAX(epoch_id), 0) + 1 FROM epochs",
            [],
            |r| r.get(0),
        )?;
        let epoch_id = to_u64(next_epoch_i64, "epoch_id")?;
        let ts_ms = now_ms();
        let ts_i64 = to_i64(ts_ms, "timestamp")?;

        tx.execute(
            "INSERT INTO epochs
             (epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                next_epoch_i64,
                parent_epoch_id,
                kind.as_str(),
                EpochStatus::Committed.as_str(),
                summary,
                principal_id,
                ts_i64,
                ts_i64,
            ],
        )?;

        if !entries.is_empty() {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO epoch_tree_entries
                 (epoch_id, rel_path, entry_kind, mode, size, mtime_ns, blob_hash, symlink_target, is_sensitive)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            )?;
            for entry in entries {
                let size_i64 = to_i64(entry.size, "entry.size")?;
                let mode_i64 = i64::from(entry.mode);
                let is_sens = i64::from(entry.is_sensitive);
                stmt.execute(params![
                    next_epoch_i64,
                    entry.rel_path,
                    entry.entry_kind.as_str(),
                    mode_i64,
                    size_i64,
                    entry.mtime_ns,
                    entry.blob_hash.as_ref().map(|h| h.as_str()),
                    entry.symlink_target.as_deref(),
                    is_sens,
                ])?;
            }
        }

        fault_point::check("wal_before_knowledge_invalidate")?;
        invalidator.invalidate_in_tx(&tx, epoch_id, changes)?;
        fault_point::check("wal_before_commit")?;

        tx.commit()?;

        Ok(EpochRecord {
            epoch_id,
            parent_epoch_id: parent_epoch_id
                .map(|id| to_u64(id, "parent_epoch_id"))
                .transpose()?,
            kind,
            status: EpochStatus::Committed,
            summary: summary.to_owned(),
            principal_id: principal_id.to_owned(),
            created_at_ms: ts_ms,
            committed_at_ms: Some(ts_ms),
        })
    }

    /// Inserts or updates a CAS object metadata row in `cas_objects`.
    pub fn upsert_cas_object(&self, meta: &CasObjectMeta) -> EpochResult<()> {
        let raw_size = to_i64(meta.raw_size, "raw_size")?;
        let stored_size = to_i64(meta.stored_size, "stored_size")?;
        let created_at = to_i64(meta.created_at_ms, "created_at_ms")?;
        let ref_count = to_i64(meta.ref_count, "ref_count")?;

        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO cas_objects (blob_hash, raw_size, stored_size, compression, created_at_ms, ref_count)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(blob_hash) DO UPDATE SET ref_count = cas_objects.ref_count + excluded.ref_count",
                params![
                    meta.blob_hash.as_str(),
                    raw_size,
                    stored_size,
                    meta.compression.as_str(),
                    created_at,
                    ref_count,
                ],
            )?;
            Ok(())
        })
    }

    /// Fetches a `CasObjectMeta` row by `blob_hash`.
    pub fn get_cas_object(&self, blob_hash: &BlobHash) -> EpochResult<Option<CasObjectMeta>> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT blob_hash, raw_size, stored_size, compression, created_at_ms, ref_count
                 FROM cas_objects
                 WHERE blob_hash = ?1",
                params![blob_hash.as_str()],
                |row| {
                    let hash: String = row.get(0)?;
                    let raw_size: i64 = row.get(1)?;
                    let stored_size: i64 = row.get(2)?;
                    let comp_str: String = row.get(3)?;
                    let created_at: i64 = row.get(4)?;
                    let ref_count: i64 = row.get(5)?;
                    Ok((hash, raw_size, stored_size, comp_str, created_at, ref_count))
                },
            )
            .optional()?
            .map(
                |(hash, raw_size, stored_size, comp_str, created_at, ref_count)| {
                    Ok(CasObjectMeta {
                        blob_hash: BlobHash::new(hash),
                        raw_size: to_u64(raw_size, "raw_size")?,
                        stored_size: to_u64(stored_size, "stored_size")?,
                        compression: CasCompression::from_str(&comp_str)?,
                        created_at_ms: to_u64(created_at, "created_at_ms")?,
                        ref_count: to_u64(ref_count, "ref_count")?,
                    })
                },
            )
            .transpose()
        })
    }

    /// Lists all `epoch_tree_entries` belonging to `epoch_id`.
    pub fn list_epoch_tree_entries(&self, epoch_id: EpochId) -> EpochResult<Vec<EpochTreeEntry>> {
        let epoch_i64 = to_i64(epoch_id, "epoch_id")?;
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT epoch_id, rel_path, entry_kind, mode, size, mtime_ns, blob_hash, symlink_target, is_sensitive
                 FROM epoch_tree_entries
                 WHERE epoch_id = ?1
                 ORDER BY rel_path ASC",
            )?;
            let mut rows = stmt.query(params![epoch_i64])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let ep: i64 = row.get(0)?;
                let rel_path: String = row.get(1)?;
                let kind_str: String = row.get(2)?;
                let mode_i64: i64 = row.get(3)?;
                let size_i64: i64 = row.get(4)?;
                let mtime_ns: i64 = row.get(5)?;
                let blob_hash: Option<String> = row.get(6)?;
                let symlink_target: Option<String> = row.get(7)?;
                let is_sens: i64 = row.get(8)?;

                out.push(EpochTreeEntry {
                    epoch_id: to_u64(ep, "epoch_id")?,
                    rel_path,
                    entry_kind: EntryKind::from_str(&kind_str)?,
                    mode: u32::try_from(mode_i64)
                        .map_err(|_| EpochError::InvalidArgument("mode out of u32 range".to_owned()))?,
                    size: to_u64(size_i64, "size")?,
                    mtime_ns,
                    blob_hash: blob_hash.map(BlobHash::new),
                    symlink_target,
                    is_sensitive: is_sens != 0,
                });
            }
            Ok(out)
        })
    }

    /// Inserts a `ReadSetEntry` directly into `read_set_entries` (`H-01`), returning its `entry_id`.
    ///
    /// SQLite schema constraints (`CHECK (hash_verified = 0 OR blob_hash IS NOT NULL)`) are
    /// enforced directly by the database engine.
    pub fn insert_read_set_entry(&self, entry: &ReadSetEntry) -> EpochResult<i64> {
        let read_at_epoch = entry
            .read_at_epoch
            .map(|e| to_i64(e, "read_at_epoch"))
            .transpose()?;
        let byte_offset = to_i64(entry.byte_offset, "byte_offset")?;
        let byte_len = to_i64(entry.byte_len, "byte_len")?;
        let recorded_at_ms = to_i64(entry.recorded_at_ms, "recorded_at_ms")?;

        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO read_set_entries
                 (session_id, principal_id, pid, rel_path, read_at_epoch, blob_hash, hash_verified, byte_offset, byte_len, recorded_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    entry.session_id,
                    entry.principal_id,
                    i64::from(entry.pid),
                    entry.rel_path,
                    read_at_epoch,
                    entry.blob_hash.as_ref().map(|h| h.as_str()),
                    i64::from(entry.hash_verified),
                    byte_offset,
                    byte_len,
                    recorded_at_ms,
                ],
            )?;
            Ok(conn.last_insert_rowid())
        })
    }

    /// Queries `read_set_entries` recorded for `session_id`, ordered by `entry_id ASC`.
    pub fn list_read_set_entries_for_session(
        &self,
        session_id: &str,
    ) -> EpochResult<Vec<ReadSetEntry>> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT entry_id, session_id, principal_id, pid, rel_path, read_at_epoch, blob_hash, hash_verified, byte_offset, byte_len, recorded_at_ms
                 FROM read_set_entries
                 WHERE session_id = ?1
                 ORDER BY entry_id ASC",
            )?;
            let mut rows = stmt.query(params![session_id])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let entry_id: i64 = row.get(0)?;
                let session_id: String = row.get(1)?;
                let principal_id: String = row.get(2)?;
                let pid_i64: i64 = row.get(3)?;
                let rel_path: String = row.get(4)?;
                let read_at_epoch: Option<i64> = row.get(5)?;
                let blob_hash: Option<String> = row.get(6)?;
                let hash_verified: i64 = row.get(7)?;
                let byte_offset: i64 = row.get(8)?;
                let byte_len: i64 = row.get(9)?;
                let recorded_at_ms: i64 = row.get(10)?;

                entries.push(ReadSetEntry {
                    entry_id: Some(entry_id),
                    session_id,
                    principal_id,
                    pid: u32::try_from(pid_i64)
                        .map_err(|_| EpochError::InvalidArgument("pid out of u32 range".to_owned()))?,
                    rel_path,
                    read_at_epoch: read_at_epoch.map(|e| to_u64(e, "read_at_epoch")).transpose()?,
                    blob_hash: blob_hash.map(BlobHash::new),
                    hash_verified: hash_verified != 0,
                    byte_offset: to_u64(byte_offset, "byte_offset")?,
                    byte_len: to_u64(byte_len, "byte_len")?,
                    recorded_at_ms: to_u64(recorded_at_ms, "recorded_at_ms")?,
                });
            }
            Ok(entries)
        })
    }

    /// Inserts a `KnowledgeArtifact` row into `knowledge_artifacts`.
    pub fn insert_knowledge_artifact(&self, artifact: &KnowledgeArtifact) -> EpochResult<()> {
        let created_epoch = to_i64(artifact.created_at_epoch, "created_at_epoch")?;
        let invalidated_epoch = artifact
            .invalidated_at_epoch
            .map(|e| to_i64(e, "invalidated_at_epoch"))
            .transpose()?;
        let created_ms = to_i64(artifact.created_at_ms, "created_at_ms")?;
        let updated_ms = to_i64(artifact.updated_at_ms, "updated_at_ms")?;

        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO knowledge_artifacts
                 (artifact_id, title, status, created_at_epoch, invalidated_at_epoch, invalidated_reason, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    artifact.artifact_id,
                    artifact.title,
                    artifact.status.as_str(),
                    created_epoch,
                    invalidated_epoch,
                    artifact.invalidated_reason.as_deref(),
                    created_ms,
                    updated_ms,
                ],
            )?;
            Ok(())
        })
    }

    /// Fetches a `KnowledgeArtifact` row by `artifact_id`.
    pub fn get_knowledge_artifact(
        &self,
        artifact_id: &str,
    ) -> EpochResult<Option<KnowledgeArtifact>> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT artifact_id, title, status, created_at_epoch, invalidated_at_epoch, invalidated_reason, created_at_ms, updated_at_ms
                 FROM knowledge_artifacts
                 WHERE artifact_id = ?1",
                params![artifact_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                    ))
                },
            )
            .optional()?
            .map(
                |(
                    artifact_id,
                    title,
                    status_str,
                    created_epoch,
                    invalidated_epoch,
                    invalidated_reason,
                    created_ms,
                    updated_ms,
                )| {
                    Ok(KnowledgeArtifact {
                        artifact_id,
                        title,
                        status: KnowledgeStatus::from_str(&status_str)?,
                        created_at_epoch: to_u64(created_epoch, "created_at_epoch")?,
                        invalidated_at_epoch: invalidated_epoch
                            .map(|e| to_u64(e, "invalidated_at_epoch"))
                            .transpose()?,
                        invalidated_reason,
                        created_at_ms: to_u64(created_ms, "created_at_ms")?,
                        updated_at_ms: to_u64(updated_ms, "updated_at_ms")?,
                    })
                },
            )
            .transpose()
        })
    }

    /// Inserts or replaces a dependency link in `knowledge_dependencies`.
    pub fn add_knowledge_dependency(&self, dep: &KnowledgeDependency) -> EpochResult<()> {
        let bound_epoch = to_i64(dep.bound_epoch_id, "bound_epoch_id")?;
        self.with_connection(|conn| {
            conn.execute(
                "INSERT OR REPLACE INTO knowledge_dependencies
                 (artifact_id, rel_path, bound_epoch_id, bound_blob_hash)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    dep.artifact_id,
                    dep.rel_path,
                    bound_epoch,
                    dep.bound_blob_hash.as_str(),
                ],
            )?;
            Ok(())
        })
    }

    /// Lists all `KnowledgeDependency` records bound to `artifact_id`.
    pub fn list_knowledge_dependencies(
        &self,
        artifact_id: &str,
    ) -> EpochResult<Vec<KnowledgeDependency>> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT artifact_id, rel_path, bound_epoch_id, bound_blob_hash
                 FROM knowledge_dependencies
                 WHERE artifact_id = ?1
                 ORDER BY rel_path ASC",
            )?;
            let mut rows = stmt.query(params![artifact_id])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let artifact_id: String = row.get(0)?;
                let rel_path: String = row.get(1)?;
                let bound_epoch_id: i64 = row.get(2)?;
                let bound_blob_hash: String = row.get(3)?;
                out.push(KnowledgeDependency {
                    artifact_id,
                    rel_path,
                    bound_epoch_id: to_u64(bound_epoch_id, "bound_epoch_id")?,
                    bound_blob_hash: BlobHash::new(bound_blob_hash),
                });
            }
            Ok(out)
        })
    }

    /// Resolves the committed `EpochId` if the latest committed epoch (`HEAD`) contains
    /// `(rel_path, FILE, blob_hash == expected_hash)` (`H-01`).
    ///
    /// Returns `Ok(None)` when no epoch has been committed yet or when `rel_path`'s verified
    /// whole-file hash differs from the latest committed epoch (Dirty-Burst Window — never
    /// pins newly written unsealed bytes to a stale `EpochId`).
    pub fn resolve_committed_epoch_for_blob(
        &self,
        rel_path: &str,
        expected_hash: &BlobHash,
    ) -> EpochResult<Option<EpochId>> {
        self.with_connection(|conn| {
            let head_epoch_i64: Option<i64> = conn
                .query_row(
                    "SELECT MAX(epoch_id) FROM epochs WHERE status = 'COMMITTED'",
                    [],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();

            let Some(epoch_i64) = head_epoch_i64 else {
                return Ok(None);
            };

            let recorded_hash: Option<String> = conn
                .query_row(
                    "SELECT blob_hash
                     FROM epoch_tree_entries
                     WHERE epoch_id = ?1
                       AND rel_path = ?2
                       AND entry_kind = 'FILE'",
                    params![epoch_i64, rel_path],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten();

            if recorded_hash.as_deref() == Some(expected_hash.as_str()) {
                Ok(Some(to_u64(epoch_i64, "epoch_id")?))
            } else {
                Ok(None)
            }
        })
    }
}

impl EpochStorageEngine for WalStore {
    fn current_mount_gen(&self) -> EpochResult<MountGen> {
        match self.get_meta_kv("mount_gen")? {
            Some(v) => v.parse::<MountGen>().map_err(|_| {
                EpochError::Internal(format!("invalid persisted mount_gen value '{v}'"))
            }),
            None => Ok(1),
        }
    }

    fn bump_mount_gen(&self) -> EpochResult<MountGen> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| EpochError::Internal("WalStore connection mutex poisoned".to_owned()))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current_str: Option<String> = tx
            .query_row(
                "SELECT value FROM meta_kv WHERE key = 'mount_gen'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let current = match current_str {
            Some(v) => v.parse::<MountGen>().map_err(|_| {
                EpochError::Internal(format!("invalid persisted mount_gen value '{v}'"))
            })?,
            None => 1,
        };
        let next = current.saturating_add(1);
        let ts = to_i64(now_ms(), "timestamp")?;
        tx.execute(
            "INSERT INTO meta_kv (key, value, updated_at_ms)
             VALUES ('mount_gen', ?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at_ms = excluded.updated_at_ms",
            params![next.to_string(), ts],
        )?;
        tx.commit()?;
        Ok(next)
    }

    fn head_epoch(&self) -> EpochResult<Option<EpochRecord>> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms
                 FROM epochs
                 WHERE status = 'COMMITTED'
                 ORDER BY epoch_id DESC
                 LIMIT 1",
                [],
                parse_epoch_row,
            )
            .optional()?
            .transpose()
        })
    }

    fn get_epoch(&self, epoch_id: EpochId) -> EpochResult<Option<EpochRecord>> {
        let epoch_i64 = to_i64(epoch_id, "epoch_id")?;
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms
                 FROM epochs
                 WHERE epoch_id = ?1",
                params![epoch_i64],
                parse_epoch_row,
            )
            .optional()?
            .transpose()
        })
    }

    fn list_epochs(&self, limit: usize) -> EpochResult<Vec<EpochRecord>> {
        let limit_i64 = i64::try_from(limit)
            .map_err(|_| EpochError::InvalidArgument("limit exceeds i64 range".to_owned()))?;
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms
                 FROM epochs
                 ORDER BY epoch_id DESC
                 LIMIT ?1",
            )?;
            let mut rows = stmt.query(params![limit_i64])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(parse_epoch_row(row)??);
            }
            Ok(out)
        })
    }

    fn commit_epoch(
        &self,
        kind: EpochKind,
        summary: &str,
        principal_id: &str,
        entries: &[EpochTreeEntry],
        changes: &[ChangedFileChange],
        invalidator: &dyn KnowledgeInvalidator,
    ) -> EpochResult<EpochRecord> {
        self.commit_epoch_with_invalidation(
            kind,
            summary,
            principal_id,
            entries,
            changes,
            invalidator,
        )
    }
}

impl ReadSetRecorder for WalStore {
    fn register_open(&self, ctx: &OpenFileContext) -> EpochResult<()> {
        let mut handles = self
            .open_handles
            .lock()
            .map_err(|_| EpochError::Internal("open_handles mutex poisoned".to_owned()))?;
        handles.insert(ctx.fh, ctx.clone());
        Ok(())
    }

    fn record_read(&self, entry: &ReadSetEntry) -> EpochResult<()> {
        entry.validate_h01()?;
        self.insert_read_set_entry(entry)?;
        Ok(())
    }

    fn close_handle(&self, fh: u64) -> EpochResult<()> {
        let mut handles = self
            .open_handles
            .lock()
            .map_err(|_| EpochError::Internal("open_handles mutex poisoned".to_owned()))?;
        handles.remove(&fh);
        Ok(())
    }

    fn list_session_reads(&self, session_id: &str) -> EpochResult<Vec<ReadSetEntry>> {
        self.list_read_set_entries_for_session(session_id)
    }
}

pub(crate) fn parse_epoch_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<EpochResult<EpochRecord>> {
    let epoch_id: i64 = row.get(0)?;
    let parent_epoch_id: Option<i64> = row.get(1)?;
    let kind_str: String = row.get(2)?;
    let status_str: String = row.get(3)?;
    let summary: String = row.get(4)?;
    let principal_id: String = row.get(5)?;
    let created_at_ms: i64 = row.get(6)?;
    let committed_at_ms: Option<i64> = row.get(7)?;

    Ok((|| -> EpochResult<EpochRecord> {
        Ok(EpochRecord {
            epoch_id: to_u64(epoch_id, "epoch_id")?,
            parent_epoch_id: parent_epoch_id
                .map(|id| to_u64(id, "parent_epoch_id"))
                .transpose()?,
            kind: EpochKind::from_str(&kind_str)?,
            status: EpochStatus::from_str(&status_str)?,
            summary,
            principal_id,
            created_at_ms: to_u64(created_at_ms, "created_at_ms")?,
            committed_at_ms: committed_at_ms
                .map(|t| to_u64(t, "committed_at_ms"))
                .transpose()?,
        })
    })())
}

fn to_i64(val: u64, field: &str) -> EpochResult<i64> {
    i64::try_from(val)
        .map_err(|_| EpochError::InvalidArgument(format!("{field} exceeds i64 range")))
}

fn to_u64(val: i64, field: &str) -> EpochResult<u64> {
    u64::try_from(val)
        .map_err(|_| EpochError::InvalidArgument(format!("{field} cannot be negative")))
}

/// Alias preserved for compatibility with M1 compile stubs.
pub type SqliteWalStore = WalStore;

/// Flushes file or directory metadata/data to stable storage via `libc::fsync`.
pub fn fsync_raw_fd(fd: RawFd) -> EpochResult<()> {
    // SAFETY: `fd` is a valid open descriptor provided by the caller.
    let rc = unsafe { libc::fsync(fd) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::fault_point::ScopedFaultPoint;
    use crate::traits::{NoopKnowledgeInvalidator, SqlKnowledgeInvalidator};

    #[test]
    fn wal_store_initializes_wal_synchronous_full_and_schema_version() {
        let dir = tempdir().expect("create tempdir");
        let store = WalStore::open_in_workspace(dir.path()).expect("open WalStore");

        let (mode, sync_level): (String, i64) = store
            .with_connection(|conn| {
                let mode: String = conn.query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
                let sync_level: i64 = conn.query_row("PRAGMA synchronous;", [], |r| r.get(0))?;
                Ok((mode, sync_level))
            })
            .expect("query pragmas");

        assert_eq!(mode.to_ascii_lowercase(), "wal");
        assert_eq!(sync_level, 2, "synchronous = FULL corresponds to level 2");
        assert_eq!(
            store.get_meta_kv("schema_version").unwrap().as_deref(),
            Some("1")
        );
        assert_eq!(store.current_mount_gen().unwrap(), 1);
        assert_eq!(store.bump_mount_gen().unwrap(), 2);
        assert_eq!(store.current_mount_gen().unwrap(), 2);
    }

    #[test]
    fn h01_read_set_entries_dirty_burst_and_check_constraint() {
        let dir = tempdir().expect("create tempdir");
        let store = WalStore::open_in_workspace(dir.path()).expect("open WalStore");

        // 1. Dirty-burst window: read_at_epoch = None with hash_verified = true + blob_hash succeeds.
        let dirty_burst = ReadSetEntry {
            entry_id: None,
            session_id: "sess-1".into(),
            principal_id: "agent:a:sess-1".into(),
            pid: 1001,
            rel_path: "src/lib.rs".into(),
            read_at_epoch: None,
            blob_hash: Some(BlobHash::new("a".repeat(64))),
            hash_verified: true,
            byte_offset: 0,
            byte_len: 128,
            recorded_at_ms: 1000,
        };
        store
            .insert_read_set_entry(&dirty_burst)
            .expect("dirty-burst read with NULL read_at_epoch must succeed");

        // 2. Unverified window: hash_verified = false + blob_hash = None succeeds.
        let unverified = ReadSetEntry {
            entry_id: None,
            session_id: "sess-1".into(),
            principal_id: "agent:a:sess-1".into(),
            pid: 1001,
            rel_path: "src/lib.rs".into(),
            read_at_epoch: None,
            blob_hash: None,
            hash_verified: false,
            byte_offset: 128,
            byte_len: 64,
            recorded_at_ms: 1001,
        };
        store
            .insert_read_set_entry(&unverified)
            .expect("unverified read with NULL blob_hash must succeed");

        // 3. Invalid: hash_verified = true + blob_hash = None must be rejected by SQLite CHECK constraint.
        let invalid = ReadSetEntry {
            entry_id: None,
            session_id: "sess-1".into(),
            principal_id: "agent:a:sess-1".into(),
            pid: 1001,
            rel_path: "src/lib.rs".into(),
            read_at_epoch: None,
            blob_hash: None,
            hash_verified: true,
            byte_offset: 0,
            byte_len: 64,
            recorded_at_ms: 1002,
        };
        let err = store
            .insert_read_set_entry(&invalid)
            .expect_err("hash_verified=true with blob_hash=None must violate SQLite CHECK");
        assert!(matches!(err, EpochError::Sqlite(_)));

        let entries = store.list_read_set_entries_for_session("sess-1").unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].read_at_epoch, None);
        assert!(entries[0].hash_verified);
        assert!(!entries[1].hash_verified);
        assert_eq!(entries[1].blob_hash, None);
    }

    #[test]
    fn h02_counterexample_n2_fault_before_commit_rolls_back_knowledge_invalidation() {
        let _clear = ScopedFaultPoint::clear();
        let dir = tempdir().expect("create tempdir");
        let store = WalStore::open_in_workspace(dir.path()).expect("open WalStore");

        let hash_v1 = BlobHash::new("1".repeat(64));
        let hash_v2 = BlobHash::new("2".repeat(64));

        // Commit initial Epoch 1 cleanly.
        let e1 = store
            .commit_epoch(
                EpochKind::ManualCheckpoint,
                "initial",
                "user:dev",
                &[],
                &[],
                &NoopKnowledgeInvalidator,
            )
            .expect("commit E1");
        assert_eq!(e1.epoch_id, 1);

        // Register a VALID knowledge artifact bound to src/main.rs @ hash_v1.
        store
            .insert_knowledge_artifact(&KnowledgeArtifact {
                artifact_id: "ka-n2".into(),
                title: "Architecture Summary".into(),
                status: KnowledgeStatus::Valid,
                created_at_epoch: e1.epoch_id,
                invalidated_at_epoch: None,
                invalidated_reason: None,
                created_at_ms: 100,
                updated_at_ms: 100,
            })
            .unwrap();
        store
            .add_knowledge_dependency(&KnowledgeDependency {
                artifact_id: "ka-n2".into(),
                rel_path: "src/main.rs".into(),
                bound_epoch_id: e1.epoch_id,
                bound_blob_hash: hash_v1.clone(),
            })
            .unwrap();

        let change = vec![ChangedFileChange {
            rel_path: "src/main.rs".into(),
            old_blob_hash: Some(hash_v1),
            new_blob_hash: Some(hash_v2),
            entry_kind: EntryKind::File,
            is_sensitive: false,
        }];

        // Counterexample N2: inject wal_before_commit AFTER invalidate_in_tx ran VALID -> STALE.
        {
            let _fault = ScopedFaultPoint::set("wal_before_commit");
            let err = store
                .commit_epoch_with_invalidation(
                    EpochKind::MicroBurst,
                    "concurrent write",
                    "agent:a",
                    &[],
                    &change,
                    &SqlKnowledgeInvalidator,
                )
                .expect_err("wal_before_commit fault must abort tx");
            assert!(matches!(
                err,
                EpochError::FaultInjected(ref p) if p == "wal_before_commit"
            ));
        }

        // Rollback must leave artifact VALID and head_epoch still at E1!
        let ka_after_rollback = store.get_knowledge_artifact("ka-n2").unwrap().unwrap();
        assert_eq!(ka_after_rollback.status, KnowledgeStatus::Valid);
        assert_eq!(ka_after_rollback.invalidated_at_epoch, None);
        assert_eq!(store.head_epoch().unwrap().unwrap().epoch_id, 1);

        // Now commit without fault: E2 commits and artifact transitions atomically to STALE.
        let e2 = store
            .commit_epoch_with_invalidation(
                EpochKind::MicroBurst,
                "committed edit",
                "agent:a",
                &[],
                &change,
                &SqlKnowledgeInvalidator,
            )
            .expect("commit E2 without fault");
        assert_eq!(e2.epoch_id, 2);

        let ka_after_commit = store.get_knowledge_artifact("ka-n2").unwrap().unwrap();
        assert_eq!(ka_after_commit.status, KnowledgeStatus::Stale);
        assert_eq!(ka_after_commit.invalidated_at_epoch, Some(2));
    }
}
