use std::collections::BTreeSet;
use std::path::Path;

use rusqlite::{params, Transaction};

use crate::types::{
    now_ms, BlobHash, CasObjectMeta, ChangedFileChange, EpochError, EpochId, EpochKind,
    EpochRecord, EpochResult, EpochTreeEntry, MountGen, OpenFileContext, ReadSetEntry,
    SensitiveVerdict,
};

/// Content-addressed object storage contract (`H-03` compliant).
pub trait CasStore: Send + Sync {
    /// Stores raw bytes for `rel_path` in CAS after verifying sensitive file rules (`H-03`).
    fn put_bytes(&self, rel_path: &Path, data: &[u8]) -> EpochResult<CasObjectMeta>;

    /// Streams a file from `src_path` into CAS after verifying sensitive file rules (`H-03`).
    fn put_file(&self, rel_path: &Path, src_path: &Path) -> EpochResult<CasObjectMeta>;

    /// Reads and decompresses a stored object by `blob_hash`.
    fn get_bytes(&self, blob_hash: &BlobHash) -> EpochResult<Vec<u8>>;

    /// Checks whether the physical CAS object exists for `blob_hash`.
    fn exists(&self, blob_hash: &BlobHash) -> EpochResult<bool>;

    /// Verifies object existence and BLAKE3 integrity.
    fn verify_blob(&self, blob_hash: &BlobHash) -> EpochResult<bool>;
}

/// Persistent SQLite WAL metadata and epoch transaction boundary (`H-02` compliant).
pub trait EpochStorageEngine: Send + Sync {
    /// Returns the persisted workspace mount generation (`mount_gen`).
    fn current_mount_gen(&self) -> EpochResult<MountGen>;

    /// Atomically increments `mount_gen` and returns the new generation.
    fn bump_mount_gen(&self) -> EpochResult<MountGen>;

    /// Returns the latest committed epoch, if any.
    fn head_epoch(&self) -> EpochResult<Option<EpochRecord>>;

    /// Fetches a single epoch by ID.
    fn get_epoch(&self, epoch_id: EpochId) -> EpochResult<Option<EpochRecord>>;

    /// Lists epochs in descending order, capped at `limit`.
    fn list_epochs(&self, limit: usize) -> EpochResult<Vec<EpochRecord>>;

    /// Commits a new epoch inside a single SQLite WAL `BEGIN IMMEDIATE` transaction,
    /// invoking `invalidator.invalidate_in_tx(&tx, epoch_id, changes)` BEFORE `COMMIT` (`H-02`).
    fn commit_epoch(
        &self,
        kind: EpochKind,
        summary: &str,
        principal_id: &str,
        entries: &[EpochTreeEntry],
        changes: &[ChangedFileChange],
        invalidator: &dyn KnowledgeInvalidator,
    ) -> EpochResult<EpochRecord>;
}

/// Read-dependency tracker enforcing `H-01` (`open` registers context only; `read` records bytes).
pub trait ReadSetRecorder: Send + Sync {
    /// Registers an open file handle context without freezing `blob_hash` (`H-01`).
    fn register_open(&self, ctx: &OpenFileContext) -> EpochResult<()>;

    /// Records a read event once bytes are actually returned to the caller (`H-01`).
    fn record_read(&self, entry: &ReadSetEntry) -> EpochResult<()>;

    /// Releases per-handle open tracking state.
    fn close_handle(&self, fh: u64) -> EpochResult<()>;

    /// Lists recorded read entries for a session.
    fn list_session_reads(&self, session_id: &str) -> EpochResult<Vec<ReadSetEntry>>;

    /// Enforces `H-01` admission rules before binding a read entry to a `KnowledgeArtifact`.
    fn validate_for_knowledge_binding(&self, entry: &ReadSetEntry) -> EpochResult<()> {
        entry.can_bind_knowledge()
    }
}

/// Reverse-dependency invalidator executed synchronously inside the epoch SQLite transaction (`H-02`).
pub trait KnowledgeInvalidator: Send + Sync {
    /// Propagates `VALID -> STALE` transitions inside `tx` prior to `COMMIT`.
    /// Returns the number of artifacts transitioned from `VALID` to `STALE`.
    fn invalidate_in_tx(
        &self,
        tx: &Transaction<'_>,
        epoch_id: EpochId,
        changes: &[ChangedFileChange],
    ) -> EpochResult<usize>;
}

/// Sensitive credential detector enforcing `H-03` across CAS, `restore`, and `fork`.
pub trait SensitiveFilterEngine: Send + Sync {
    /// Inspects a workspace-relative path and optional header sample bytes.
    fn inspect(&self, rel_path: &Path, header_sample: Option<&[u8]>) -> SensitiveVerdict;
}

/// M1 no-op `ReadSetRecorder` that still validates `H-01` invariants on input entries.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopReadSetRecorder;

impl ReadSetRecorder for NoopReadSetRecorder {
    fn register_open(&self, _ctx: &OpenFileContext) -> EpochResult<()> {
        Ok(())
    }

    fn record_read(&self, entry: &ReadSetEntry) -> EpochResult<()> {
        entry.validate_h01()
    }

    fn close_handle(&self, _fh: u64) -> EpochResult<()> {
        Ok(())
    }

    fn list_session_reads(&self, _session_id: &str) -> EpochResult<Vec<ReadSetEntry>> {
        Ok(Vec::new())
    }
}

/// M1 no-op `KnowledgeInvalidator` for tests or workflows with knowledge tracking disabled.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopKnowledgeInvalidator;

impl KnowledgeInvalidator for NoopKnowledgeInvalidator {
    fn invalidate_in_tx(
        &self,
        _tx: &Transaction<'_>,
        _epoch_id: EpochId,
        _changes: &[ChangedFileChange],
    ) -> EpochResult<usize> {
        Ok(0)
    }
}

/// Production SQLite `KnowledgeInvalidator` executing synchronous `VALID -> STALE` updates
/// inside the caller's WAL `Transaction` before `COMMIT` (`H-02`).
#[derive(Debug, Default, Clone, Copy)]
pub struct SqlKnowledgeInvalidator;

impl KnowledgeInvalidator for SqlKnowledgeInvalidator {
    fn invalidate_in_tx(
        &self,
        tx: &Transaction<'_>,
        epoch_id: EpochId,
        changes: &[ChangedFileChange],
    ) -> EpochResult<usize> {
        let mut invalidated_ids = BTreeSet::new();
        let mut reasons_by_id: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();

        for chg in changes {
            if !chg.content_changed() {
                continue;
            }
            let new_hash = chg.new_blob_hash.as_ref().map(|h| h.as_str());
            let mut stmt = tx.prepare_cached(
                "SELECT kd.artifact_id
                 FROM knowledge_dependencies kd
                 JOIN knowledge_artifacts ka ON kd.artifact_id = ka.artifact_id
                 WHERE kd.rel_path = ?1
                   AND ka.status = 'VALID'
                   AND (?2 IS NULL OR kd.bound_blob_hash != ?2)",
            )?;
            let rows = stmt.query_map(params![chg.rel_path, new_hash], |row| {
                row.get::<_, String>(0)
            })?;
            for row in rows {
                let artifact_id = row?;
                invalidated_ids.insert(artifact_id.clone());
                reasons_by_id
                    .entry(artifact_id)
                    .or_default()
                    .push(chg.rel_path.clone());
            }
        }

        if invalidated_ids.is_empty() {
            return Ok(0);
        }

        let ts_ms = i64::try_from(now_ms())
            .map_err(|_| EpochError::Internal("timestamp overflow".to_owned()))?;
        let epoch_i64 = i64::try_from(epoch_id)
            .map_err(|_| EpochError::InvalidArgument("epoch_id exceeds i64 range".to_owned()))?;

        let mut updated_count = 0usize;
        let mut update_stmt = tx.prepare_cached(
            "UPDATE knowledge_artifacts
             SET status = 'STALE',
                 invalidated_at_epoch = ?1,
                 invalidated_reason = ?2,
                 updated_at_ms = ?3
             WHERE artifact_id = ?4 AND status = 'VALID'",
        )?;

        for artifact_id in invalidated_ids {
            let paths = reasons_by_id
                .get(&artifact_id)
                .map(|p| p.join(", "))
                .unwrap_or_default();
            let reason = format!("epoch E#{epoch_id} modified dependent path(s): {paths}");
            let changed = update_stmt.execute(params![epoch_i64, reason, ts_ms, artifact_id])?;
            updated_count += changed;
        }

        Ok(updated_count)
    }
}

/// Default M1 `SensitiveFilterEngine` enforcing `H-03` filename and PEM private key header checks.
#[derive(Debug, Default, Clone, Copy)]
pub struct BasicPathSensitiveFilter;

impl BasicPathSensitiveFilter {
    const ALLOWED_ENV_TEMPLATES: &'static [&'static str] =
        &[".env.example", ".env.sample", ".env.template"];
    const HEADER_SCAN_LIMIT: usize = 4096;
}

impl SensitiveFilterEngine for BasicPathSensitiveFilter {
    fn inspect(&self, rel_path: &Path, header_sample: Option<&[u8]>) -> SensitiveVerdict {
        let file_name = rel_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let lower_name = file_name.to_ascii_lowercase();

        if lower_name == ".env"
            || (lower_name.starts_with(".env.")
                && !Self::ALLOWED_ENV_TEMPLATES.contains(&lower_name.as_str()))
        {
            return SensitiveVerdict::Sensitive {
                rule_id: "SENSITIVE_ENV_FILE".to_owned(),
                reason: format!("environment secret file '{file_name}'"),
            };
        }

        if lower_name.ends_with(".pem") || lower_name.ends_with(".key") {
            return SensitiveVerdict::Sensitive {
                rule_id: "SENSITIVE_KEY_EXT".to_owned(),
                reason: format!("private key or certificate extension '{file_name}'"),
            };
        }

        if lower_name == "id_rsa"
            || lower_name.starts_with("id_rsa.")
            || lower_name == "id_ed25519"
            || lower_name.starts_with("id_ed25519.")
        {
            return SensitiveVerdict::Sensitive {
                rule_id: "SENSITIVE_SSH_KEY".to_owned(),
                reason: format!("SSH private key filename '{file_name}'"),
            };
        }

        if let Some(sample) = header_sample {
            let prefix = &sample[..sample.len().min(Self::HEADER_SCAN_LIMIT)];
            let text = String::from_utf8_lossy(prefix);
            if text.contains("-----BEGIN ") && text.contains("PRIVATE KEY") {
                return SensitiveVerdict::Sensitive {
                    rule_id: "SENSITIVE_PEM_HEADER".to_owned(),
                    reason: "detected PEM private key header ('-----BEGIN ... PRIVATE KEY')"
                        .to_owned(),
                };
            }
        }

        SensitiveVerdict::Clean
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SCHEMA_SQL;
    use rusqlite::Connection;

    fn open_test_db() -> Connection {
        let conn = Connection::open_in_memory().expect("open in-memory sqlite");
        conn.execute_batch("PRAGMA foreign_keys = ON;")
            .expect("enable foreign keys");
        conn.execute_batch(SCHEMA_SQL).expect("apply schema.sql");
        conn
    }

    #[test]
    fn schema_sql_is_idempotent_and_enforces_h01() {
        let conn = open_test_db();
        conn.execute_batch(SCHEMA_SQL)
            .expect("re-applying schema.sql must succeed");

        // Verified read without blob_hash must fail CHECK (hash_verified = 0 OR blob_hash IS NOT NULL).
        let res = conn.execute(
            "INSERT INTO read_set_entries
             (session_id, principal_id, pid, rel_path, read_at_epoch, blob_hash, hash_verified, byte_offset, byte_len, recorded_at_ms)
             VALUES ('s1', 'agent:a:s1', 100, 'src/lib.rs', NULL, NULL, 1, 0, 10, 1000)",
            [],
        );
        assert!(
            res.is_err(),
            "H-01 check constraint should reject hash_verified=1 with NULL blob_hash"
        );

        // Dirty-Burst Window: read_at_epoch NULL + hash_verified = 1 + valid blob_hash succeeds.
        conn.execute(
            "INSERT INTO read_set_entries
             (session_id, principal_id, pid, rel_path, read_at_epoch, blob_hash, hash_verified, byte_offset, byte_len, recorded_at_ms)
             VALUES ('s1', 'agent:a:s1', 100, 'src/lib.rs', NULL, 'abc', 1, 0, 10, 1000)",
            [],
        )
        .expect("dirty-burst read entry should insert");

        // Unverified read: hash_verified = 0 + NULL blob_hash succeeds at SQLite level.
        conn.execute(
            "INSERT INTO read_set_entries
             (session_id, principal_id, pid, rel_path, read_at_epoch, blob_hash, hash_verified, byte_offset, byte_len, recorded_at_ms)
             VALUES ('s1', 'agent:a:s1', 100, 'src/lib.rs', NULL, NULL, 0, 0, 10, 1001)",
            [],
        )
        .expect("unverified read entry should insert");
    }

    #[test]
    fn h01_rust_binding_guards_reject_unverified_and_unsealed_reads() {
        let unverified = ReadSetEntry {
            entry_id: None,
            session_id: "s1".into(),
            principal_id: "agent:a:s1".into(),
            pid: 42,
            rel_path: "src/lib.rs".into(),
            read_at_epoch: None,
            blob_hash: None,
            hash_verified: false,
            byte_offset: 0,
            byte_len: 12,
            recorded_at_ms: 100,
        };
        assert!(matches!(
            unverified.can_bind_knowledge(),
            Err(EpochError::UnverifiedReadBindingRejected)
        ));

        let unsealed = ReadSetEntry {
            entry_id: None,
            session_id: "s1".into(),
            principal_id: "agent:a:s1".into(),
            pid: 42,
            rel_path: "src/lib.rs".into(),
            read_at_epoch: None,
            blob_hash: Some(BlobHash::new("deadbeef")),
            hash_verified: true,
            byte_offset: 0,
            byte_len: 12,
            recorded_at_ms: 100,
        };
        assert!(matches!(
            unsealed.can_bind_knowledge(),
            Err(EpochError::DirtyBurstUnsealedBindingRejected)
        ));
    }

    #[test]
    fn h02_sql_invalidator_respects_commit_and_rollback_and_content_guard() {
        let mut conn = open_test_db();
        conn.execute(
            "INSERT INTO epochs (epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms)
             VALUES (1, NULL, 'MANUAL_CHECKPOINT', 'COMMITTED', 'init', 'user:dev', 100, 100)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO knowledge_artifacts (artifact_id, title, status, created_at_epoch, invalidated_at_epoch, invalidated_reason, created_at_ms, updated_at_ms)
             VALUES ('ka-1', 'Summary', 'VALID', 1, NULL, NULL, 100, 100)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO knowledge_dependencies (artifact_id, rel_path, bound_epoch_id, bound_blob_hash)
             VALUES ('ka-1', 'src/main.rs', 1, 'h1')",
            [],
        )
        .unwrap();

        let invalidator = SqlKnowledgeInvalidator;

        // 1. Identical hash rewrite must NOT invalidate.
        {
            let tx = conn.transaction().unwrap();
            let count = invalidator
                .invalidate_in_tx(
                    &tx,
                    2,
                    &[ChangedFileChange {
                        rel_path: "src/main.rs".into(),
                        old_blob_hash: Some(BlobHash::new("h1")),
                        new_blob_hash: Some(BlobHash::new("h1")),
                        entry_kind: crate::types::EntryKind::File,
                        is_sensitive: false,
                    }],
                )
                .unwrap();
            assert_eq!(count, 0);
            tx.commit().unwrap();
        }

        // 2. Rollback inside tx leaves artifact VALID (N2 counterexample invariant).
        {
            let tx = conn.transaction().unwrap();
            tx.execute(
                "INSERT INTO epochs (epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms)
                 VALUES (2, 1, 'MICRO_BURST', 'COMMITTED', 'edit', 'agent:a', 200, 200)",
                [],
            )
            .unwrap();
            let count = invalidator
                .invalidate_in_tx(
                    &tx,
                    2,
                    &[ChangedFileChange {
                        rel_path: "src/main.rs".into(),
                        old_blob_hash: Some(BlobHash::new("h1")),
                        new_blob_hash: Some(BlobHash::new("h2")),
                        entry_kind: crate::types::EntryKind::File,
                        is_sensitive: false,
                    }],
                )
                .unwrap();
            assert_eq!(count, 1);
            tx.rollback().unwrap();
        }
        let status_after_rollback: String = conn
            .query_row(
                "SELECT status FROM knowledge_artifacts WHERE artifact_id = 'ka-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(status_after_rollback, "VALID");

        // 3. Committed epoch transitions artifact to STALE atomically.
        {
            let tx = conn.transaction().unwrap();
            tx.execute(
                "INSERT INTO epochs (epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms)
                 VALUES (2, 1, 'MICRO_BURST', 'COMMITTED', 'edit', 'agent:a', 200, 200)",
                [],
            )
            .unwrap();
            let count = invalidator
                .invalidate_in_tx(
                    &tx,
                    2,
                    &[ChangedFileChange {
                        rel_path: "src/main.rs".into(),
                        old_blob_hash: Some(BlobHash::new("h1")),
                        new_blob_hash: Some(BlobHash::new("h2")),
                        entry_kind: crate::types::EntryKind::File,
                        is_sensitive: false,
                    }],
                )
                .unwrap();
            assert_eq!(count, 1);
            tx.commit().unwrap();
        }
        let status_after_commit: String = conn
            .query_row(
                "SELECT status FROM knowledge_artifacts WHERE artifact_id = 'ka-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(status_after_commit, "STALE");
    }

    #[test]
    fn h03_basic_sensitive_filter_matches_expected_patterns_and_headers() {
        let filter = BasicPathSensitiveFilter;
        assert!(filter.inspect(Path::new(".env"), None).is_sensitive());
        assert!(filter
            .inspect(Path::new("deploy/.env.production"), None)
            .is_sensitive());
        assert!(!filter
            .inspect(Path::new(".env.example"), None)
            .is_sensitive());
        assert!(filter
            .inspect(Path::new("certs/tls.pem"), None)
            .is_sensitive());
        assert!(filter
            .inspect(Path::new("certs/server.key"), None)
            .is_sensitive());
        assert!(filter
            .inspect(Path::new(".ssh/id_rsa"), None)
            .is_sensitive());
        assert!(filter
            .inspect(Path::new(".ssh/id_ed25519"), None)
            .is_sensitive());
        assert!(filter
            .inspect(
                Path::new("src/secret.txt"),
                Some(b"-----BEGIN OPENSSH PRIVATE KEY-----\n...")
            )
            .is_sensitive());
        assert!(!filter
            .inspect(Path::new("src/main.rs"), Some(b"fn main() {}\n"))
            .is_sensitive());
    }
}
