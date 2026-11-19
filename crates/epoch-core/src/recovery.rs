//! Workspace layout bootstrap and startup crash recovery (`zone_a`).

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::{EpochError, EpochResult};
use crate::wal_store::WalStore;

/// Canonical directory and database layout for a workspace's metadata & CAS store
/// (either `<workspace_root>/.epoch/` by default or an explicit out-of-band `--store <dir>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceLayout {
    pub workspace_root: PathBuf,
    pub epoch_dir: PathBuf,
    pub cas_dir: PathBuf,
    pub cas_blobs_dir: PathBuf,
    pub cas_staging_dir: PathBuf,
    pub meta_db_path: PathBuf,
}

impl WorkspaceLayout {
    /// Computes layout paths rooted at an explicit `store_dir` without touching the filesystem.
    pub fn from_store_dir(workspace_root: impl AsRef<Path>, store_dir: impl AsRef<Path>) -> Self {
        let workspace_root = workspace_root.as_ref().to_path_buf();
        let epoch_dir = store_dir.as_ref().to_path_buf();
        let cas_dir = epoch_dir.join("cas");
        let cas_blobs_dir = cas_dir.join("blobs");
        let cas_staging_dir = cas_dir.join("staging");
        let meta_db_path = epoch_dir.join("meta.sqlite");
        Self {
            workspace_root,
            epoch_dir,
            cas_dir,
            cas_blobs_dir,
            cas_staging_dir,
            meta_db_path,
        }
    }

    /// Computes canonical `<workspace_root>/.epoch/` paths without touching the filesystem.
    pub fn from_root(workspace_root: impl AsRef<Path>) -> Self {
        let root = workspace_root.as_ref();
        Self::from_store_dir(root, root.join(".epoch"))
    }

    /// Returns the canonical M1 VFS JSONL attribution audit log path inside `epoch_dir`.
    pub fn audit_log_path(&self) -> PathBuf {
        self.epoch_dir.join("m1_vfs_audit.jsonl")
    }

    /// Idempotently initializes the effective store directory (`store_dir` if provided,
    /// otherwise `<workspace_root>/.epoch/`), its `cas/blobs` and `cas/staging` subdirectories,
    /// and `meta.sqlite` (SQLite WAL + `SCHEMA_SQL`).
    ///
    /// When an explicit `store_dir` is supplied, `<workspace_root>/.epoch/` is NOT created,
    /// preventing split-brain metadata or duplicate `meta.sqlite` files.
    pub fn init_with_store(
        workspace_root: impl AsRef<Path>,
        store_dir: Option<&Path>,
    ) -> EpochResult<Self> {
        let workspace_root = workspace_root.as_ref();
        let resolved_store = match store_dir {
            Some(explicit) => {
                if explicit.exists() && !explicit.is_dir() {
                    return Err(EpochError::InvalidArgument(format!(
                        "store path is not a directory: {}",
                        explicit.display()
                    )));
                }
                fs::create_dir_all(explicit)?;
                explicit.canonicalize()?
            }
            None => {
                let default_dir = workspace_root.join(".epoch");
                fs::create_dir_all(&default_dir)?;
                default_dir.canonicalize().unwrap_or(default_dir)
            }
        };

        let layout = Self::from_store_dir(workspace_root, resolved_store);
        fs::create_dir_all(&layout.cas_blobs_dir)?;
        fs::create_dir_all(&layout.cas_staging_dir)?;
        let _store = WalStore::open(&layout.meta_db_path)?;
        Ok(layout)
    }

    /// Idempotently initializes `<workspace_root>/.epoch/`, `.epoch/cas/blobs`, `.epoch/cas/staging`,
    /// and `.epoch/meta.sqlite` (SQLite WAL + `SCHEMA_SQL`).
    pub fn init(workspace_root: impl AsRef<Path>) -> EpochResult<Self> {
        Self::init_with_store(workspace_root, None)
    }

    /// Opens the initialized `WalStore` for this workspace layout.
    pub fn open_wal_store(&self) -> EpochResult<WalStore> {
        WalStore::open(&self.meta_db_path)
    }
}

/// Summary returned by startup crash reconciliation.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub cleaned_staging_parts: usize,
    pub aborted_pending_epochs: usize,
    pub wal_checkpoint_ok: bool,
}

impl RecoveryReport {
    pub fn to_json(&self) -> EpochResult<String> {
        serde_json::to_string(self)
            .map_err(|err| crate::types::EpochError::Internal(err.to_string()))
    }
}

/// Reconciles leftover CAS staging files, stale `PENDING` epochs, and WAL state on startup.
pub fn reconcile_workspace(layout: &WorkspaceLayout) -> EpochResult<RecoveryReport> {
    let mut report = RecoveryReport::default();

    if layout.cas_staging_dir.is_dir() {
        for entry in fs::read_dir(&layout.cas_staging_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                fs::remove_file(&path)?;
                report.cleaned_staging_parts += 1;
            }
        }
    }

    let store = layout.open_wal_store()?;
    store.with_connection(|conn| {
        let aborted = conn.execute(
            "UPDATE epochs SET status = 'ABORTED' WHERE status = 'PENDING'",
            [],
        )?;
        report.aborted_pending_epochs = aborted;
        conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);")?;
        report.wal_checkpoint_ok = true;
        Ok(())
    })?;

    Ok(report)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn workspace_layout_init_and_reconcile_clean_staging_and_pending_epochs() {
        let dir = tempdir().expect("create tempdir");
        let layout = WorkspaceLayout::init(dir.path()).expect("init workspace layout");

        assert!(layout.epoch_dir.is_dir());
        assert!(layout.cas_blobs_dir.is_dir());
        assert!(layout.cas_staging_dir.is_dir());
        assert!(layout.meta_db_path.is_file());

        // Seed a leftover staging temp file and a dangling PENDING epoch.
        fs::write(layout.cas_staging_dir.join("orphan.tmp"), b"partial").unwrap();
        let store = layout.open_wal_store().unwrap();
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO epochs (epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms)
                     VALUES (1, NULL, 'MICRO_BURST', 'PENDING', 'crash', 'agent:a', 100, NULL)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();

        let report = reconcile_workspace(&layout).expect("reconcile workspace");
        assert_eq!(report.cleaned_staging_parts, 1);
        assert_eq!(report.aborted_pending_epochs, 1);
        assert!(report.wal_checkpoint_ok);
        assert_eq!(fs::read_dir(&layout.cas_staging_dir).unwrap().count(), 0);
        assert!(!report.to_json().unwrap().is_empty());
    }

    #[test]
    fn workspace_layout_init_with_explicit_store_keeps_backing_clean() {
        let dir = tempdir().expect("create tempdir");
        let backing = dir.path().join("backing");
        let store = dir.path().join("external_store");
        fs::create_dir_all(&backing).unwrap();

        let layout =
            WorkspaceLayout::init_with_store(&backing, Some(&store)).expect("init explicit store");
        assert!(!backing.join(".epoch").exists());
        assert!(layout.meta_db_path.is_file());
        assert!(layout.cas_blobs_dir.is_dir());
        assert!(layout.cas_staging_dir.is_dir());
        assert_eq!(
            layout.audit_log_path(),
            layout.epoch_dir.join("m1_vfs_audit.jsonl")
        );
    }
}
