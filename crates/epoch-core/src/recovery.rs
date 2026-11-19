//! Workspace layout bootstrap and startup crash recovery (`zone_a`).

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::EpochResult;
use crate::wal_store::WalStore;

/// Canonical directory and database layout under `<workspace_root>/.epoch/`.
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
    /// Computes canonical `.epoch/` paths without touching the filesystem.
    pub fn from_root(workspace_root: impl AsRef<Path>) -> Self {
        let workspace_root = workspace_root.as_ref().to_path_buf();
        let epoch_dir = workspace_root.join(".epoch");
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

    /// Idempotently initializes `.epoch/`, `.epoch/cas/blobs`, `.epoch/cas/staging`,
    /// and `.epoch/meta.sqlite` (SQLite WAL + `SCHEMA_SQL`).
    pub fn init(workspace_root: impl AsRef<Path>) -> EpochResult<Self> {
        let layout = Self::from_root(workspace_root);
        fs::create_dir_all(&layout.epoch_dir)?;
        fs::create_dir_all(&layout.cas_blobs_dir)?;
        fs::create_dir_all(&layout.cas_staging_dir)?;
        let _store = WalStore::open(&layout.meta_db_path)?;
        Ok(layout)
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
}
