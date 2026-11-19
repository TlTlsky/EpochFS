use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use epoch_core::recovery::{reconcile_workspace, RecoveryReport, WorkspaceLayout};
use epoch_core::wal_store::WalStore;
use epoch_fuse::{EpochFuseFs, LoopbackMountConfig};

use crate::cli_args::MountArgs;

/// Validates `--store` (if specified) or resolves the default workspace `.epoch` store directory.
pub(crate) fn resolve_store_dir(store: Option<&Path>) -> Result<PathBuf> {
    match store {
        Some(path) => {
            if path.exists() && !path.is_dir() {
                bail!("--store path is not a directory: {}", path.display());
            }
            Ok(path.to_path_buf())
        }
        None => Ok(std::env::current_dir()?.join(".epoch")),
    }
}

/// Installs a SIGINT/SIGTERM channel listener for blocking until daemon shutdown.
pub fn install_shutdown_channel() -> Result<Receiver<()>> {
    let (tx, rx) = mpsc::sync_channel::<()>(1);
    ctrlc::set_handler(move || {
        let _ = tx.try_send(());
    })
    .context("failed to register SIGINT/SIGTERM shutdown handler")?;
    Ok(rx)
}

/// Initializes `.epoch/` (`cas/blobs`, `cas/staging`, `meta.sqlite` in WAL + `synchronous = FULL`),
/// runs startup crash reconciliation, and optionally initializes `--store` if provided.
pub(crate) fn init_mount_store(
    canon_workspace: &Path,
    store: Option<&Path>,
) -> Result<(WorkspaceLayout, RecoveryReport)> {
    let layout = WorkspaceLayout::init(canon_workspace).with_context(|| {
        format!(
            "initialize workspace layout '{}'",
            canon_workspace.display()
        )
    })?;
    let _wal = WalStore::open(&layout.meta_db_path)
        .with_context(|| format!("open WalStore '{}'", layout.meta_db_path.display()))?;
    let recovery = reconcile_workspace(&layout)
        .with_context(|| format!("reconcile workspace '{}'", canon_workspace.display()))?;

    if let Some(store_dir) = store {
        if store_dir.exists() && !store_dir.is_dir() {
            bail!("--store path is not a directory: {}", store_dir.display());
        }
        std::fs::create_dir_all(store_dir)
            .with_context(|| format!("create store directory '{}'", store_dir.display()))?;
        std::fs::create_dir_all(store_dir.join("cas").join("blobs"))
            .with_context(|| format!("create store cas/blobs in '{}'", store_dir.display()))?;
        std::fs::create_dir_all(store_dir.join("cas").join("staging"))
            .with_context(|| format!("create store cas/staging in '{}'", store_dir.display()))?;
        let store_db = store_dir.join("meta.sqlite");
        let _store_wal = WalStore::open(&store_db)
            .with_context(|| format!("open store WalStore '{}'", store_db.display()))?;
    }

    Ok((layout, recovery))
}

/// Executes `epoch mount`: initializes `.epoch/`, mounts FUSE, writes `ready_file`, and
/// holds the session until `SIGINT`/`SIGTERM` (or external unmount).
pub fn execute(args: MountArgs, store: Option<&Path>) -> Result<()> {
    if !args.workspace.exists() {
        bail!(
            "workspace path does not exist: {}",
            args.workspace.display()
        );
    }
    if !args.workspace.is_dir() {
        bail!(
            "workspace path is not a directory: {}",
            args.workspace.display()
        );
    }
    if !args.mountpoint.exists() {
        bail!(
            "mountpoint path does not exist: {}",
            args.mountpoint.display()
        );
    }
    if !args.mountpoint.is_dir() {
        bail!(
            "mountpoint path is not a directory: {}",
            args.mountpoint.display()
        );
    }

    let canon_workspace = args
        .workspace
        .canonicalize()
        .with_context(|| format!("canonicalize workspace '{}'", args.workspace.display()))?;
    let canon_mountpoint = args
        .mountpoint
        .canonicalize()
        .with_context(|| format!("canonicalize mountpoint '{}'", args.mountpoint.display()))?;

    let (layout, recovery) = init_mount_store(&canon_workspace, store)?;
    tracing::debug!(
        meta_db = %layout.meta_db_path.display(),
        cas_dir = %layout.cas_dir.display(),
        cleaned_staging = recovery.cleaned_staging_parts,
        aborted_pending = recovery.aborted_pending_epochs,
        "initialized EpochFS WAL and CAS layout"
    );

    let cfg = LoopbackMountConfig {
        workspace: canon_workspace.clone(),
        mountpoint: canon_mountpoint.clone(),
        allow_non_empty: args.allow_non_empty,
        ready_file: args.ready_file.clone(),
    };
    epoch_fuse::validate_mount_config(&cfg)?;

    let shutdown_rx = install_shutdown_channel()?;
    let fs = EpochFuseFs::new(&canon_workspace)
        .with_context(|| format!("initialize EpochFuseFs for '{}'", canon_workspace.display()))?;

    let session = epoch_fuse::spawn_loopback_mount(&cfg, fs)?;
    tracing::info!(
        workspace = %canon_workspace.display(),
        mountpoint = %canon_mountpoint.display(),
        foreground = args.foreground,
        conflict_policy = ?args.conflict_policy,
        filter_profile = ?args.filter_profile,
        "EpochFS FUSE mount active"
    );

    loop {
        match shutdown_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                tracing::info!("received shutdown signal; unmounting EpochFS");
                break;
            }
            Err(RecvTimeoutError::Timeout) => {
                if session.guard.is_finished() {
                    tracing::info!("FUSE session loop exited (external unmount); shutting down");
                    break;
                }
            }
        }
    }

    drop(session);
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::cli_args::{ConflictPolicyArg, FilterProfileArg};

    #[test]
    fn execute_rejects_missing_workspace_or_mountpoint() {
        let dir = tempdir().unwrap();
        let args = MountArgs {
            workspace: dir.path().join("missing_ws"),
            mountpoint: dir.path().join("missing_mnt"),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };
        assert!(execute(args, None).is_err());
    }

    #[test]
    fn init_mount_store_initializes_wal_and_cas() {
        let dir = tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        let (layout, recovery) = init_mount_store(&ws, None).unwrap();
        assert!(layout.cas_blobs_dir.is_dir());
        assert!(layout.cas_staging_dir.is_dir());
        assert!(layout.meta_db_path.is_file());
        assert!(recovery.wal_checkpoint_ok);

        let conn = rusqlite::Connection::open(&layout.meta_db_path).unwrap();
        let journal_mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        let synchronous: i64 = conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode.to_lowercase(), "wal");
        // In SQLite connection pragma, synchronous=FULL is configured per-connection in WalStore::open;
        // verify WalStore::open enforces synchronous=FULL (2).
        drop(conn);
        let wal = WalStore::open(&layout.meta_db_path).unwrap();
        let wal_sync: i64 = wal
            .with_connection(|c| Ok(c.pragma_query_value(None, "synchronous", |row| row.get(0))?))
            .unwrap();
        assert_eq!(wal_sync, 2);
        let _ = synchronous;
    }
}
