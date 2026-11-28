use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, bail};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::BranchId;
use epochfs_core::wal_meta::Journal;
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    run_mount_intercepted, unmount, validate_lower_dir, validate_mount_paths,
    validate_state_dir_placement,
};

use crate::cmd_workspace::{discover_state_dir, load_workspace_json, verify_workspace_lower};

pub fn run_mount(
    lower: PathBuf,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
    coalesce_ms: u64,
    branch: String,
) -> Result<()> {
    if branch.trim().is_empty() {
        bail!("--branch must not be empty");
    }
    let canon_lower = validate_lower_dir(&lower)?;
    let state_dir = match state_dir {
        Some(dir) => dir,
        None => discover_state_dir(&canon_lower)?,
    };
    let (canon_lower, canon_mnt) = validate_mount_paths(&canon_lower, &mountpoint)?;
    let state_dir = validate_state_dir_placement(&state_dir, &canon_lower, Some(&canon_mnt))?;
    let meta = load_workspace_json(&state_dir)?;
    let ws_id = verify_workspace_lower(&meta, &canon_lower)?;

    let (mut journal, report) = Journal::open(&state_dir)?;
    let cas = CasStore::open(&state_dir, CasConfig::default())?;
    let router = PathRouter::load(&canon_lower)?;
    let branch_id = BranchId::new(branch);
    let seeded = journal.ensure_baseline_seeded(&canon_lower, &cas, &router, &branch_id)?;

    eprintln!(
        "epochfs: wal frames={}, valid_len={}, replayed_txs={}, torn_tail_repaired={}, incomplete_txs={}, invalid_txs={}, seeded_entries={}, coalesce_ms={}, branch={}",
        report.wal_frames,
        report.wal_valid_len,
        report.replayed_txs,
        report.torn_tail_repaired,
        report.incomplete_txs.len(),
        report.invalid_txs.len(),
        seeded,
        coalesce_ms,
        branch_id
    );

    let cfg = InterceptConfig {
        state_dir,
        branch_id,
        coalesce_window: Duration::from_millis(coalesce_ms),
    };
    run_mount_intercepted(
        &canon_lower,
        &canon_mnt,
        &ws_id,
        ready_file.as_deref(),
        journal,
        cas,
        cfg,
    )?;
    Ok(())
}

pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    unmount(&mountpoint)?;
    Ok(())
}
