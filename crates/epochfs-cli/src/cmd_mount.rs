use std::path::PathBuf;

use anyhow::Result;
use epochfs_core::wal_meta::Journal;
use epochfs_linux::mount::{
    run_mount as linux_run_mount, unmount, validate_lower_dir, validate_mount_paths,
};

use crate::cmd_workspace::{
    default_state_dir, default_ws_id, load_workspace_json, verify_workspace_lower,
};

pub fn run_mount(
    lower: PathBuf,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
) -> Result<()> {
    let canon_lower = validate_lower_dir(&lower)?;
    let state_dir = match state_dir {
        Some(dir) => dir,
        None => default_state_dir(&default_ws_id(&canon_lower))?,
    };
    let meta = load_workspace_json(&state_dir)?;
    let ws_id = verify_workspace_lower(&meta, &canon_lower)?;

    let (journal, report) = Journal::open(&state_dir)?;
    eprintln!(
        "epochfs: wal frames={}, valid_len={}, replayed_txs={}, torn_tail_repaired={}, incomplete_txs={}, invalid_txs={}",
        report.wal_frames,
        report.wal_valid_len,
        report.replayed_txs,
        report.torn_tail_repaired,
        report.incomplete_txs.len(),
        report.invalid_txs.len()
    );
    drop(journal);

    let (canon_lower, canon_mnt) = validate_mount_paths(&canon_lower, &mountpoint)?;
    linux_run_mount(&canon_lower, &canon_mnt, &ws_id, ready_file.as_deref())?;
    Ok(())
}

pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    unmount(&mountpoint)?;
    Ok(())
}
