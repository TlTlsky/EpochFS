use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::time::Duration;

use anyhow::{Result, bail};
#[cfg(target_os = "linux")]
use epochfs_core::cas::{CasConfig, CasStore};
#[cfg(target_os = "linux")]
use epochfs_core::coalesce::PathRouter;
#[cfg(target_os = "linux")]
use epochfs_core::model::{ActorId, BranchId, SessionId};
#[cfg(target_os = "linux")]
use epochfs_core::wal_meta::Journal;
#[cfg(target_os = "linux")]
use epochfs_linux::fuse_fs::InterceptConfig;
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    build_multiview_probe, run_mount_multiview, unmount, validate_lower_dir, validate_mount_paths,
    validate_state_dir_placement,
};

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{
    discover_state_dir, load_workspace_json, register_workspace, verify_workspace_lower,
};

#[cfg(target_os = "linux")]
fn validate_identity_flag(flag: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{flag} must not be empty");
    }
    if value.chars().any(char::is_control) {
        bail!("{flag} must not contain control characters");
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub fn run_mount(
    lower: PathBuf,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
    coalesce_ms: u64,
    branch: String,
    actor: Option<String>,
    session: Option<String>,
) -> Result<()> {
    if branch.trim().is_empty() {
        bail!("--branch must not be empty");
    }
    let primary_isolated = match (actor, session) {
        (Some(a), Some(s)) => {
            validate_identity_flag("--actor", &a)?;
            validate_identity_flag("--session", &s)?;
            Some((ActorId::new(a), SessionId::new(s)))
        }
        (None, None) => None,
        _ => bail!("--actor and --session must be provided together"),
    };

    let canon_lower = validate_lower_dir(&lower)?;
    let explicit_state_dir = state_dir.is_some();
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
    let aliases =
        epochfs_core::workspace::derive_state_dir_aliases(&state_dir, explicit_state_dir, None);
    register_workspace(&ws_id, &canon_lower, &state_dir, &aliases)?;

    let (probe, callbacks) = build_multiview_probe(&canon_mnt, None, primary_isolated)?;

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
    run_mount_multiview(
        &canon_lower,
        &canon_mnt,
        &ws_id,
        ready_file.as_deref(),
        journal,
        cas,
        cfg,
        probe,
        callbacks,
    )?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
#[allow(clippy::too_many_arguments)]
pub fn run_mount(
    lower: PathBuf,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
    coalesce_ms: u64,
    branch: String,
    actor: Option<String>,
    session: Option<String>,
) -> Result<()> {
    let _ = (
        lower,
        mountpoint,
        state_dir,
        ready_file,
        coalesce_ms,
        branch,
        actor,
        session,
    );
    bail!("FUSE mount (`epochfs mount`) is only supported on Linux")
}

#[cfg(target_os = "linux")]
pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    unmount(&mountpoint)?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    let _ = mountpoint;
    bail!("FUSE unmount (`epochfs unmount`) is only supported on Linux")
}
