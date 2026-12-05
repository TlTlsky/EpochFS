use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::time::Duration;

use anyhow::{Result, bail};
#[cfg(target_os = "linux")]
use epochfs_core::cas::{CasConfig, CasStore};
#[cfg(target_os = "linux")]
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::ConflictMode;
#[cfg(target_os = "linux")]
use epochfs_core::model::{BranchId, EpochError};
#[cfg(target_os = "linux")]
use epochfs_core::wal_meta::{
    FsckMode, Journal, MetaDb, RecoveryOptions, clear_mounted, mark_mounted, recover_branch,
};
#[cfg(target_os = "linux")]
use epochfs_linux::fuse_fs::InterceptConfig;
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    build_multiview_probe, run_mount as run_passthrough_mount, run_mount_multiview_with_options,
    unmount, validate_lower_dir, validate_mount_paths, validate_state_dir_placement_for_branch,
};

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{
    discover_state_dir, load_workspace_json, meta_lower_dir, register_workspace,
    resolve_state_dir_by_ws_id, validate_identity_pair, validate_ws_name, verify_workspace_lower,
};

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub fn run_mount(
    lower: Option<PathBuf>,
    workspace: Option<String>,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
    coalesce_ms: u64,
    branch: String,
    actor: Option<String>,
    session: Option<String>,
    conflict_mode: ConflictMode,
    no_bypass: bool,
    passthrough: bool,
) -> Result<()> {
    validate_ws_name(&branch)?;
    if passthrough {
        if branch != "main" {
            bail!("--passthrough only supports the default 'main' branch");
        }
        let (canon_lower, ws_id) = match (lower, workspace) {
            (Some(l), None) => {
                let canon_lower = validate_lower_dir(&l)?;
                let ws_id = match state_dir {
                    Some(sd) => match load_workspace_json(&sd) {
                        Ok(meta) => verify_workspace_lower(&meta, &canon_lower)?,
                        Err(err)
                            if matches!(
                                err.downcast_ref::<EpochError>(),
                                Some(EpochError::NotFound(_))
                            ) =>
                        {
                            "passthrough".to_string()
                        }
                        Err(err) => return Err(err),
                    },
                    None => match discover_state_dir(&canon_lower) {
                        Ok(sd) => {
                            let meta = load_workspace_json(&sd)?;
                            verify_workspace_lower(&meta, &canon_lower)?
                        }
                        Err(err)
                            if matches!(
                                err.downcast_ref::<EpochError>(),
                                Some(EpochError::NotFound(_))
                            ) =>
                        {
                            "passthrough".to_string()
                        }
                        Err(err) => return Err(err),
                    },
                };
                (canon_lower, ws_id)
            }
            (None, Some(ws)) => {
                if state_dir.is_some() {
                    bail!("--state-dir cannot be combined with --workspace");
                }
                let sd = resolve_state_dir_by_ws_id(&ws)?;
                let meta = load_workspace_json(&sd)?;
                let ws_id = meta
                    .get("ws_id")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("workspace.json missing ws_id"))?
                    .to_string();
                validate_ws_name(&ws_id)?;
                let main_lower = meta_lower_dir(&meta)?;
                let canon_lower = validate_lower_dir(&main_lower)?;
                (canon_lower, ws_id)
            }
            _ => bail!("specify exactly one of --lower or --workspace"),
        };
        let (canon_lower, canon_mnt) = validate_mount_paths(&canon_lower, &mountpoint)?;
        eprintln!(
            "epochfs: mode=passthrough lower={} mountpoint={} ws_id={}",
            canon_lower.display(),
            canon_mnt.display(),
            ws_id
        );
        run_passthrough_mount(&canon_lower, &canon_mnt, &ws_id, ready_file.as_deref())?;
        return Ok(());
    }

    let primary_isolated = validate_identity_pair(actor, session)?;
    let bypass_enabled = !no_bypass;

    let (canon_main_lower, state_dir, explicit_state_dir, ws_id) = match (lower, workspace) {
        (Some(l), None) => {
            let canon_lower = validate_lower_dir(&l)?;
            let explicit = state_dir.is_some();
            let sd = match state_dir {
                Some(dir) => dir,
                None => discover_state_dir(&canon_lower)?,
            };
            let meta = load_workspace_json(&sd)?;
            let ws_id = verify_workspace_lower(&meta, &canon_lower)?;
            (canon_lower, sd, explicit, ws_id)
        }
        (None, Some(ws)) => {
            if state_dir.is_some() {
                bail!("--state-dir cannot be combined with --workspace");
            }
            let sd = resolve_state_dir_by_ws_id(&ws)?;
            let meta = load_workspace_json(&sd)?;
            let ws_id = meta
                .get("ws_id")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("workspace.json missing ws_id"))?
                .to_string();
            validate_ws_name(&ws_id)?;
            let main_lower = meta_lower_dir(&meta)?;
            let canon_lower = validate_lower_dir(&main_lower)?;
            (canon_lower, sd, false, ws_id)
        }
        _ => bail!("specify exactly one of --lower or --workspace"),
    };

    let branch_id = BranchId::new(&branch);
    let branch_lower = if branch == "main" {
        canon_main_lower.clone()
    } else {
        let db = match MetaDb::open_read_only(state_dir.join("meta.db")) {
            Ok(db) => db,
            Err(EpochError::NotFound(_)) => {
                bail!("branch '{branch}' does not exist; run `epochfs fork` first");
            }
            Err(err) => return Err(err.into()),
        };
        if db.get_branch(&branch_id)?.is_none() {
            bail!("branch '{branch}' does not exist; run `epochfs fork` first");
        }
        let fork_dir = state_dir.join("forks").join(&branch);
        if !fork_dir.is_dir() {
            bail!(
                "forked branch directory '{}' is missing; run `epochfs fork` first",
                fork_dir.display()
            );
        }
        fork_dir
    };

    let (canon_branch_lower, canon_mnt) = validate_mount_paths(&branch_lower, &mountpoint)?;
    let state_dir = validate_state_dir_placement_for_branch(
        &state_dir,
        &canon_branch_lower,
        Some(&canon_mnt),
        &branch,
    )?;

    let (mut journal, report) = Journal::open_for_branch(&state_dir, &branch_id)?;
    let cas = CasStore::open(&state_dir, CasConfig::default())?;
    let router = PathRouter::load_with_bypass(&canon_branch_lower, bypass_enabled)?;
    let recovery_report = recover_branch(
        &mut journal,
        &report,
        &state_dir,
        &canon_branch_lower,
        &branch_id,
        &cas,
        &router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
        },
    )?;
    eprintln!(
        "epochfs: recovery branch={} ok={} aborted_txs={} cas_tmp_removed={} staging_quarantined={} promote_quarantined={} state_tmp_removed={} dangling_refs={} lower_reverted={} lower_quarantined={}",
        recovery_report.branch,
        recovery_report.ok,
        recovery_report.wal.aborted_txs,
        recovery_report.temp.cas_tmp_removed,
        recovery_report.temp.staging_quarantined,
        recovery_report.temp.promote_quarantined,
        recovery_report.temp.state_tmp_removed,
        recovery_report.dangling_refs,
        recovery_report.lower_sync.reverted_paths,
        recovery_report.lower_sync.quarantined_paths,
    );
    if !recovery_report.errors.is_empty() {
        eprintln!(
            "epochfs: recovery errors: {}",
            recovery_report.errors.join("; ")
        );
    }
    mark_mounted(&state_dir, &branch_id)?;

    let seeded = if branch == "main" {
        journal.ensure_baseline_seeded(&canon_branch_lower, &cas, &router, &branch_id)?
    } else {
        0
    };
    let aliases =
        epochfs_core::workspace::derive_state_dir_aliases(&state_dir, explicit_state_dir, None);
    register_workspace(&ws_id, &canon_main_lower, &state_dir, &aliases)?;

    let (probe, callbacks) = build_multiview_probe(&canon_mnt, None, primary_isolated)?;

    eprintln!(
        "epochfs: wal frames={}, valid_len={}, replayed_txs={}, torn_tail_repaired={}, incomplete_txs={}, invalid_txs={}, seeded_entries={}, coalesce_ms={}, branch={}, conflict_mode={}, bypass={}",
        report.wal_frames,
        report.wal_valid_len,
        report.replayed_txs,
        report.torn_tail_repaired,
        report.incomplete_txs.len(),
        report.invalid_txs.len(),
        seeded,
        coalesce_ms,
        branch_id,
        conflict_mode,
        bypass_enabled
    );

    let cfg = InterceptConfig {
        state_dir: state_dir.clone(),
        branch_id: branch_id.clone(),
        coalesce_window: Duration::from_millis(coalesce_ms),
    };
    run_mount_multiview_with_options(
        &canon_branch_lower,
        &canon_mnt,
        &ws_id,
        ready_file.as_deref(),
        journal,
        cas,
        cfg,
        probe,
        callbacks,
        conflict_mode,
        bypass_enabled,
    )?;
    clear_mounted(&state_dir, &branch_id)?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
#[allow(clippy::too_many_arguments)]
pub fn run_mount(
    lower: Option<PathBuf>,
    workspace: Option<String>,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
    coalesce_ms: u64,
    branch: String,
    actor: Option<String>,
    session: Option<String>,
    conflict_mode: ConflictMode,
    no_bypass: bool,
    passthrough: bool,
) -> Result<()> {
    let _ = (
        lower,
        workspace,
        mountpoint,
        state_dir,
        ready_file,
        coalesce_ms,
        branch,
        actor,
        session,
        conflict_mode,
        no_bypass,
        passthrough,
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
