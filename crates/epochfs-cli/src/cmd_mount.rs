#[cfg(target_os = "linux")]
use std::path::Path;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::time::Duration;

use anyhow::{Result, bail};
use clap::{ArgGroup, Args};
#[cfg(target_os = "linux")]
use epochfs_core::cas::{CasConfig, CasStore};
#[cfg(target_os = "linux")]
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::ConflictMode;
#[cfg(target_os = "linux")]
use epochfs_core::model::{BranchId, EpochError};
#[cfg(target_os = "linux")]
use epochfs_core::wal_meta::{
    MetaDb, clear_mounted, mark_mounted, open_and_recover_branch_for_mount, record_clean_unmount,
};
#[cfg(target_os = "linux")]
use epochfs_linux::fuse_fs::InterceptConfig;
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    TtlPolicy, build_multiview_probe, run_mount as run_passthrough_mount,
    run_mount_multiview_with_ttl_policy, unmount, validate_lower_dir, validate_mount_paths,
    validate_state_dir_placement_for_branch,
};

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{
    WorkspaceLocator, discover_state_dir, load_workspace_meta, register_workspace,
    resolve_state_dir_by_ws_id, resolve_workspace, validate_identity_pair, validate_ws_name,
    verify_workspace_lower,
};

#[derive(Debug, Clone, Args)]
#[command(group(
    ArgGroup::new("mount_source")
        .required(false)
        .multiple(false)
        .args(["lower", "workspace"])
))]
pub struct MountArgs {
    #[arg(long)]
    pub lower: Option<PathBuf>,
    #[arg(long)]
    pub workspace: Option<String>,
    #[arg(long)]
    pub mountpoint: PathBuf,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    #[arg(long)]
    pub ready_file: Option<PathBuf>,
    #[arg(long, default_value_t = 200)]
    pub coalesce_ms: u64,
    /// Kernel attribute cache TTL in milliseconds (0 disables caching).
    #[arg(long, default_value_t = 0)]
    pub attr_ttl_ms: u64,
    /// Kernel metadata TTL policy (`fixed` or `adaptive`).
    #[arg(long, default_value = "fixed", value_parser = ["fixed", "adaptive"])]
    pub ttl_policy: String,
    #[arg(long, default_value = "main")]
    pub branch: String,
    #[arg(long, requires = "session")]
    pub actor: Option<String>,
    #[arg(long, requires = "actor")]
    pub session: Option<String>,
    #[arg(long, default_value_t = ConflictMode::Sidecar, value_name = "MODE")]
    pub conflict_mode: ConflictMode,
    #[arg(long)]
    pub no_bypass: bool,
    /// Pure FUSE pass-through control mode (no WAL/CAS/SQLite state; `--coalesce-ms` and `--conflict-mode` are ignored)
    #[arg(long, conflicts_with_all = ["no_bypass", "actor", "session"])]
    pub passthrough: bool,
}

#[cfg(target_os = "linux")]
fn resolve_mount_by_ws_name(
    ws: &str,
    state_dir: Option<&Path>,
) -> Result<(PathBuf, PathBuf, String)> {
    if state_dir.is_some() {
        bail!("--state-dir cannot be combined with --workspace");
    }
    let sd = resolve_state_dir_by_ws_id(ws)?;
    let meta = load_workspace_meta(&sd)?;
    let canon_lower = validate_lower_dir(&meta.lower_dir)?;
    Ok((canon_lower, sd, meta.ws_id))
}

#[cfg(target_os = "linux")]
fn resolve_mount_auto(state_dir: Option<PathBuf>) -> Result<(PathBuf, PathBuf, bool, String)> {
    let explicit = state_dir.is_some();
    let resolved = resolve_workspace(&WorkspaceLocator {
        state_dir,
        ..Default::default()
    })?;
    let canon_lower = validate_lower_dir(&resolved.meta.lower_dir)?;
    Ok((
        canon_lower,
        resolved.state_dir,
        explicit,
        resolved.meta.ws_id,
    ))
}

#[cfg(target_os = "linux")]
fn mounted_marker_exists(state_dir: &Path, branch_id: &BranchId) -> bool {
    state_dir
        .join("recovery")
        .join(format!("{branch_id}.mounted"))
        .exists()
}

#[cfg(target_os = "linux")]
pub fn run_mount(args: MountArgs) -> Result<()> {
    validate_ws_name(&args.branch)?;
    if args.passthrough {
        if args.attr_ttl_ms != 0 {
            bail!("--passthrough requires --attr-ttl-ms 0");
        }
        if args.ttl_policy != "fixed" {
            bail!("--passthrough requires --ttl-policy fixed");
        }
        if args.branch != "main" {
            bail!("--passthrough only supports the default 'main' branch");
        }
        let (canon_lower, ws_id) = match (args.lower, args.workspace) {
            (Some(l), None) => {
                let canon_lower = validate_lower_dir(&l)?;
                let sd_res = match args.state_dir {
                    Some(sd) => Ok(sd),
                    None => discover_state_dir(&canon_lower),
                };
                let ws_id = match sd_res.and_then(|sd| load_workspace_meta(&sd)) {
                    Ok(meta) => verify_workspace_lower(&meta, &canon_lower)?,
                    Err(EpochError::NotFound(_)) => "passthrough".to_string(),
                    Err(err) => return Err(err.into()),
                };
                (canon_lower, ws_id)
            }
            (None, Some(ws)) => {
                let (canon_lower, _, ws_id) =
                    resolve_mount_by_ws_name(&ws, args.state_dir.as_deref())?;
                (canon_lower, ws_id)
            }
            (None, None) => {
                let (canon_lower, _, _, ws_id) = resolve_mount_auto(args.state_dir)?;
                (canon_lower, ws_id)
            }
            _ => bail!("specify at most one of --lower or --workspace"),
        };
        let (canon_lower, canon_mnt) = validate_mount_paths(&canon_lower, &args.mountpoint)?;
        localized!(
            eprintln,
            "epochfs: mode=passthrough lower={} mountpoint={} ws_id={}",
            "透传挂载：底层目录={} 挂载点={} 工作区={}",
            canon_lower.display(),
            canon_mnt.display(),
            ws_id
        );
        run_passthrough_mount(&canon_lower, &canon_mnt, &ws_id, args.ready_file.as_deref())?;
        return Ok(());
    }

    let primary_isolated = validate_identity_pair(args.actor, args.session)?;
    let bypass_enabled = !args.no_bypass;

    let (canon_main_lower, state_dir, explicit_state_dir, ws_id) =
        match (args.lower, args.workspace) {
            (Some(l), None) => {
                let canon_lower = validate_lower_dir(&l)?;
                let explicit = args.state_dir.is_some();
                let sd = match args.state_dir {
                    Some(dir) => dir,
                    None => discover_state_dir(&canon_lower)?,
                };
                let meta = load_workspace_meta(&sd)?;
                let ws_id = verify_workspace_lower(&meta, &canon_lower)?;
                (canon_lower, sd, explicit, ws_id)
            }
            (None, Some(ws)) => {
                let (canon_lower, sd, ws_id) =
                    resolve_mount_by_ws_name(&ws, args.state_dir.as_deref())?;
                (canon_lower, sd, false, ws_id)
            }
            (None, None) => resolve_mount_auto(args.state_dir)?,
            _ => bail!("specify at most one of --lower or --workspace"),
        };

    let branch_id = BranchId::new(&args.branch);
    let branch_lower = if args.branch == "main" {
        canon_main_lower.clone()
    } else {
        let db = match MetaDb::open_read_only(state_dir.join("meta.db")) {
            Ok(db) => db,
            Err(EpochError::NotFound(_)) => {
                bail!(
                    "branch '{}' does not exist; run `epochfs fork` first",
                    args.branch
                );
            }
            Err(err) => return Err(err.into()),
        };
        if db.get_branch(&branch_id)?.is_none() {
            bail!(
                "branch '{}' does not exist; run `epochfs fork` first",
                args.branch
            );
        }
        let fork_dir = state_dir.join("forks").join(&args.branch);
        if !fork_dir.is_dir() {
            bail!(
                "forked branch directory '{}' is missing; run `epochfs fork` first",
                fork_dir.display()
            );
        }
        fork_dir
    };

    let (canon_branch_lower, canon_mnt) = validate_mount_paths(&branch_lower, &args.mountpoint)?;
    let state_dir = validate_state_dir_placement_for_branch(
        &state_dir,
        &canon_branch_lower,
        Some(&canon_mnt),
        &args.branch,
    )?;

    let cas = CasStore::open(&state_dir, CasConfig::default())?;
    let router = PathRouter::load_with_bypass(&canon_branch_lower, bypass_enabled)?;
    let (mut journal, report, recovery_report) = open_and_recover_branch_for_mount(
        &state_dir,
        &canon_branch_lower,
        &branch_id,
        &cas,
        &router,
    )?;
    localized!(
        eprintln,
        "epochfs: recovery branch={} ok={} incremental={} aborted_txs={} cas_tmp_removed={} staging_quarantined={} promote_quarantined={} state_tmp_removed={} dangling_refs={} lower_reverted={} lower_quarantined={}",
        "挂载前恢复：分支={} 成功={} 增量={} 中止事务={} 清理临时 CAS 对象={} 隔离暂存文件={} 隔离替换文件={} 清理临时状态文件={} 悬空引用={} 还原路径={} 隔离路径={}",
        recovery_report.branch,
        recovery_report.ok,
        recovery_report.incremental_used,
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
        localized!(
            eprintln,
            "epochfs: recovery errors: {}",
            "恢复出错：{}",
            recovery_report.errors.join("; ")
        );
    }
    if !recovery_report.warnings.is_empty() {
        localized!(
            eprintln,
            "epochfs: recovery warnings: {}",
            "恢复提示：{}",
            recovery_report.warnings.join("; ")
        );
    }
    // Recovery removes the marker only after it has aligned `lower_dir` with committed history.
    let still_misaligned = mounted_marker_exists(&state_dir, &branch_id);
    mark_mounted(&state_dir, &branch_id)?;

    let seeded = if args.branch == "main" && !recovery_report.incremental_used {
        journal.ensure_baseline_seeded(&canon_branch_lower, &cas, &router, &branch_id)?
    } else {
        0
    };
    let aliases =
        epochfs_core::workspace::derive_state_dir_aliases(&state_dir, explicit_state_dir, None);
    register_workspace(&ws_id, &canon_main_lower, &state_dir, &aliases)?;

    let (probe, callbacks) = build_multiview_probe(&canon_mnt, None, primary_isolated)?;

    localized!(
        eprintln,
        "epochfs: wal frames={}, valid_len={}, replayed_txs={}, torn_tail_repaired={}, incomplete_txs={}, invalid_txs={}, seeded_entries={}, coalesce_ms={}, branch={}, conflict_mode={}, bypass={}",
        "正在挂载：WAL 帧数={} 有效长度={} 已重放事务={} 已修复破损尾部={} 未完成事务={} 无效事务={} 初始条目数={} 写合并窗口（毫秒）={} 分支={} 冲突模式={} 旁路={}",
        report.wal_frames,
        report.wal_valid_len,
        report.replayed_txs,
        report.torn_tail_repaired,
        report.incomplete_txs.len(),
        report.invalid_txs.len(),
        seeded,
        args.coalesce_ms,
        branch_id,
        args.conflict_mode,
        bypass_enabled
    );

    let ttl_policy = match args.ttl_policy.as_str() {
        "fixed" => TtlPolicy::Fixed,
        "adaptive" => TtlPolicy::Adaptive,
        other => bail!("unsupported --ttl-policy '{other}'; expected 'fixed' or 'adaptive'"),
    };
    let cfg = InterceptConfig {
        state_dir: state_dir.clone(),
        branch_id: branch_id.clone(),
        coalesce_window: Duration::from_millis(args.coalesce_ms),
    };
    // An error leaves the `mounted` marker behind on purpose: the next mount then realigns
    // `lower_dir` with committed history instead of trusting it.
    run_mount_multiview_with_ttl_policy(
        &canon_branch_lower,
        &canon_mnt,
        &ws_id,
        args.ready_file.as_deref(),
        journal,
        cas,
        cfg,
        probe,
        callbacks,
        args.conflict_mode,
        bypass_enabled,
        Duration::from_millis(args.attr_ttl_ms),
        ttl_policy,
    )?;
    if still_misaligned {
        return Ok(());
    }
    clear_mounted(&state_dir, &canon_branch_lower, &branch_id)?;
    let mount_started_clean_or_repaired = recovery_report.ok
        && (recovery_report.lower_sync.triggered || recovery_report.lower_sync.drifted_paths == 0);
    if mount_started_clean_or_repaired
        && let Err(err) = record_clean_unmount(&state_dir, &canon_branch_lower, &branch_id)
    {
        eprintln!(
            "epochfs: clean unmount seal skipped for branch '{}': {err}",
            branch_id
        );
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn run_mount(args: MountArgs) -> Result<()> {
    let _ = args;
    bail!("FUSE mount (`epochfs mount`) is only supported on Linux")
}

#[cfg(target_os = "linux")]
pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    unmount(&mountpoint)?;
    if crate::i18n::chinese() {
        println!("已卸载挂载点 {}", mountpoint.display());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    let _ = mountpoint;
    bail!("FUSE unmount (`epochfs unmount`) is only supported on Linux")
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::MountArgs;

    #[derive(Debug, Parser)]
    struct TestCli {
        #[command(flatten)]
        mount: MountArgs,
    }

    #[test]
    fn mount_args_parse_ttl_policy_defaults_and_adaptive() {
        let def = TestCli::try_parse_from(["epochfs-mount", "--mountpoint", "/tmp/mnt"]).unwrap();
        assert_eq!(def.mount.ttl_policy, "fixed");
        assert_eq!(def.mount.attr_ttl_ms, 0);

        let adaptive = TestCli::try_parse_from([
            "epochfs-mount",
            "--mountpoint",
            "/tmp/mnt",
            "--ttl-policy",
            "adaptive",
        ])
        .unwrap();
        assert_eq!(adaptive.mount.ttl_policy, "adaptive");

        assert!(
            TestCli::try_parse_from([
                "epochfs-mount",
                "--mountpoint",
                "/tmp/mnt",
                "--ttl-policy",
                "invalid",
            ])
            .is_err()
        );
    }
}
