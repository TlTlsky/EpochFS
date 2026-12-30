use anyhow::{Result, bail};
use clap::Args;
use epochfs_core::wal_meta::{
    MigrateReport, drop_v2_backup, migrate_to_v2, migrate_to_v3, restore_v2_backup,
};

use crate::cmd_gc::ensure_no_live_daemon;
use crate::cmd_workspace::{WorkspaceLocator, resolve_workspace};

#[derive(Debug, Args)]
pub struct MigrateArgs {
    #[command(flatten)]
    locator: WorkspaceLocator,
    /// Convert back to format 2, keeping all history
    #[arg(long, group = "action")]
    to_v2: bool,
    /// Go back to the format 2 backup; history since the migration is lost (needs --yes)
    #[arg(long, group = "action")]
    restore_backup: bool,
    /// Delete the format 2 backup (needs --yes)
    #[arg(long, group = "action")]
    drop_backup: bool,
    /// Confirm an action that cannot be undone
    #[arg(long)]
    yes: bool,
    #[arg(long)]
    json: bool,
}

pub fn run_migrate(args: MigrateArgs) -> Result<()> {
    if args.restore_backup && !args.yes {
        bail!(localized!(
            format,
            "this deletes all history, checkpoints, and branch records made since the migration; your files stay as they are. Add --yes to continue",
            "此操作会丢失迁移之后的全部历史、检查点和分支记录，工作文件不变。确认请加 --yes"
        ));
    }
    if args.drop_backup && !args.yes {
        bail!(localized!(
            format,
            "without the backup, a workspace with merges or chunked large files can never go back to format 2. Add --yes to continue",
            "删除备份后，含有合并或分块大文件的工作区将无法再回到格式 2。确认请加 --yes"
        ));
    }
    let ws = resolve_workspace(&args.locator)?;
    let state_dir = &ws.state_dir;
    ensure_no_live_daemon(state_dir)?;

    if args.drop_backup {
        let dropped = drop_v2_backup(state_dir)?;
        if args.json {
            println!("{}", serde_json::json!({ "dropped": dropped }));
        } else if dropped {
            localized!(println, "format 2 backup deleted", "已删除格式 2 备份");
        } else {
            localized!(println, "there is no format 2 backup", "没有格式 2 备份");
        }
        return Ok(());
    }
    let report = if args.restore_backup {
        restore_v2_backup(state_dir)?
    } else if args.to_v2 {
        migrate_to_v2(state_dir)?
    } else {
        migrate_to_v3(state_dir)?
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_report(&report);
    }
    Ok(())
}

fn print_report(report: &MigrateReport) {
    if report.from == report.to {
        localized!(
            println,
            "workspace already uses format {}",
            "工作区已经是格式 {}",
            report.to
        );
        return;
    }
    localized!(
        println,
        "workspace converted from format {} to {}: {} events",
        "工作区已从格式 {} 转为 {}：事件 {} 个",
        report.from,
        report.to,
        report.events
    );
    if let Some(dir) = &report.backup_dir {
        localized!(println, "format 2 backup: {dir}", "格式 2 备份：{dir}");
    }
    for branch in &report.moved_branches {
        localized!(
            println,
            "branch made since the migration, moved away: {branch}",
            "迁移后新建的分支，目录已移走：{branch}"
        );
    }
}
