use anyhow::{Result, bail};
use clap::Args;
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::BranchId;
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
use epochfs_core::version::{RestoreOptions, RevisionSpec, RevisionTarget, restore_with_journal};

use crate::cmd_workspace::{
    OfflineUse, WorkspaceLocator, parse_rel_paths, resolve_workspace, run_branch_daemon_or_offline,
    validate_identity_pair,
};
use crate::output::print_restore_report;

#[derive(Debug, Clone, Args)]
pub struct RollbackArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    pub rev: String,
    #[arg(long)]
    pub branch: Option<String>,
    #[arg(long)]
    pub force: bool,
    #[arg(long, requires = "session")]
    pub actor: Option<String>,
    #[arg(long, requires = "actor")]
    pub session: Option<String>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, Args)]
pub struct RestoreArgs {
    #[command(flatten)]
    pub base: RollbackArgs,
    #[arg(long, value_delimiter = ',')]
    pub paths: Vec<String>,
}

impl From<RollbackArgs> for RestoreArgs {
    fn from(base: RollbackArgs) -> Self {
        Self {
            base,
            paths: Vec::new(),
        }
    }
}

pub fn run_restore(args: RestoreArgs, is_rollback: bool) -> Result<()> {
    let base = args.base;
    let identity = validate_identity_pair(base.actor, base.session)?;
    let spec = RevisionSpec::parse(&base.rev)?;
    if spec.target == RevisionTarget::Work {
        bail!("cannot restore working tree to @work");
    }
    let parsed_paths = parse_rel_paths(&args.paths)?;

    let ws = resolve_workspace(&base.locator)?;
    let target_branch = ws.target_branch(base.branch)?;
    let branch_id = BranchId::new(&target_branch);
    let (actor_id, session_id) = match identity {
        Some((a, s)) => (Some(a), Some(s)),
        None => (None, None),
    };

    let req = DaemonRequest::Restore {
        rev: base.rev.clone(),
        paths: parsed_paths.clone(),
        force: base.force,
        is_rollback,
        actor_id: actor_id.clone(),
        session_id: session_id.clone(),
    };
    let work_dir = ws.work_dir(&target_branch)?;
    let report = run_branch_daemon_or_offline(
        &ws.state_dir,
        &branch_id,
        &req,
        &work_dir,
        OfflineUse::ReplaceFiles,
        |resp| match resp {
            DaemonResponse::Restored { report } => Ok(report),
            other => bail!("unexpected daemon response to Restore: {other:?}"),
        },
        |journal| {
            let cas = CasStore::open(&ws.state_dir, CasConfig::default())?;
            let router = PathRouter::load(&work_dir)?;
            let opts = RestoreOptions {
                rev: base.rev,
                paths: parsed_paths,
                force: base.force,
                is_rollback,
                actor_id,
                session_id,
                ..Default::default()
            };
            Ok(restore_with_journal(
                journal, &work_dir, &branch_id, &cas, &router, &opts,
            )?)
        },
    )?;

    if base.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_restore_report(&report, base.force);
    }
    Ok(())
}
