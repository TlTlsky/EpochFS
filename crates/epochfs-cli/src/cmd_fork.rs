use anyhow::{Result, bail};
use clap::Args;
use epochfs_core::model::BranchId;
use epochfs_core::version::{ForkOptions, RevisionSpec, RevisionTarget, fork_branch};
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    WorkspaceLocator, resolve_workspace, try_flush_all_reachable_daemons, try_flush_branch_daemon,
    validate_identity_pair, validate_ws_name,
};
use crate::output::{print_branch_record, print_branches};

#[derive(Debug, Clone, Args)]
pub struct ForkArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    pub rev: String,
    #[arg(long)]
    pub name: String,
    #[arg(long)]
    pub branch: Option<String>,
    #[arg(long, requires = "session")]
    pub actor: Option<String>,
    #[arg(long, requires = "actor")]
    pub session: Option<String>,
    #[arg(long)]
    pub json: bool,
}

pub fn run_fork(args: ForkArgs) -> Result<()> {
    validate_ws_name(&args.name)?;
    if args.name == "main" {
        bail!("cannot fork a branch named 'main'");
    }
    let identity = validate_identity_pair(args.actor, args.session)?;
    let spec = RevisionSpec::parse(&args.rev)?;
    if spec.target == RevisionTarget::Work {
        bail!("cannot fork from @work; commit or checkpoint first");
    }

    let ws = resolve_workspace(&args.locator)?;
    let source_branch = ws.target_branch(args.branch)?;
    let source_branch_id = BranchId::new(&source_branch);

    let flush_branch = spec
        .branch
        .as_ref()
        .unwrap_or(&source_branch_id)
        .as_str()
        .to_owned();
    try_flush_branch_daemon(&ws.state_dir, &flush_branch)?;

    let (actor_id, session_id) = match identity {
        Some((a, s)) => (Some(a), Some(s)),
        None => (None, None),
    };
    let opts = ForkOptions {
        new_branch: args.name,
        source_rev: args.rev,
        actor_id,
        session_id,
        tool: None,
        trust_level: None,
        evidence: None,
    };
    let record = fork_branch(&ws.state_dir, &ws.meta.lower_dir, &source_branch_id, &opts)?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&record)?);
    } else {
        print_branch_record(&record);
    }
    Ok(())
}

pub fn run_branches(locator: WorkspaceLocator, json_out: bool) -> Result<()> {
    let ws = resolve_workspace(&locator)?;
    try_flush_all_reachable_daemons(&ws.state_dir)?;
    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    let branches = db.list_branches()?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&branches)?);
    } else {
        print_branches(&branches);
    }
    Ok(())
}
