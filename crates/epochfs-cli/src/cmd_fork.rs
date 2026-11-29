use anyhow::{Result, bail};
use epochfs_core::model::BranchId;
use epochfs_core::version::{ForkOptions, RevisionSpec, RevisionTarget, fork_branch};
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    WorkspaceLocator, meta_lower_dir, resolve_target_branch, resolve_workspace,
    try_flush_all_reachable_daemons, try_flush_branch_daemon, validate_identity_pair,
    validate_ws_name,
};
use crate::output::{print_branch_record, print_branches};

#[allow(clippy::too_many_arguments)]
pub fn run_fork(
    locator: WorkspaceLocator,
    rev: String,
    name: String,
    branch: Option<String>,
    actor: Option<String>,
    session: Option<String>,
    json_out: bool,
) -> Result<()> {
    validate_ws_name(&name)?;
    if name == "main" {
        bail!("cannot fork a branch named 'main'");
    }
    let identity = validate_identity_pair(actor, session)?;
    let spec = RevisionSpec::parse(&rev)?;
    if spec.target == RevisionTarget::Work {
        bail!("cannot fork from @work; commit or checkpoint first");
    }

    let (state_dir, meta) = resolve_workspace(&locator)?;
    let lower_dir = meta_lower_dir(&meta)?;
    let source_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    let source_branch_id = BranchId::new(&source_branch);

    let flush_branch = spec
        .branch
        .as_ref()
        .unwrap_or(&source_branch_id)
        .as_str()
        .to_owned();
    try_flush_branch_daemon(&state_dir, &flush_branch)?;

    let (actor_id, session_id) = match identity {
        Some((a, s)) => (Some(a), Some(s)),
        None => (None, None),
    };
    let opts = ForkOptions {
        new_branch: name,
        source_rev: rev,
        actor_id,
        session_id,
        tool: None,
        trust_level: None,
        evidence: None,
    };
    let record = fork_branch(&state_dir, &lower_dir, &source_branch_id, &opts)?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&record)?);
    } else {
        print_branch_record(&record);
    }
    Ok(())
}

pub fn run_branches(locator: WorkspaceLocator, json_out: bool) -> Result<()> {
    let (state_dir, _meta) = resolve_workspace(&locator)?;
    try_flush_all_reachable_daemons(&state_dir)?;
    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let branches = db.list_branches()?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&branches)?);
    } else {
        print_branches(&branches);
    }
    Ok(())
}
