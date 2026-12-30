use anyhow::{Result, bail};
use clap::Subcommand;
use epochfs_core::model::BranchId;
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
use epochfs_core::version::{
    CheckpointOptions, create_checkpoint_with_journal, validate_checkpoint_name,
};
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    OfflineUse, WorkspaceLocator, resolve_workspace, run_branch_daemon_or_offline,
    try_flush_branch_daemon, validate_identity_pair,
};
use crate::output::{print_checkpoint_list, print_checkpoint_record};

#[derive(Debug, Subcommand)]
pub enum CheckpointCommand {
    /// Create a named checkpoint on a branch
    Create {
        #[command(flatten)]
        locator: WorkspaceLocator,
        name: String,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        note: Option<String>,
        #[arg(long, requires = "session")]
        actor: Option<String>,
        #[arg(long, requires = "actor")]
        session: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List checkpoints in the workspace
    List {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, conflicts_with = "branch")]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    /// Inspect full metadata and in-flight open handles for a checkpoint
    Inspect {
        #[command(flatten)]
        locator: WorkspaceLocator,
        name: String,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
    },
}

pub fn run_checkpoint(cmd: CheckpointCommand) -> Result<()> {
    match cmd {
        CheckpointCommand::Create {
            locator,
            name,
            branch,
            note,
            actor,
            session,
            json: json_out,
        } => run_checkpoint_create(locator, name, branch, note, actor, session, json_out),
        CheckpointCommand::List {
            locator,
            branch,
            all,
            json: json_out,
        } => run_checkpoint_list(locator, branch, all, json_out),
        CheckpointCommand::Inspect {
            locator,
            name,
            branch,
            json: json_out,
        } => run_checkpoint_inspect(locator, name, branch, json_out),
    }
}

fn run_checkpoint_create(
    locator: WorkspaceLocator,
    name: String,
    branch: Option<String>,
    note: Option<String>,
    actor: Option<String>,
    session: Option<String>,
    json_out: bool,
) -> Result<()> {
    validate_checkpoint_name(&name)?;
    let identity = validate_identity_pair(actor, session)?;
    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    let branch_id = BranchId::new(&target_branch);

    let (actor_id, session_id) = match identity {
        Some((a, s)) => (Some(a), Some(s)),
        None => (None, None),
    };

    let req = DaemonRequest::CheckpointCreate {
        name: name.clone(),
        note: note.clone(),
        actor_id: actor_id.clone(),
        session_id: session_id.clone(),
    };
    let work_dir = ws.work_dir(&target_branch)?;
    let cp = run_branch_daemon_or_offline(
        &ws.state_dir,
        &branch_id,
        &req,
        &work_dir,
        OfflineUse::RecordFiles,
        |resp| match resp {
            DaemonResponse::CheckpointCreated { checkpoint } => Ok(checkpoint),
            other => bail!("unexpected daemon response to CheckpointCreate: {other:?}"),
        },
        |journal| {
            let opts = CheckpointOptions {
                name,
                note,
                actor_id,
                session_id,
                ..Default::default()
            };
            Ok(create_checkpoint_with_journal(journal, &branch_id, &opts)?)
        },
    )?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&cp)?);
    } else {
        print_checkpoint_record(&cp, true);
    }
    Ok(())
}

fn run_checkpoint_list(
    locator: WorkspaceLocator,
    branch: Option<String>,
    all: bool,
    json_out: bool,
) -> Result<()> {
    let ws = resolve_workspace(&locator)?;
    let branch_filter = ws.resolve_branch_filter_and_flush(branch, all, false)?;

    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    let checkpoints = db.list_checkpoints(branch_filter.as_ref())?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&checkpoints)?);
    } else {
        print_checkpoint_list(&checkpoints);
    }
    Ok(())
}

fn run_checkpoint_inspect(
    locator: WorkspaceLocator,
    name: String,
    branch: Option<String>,
    json_out: bool,
) -> Result<()> {
    validate_checkpoint_name(&name)?;
    let ws = resolve_workspace(&locator)?;
    let explicit_branch = branch.is_some();
    let target_branch = ws.target_branch(branch)?;
    let branch_id = BranchId::new(&target_branch);

    try_flush_branch_daemon(&ws.state_dir, &target_branch)?;

    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    let cp = if explicit_branch {
        db.get_checkpoint(&branch_id, &name)?
    } else {
        match db.get_checkpoint(&branch_id, &name)? {
            Some(found) => Some(found),
            None => db.resolve_checkpoint_with_ancestors(&branch_id, &name)?,
        }
    };
    let cp = cp.ok_or_else(|| {
        anyhow::anyhow!("checkpoint '{name}' not found on branch '{target_branch}'")
    })?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&cp)?);
    } else {
        print_checkpoint_record(&cp, true);
    }
    Ok(())
}
