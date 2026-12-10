use anyhow::{Result, bail};
use clap::Subcommand;
use epochfs_core::model::{BranchId, CheckpointRecord};
use epochfs_core::version::{
    CheckpointOptions, create_checkpoint_with_journal, validate_checkpoint_name,
};
use epochfs_core::wal_meta::MetaDb;
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{DaemonRequest, DaemonResponse};

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{BranchDaemonCall, try_send_branch_daemon_request};
use crate::cmd_workspace::{
    WorkspaceLocator, detect_mounted_branch, open_offline_branch_journal, resolve_target_branch,
    resolve_workspace, try_flush_all_reachable_daemons, try_flush_branch_daemon,
    validate_identity_pair, validate_ws_name,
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
    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    let branch_id = BranchId::new(&target_branch);

    let (actor_id, session_id) = match identity {
        Some((a, s)) => (Some(a), Some(s)),
        None => (None, None),
    };

    #[cfg(target_os = "linux")]
    let cp_opt: Option<CheckpointRecord> = {
        let req = DaemonRequest::CheckpointCreate {
            name: name.clone(),
            note: note.clone(),
            actor_id: actor_id.clone(),
            session_id: session_id.clone(),
        };
        match try_send_branch_daemon_request(&state_dir, &target_branch, &req)? {
            BranchDaemonCall::Responded(DaemonResponse::CheckpointCreated { checkpoint }) => {
                Some(checkpoint)
            }
            BranchDaemonCall::Responded(DaemonResponse::Error { message }) => {
                bail!("{message}")
            }
            BranchDaemonCall::Responded(other) => {
                bail!("unexpected daemon response to CheckpointCreate: {other:?}")
            }
            BranchDaemonCall::Unreachable => None,
        }
    };
    #[cfg(not(target_os = "linux"))]
    let cp_opt: Option<CheckpointRecord> = None;

    let cp = match cp_opt {
        Some(cp) => cp,
        None => {
            let mut journal = open_offline_branch_journal(&state_dir, &branch_id)?;
            if target_branch != "main" && journal.db().get_branch(&branch_id)?.is_none() {
                bail!("branch '{target_branch}' does not exist; run `epochfs fork` first");
            }
            let opts = CheckpointOptions {
                name,
                note,
                actor_id,
                session_id,
                ..Default::default()
            };
            create_checkpoint_with_journal(&mut journal, &branch_id, &opts)?
        }
    };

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
    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let branch_filter: Option<BranchId> = if all {
        None
    } else if let Some(b) = branch {
        validate_ws_name(&b)?;
        Some(BranchId::new(b))
    } else if let Some(ref mnt) = locator.mount {
        match detect_mounted_branch(&state_dir, mnt) {
            Some(detected) if detected != "main" => Some(BranchId::new(detected)),
            _ => None,
        }
    } else {
        None
    };

    match &branch_filter {
        Some(b) => try_flush_branch_daemon(&state_dir, b.as_str())?,
        None => try_flush_all_reachable_daemons(&state_dir)?,
    }

    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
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
    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let explicit_branch = branch.is_some();
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    let branch_id = BranchId::new(&target_branch);

    try_flush_branch_daemon(&state_dir, &target_branch)?;

    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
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
