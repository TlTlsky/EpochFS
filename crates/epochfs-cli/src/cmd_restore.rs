use anyhow::{Result, bail};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, RestoreReport};
use epochfs_core::version::{RestoreOptions, RevisionSpec, RevisionTarget, restore_with_journal};
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{DaemonRequest, DaemonResponse};

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{BranchDaemonCall, try_send_branch_daemon_request};
use crate::cmd_workspace::{
    WorkspaceLocator, branch_work_dir, open_offline_branch_journal, parse_rel_paths,
    resolve_target_branch, resolve_workspace, validate_identity_pair,
};
use crate::output::print_restore_report;

#[allow(clippy::too_many_arguments)]
pub fn run_restore(
    locator: WorkspaceLocator,
    rev: String,
    branch: Option<String>,
    paths: Vec<String>,
    force: bool,
    is_rollback: bool,
    actor: Option<String>,
    session: Option<String>,
    json_out: bool,
) -> Result<()> {
    let identity = validate_identity_pair(actor, session)?;
    let spec = RevisionSpec::parse(&rev)?;
    if spec.target == RevisionTarget::Work {
        bail!("cannot restore working tree to @work");
    }
    let parsed_paths = parse_rel_paths(&paths)?;

    let (state_dir, meta) = resolve_workspace(&locator)?;
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    let branch_id = BranchId::new(&target_branch);

    let (actor_id, session_id) = match identity {
        Some((a, s)) => (Some(a), Some(s)),
        None => (None, None),
    };

    #[cfg(target_os = "linux")]
    let report_opt: Option<RestoreReport> = {
        let req = DaemonRequest::Restore {
            rev: rev.clone(),
            paths: parsed_paths.clone(),
            force,
            is_rollback,
            actor_id: actor_id.clone(),
            session_id: session_id.clone(),
        };
        match try_send_branch_daemon_request(&state_dir, &target_branch, &req)? {
            BranchDaemonCall::Responded(DaemonResponse::Restored { report }) => Some(report),
            BranchDaemonCall::Responded(DaemonResponse::Error { message }) => {
                bail!("{message}")
            }
            BranchDaemonCall::Responded(other) => {
                bail!("unexpected daemon response to Restore: {other:?}")
            }
            BranchDaemonCall::Unreachable => None,
        }
    };
    #[cfg(not(target_os = "linux"))]
    let report_opt: Option<RestoreReport> = None;

    let report = match report_opt {
        Some(r) => r,
        None => {
            let mut journal = open_offline_branch_journal(&state_dir, &branch_id)?;
            if target_branch != "main" && journal.db().get_branch(&branch_id)?.is_none() {
                bail!("branch '{target_branch}' does not exist; run `epochfs fork` first");
            }
            let work_dir = branch_work_dir(&state_dir, &meta, &target_branch)?;
            let cas = CasStore::open(&state_dir, CasConfig::default())?;
            let router = PathRouter::load(&work_dir)?;
            let opts = RestoreOptions {
                rev,
                paths: parsed_paths,
                force,
                is_rollback,
                actor_id,
                session_id,
                ..Default::default()
            };
            restore_with_journal(&mut journal, &work_dir, &branch_id, &cas, &router, &opts)?
        }
    };

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_restore_report(&report, force);
    }
    Ok(())
}
