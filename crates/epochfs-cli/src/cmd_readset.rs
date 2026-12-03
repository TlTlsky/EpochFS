use anyhow::Result;
use clap::Subcommand;
use epochfs_core::model::{BranchId, SessionId};
use epochfs_core::readset::readset_status;
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    WorkspaceLocator, resolve_target_branch, resolve_workspace, try_flush_branch_daemon,
    validate_identity_flag,
};
use crate::output::print_readset_status;

#[derive(Debug, Subcommand)]
pub enum ReadsetCommand {
    /// Show tracked ReadSet entries and their Fresh/Stale status against the branch tree
    Show {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        all_versions: bool,
        #[arg(long)]
        json: bool,
    },
}

pub fn run_readset(cmd: ReadsetCommand) -> Result<()> {
    match cmd {
        ReadsetCommand::Show {
            locator,
            branch,
            session,
            all_versions,
            json: json_out,
        } => run_readset_show(locator, branch, session, all_versions, json_out),
    }
}

fn run_readset_show(
    locator: WorkspaceLocator,
    branch: Option<String>,
    session: Option<String>,
    all_versions: bool,
    json_out: bool,
) -> Result<()> {
    let session_id = match session {
        Some(s) => {
            validate_identity_flag("--session", &s)?;
            Some(SessionId::new(s))
        }
        None => None,
    };

    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    try_flush_branch_daemon(&state_dir, &target_branch)?;

    let branch_id = BranchId::new(&target_branch);
    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let entries = readset_status(&db, session_id.as_ref(), &branch_id, all_versions)?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&entries)?);
    } else {
        print_readset_status(&entries);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use epochfs_core::cas::{CasConfig, CasStore};
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::model::{ContentHash, RelPath};
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    #[test]
    fn offline_readset_show_returns_entries_and_rejects_empty_session() {
        let dir = std::env::temp_dir().join(format!("epochfs_readset_cli_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let lower = dir.join("lower");
        let state = dir.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"hello").unwrap();

        let (mut journal, _) = Journal::open(&state).unwrap();
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap();
        journal
            .db()
            .upsert_readset_entry(
                &SessionId::new("agy-s1"),
                &branch,
                &RelPath::new("a.txt").unwrap(),
                &ContentHash::of(b"hello"),
                1,
                100,
            )
            .unwrap();
        write_workspace_json(&state, "demo-rs", &lower).unwrap();
        drop(journal);

        let locator = WorkspaceLocator {
            state_dir: Some(state),
            ..Default::default()
        };
        run_readset(ReadsetCommand::Show {
            locator: locator.clone(),
            branch: None,
            session: Some("agy-s1".to_string()),
            all_versions: false,
            json: true,
        })
        .unwrap();
        assert!(
            run_readset(ReadsetCommand::Show {
                locator,
                branch: None,
                session: Some("   ".to_string()),
                all_versions: false,
                json: false,
            })
            .is_err()
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
