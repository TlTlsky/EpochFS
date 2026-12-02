use anyhow::{Context, Result, bail};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, EpochError};
use epochfs_core::wal_meta::{
    FsckMode, FsckReport, Journal, MetaDb, RecoveryOptions, recover_branch, verify_online,
};
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{DaemonRequest, DaemonResponse};
use serde_json::Value;

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{BranchDaemonCall, try_send_branch_daemon_request};
use crate::cmd_workspace::{
    WorkspaceLocator, branch_work_dir, resolve_target_branch, resolve_workspace, validate_ws_name,
};
use crate::output::print_fsck_report;

pub fn run_fsck(
    locator: WorkspaceLocator,
    branch: Option<String>,
    json_out: bool,
    check_only: bool,
    verify_content: bool,
) -> Result<bool> {
    let (state_dir, meta) = resolve_workspace(&locator)?;
    let ws_id = meta
        .get("ws_id")
        .and_then(Value::as_str)
        .context("workspace.json missing ws_id")?
        .to_string();
    validate_ws_name(&ws_id)?;

    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    let branch_id = BranchId::new(&target_branch);
    let work_dir = branch_work_dir(&state_dir, &meta, &target_branch)?;

    let (mut report, online_mounted) = execute_fsck(
        &state_dir,
        &work_dir,
        &branch_id,
        check_only,
        verify_content,
    )?;

    if report.ws_id.is_none() {
        report.ws_id = Some(ws_id);
    }

    if online_mounted {
        let note = format!(
            "note: branch '{target_branch}' is currently mounted; running read-only online verification (repair requires unmount)"
        );
        if json_out {
            eprintln!("{note}");
        } else {
            println!("{note}");
        }
    }

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_fsck_report(&report);
    }

    Ok(report.ok)
}

fn execute_fsck(
    state_dir: &std::path::Path,
    work_dir: &std::path::Path,
    branch_id: &BranchId,
    check_only: bool,
    verify_content: bool,
) -> Result<(FsckReport, bool)> {
    #[cfg(target_os = "linux")]
    let daemon_alive = matches!(
        try_send_branch_daemon_request(state_dir, branch_id.as_str(), &DaemonRequest::Ping)?,
        BranchDaemonCall::Responded(DaemonResponse::Pong { .. })
    );
    #[cfg(not(target_os = "linux"))]
    let daemon_alive = false;

    if daemon_alive {
        let report = verify_online(
            state_dir,
            work_dir,
            branch_id,
            &RecoveryOptions {
                mode: FsckMode::OnlineVerify,
                verify_content,
            },
        )?;
        return Ok((report, true));
    }

    match Journal::open_for_branch(state_dir, branch_id) {
        Ok((mut journal, open_report)) => {
            if branch_id.as_str() != "main" && journal.db().get_branch(branch_id)?.is_none() {
                bail!("branch '{branch_id}' does not exist; run `epochfs fork` first");
            }
            let cas = CasStore::open(state_dir, CasConfig::default())?;
            let router = PathRouter::load(work_dir)?;
            let mode = if check_only {
                FsckMode::OfflineCheck
            } else {
                FsckMode::OfflineRepair
            };
            let report = recover_branch(
                &mut journal,
                &open_report,
                state_dir,
                work_dir,
                branch_id,
                &cas,
                &router,
                &RecoveryOptions {
                    mode,
                    verify_content,
                },
            )?;
            Ok((report, false))
        }
        Err(EpochError::Conflict(_)) => {
            if branch_id.as_str() != "main" {
                let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
                if db.get_branch(branch_id)?.is_none() {
                    bail!("branch '{branch_id}' does not exist; run `epochfs fork` first");
                }
            }
            let report = verify_online(
                state_dir,
                work_dir,
                branch_id,
                &RecoveryOptions {
                    mode: FsckMode::OnlineVerify,
                    verify_content,
                },
            )?;
            Ok((report, true))
        }
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "epochfs_fsck_cli_{name}_{}_{seq}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn offline_fsck_selects_repair_and_check_only_and_detects_busy_lock() {
        let dir = TestDir::new("modes");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"hello\n").unwrap();

        let (mut journal, _) = Journal::open(&state).unwrap();
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();
        write_workspace_json(&state, "demo-fsck", &lower).unwrap();
        drop(journal);

        // Offline repair when lock is free.
        let (rep_repair, online) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(!online);
        assert_eq!(rep_repair.mode, FsckMode::OfflineRepair);
        assert!(rep_repair.ok);

        // Offline check-only when lock is free.
        let (rep_check, online) = execute_fsck(&state, &lower, &branch_id, true, true).unwrap();
        assert!(!online);
        assert_eq!(rep_check.mode, FsckMode::OfflineCheck);
        assert!(rep_check.ok);

        // Busy branch lock falls back to OnlineVerify without mutating.
        let (_held_journal, _) = Journal::open_for_branch(&state, &branch_id).unwrap();
        let (rep_online, online) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(online);
        assert_eq!(rep_online.mode, FsckMode::OnlineVerify);
    }
}
