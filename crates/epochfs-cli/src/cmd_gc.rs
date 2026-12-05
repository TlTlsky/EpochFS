#[cfg(target_os = "linux")]
use std::fs;
use std::path::Path;

use anyhow::Result;
#[cfg(target_os = "linux")]
use anyhow::bail;
use epochfs_core::model::BranchId;
use epochfs_core::security_gc::gc::{GcOptions, GcReport, run_gc as run_gc_core};
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{DaemonRequest, DaemonResponse};

#[cfg(target_os = "linux")]
use crate::cmd_workspace::{
    BranchDaemonCall, try_flush_all_reachable_daemons, try_send_branch_daemon_request,
};
use crate::cmd_workspace::{WorkspaceLocator, resolve_workspace, validate_ws_name};

pub fn run_gc(
    locator: WorkspaceLocator,
    branch: Option<String>,
    dry_run: bool,
    grace_secs: u64,
    keep_events: Option<u64>,
    json_out: bool,
) -> Result<()> {
    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let branch_id = match branch {
        Some(b) => {
            validate_ws_name(&b)?;
            Some(BranchId::new(b))
        }
        None => None,
    };

    if dry_run {
        #[cfg(target_os = "linux")]
        try_flush_all_reachable_daemons(&state_dir)?;
    } else {
        ensure_no_live_daemon(&state_dir)?;
    }

    let opts = GcOptions {
        branch: branch_id,
        dry_run,
        grace_secs,
        keep_events,
    };
    let report = run_gc_core(&state_dir, &opts)?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_gc_report(&report);
    }
    Ok(())
}

pub(crate) fn ensure_no_live_daemon(state_dir: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        if let Some(live_branch) = find_live_daemon_branch(state_dir)? {
            bail!(
                "workspace is currently mounted (branch '{live_branch}' daemon is live); unmount before running gc/purge"
            );
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = state_dir;
    Ok(())
}

#[cfg(target_os = "linux")]
fn find_live_daemon_branch(state_dir: &Path) -> Result<Option<String>> {
    if matches!(
        try_send_branch_daemon_request(state_dir, "main", &DaemonRequest::Ping)?,
        BranchDaemonCall::Responded(DaemonResponse::Pong { .. })
    ) {
        return Ok(Some("main".to_string()));
    }
    let forks_dir = state_dir.join("forks");
    let Ok(meta) = fs::symlink_metadata(&forks_dir) else {
        return Ok(None);
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(None);
    }
    let mut branches = Vec::new();
    for entry in fs::read_dir(&forks_dir)? {
        let entry = entry?;
        let path = entry.path();
        let Ok(entry_meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if entry_meta.file_type().is_symlink() || !entry_meta.is_dir() {
            continue;
        }
        if let Some(name) = entry.file_name().to_str()
            && name != "main"
            && validate_ws_name(name).is_ok()
        {
            branches.push(name.to_owned());
        }
    }
    branches.sort();
    for branch in branches {
        if matches!(
            try_send_branch_daemon_request(state_dir, &branch, &DaemonRequest::Ping)?,
            BranchDaemonCall::Responded(DaemonResponse::Pong { .. })
        ) {
            return Ok(Some(branch));
        }
    }
    Ok(None)
}

fn print_gc_report(report: &GcReport) {
    println!(
        "gc: dry_run={} objects_scanned={} live_objects={} deleted_objects={} deleted_bytes={} skipped_recent={} tombstoned={}",
        report.dry_run,
        report.objects_scanned,
        report.live_objects,
        report.deleted_objects,
        report.deleted_bytes,
        report.skipped_recent,
        report.tombstoned,
    );
}

#[cfg(test)]
mod tests {
    use epochfs_core::cas::{CasConfig, CasStore};
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::model::BranchId;
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    #[test]
    fn cli_run_gc_collects_orphan_and_refuses_when_locked() {
        let dir = std::env::temp_dir().join(format!("epochfs_cli_gc_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let lower = dir.join("lower");
        let state = dir.join("state");
        std::fs::create_dir_all(&lower).unwrap();
        std::fs::write(lower.join("a.txt"), b"hello").unwrap();
        write_workspace_json(&state, "cli-gc", &lower).unwrap();

        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &BranchId::new("main"))
                .unwrap();
        }
        let orphan = cas.put_bytes(b"orphan-cli-gc").unwrap().hash;
        assert!(cas.contains(&orphan));

        let locator = WorkspaceLocator {
            state_dir: Some(state.clone()),
            ..Default::default()
        };
        run_gc(locator.clone(), None, true, 0, None, true).unwrap();
        assert!(cas.contains(&orphan));

        run_gc(locator.clone(), None, false, 0, None, true).unwrap();
        assert!(!cas.contains(&orphan));

        let _held = Journal::open(&state).unwrap();
        assert!(run_gc(locator, None, false, 0, None, false).is_err());

        drop(_held);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
