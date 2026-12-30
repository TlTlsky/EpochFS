use std::path::Path;

use anyhow::{Result, bail};
use epochfs_core::model::BranchId;
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
use epochfs_core::security_gc::gc::{GcOptions, GcReport, run_gc as run_gc_core};

use crate::cmd_workspace::{
    BranchDaemonCall, WorkspaceLocator, list_fork_branches, resolve_workspace,
    try_flush_all_reachable_daemons, try_send_branch_daemon_request, validate_ws_name,
};

pub fn run_gc(
    locator: WorkspaceLocator,
    branch: Option<String>,
    dry_run: bool,
    grace_secs: u64,
    keep_events: Option<u64>,
    json_out: bool,
) -> Result<()> {
    let ws = resolve_workspace(&locator)?;
    let branch_id = match branch {
        Some(b) => {
            validate_ws_name(&b)?;
            Some(BranchId::new(b))
        }
        None => None,
    };

    if dry_run {
        try_flush_all_reachable_daemons(&ws.state_dir)?;
    } else {
        try_flush_all_reachable_daemons(&ws.state_dir)?;
        ensure_no_live_daemon(&ws.state_dir)?;
    }

    let opts = GcOptions {
        branch: branch_id,
        dry_run,
        grace_secs,
        keep_events,
    };
    let report = run_gc_core(&ws.state_dir, &opts)?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_gc_report(&report);
    }
    Ok(())
}

pub(crate) fn ensure_no_live_daemon(state_dir: &Path) -> Result<()> {
    if let Some(live_branch) = find_live_daemon_branch(state_dir)? {
        bail!(
            "workspace is currently mounted (branch '{live_branch}' daemon is live); unmount before running gc/purge"
        );
    }
    Ok(())
}

fn find_live_daemon_branch(state_dir: &Path) -> Result<Option<String>> {
    for branch in std::iter::once("main".to_string()).chain(list_fork_branches(state_dir)?) {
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
    localized!(
        println,
        "gc: dry_run={} objects_scanned={} live_objects={} deleted_objects={} deleted_bytes={} skipped_recent={} tombstoned={}",
        "垃圾回收：试运行={} 扫描对象={} 存活对象={} 删除对象={} 释放字节={} 近期保留={} 墓碑对象={}",
        report.dry_run,
        report.objects_scanned,
        report.live_objects,
        report.deleted_objects,
        report.deleted_bytes,
        report.skipped_recent,
        report.tombstoned,
    );
    if report.deleted_manifests > 0 {
        localized!(
            println,
            "gc: deleted_manifests={}",
            "垃圾回收：删除大文件块清单={}",
            report.deleted_manifests,
        );
    }
    if report.unreadable_manifests > 0 {
        localized!(
            println,
            "warning: {} chunk manifest(s) cannot be read, so no object was deleted; run 'epochfs fsck --verify-content' for details",
            "警告：{} 份大文件块清单无法读取，本次没有删除任何对象；请运行 epochfs fsck --verify-content 查看详情",
            report.unreadable_manifests,
        );
    }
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
