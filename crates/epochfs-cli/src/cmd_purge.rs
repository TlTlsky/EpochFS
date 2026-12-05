use anyhow::Result;
use epochfs_core::model::RelPath;
use epochfs_core::security_gc::purge::{PurgeOptions, PurgeReport, run_purge as run_purge_core};

use crate::cmd_gc::ensure_no_live_daemon;
#[cfg(target_os = "linux")]
use crate::cmd_workspace::try_flush_all_reachable_daemons;
use crate::cmd_workspace::{WorkspaceLocator, meta_lower_dir, resolve_workspace};

pub fn run_purge(
    locator: WorkspaceLocator,
    path: String,
    dry_run: bool,
    json_out: bool,
) -> Result<()> {
    let rel_path = RelPath::new(&path)?;
    let (state_dir, meta) = resolve_workspace(&locator)?;
    let lower_dir = meta_lower_dir(&meta)?;

    if dry_run {
        #[cfg(target_os = "linux")]
        try_flush_all_reachable_daemons(&state_dir)?;
    } else {
        ensure_no_live_daemon(&state_dir)?;
    }

    let opts = PurgeOptions {
        path: rel_path,
        dry_run,
        actor_id: None,
        session_id: None,
        tool: None,
    };
    let report = run_purge_core(&state_dir, &lower_dir, &opts)?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_purge_report(&report);
    }
    Ok(())
}

fn print_purge_report(report: &PurgeReport) {
    let seq_str = report
        .purge_event_seq
        .map_or_else(|| "-".to_string(), |s| s.to_string());
    let cps = if report.checkpoints_affected.is_empty() {
        "-".to_string()
    } else {
        report.checkpoints_affected.join(", ")
    };
    println!(
        "purge: path={} dry_run={} purged_objects={} shared_objects_kept={} events_scrubbed={} lost_found_removed={} checkpoints_affected=[{}] purge_event_seq={}",
        report.path,
        report.dry_run,
        report.purged_objects.len(),
        report.shared_objects_kept,
        report.events_scrubbed,
        report.lost_found_removed,
        cps,
        seq_str,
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
    fn cli_run_purge_refuses_existing_and_locked() {
        let dir = std::env::temp_dir().join(format!("epochfs_cli_purge_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let lower = dir.join("lower");
        let state = dir.join("state");
        std::fs::create_dir_all(&lower).unwrap();
        std::fs::write(lower.join("live.txt"), b"live").unwrap();
        write_workspace_json(&state, "cli-purge", &lower).unwrap();

        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &BranchId::new("main"))
                .unwrap();
        }

        let locator = WorkspaceLocator {
            state_dir: Some(state.clone()),
            ..Default::default()
        };
        assert!(run_purge(locator.clone(), "live.txt".into(), false, true).is_err());

        {
            let _held = Journal::open(&state).unwrap();
            assert!(run_purge(locator.clone(), "absent.txt".into(), false, true).is_err());
        }

        run_purge(locator, "absent.txt".into(), false, true).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
