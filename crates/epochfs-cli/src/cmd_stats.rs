use std::path::Path;

use anyhow::Result;
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, EpochError};
use epochfs_core::version::{
    branch_work_dir as resolve_core_branch_work_dir, collect_workspace_stats,
};
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    WorkspaceLocator, resolve_workspace, try_flush_all_reachable_daemons,
};
use crate::output::print_stats;

const BASELINE: &str = "stats-baseline.json";

/// Only the initial seed is a valid reference. Never take a new snapshot on re-init.
#[cfg(any(target_os = "linux", test))]
pub fn record_baseline(state_dir: &Path, db: &MetaDb) -> Result<()> {
    let stats = collect_workspace_stats(state_dir, &BranchId::new("main"))?;
    if stats.total_events != 0 {
        return Ok(());
    }
    // Include tracked symlink targets, which also occupy CAS objects.
    let seed: u64 = db.conn().query_row(
        "SELECT COALESCE(SUM(size),0) FROM tree_entries WHERE branch_id='main' AND blake3 IS NOT NULL",
        [], |row| row.get::<_, i64>(0),
    )?.try_into()?;
    let baseline = serde_json::json!({
        "seed_logical_bytes": seed,
        "cas_after_init_bytes": stats.cas_physical_bytes,
    });
    epochfs_core::write_private_file_atomic(
        &state_dir.join(BASELINE),
        &serde_json::to_vec(&baseline)?,
        0o600,
    )?;
    Ok(())
}

fn saving(physical: u64, logical: u64) -> Option<f64> {
    (logical != 0).then(|| (1.0 - physical as f64 / logical as f64) * 100.0)
}

fn dedup_metrics(state_dir: &Path, physical: u64) -> Result<serde_json::Value> {
    // CAS is shared by all branches. Use the same scope for the denominator.
    let writes: Option<u64> = match MetaDb::open_read_only(state_dir.join("meta.db")) {
        Ok(db) => Some(
            db.conn()
                .query_row(
                    "SELECT COALESCE(SUM(json_extract(after_state, '$.size')), 0)
             FROM events WHERE op IN ('Create','Write','Truncate','Symlink')",
                    [],
                    |row| row.get::<_, i64>(0),
                )?
                .try_into()?,
        ),
        Err(EpochError::NotFound(_)) => None,
        Err(err) => return Err(err.into()),
    };
    let path = state_dir.join(BASELINE);
    let baseline: serde_json::Value = match std::fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_file() => serde_json::from_slice(&std::fs::read(path)?)?,
        Ok(_) => anyhow::bail!("invalid stats baseline file"),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => serde_json::Value::Null,
        Err(err) => return Err(err.into()),
    };
    let seed = baseline["seed_logical_bytes"].as_u64();
    let initial = baseline["cas_after_init_bytes"].as_u64();
    let total = seed
        .zip(writes)
        .and_then(|(s, w)| saving(physical, s.checked_add(w)?));
    let delta = initial
        .zip(writes)
        .and_then(|(i, w)| saving(physical.saturating_sub(i), w));
    Ok(serde_json::json!({
        "seed_logical_bytes": seed,
        "cas_after_init_bytes": initial,
        "write_naive_bytes": writes,
        "dedup_saving_total_pct": total,
        "dedup_saving_delta_pct": delta,
    }))
}

pub fn run_stats(locator: WorkspaceLocator, branch: Option<String>, json_out: bool) -> Result<()> {
    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    try_flush_all_reachable_daemons(&ws.state_dir)?;

    let branch_id = BranchId::new(target_branch);
    let stats = collect_workspace_stats(&ws.state_dir, &branch_id)?;
    let work_dir = resolve_core_branch_work_dir(&ws.state_dir, &ws.meta.lower_dir, &branch_id);
    let router = PathRouter::load(&work_dir)?;
    let rules = router.rules();
    let metrics = dedup_metrics(&ws.state_dir, stats.cas_physical_bytes)?;

    if json_out {
        let mut payload = serde_json::to_value(&stats)?;
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("bypass_rules".to_string(), serde_json::to_value(rules)?);
            if let serde_json::Value::Object(values) = metrics {
                obj.extend(values);
            }
        }
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        print_stats(&stats, rules);
        let pct = |key: &str| {
            metrics[key]
                .as_f64()
                .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.2}%"))
        };
        localized!(
            println,
            "workspace dedup savings: total={} delta={}",
            "工作区去重节省率：全生命周期={}，运行期增量={}",
            pct("dedup_saving_total_pct"),
            pct("dedup_saving_delta_pct")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let p = std::env::temp_dir()
                .join(format!("epochfs_stats_{name}_{}_{id}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn branch_stats_loads_branch_specific_epochfsignore() {
        let dir = TestDir::new("ignore");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        let fork_dir = state.join("forks/branch-a");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&fork_dir).unwrap();

        fs::write(lower.join(".epochfsignore"), "*.main_only\n").unwrap();
        fs::write(fork_dir.join(".epochfsignore"), "*.branch_only\n").unwrap();

        let main_work = resolve_core_branch_work_dir(&state, &lower, &BranchId::new("main"));
        let branch_work = resolve_core_branch_work_dir(&state, &lower, &BranchId::new("branch-a"));

        let main_rules = PathRouter::load(&main_work).unwrap().rules().to_vec();
        let branch_rules = PathRouter::load(&branch_work).unwrap().rules().to_vec();

        assert!(main_rules.contains(&"*.main_only".to_string()));
        assert!(!main_rules.contains(&"*.branch_only".to_string()));
        assert!(branch_rules.contains(&"*.branch_only".to_string()));
        assert!(!branch_rules.contains(&"*.main_only".to_string()));
    }
}
