use anyhow::Result;
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::BranchId;
use epochfs_core::version::{
    branch_work_dir as resolve_core_branch_work_dir, collect_workspace_stats,
};

use crate::cmd_workspace::{
    WorkspaceLocator, meta_lower_dir, resolve_target_branch, resolve_workspace,
    try_flush_branch_daemon,
};
use crate::output::print_stats;

pub fn run_stats(locator: WorkspaceLocator, branch: Option<String>, json_out: bool) -> Result<()> {
    let (state_dir, meta) = resolve_workspace(&locator)?;
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    try_flush_branch_daemon(&state_dir, &target_branch)?;

    let lower_dir = meta_lower_dir(&meta)?;
    let branch_id = BranchId::new(target_branch);
    let stats = collect_workspace_stats(&state_dir, &branch_id)?;
    let work_dir = resolve_core_branch_work_dir(&state_dir, &lower_dir, &branch_id);
    let router = PathRouter::load(&work_dir)?;
    let rules = router.rules();

    if json_out {
        let mut payload = serde_json::to_value(&stats)?;
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("bypass_rules".to_string(), serde_json::to_value(rules)?);
        }
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        print_stats(&stats, rules);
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
