use anyhow::Result;
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::BranchId;
use epochfs_core::version::collect_workspace_stats;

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
    let router = PathRouter::load(&lower_dir)?;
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
