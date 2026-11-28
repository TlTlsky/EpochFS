use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::BranchId;
use epochfs_core::version::collect_workspace_stats;
use serde_json::Value;

use crate::cmd_workspace::resolve_workspace;
use crate::output::print_stats;

pub fn run_stats(
    lower: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    branch: String,
    json_out: bool,
) -> Result<()> {
    let (state_dir, meta) = resolve_workspace(lower, state_dir)?;
    let lower_dir = meta
        .get("lower_dir")
        .and_then(Value::as_str)
        .context("workspace.json missing lower_dir")?;
    let branch_id = BranchId::new(branch);
    let stats = collect_workspace_stats(&state_dir, &branch_id)?;
    let router = PathRouter::load(Path::new(lower_dir))?;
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
