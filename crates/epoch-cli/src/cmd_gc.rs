use std::path::Path;

use anyhow::Result;
use serde::Serialize;

use crate::cli_args::GcArgs;
use crate::cmd_mount::resolve_store_dir;

#[derive(Serialize)]
struct GcM1Status {
    status: &'static str,
    zone: &'static str,
    subcommand: &'static str,
    keep_days: u32,
    dry_run: bool,
    reclaimable_objects: u64,
    reclaimable_bytes: u64,
    workspace_store: String,
    message: &'static str,
}

pub fn execute(args: GcArgs, store: Option<&Path>) -> Result<()> {
    let store_path = resolve_store_dir(store)?;
    let payload = GcM1Status {
        status: "validated_m1",
        zone: "zone_a",
        subcommand: "gc",
        keep_days: args.keep_days,
        dry_run: args.dry_run,
        reclaimable_objects: 0,
        reclaimable_bytes: 0,
        workspace_store: store_path.display().to_string(),
        message: "GC parameters validated; CAS reachability sweep activates in M2/P1.",
    };
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::NamedTempFile;

    use super::*;

    #[test]
    fn gc_rejects_file_as_store_path() {
        let f = NamedTempFile::new().unwrap();
        let args = GcArgs {
            keep_days: 7,
            dry_run: true,
        };
        assert!(execute(args, Some(f.path())).is_err());
    }
}
