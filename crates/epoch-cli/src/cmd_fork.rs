use std::path::Path;

use anyhow::{bail, Result};
use serde::Serialize;

use crate::cli_args::ForkArgs;
use crate::cmd_mount::resolve_store_dir;

#[derive(Serialize)]
struct ForkM1Status<'a> {
    status: &'static str,
    zone: &'static str,
    subcommand: &'static str,
    source_ref: &'a str,
    mountpoint: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    branch: Option<&'a str>,
    workspace_store: String,
    message: &'static str,
}

pub fn validate_fork_args(args: &ForkArgs) -> Result<()> {
    if args.source_ref.trim().is_empty() {
        bail!("fork <source_ref> must not be empty");
    }
    if args.mountpoint.exists() {
        if !args.mountpoint.is_dir() {
            bail!(
                "fork --mountpoint '{}' exists and is not a directory",
                args.mountpoint.display()
            );
        }
        if std::fs::read_dir(&args.mountpoint)?.next().is_some() {
            bail!(
                "fork --mountpoint '{}' must be an empty directory",
                args.mountpoint.display()
            );
        }
    }
    if let Some(ref branch) = args.branch {
        let trimmed = branch.trim();
        if trimmed.is_empty()
            || trimmed != branch
            || branch.contains('/')
            || branch.contains('\\')
            || branch == "."
            || branch == ".."
        {
            bail!("invalid fork --branch name '{branch}'");
        }
    }
    Ok(())
}

pub fn execute(args: ForkArgs, store: Option<&Path>) -> Result<()> {
    validate_fork_args(&args)?;
    let store_path = resolve_store_dir(store)?;

    let payload = ForkM1Status {
        status: "validated_m1",
        zone: "zone_a",
        subcommand: "fork",
        source_ref: &args.source_ref,
        mountpoint: args.mountpoint.display().to_string(),
        branch: args.branch.as_deref(),
        workspace_store: store_path.display().to_string(),
        message: "Fork parameters validated; isolated branch materialization activates in M2.",
    };
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn fork_validation_checks_mountpoint_and_branch() {
        let dir = tempdir().unwrap();
        let empty_mnt = dir.path().join("fork_mnt");
        std::fs::create_dir_all(&empty_mnt).unwrap();

        let ok_args = ForkArgs {
            source_ref: "E#1".into(),
            mountpoint: empty_mnt.clone(),
            branch: Some("exp-1".into()),
        };
        assert!(validate_fork_args(&ok_args).is_ok());

        std::fs::write(empty_mnt.join("file"), b"data").unwrap();
        assert!(validate_fork_args(&ok_args).is_err());
    }
}
