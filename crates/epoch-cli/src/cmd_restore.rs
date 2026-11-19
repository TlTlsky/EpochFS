use std::path::Path;

use anyhow::{bail, Result};
use serde::Serialize;

use crate::cli_args::RestoreArgs;
use crate::cmd_mount::resolve_store_dir;

#[derive(Serialize)]
struct RestoreM1Status<'a> {
    status: &'static str,
    zone: &'static str,
    subcommand: &'static str,
    mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_ref: Option<&'a str>,
    include_git: bool,
    workspace_store: String,
    message: &'static str,
}

pub fn validate_restore_args(args: &RestoreArgs) -> Result<&'static str> {
    if args.abort_unfinished {
        if args.target_ref.is_some() {
            bail!("--abort-unfinished cannot be combined with <target_ref>");
        }
        return Ok("abort_unfinished");
    }
    if args.resume_unfinished {
        if args.target_ref.is_some() {
            bail!("--resume-unfinished cannot be combined with <target_ref>");
        }
        return Ok("resume_unfinished");
    }

    let Some(ref target) = args.target_ref else {
        bail!("restore requires <target_ref> (E#<id> or ckpt/<name>) or --abort-unfinished / --resume-unfinished");
    };
    if target.trim().is_empty() {
        bail!("restore <target_ref> must not be empty");
    }
    Ok("target_restore")
}

pub fn execute(args: RestoreArgs, store: Option<&Path>) -> Result<()> {
    let mode = validate_restore_args(&args)?;
    let store_path = resolve_store_dir(store)?;

    let payload = RestoreM1Status {
        status: "validated_m1",
        zone: "zone_a",
        subcommand: "restore",
        mode,
        target_ref: args.target_ref.as_deref(),
        include_git: args.include_git,
        workspace_store: store_path.display().to_string(),
        message:
            "Restore parameters validated; two-phase workspace materialization activates in M2.",
    };
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_validation_requires_target_or_recovery_flag() {
        let missing = RestoreArgs {
            target_ref: None,
            include_git: false,
            abort_unfinished: false,
            resume_unfinished: false,
        };
        assert!(validate_restore_args(&missing).is_err());

        let valid = RestoreArgs {
            target_ref: Some("E#1".into()),
            include_git: false,
            abort_unfinished: false,
            resume_unfinished: false,
        };
        assert_eq!(validate_restore_args(&valid).unwrap(), "target_restore");
    }
}
