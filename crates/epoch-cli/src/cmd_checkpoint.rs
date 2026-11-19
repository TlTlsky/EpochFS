use std::path::Path;

use anyhow::{bail, Result};
use serde::Serialize;

use crate::cli_args::{CheckpointArgs, CheckpointCommand};
use crate::cmd_mount::resolve_store_dir;

#[derive(Serialize)]
struct CheckpointM1Status<'a> {
    status: &'static str,
    zone: &'static str,
    subcommand: &'static str,
    action: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_note: Option<&'a str>,
    workspace_store: String,
    checkpoints: Vec<String>,
    message: &'static str,
}

pub fn validate_checkpoint_name(name: &str) -> Result<()> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed != name {
        bail!("checkpoint name must not be empty or have leading/trailing whitespace");
    }
    if name == "." || name == ".." {
        bail!("checkpoint name '{name}' is reserved");
    }
    if name.contains('/') || name.contains('\\') || name.contains('\0') {
        bail!("checkpoint name '{name}' must not contain path separators");
    }
    if name.starts_with("E#") {
        bail!("checkpoint name '{name}' must not start with 'E#'");
    }
    Ok(())
}

pub fn execute(args: CheckpointArgs, store: Option<&Path>) -> Result<()> {
    let store_path = resolve_store_dir(store)?;
    let store_display = store_path.display().to_string();

    match args.action {
        CheckpointCommand::Create { name, message } => {
            validate_checkpoint_name(&name)?;
            let payload = CheckpointM1Status {
                status: "validated_m1",
                zone: "zone_a",
                subcommand: "checkpoint",
                action: "create",
                name: Some(&name),
                message_note: message.as_deref(),
                workspace_store: store_display,
                checkpoints: Vec::new(),
                message:
                    "Checkpoint arguments validated; persistent WAL checkpointing activates in M2.",
            };
            println!("{}", serde_json::to_string_pretty(&payload)?);
        }
        CheckpointCommand::List { json } => {
            if json {
                let payload = CheckpointM1Status {
                    status: "validated_m1",
                    zone: "zone_a",
                    subcommand: "checkpoint",
                    action: "list",
                    name: None,
                    message_note: None,
                    workspace_store: store_display,
                    checkpoints: Vec::new(),
                    message: "Checkpoint listing validated; persistent WAL checkpointing activates in M2.",
                };
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else {
                println!(
                    "EpochFS M1 checkpoint list (store: {store_display}): no checkpoints recorded yet (persistent WAL checkpointing activates in M2)."
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_checkpoint_names_and_rejects_forbidden_forms() {
        assert!(validate_checkpoint_name("before-refactor").is_ok());
        assert!(validate_checkpoint_name("E#12").is_err());
        assert!(validate_checkpoint_name("ckpt/foo").is_err());
        assert!(validate_checkpoint_name("").is_err());
    }
}
