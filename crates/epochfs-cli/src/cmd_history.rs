use anyhow::Result;
use clap::Args;
use epochfs_core::model::OpKind;
use epochfs_core::security_gc::redact::redact_str;
use epochfs_core::version::HistoryFilterExt;
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{WorkspaceLocator, parse_rel_path_or_root, resolve_workspace};
use crate::output::print_history;

#[derive(Debug, Clone, Args)]
pub struct HistoryArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    #[arg(long)]
    pub branch: Option<String>,
    #[arg(long)]
    pub path: Option<String>,
    #[arg(long)]
    pub actor: Option<String>,
    #[arg(long)]
    pub session: Option<String>,
    #[arg(long, value_parser = parse_op_kind)]
    pub op: Option<OpKind>,
    #[arg(long)]
    pub since_seq: Option<u64>,
    #[arg(long)]
    pub until_seq: Option<u64>,
    #[arg(long, default_value_t = 50)]
    pub limit: usize,
    #[arg(long)]
    pub json: bool,
}

pub fn parse_op_kind(raw: &str) -> std::result::Result<OpKind, String> {
    let normalized: String = raw
        .trim()
        .chars()
        .filter(|c| !matches!(c, '_' | '-'))
        .flat_map(|c| c.to_lowercase())
        .collect();
    match normalized.as_str() {
        "create" => Ok(OpKind::Create),
        "write" => Ok(OpKind::Write),
        "truncate" => Ok(OpKind::Truncate),
        "unlink" => Ok(OpKind::Unlink),
        "rename" => Ok(OpKind::Rename),
        "mkdir" => Ok(OpKind::Mkdir),
        "rmdir" => Ok(OpKind::Rmdir),
        "symlink" => Ok(OpKind::Symlink),
        "chmod" => Ok(OpKind::Chmod),
        "read" => Ok(OpKind::Read),
        "checkpoint" => Ok(OpKind::Checkpoint),
        "restore" => Ok(OpKind::Restore),
        "fork" => Ok(OpKind::Fork),
        "gittransition" => Ok(OpKind::GitTransition),
        "bypasswrite" => Ok(OpKind::BypassWrite),
        "recoverysync" => Ok(OpKind::RecoverySync),
        "purge" => Ok(OpKind::Purge),
        "merge" => Ok(OpKind::Merge),
        _ => Err(format!(
            "unknown operation kind '{raw}'; expected one of: Create, Write, Truncate, Unlink, Rename, Mkdir, Rmdir, Symlink, Chmod, Read, Checkpoint, Restore, Fork, GitTransition, BypassWrite, RecoverySync, Purge, Merge"
        )),
    }
}

pub fn run_history(args: HistoryArgs) -> Result<()> {
    let ws = resolve_workspace(&args.locator)?;
    let effective_branch = ws
        .resolve_branch_filter_and_flush(args.branch, false, true)?
        .map(|b| b.0);
    let parsed_path = args
        .path
        .as_deref()
        .map(parse_rel_path_or_root)
        .transpose()?;

    let filter = HistoryFilterExt {
        branch: effective_branch,
        path: parsed_path,
        actor: args.actor,
        session: args.session,
        op: args.op,
        since_seq: args.since_seq,
        until_seq: args.until_seq,
        limit: args.limit,
    };
    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    let mut events = db.query_history_ext(&filter)?;
    for ev in &mut events {
        if let Some(ref mut reason) = ev.meta.audit_reason {
            *reason = redact_str(reason);
        }
        if let Some(ref mut cp) = ev.meta.checkpoint
            && let Some(ref mut note) = cp.note
        {
            *note = redact_str(note);
        }
    }

    if args.json {
        println!("{}", serde_json::to_string_pretty(&events)?);
    } else {
        print_history(&events);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_op_kind_accepts_canonical_and_normalized_names() {
        assert_eq!(parse_op_kind("Restore").unwrap(), OpKind::Restore);
        assert_eq!(parse_op_kind("restore").unwrap(), OpKind::Restore);
        assert_eq!(parse_op_kind("BypassWrite").unwrap(), OpKind::BypassWrite);
        assert_eq!(parse_op_kind("bypass-write").unwrap(), OpKind::BypassWrite);
        assert_eq!(parse_op_kind("bypass_write").unwrap(), OpKind::BypassWrite);
        assert_eq!(
            parse_op_kind("git-transition").unwrap(),
            OpKind::GitTransition
        );
        assert_eq!(parse_op_kind("RecoverySync").unwrap(), OpKind::RecoverySync);
        assert_eq!(parse_op_kind("recoverysync").unwrap(), OpKind::RecoverySync);
        assert_eq!(
            parse_op_kind("recovery-sync").unwrap(),
            OpKind::RecoverySync
        );
        assert_eq!(
            parse_op_kind("recovery_sync").unwrap(),
            OpKind::RecoverySync
        );
        assert_eq!(parse_op_kind("Purge").unwrap(), OpKind::Purge);
        assert_eq!(parse_op_kind("purge").unwrap(), OpKind::Purge);
        assert!(parse_op_kind("unknown-op").is_err());
    }
}
