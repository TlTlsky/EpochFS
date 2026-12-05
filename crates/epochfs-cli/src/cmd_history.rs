use anyhow::Result;
use epochfs_core::model::{OpKind, RelPath};
use epochfs_core::security_gc::redact::redact_str;
use epochfs_core::version::HistoryFilterExt;
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    WorkspaceLocator, detect_mounted_branch, resolve_workspace, try_flush_all_reachable_daemons,
    try_flush_branch_daemon, validate_ws_name,
};
use crate::output::print_history;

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
        _ => Err(format!(
            "unknown operation kind '{raw}'; expected one of: Create, Write, Truncate, Unlink, Rename, Mkdir, Rmdir, Symlink, Chmod, Read, Checkpoint, Restore, Fork, GitTransition, BypassWrite, RecoverySync, Purge"
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn run_history(
    locator: WorkspaceLocator,
    branch: Option<String>,
    path: Option<String>,
    actor: Option<String>,
    session: Option<String>,
    op: Option<OpKind>,
    since_seq: Option<u64>,
    until_seq: Option<u64>,
    limit: usize,
    json_out: bool,
) -> Result<()> {
    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let effective_branch = if let Some(b) = branch {
        validate_ws_name(&b)?;
        try_flush_branch_daemon(&state_dir, &b)?;
        Some(b)
    } else if let Some(ref mnt) = locator.mount {
        let detected = detect_mounted_branch(&state_dir, mnt).unwrap_or_else(|| "main".to_string());
        try_flush_branch_daemon(&state_dir, &detected)?;
        Some(detected)
    } else {
        try_flush_all_reachable_daemons(&state_dir)?;
        None
    };

    let parsed_path = match path {
        Some(raw) if raw == "." => Some(RelPath::root()),
        Some(raw) => Some(RelPath::parse_or_root(&raw)?),
        None => None,
    };
    let filter = HistoryFilterExt {
        branch: effective_branch,
        path: parsed_path,
        actor,
        session,
        op,
        since_seq,
        until_seq,
        limit,
    };
    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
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

    if json_out {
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
