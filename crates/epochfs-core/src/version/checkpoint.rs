//! Named checkpoints.

use std::path::Path;

use crate::fsutil;
use crate::model::{
    ActorId, BranchId, CheckpointEventMeta, CheckpointRecord, EpochError, EventMeta,
    EvidenceSource, FileState, InFlightHandleInfo, InodeId, OpKind, RelPath, Result, SessionId,
    ToolContext, TrustLevel, WorkspaceEvent,
};
use crate::security_gc::redact::redact_str;
use crate::wal_meta::Journal;

use super::default_tool;

/// Validates a checkpoint name (`1..=128` ASCII `[A-Za-z0-9._-]`, not `.` or `..`).
pub fn validate_checkpoint_name(name: &str) -> Result<()> {
    if !(1..=128).contains(&name.len())
        || name == "."
        || name == ".."
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(EpochError::InvalidArgument(format!(
            "invalid checkpoint name '{name}': must be 1..=128 ASCII [A-Za-z0-9._-] characters and not '.' or '..'"
        )));
    }
    Ok(())
}

/// Options for creating a named checkpoint on a branch.
#[derive(Debug, Clone, Default)]
pub struct CheckpointOptions {
    pub name: String,
    pub note: Option<String>,
    pub in_flight_handles: Vec<InFlightHandleInfo>,
    pub actor_id: Option<ActorId>,
    pub session_id: Option<SessionId>,
    pub tool: Option<ToolContext>,
    pub trust_level: Option<TrustLevel>,
    pub evidence: Option<EvidenceSource>,
}

/// Creates a named checkpoint using an already-open [`Journal`] (e.g. daemon online path).
pub fn create_checkpoint_with_journal(
    journal: &mut Journal,
    branch_id: &BranchId,
    opts: &CheckpointOptions,
) -> Result<CheckpointRecord> {
    validate_checkpoint_name(&opts.name)?;
    if journal
        .db()
        .get_checkpoint(branch_id, &opts.name)?
        .is_some()
    {
        return Err(EpochError::Conflict(format!(
            "checkpoint '{}' already exists on branch '{}'",
            opts.name, branch_id
        )));
    }

    let ev = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: fsutil::now_unix_ns(),
        actor_id: opts
            .actor_id
            .clone()
            .unwrap_or_else(|| ActorId::new("system:epochfs")),
        session_id: opts
            .session_id
            .clone()
            .unwrap_or_else(|| SessionId::new("checkpoint")),
        tool: opts
            .tool
            .clone()
            .unwrap_or_else(|| default_tool("checkpoint")),
        trust_level: opts.trust_level.unwrap_or(TrustLevel::L3),
        evidence: opts.evidence.unwrap_or(EvidenceSource::MountView),
        op: OpKind::Checkpoint,
        branch_id: branch_id.clone(),
        rel_path: RelPath::root(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(redact_str(&format!("checkpoint {}", opts.name))),
            checkpoint: Some(CheckpointEventMeta {
                name: opts.name.clone(),
                note: opts.note.as_deref().map(redact_str),
                in_flight_handles: opts.in_flight_handles.clone(),
            }),
            ..EventMeta::default()
        },
    };

    journal.commit(vec![ev])?;
    journal
        .db()
        .get_checkpoint(branch_id, &opts.name)?
        .ok_or_else(|| EpochError::Storage("checkpoint missing after commit".into()))
}

/// Opens the branch journal, creates a named checkpoint, and returns its [`CheckpointRecord`].
pub fn create_checkpoint(
    state_dir: &Path,
    branch_id: &BranchId,
    opts: &CheckpointOptions,
) -> Result<CheckpointRecord> {
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let (mut journal, _) = Journal::open_for_branch(state_dir, branch_id)?;
    create_checkpoint_with_journal(&mut journal, branch_id, opts)
}
