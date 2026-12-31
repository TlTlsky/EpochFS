//! Logical tree snapshots, baseline seeding, history queries, and workspace stats.

mod availability;
mod baseline;
mod checkpoint;
mod diff;
mod fork;
mod materialize;
mod mutation;
#[cfg(all(test, unix))]
mod n6_tests;
pub mod preview;
mod restore;
#[cfg(all(test, unix))]
mod s1_2_tests;
#[cfg(all(test, target_os = "linux"))]
mod s2_8_tests;
mod stats;
#[cfg(test)]
mod tests;
mod witness;

use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::model::{
    BranchId, ContentHash, EpochError, FileKind, OpKind, RelPath, Result, Seq, ToolContext,
};
pub use crate::model::{BranchRecord, CheckpointRecord, RestoreReport};
use crate::runtime::validate_ws_id;
use crate::wal_meta::MetaDb;

pub use availability::{
    ContentAvailability, StoredText, content_availability, read_cas_or_tombstone_ro,
    read_stored_text_ro,
};
pub use baseline::seed_workspace_baseline;
pub use checkpoint::{
    CheckpointOptions, create_checkpoint, create_checkpoint_with_journal, validate_checkpoint_name,
};
#[cfg(test)]
use diff::{
    ByteSource, LineEdit, build_added_diff, build_both_diff, build_deleted_diff,
    format_git_diff_path, is_binary_payload, myers_ses,
};
pub use diff::{
    DiffChangeKind, DiffResult, DiffSummary, FileDiff, MAX_SIDE_BY_SIDE_DIFF_BYTES,
    MAX_SIDE_BY_SIDE_DIFF_ROWS, MAX_SIDE_BY_SIDE_EQUAL_ROWS, OmittedLines, RevisionSideBySideDiff,
    SideBySideChangeKind, SideBySideDiff, SideBySideRow, compute_side_by_side_diff, diff_revisions,
    diff_revisions_side_by_side, diff_revisions_with_context,
};
pub use fork::{ForkOptions, fork_branch};
pub use materialize::materialize_tree_cow_hardlink;
#[cfg(all(test, unix))]
use materialize::materialize_tree_cow_hardlink_with;
pub(crate) use materialize::{deltas, materialize_tree_for_recovery};
pub(crate) use restore::restore_with_journal_checked;
pub use restore::{RestoreOptions, restore_with_journal, restore_workspace};
pub use stats::{WorkspaceStats, collect_workspace_stats};

/// Logical workspace tree entry materialized in `meta.db` (`tree_entries`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeEntry {
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub kind: FileKind,
    pub mode: u32,
    pub size: u64,
    pub content_hash: Option<ContentHash>,
    pub updated_seq: Seq,
}

/// Filter parameters for [`MetaDb::query_history`].
#[derive(Debug, Clone, Default)]
pub struct HistoryFilter {
    pub branch: Option<String>,
    pub path: Option<RelPath>,
    pub actor: Option<String>,
    pub session: Option<String>,
    pub limit: usize,
}

/// Extended filter parameters for [`MetaDb::query_history_ext`].
#[derive(Debug, Clone, Default)]
pub struct HistoryFilterExt {
    pub branch: Option<String>,
    pub path: Option<RelPath>,
    pub actor: Option<String>,
    pub session: Option<String>,
    pub op: Option<OpKind>,
    pub since_seq: Option<Seq>,
    pub until_seq: Option<Seq>,
    pub limit: usize,
}

impl From<HistoryFilter> for HistoryFilterExt {
    fn from(f: HistoryFilter) -> Self {
        Self {
            branch: f.branch,
            path: f.path,
            actor: f.actor,
            session: f.session,
            op: None,
            since_seq: None,
            until_seq: None,
            limit: f.limit,
        }
    }
}

/// Target selector component of a [`RevisionSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevisionTarget {
    Seq(Seq),
    Checkpoint(String),
    Work,
    Head,
}

/// Parsed revision specification (`<branch>@...`, `@seq:<n>`, `@cp:<name>`, `@work`, `@head`, or bare checkpoint name).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionSpec {
    pub branch: Option<BranchId>,
    pub target: RevisionTarget,
}

impl RevisionSpec {
    /// Parses a revision string into a branch qualifier and [`RevisionTarget`].
    pub fn parse(raw: &str) -> Result<Self> {
        if raw.is_empty() {
            return Err(EpochError::InvalidArgument(
                "revision spec must not be empty".into(),
            ));
        }
        if let Some((prefix, suffix)) = raw.split_once('@') {
            let branch = if prefix.is_empty() {
                None
            } else {
                validate_ws_id(prefix)?;
                Some(BranchId::new(prefix))
            };
            let target = match suffix {
                "work" => RevisionTarget::Work,
                "head" => RevisionTarget::Head,
                _ if suffix.starts_with("seq:") => {
                    let num_str = &suffix[4..];
                    let seq = num_str.parse::<Seq>().map_err(|_| {
                        EpochError::InvalidArgument(format!(
                            "invalid sequence number in revision '{raw}'"
                        ))
                    })?;
                    RevisionTarget::Seq(seq)
                }
                _ if suffix.starts_with("cp:") => {
                    let cp_name = &suffix[3..];
                    validate_checkpoint_name(cp_name)?;
                    RevisionTarget::Checkpoint(cp_name.to_owned())
                }
                _ => {
                    return Err(EpochError::InvalidArgument(format!(
                        "invalid revision target '@{suffix}' in '{raw}'"
                    )));
                }
            };
            Ok(Self { branch, target })
        } else {
            validate_checkpoint_name(raw)?;
            Ok(Self {
                branch: None,
                target: RevisionTarget::Checkpoint(raw.to_owned()),
            })
        }
    }
}

impl FromStr for RevisionSpec {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Looks up the branch, seq and file tree of a revision. The tree is the one at that seq, even if
/// the branch is being written to.
fn resolve_db_revision(
    db: &MetaDb,
    current_branch: &BranchId,
    spec: &RevisionSpec,
) -> Result<(BranchId, Seq, Vec<TreeEntry>)> {
    db.read_consistently(|db| resolve_db_revision_in_tx(db, current_branch, spec))
}

fn resolve_db_revision_in_tx(
    db: &MetaDb,
    current_branch: &BranchId,
    spec: &RevisionSpec,
) -> Result<(BranchId, Seq, Vec<TreeEntry>)> {
    let target_branch = spec.branch.as_ref().unwrap_or(current_branch);
    match &spec.target {
        RevisionTarget::Work => Err(EpochError::InvalidArgument(
            "@work is not a committed database revision".into(),
        )),
        RevisionTarget::Head => {
            let branch_rec = db.get_branch(target_branch)?.ok_or_else(|| {
                EpochError::NotFound(format!("branch '{}' not found", target_branch))
            })?;
            let seq = db
                .max_seq_for_branch(target_branch)?
                .unwrap_or(branch_rec.fork_event_seq);
            let entries = db.list_tree_entries(target_branch)?;
            Ok((target_branch.clone(), seq, entries))
        }
        RevisionTarget::Seq(seq) => {
            let entries = db.reconstruct_tree_at_seq(target_branch, *seq)?;
            Ok((target_branch.clone(), *seq, entries))
        }
        RevisionTarget::Checkpoint(name) => {
            let cp = db
                .resolve_checkpoint_with_ancestors(target_branch, name)?
                .ok_or_else(|| {
                    EpochError::NotFound(format!(
                        "checkpoint '{name}' not found on branch '{target_branch}' or ancestors"
                    ))
                })?;
            let entries = db.reconstruct_tree_at_seq(&cp.branch_id, cp.seq)?;
            Ok((cp.branch_id, cp.seq, entries))
        }
    }
}

/// Resolves the working directory path for `branch_id` (`main_lower_dir` for `"main"`,
/// `<state_dir>/forks/<branch>` otherwise).
#[must_use]
pub fn branch_work_dir(state_dir: &Path, main_lower_dir: &Path, branch_id: &BranchId) -> PathBuf {
    if branch_id.as_str() == "main" {
        main_lower_dir.to_path_buf()
    } else {
        state_dir.join("forks").join(branch_id.as_str())
    }
}

fn matches_path_filter(path: &RelPath, paths: &[RelPath]) -> bool {
    if paths.is_empty() {
        return true;
    }
    paths.iter().any(|p| {
        p.is_root()
            || path == p
            || path
                .as_str()
                .strip_prefix(p.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

fn default_tool(name: &str) -> ToolContext {
    ToolContext {
        tool_name: format!("epochfs-{name}"),
        pid: std::process::id(),
        ppid: 0,
        exe_basename: "epochfs".into(),
    }
}
