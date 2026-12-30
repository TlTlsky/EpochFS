//! Forking a new branch from a revision.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, BranchRecord, EpochError, EventMeta, EvidenceSource, FileKind, FileState,
    ForkEventMeta, InodeId, OpKind, RelPath, Result, SessionId, ToolContext, TrustLevel,
    WorkspaceEvent,
};
use crate::runtime::validate_ws_id;
use crate::security_gc::redact::redact_str;
use crate::wal_meta::Journal;

use super::availability::{
    ContentAvailability, unavailable_content_error, verified_content_availability,
};
use super::materialize::{LocalFiles, MATERIALIZE_TMP_COUNTER, materialize_tree_cow_hardlink};
use super::{RevisionSpec, RevisionTarget, branch_work_dir, default_tool, resolve_db_revision};

const FORK_TMP_PREFIX: &str = ".fork-tmp-";

/// Options for creating a new workspace branch from a historical revision.
#[derive(Debug, Clone)]
pub struct ForkOptions {
    pub new_branch: String,
    pub source_rev: String,
    pub actor_id: Option<ActorId>,
    pub session_id: Option<SessionId>,
    pub tool: Option<ToolContext>,
    pub trust_level: Option<TrustLevel>,
    pub evidence: Option<EvidenceSource>,
}

struct ForkTempDirGuard {
    path: Option<PathBuf>,
}

impl ForkTempDirGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for ForkTempDirGuard {
    fn drop(&mut self) {
        if let Some(dir) = self.path.take() {
            let _ = fsutil::make_dir_writable_recursive(&dir);
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

/// Forks a new branch `opts.new_branch` from `opts.source_rev`, materializing its tree into
/// `<state_dir>/forks/<new_branch>` via atomic staging and committing `OpKind::Fork`.
pub fn fork_branch(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    opts: &ForkOptions,
) -> Result<BranchRecord> {
    validate_ws_id(&opts.new_branch)?;
    if opts.new_branch == "main" {
        return Err(EpochError::InvalidArgument(
            "cannot fork a branch named 'main'".into(),
        ));
    }
    let spec = RevisionSpec::parse(&opts.source_rev)?;
    if spec.target == RevisionTarget::Work {
        return Err(EpochError::InvalidArgument(
            "cannot fork from @work; commit or checkpoint first".into(),
        ));
    }

    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let (mut journal, _) = Journal::open_shared_writer(state_dir)?;
    let new_branch_id = BranchId::new(&opts.new_branch);
    if journal.db().get_branch(&new_branch_id)?.is_some() {
        return Err(EpochError::Conflict(format!(
            "branch '{}' already exists",
            opts.new_branch
        )));
    }

    let forks_dir = state_dir.join("forks");
    let final_fork_dir = forks_dir.join(&opts.new_branch);
    if fs::symlink_metadata(&final_fork_dir).is_ok() {
        return Err(EpochError::Conflict(format!(
            "fork directory already exists: {}",
            final_fork_dir.display()
        )));
    }

    let (parent_branch, parent_seq, entries) =
        resolve_db_revision(journal.db(), current_branch, &spec)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let (cow_source_branch, cow_source_dir) = if parent_branch.as_str() == "main"
        && current_branch.as_str() != "main"
        && lower_dir == state_dir.join("forks").join(current_branch.as_str())
    {
        (current_branch.clone(), lower_dir.to_path_buf())
    } else {
        (
            parent_branch.clone(),
            branch_work_dir(state_dir, lower_dir, &parent_branch),
        )
    };
    let source_head_entries = journal.db().list_tree_entries(&cow_source_branch)?;

    // Committing the fork copies the parent's complete tree into `meta.db`, so a branch that
    // silently lacked some of these files would disagree with its own metadata. Files above the
    // size limit are not in CAS and can only come from the source branch's work directory.
    let tombstones = journal.db().tombstoned_hash_set()?;
    let local = LocalFiles::new(&cow_source_dir, &source_head_entries);
    let unavailable: Vec<_> = entries
        .iter()
        .map(|e| (e, verified_content_availability(&cas, &tombstones, e)))
        .filter(|(e, state)| {
            !state.is_retrievable()
                && (*state != ContentAvailability::NeverStored || local.candidates(e).is_empty())
        })
        .map(|(e, state)| (e.rel_path.clone(), state))
        .collect();
    if !unavailable.is_empty() {
        return Err(unavailable_content_error(
            &format!("fork from '{}'", opts.source_rev),
            &unavailable,
        ));
    }

    let snapshot_ignore_bytes = entries
        .iter()
        .find(|e| e.rel_path.as_str() == ".epochfsignore" && e.kind == FileKind::File)
        .and_then(|e| e.content_hash.as_ref())
        .map(|h| cas.get(h))
        .transpose()?;
    let snapshot_ignore_text = snapshot_ignore_bytes
        .as_deref()
        .map(|b| {
            std::str::from_utf8(b).map_err(|e| {
                EpochError::Storage(format!("invalid UTF-8 in snapshot .epochfsignore: {e}"))
            })
        })
        .transpose()?;
    let router = PathRouter::load_from_ignore_text(snapshot_ignore_text, true);
    fsutil::ensure_private_dir(&forks_dir, 0o700)?;
    let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_fork_dir = forks_dir.join(format!("{FORK_TMP_PREFIX}{}-{seq_id}", std::process::id()));
    fsutil::ensure_private_dir(&tmp_fork_dir, 0o755)?;
    let mut guard = ForkTempDirGuard::new(tmp_fork_dir.clone());

    materialize_tree_cow_hardlink(
        &tmp_fork_dir,
        &cas,
        &router,
        &entries,
        &cow_source_dir,
        &source_head_entries,
    )?;

    let fork_ev = WorkspaceEvent {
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
            .unwrap_or_else(|| SessionId::new("fork")),
        tool: opts.tool.clone().unwrap_or_else(|| default_tool("fork")),
        trust_level: opts.trust_level.unwrap_or(TrustLevel::L3),
        evidence: opts.evidence.unwrap_or(EvidenceSource::MountView),
        op: OpKind::Fork,
        branch_id: new_branch_id.clone(),
        rel_path: RelPath::root(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(redact_str(&format!("fork {}", opts.source_rev))),
            fork: Some(ForkEventMeta {
                parent_branch,
                parent_seq,
                source_rev: opts.source_rev.clone(),
            }),
            ..EventMeta::default()
        },
    };

    journal.commit_fork_with_dir(&tmp_fork_dir, &final_fork_dir, fork_ev)?;
    guard.disarm();

    journal
        .db()
        .get_branch(&new_branch_id)?
        .ok_or_else(|| EpochError::Storage("branch missing after fork commit".into()))
}
