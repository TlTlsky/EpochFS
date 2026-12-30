//! Forking a new branch from a revision.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Instant;

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, BranchRecord, ContentHash, EpochError, EventMeta, EvidenceSource, FileKind,
    FileState, ForkEventMeta, InodeId, OpKind, RelPath, Result, SessionId, ToolContext, TrustLevel,
    WorkspaceEvent,
};
use crate::runtime::validate_ws_id;
use crate::security_gc::exclusion::ObjectUse;
use crate::security_gc::redact::redact_str;
use crate::wal_meta::Journal;

use super::availability::{
    ContentAvailability, content_availability, unavailable_content_error,
    verified_content_availability,
};
use super::materialize::{LocalFiles, MATERIALIZE_TMP_COUNTER, materialize_fork};
use super::witness::{LinkPlan, WitnessStore, parallel_map};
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

/// How the files of a new branch were obtained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ForkReport {
    pub(super) linked: usize,
    pub(super) copied: usize,
    /// Shareable files whose content was known from an earlier fork.
    pub(super) hash_reused: usize,
    /// Shareable files that had to be read.
    pub(super) hash_computed: usize,
}

/// Forks a new branch `opts.new_branch` from `opts.source_rev`, materializing its tree into
/// `<state_dir>/forks/<new_branch>` via atomic staging and committing `OpKind::Fork`.
///
/// With `EPOCHFS_FORK_TIMING` set, the time spent per phase is printed to stderr as JSON.
pub fn fork_branch(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    opts: &ForkOptions,
) -> Result<BranchRecord> {
    fork_with_report(state_dir, lower_dir, current_branch, opts).map(|(record, _)| record)
}

pub(super) fn fork_with_report(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    opts: &ForkOptions,
) -> Result<(BranchRecord, ForkReport)> {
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

    let start = Instant::now();
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let _in_use = ObjectUse::acquire(state_dir)?;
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
    let _dirs =
        fsutil::open_recorded_unreadable_dirs(journal.db(), &cow_source_branch, &cow_source_dir)?;
    let source_head_entries = journal.db().list_tree_entries(&cow_source_branch)?;

    let resolved = Instant::now();

    // Which source files can be shared is settled first: only the others depend on the bytes in
    // CAS. For a shared file the object must exist, since history refers to it, but it is not read.
    // Whatever reads an object later checks it: fork and restore before use, `fsck` for all.
    let plan = LinkPlan::prepare(
        WitnessStore::load(state_dir, &cow_source_dir),
        &cas,
        &cow_source_dir,
        &source_head_entries,
        &entries,
    );

    // Committing the fork copies the parent's complete tree into `meta.db`, so a branch that
    // silently lacked some of these files would disagree with its own metadata. Files above the
    // size limit are not in CAS and can only come from the source branch's work directory.
    let tombstones = journal.db().tombstoned_hash_set()?;
    let local = LocalFiles::new(&cow_source_dir, &source_head_entries);
    let states = parallel_map(&entries, |e| {
        if plan.files.contains_key(&e.rel_path) {
            content_availability(&cas, &tombstones, e)
        } else {
            verified_content_availability(&cas, &tombstones, e)
        }
    });
    let unavailable: Vec<_> = entries
        .iter()
        .zip(states)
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

    let checked = Instant::now();

    // Read from CAS even if the file itself is shared, so it needs its own check.
    let snapshot_ignore_bytes = entries
        .iter()
        .find(|e| e.rel_path.as_str() == ".epochfsignore" && e.kind == FileKind::File)
        .and_then(|e| Some((e, e.content_hash?)))
        .map(|(e, hash)| {
            let bytes = cas.get(&hash)?;
            if ContentHash::of(&bytes) == hash {
                Ok(bytes)
            } else {
                Err(unavailable_content_error(
                    &format!("fork from '{}'", opts.source_rev),
                    &[(e.rel_path.clone(), ContentAvailability::Damaged)],
                ))
            }
        })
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

    let stats = materialize_fork(
        &tmp_fork_dir,
        &cas,
        &router,
        &entries,
        &cow_source_dir,
        &source_head_entries,
        &plan,
    )?;
    // Linked files may not be on disk yet. After a power failure the source is repaired, since it is
    // marked as mounted, but the fork would be taken for edited.
    fsutil::sync_filesystem(&tmp_fork_dir)?;
    let materialized = Instant::now();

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
    let committed = Instant::now();

    let hash_reused = plan.files.values().filter(|v| v.reused).count();
    let report = ForkReport {
        linked: stats.linked,
        copied: stats.copied,
        hash_reused,
        hash_computed: plan.files.len() - hash_reused,
    };
    plan.store.save(&stats.witnessed);
    if std::env::var_os("EPOCHFS_FORK_TIMING").is_some() {
        let ms = |from: Instant, to: Instant| (to - from).as_secs_f64() * 1e3;
        let timing = serde_json::json!({
            "resolve_ms": ms(start, resolved),
            "verify_ms": ms(resolved, checked),
            "link_ms": ms(checked, materialized),
            "commit_ms": ms(materialized, committed),
            "remember_ms": ms(committed, Instant::now()),
            "total_ms": ms(start, Instant::now()),
            "linked": report.linked,
            "copied": report.copied,
            "hash_reused": report.hash_reused,
            "hash_computed": report.hash_computed,
        });
        eprintln!("fork-timing: {timing}");
    }

    let record = journal
        .db()
        .get_branch(&new_branch_id)?
        .ok_or_else(|| EpochError::Storage("branch missing after fork commit".into()))?;
    Ok((record, report))
}
