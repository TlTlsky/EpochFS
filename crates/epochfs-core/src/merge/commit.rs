//! The transaction that makes a merge happen: all of it, or nothing.
//!
//! ```text
//! recheck -> .needs_sync -> Prepare + fsync -> change files -> Merge event + Commit + fsync
//!         -> SQLite -> drop kept originals -> remove .needs_sync
//! ```
//!
//! The fsync of `Commit` is the only commit point. After a crash, recovery looks at the WAL alone and
//! converges the work directory to it. `.needs_sync` is durable before anything else is written, so
//! that a second crash during recovery cannot make the next mount take a half-applied merge for
//! edits that somebody made while nothing was mounted.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::cas::CasStore;
use crate::coalesce::{PathRoute, PathRouter};
use crate::model::{
    ActorId, BranchId, EpochError, EventMeta, EvidenceSource, FileState, InodeId, MergeEventMeta,
    OpKind, RelPath, Result, Seq, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use crate::version::deltas::{
    AppliedDeltas, ApplyError, Mismatch, apply_deltas, find_mismatches, unavailable_contents,
};
use crate::wal_meta::{
    FormatVersion, Journal, MergeIntent, MetaDb, PrepareIntent, RestoreApplyError,
    clear_needs_sync, encode_event, needs_sync_is_set, touch_needs_sync,
};
use crate::{failpoint, fsutil};

use super::history::{as_tree, events_between, head, root_of};

const MAX_LISTED: usize = 10;
/// Kept free on top of what the merge writes, for the WAL and SQLite.
const SPARE_DISK_BYTES: u64 = 16 * 1024 * 1024;

/// A merge that only has to be committed. Its contents are in CAS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedMerge {
    pub target: BranchId,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub tool: ToolContext,
    pub meta: MergeEventMeta,
}

/// What became of a [`PreparedMerge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CommitOutcome {
    Committed {
        seq: Seq,
    },
    /// A branch has moved on since the merge was worked out. Nothing was changed; plan again.
    Outdated {
        reason: String,
    },
    /// Nothing was changed, and planning again would not help.
    Refused {
        reason: String,
    },
}

impl PreparedMerge {
    /// Reads what [`run_merge`](super::run::run_merge) has left for the process that commits it.
    pub fn load(state_dir: &Path, merge_id: &str) -> Result<Self> {
        let data = std::fs::read(plan_file(state_dir, merge_id)?)?;
        let merge: Self = serde_json::from_slice(&data)?;
        if merge.meta.merge_id != merge_id {
            return Err(EpochError::InvalidArgument(format!(
                "the plan of merge '{merge_id}' belongs to another merge"
            )));
        }
        Ok(merge)
    }

    /// Stores the plan where [`load`](Self::load) finds it.
    pub(super) fn save(&self, state_dir: &Path) -> Result<()> {
        let file = plan_file(state_dir, &self.meta.merge_id)?;
        fsutil::write_private_file_atomic(&file, &serde_json::to_vec(self)?, 0o600)
    }

    /// Paths of the target that the merge changes.
    #[must_use]
    pub fn paths(&self) -> Vec<RelPath> {
        self.meta
            .deltas
            .iter()
            .map(|d| d.rel_path.clone())
            .collect()
    }
}

/// The plan of a merge, in a directory that other users cannot write to.
pub(super) fn plan_file(state_dir: &Path, merge_id: &str) -> Result<PathBuf> {
    if merge_id.is_empty() || !merge_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(EpochError::InvalidArgument(format!(
            "'{merge_id}' is not a merge ID"
        )));
    }
    Ok(state_dir.join("merge").join(format!("{merge_id}.json")))
}

/// Commits `merge` to its target, whose branch lock the caller holds through `journal`.
///
/// Buffered events of the branch must have been flushed, and writers must be kept out until this
/// returns. An error means that the state on disk is not known for sure: a live engine has to stop
/// accepting changes, and the next mount sorts it out.
pub fn commit_merge(
    journal: &mut Journal,
    state_dir: &Path,
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    merge: &PreparedMerge,
) -> Result<CommitOutcome> {
    let _dirs = fsutil::open_recorded_unreadable_dirs(journal.db(), &merge.target, work_dir)?;
    if let Some(stop) = recheck(journal, work_dir, cas, router, merge)? {
        return Ok(stop);
    }
    let meta = &merge.meta;
    let event = event_of(merge);
    // The WAL refuses larger events, but by then the files would already have been changed.
    let encoded = encode_event(&event)?.len();
    let max = journal.max_event_len();
    if encoded + 64 > max {
        return refused(format!(
            "the merge changes too many paths for one event ({encoded} bytes, at most {max})"
        ));
    }

    let target = &merge.target;
    let marked_before = needs_sync_is_set(state_dir, target)?;
    touch_needs_sync(state_dir, target)?;
    failpoint::hit(failpoint::MERGE_AFTER_MARKER);

    let intent = PrepareIntent::Merge(MergeIntent {
        merge_id: meta.merge_id.clone(),
        branch_id: target.clone(),
        source_branch: meta.source_branch.clone(),
        source_seq: meta.source_seq,
        target_seq: meta.target_seq,
        result_root: meta.result_root,
    });
    let mut applied: Option<AppliedDeltas> = None;
    let mut stopped: Option<CommitOutcome> = None;
    let mut diverged = false;
    let committed = journal.commit_with_prepare(&intent, |db, _seq| {
        failpoint::hit(failpoint::MERGE_AFTER_PREPARE);
        // Only now do no other processes write to the WAL any more.
        if let Some(reason) = moved_on(db, merge)? {
            stopped = Some(CommitOutcome::Outdated { reason });
            return Err(RestoreApplyError::RolledBack(EpochError::Conflict(
                "merge outdated".into(),
            )));
        }
        match apply_deltas(work_dir, cas, &meta.deltas) {
            Ok(done) => applied = Some(done),
            Err(ApplyError::RolledBack(err)) => {
                stopped = Some(CommitOutcome::Refused {
                    reason: format!("changing the files failed and was taken back: {err}"),
                });
                return Err(RestoreApplyError::RolledBack(err));
            }
            Err(ApplyError::Diverged(err)) => {
                diverged = true;
                return Err(RestoreApplyError::Diverged(err));
            }
        }
        failpoint::hit(failpoint::MERGE_AFTER_APPLY);
        Ok(event)
    });

    let unmark = || {
        if marked_before {
            Ok(())
        } else {
            clear_needs_sync(state_dir, work_dir, target)
        }
    };
    match (committed, applied) {
        (Ok(receipt), applied) => {
            failpoint::hit(failpoint::MERGE_BEFORE_CLEANUP);
            if let Some(applied) = applied {
                applied.finish();
            }
            failpoint::hit(failpoint::MERGE_BEFORE_UNMARK);
            // If SQLite lags behind, or the marker cannot be removed, the next mount checks once
            // more. The merge itself is durable.
            if receipt.materialized {
                let _ = unmark();
            }
            Ok(CommitOutcome::Committed {
                seq: receipt.seqs[0],
            })
        }
        (Err(err), None) if diverged || journal.is_poisoned() => Err(EpochError::Storage(format!(
            "the merge could not be completed: {err}; remount the workspace to repair it"
        ))),
        (Err(err), None) => {
            // `Abort` is durable and the files are as they were.
            unmark()?;
            stopped.ok_or(err)
        }
        (Err(err), Some(applied)) => {
            if journal.is_poisoned() {
                // A failed fsync leaves open whether the commit will survive. Neither keeping nor
                // undoing the files can be right in both cases, so that is left to recovery.
                return Err(EpochError::Storage(format!(
                    "writing the merge to the log failed, and only the next mount can tell whether it took effect: {err}"
                )));
            }
            applied.rollback().map_err(|undo| {
                EpochError::Storage(format!(
                    "the merge was not committed ({err}) and the files could not be put back ({undo}); remount the workspace to repair it"
                ))
            })?;
            unmark()?;
            refused(format!("the log refused the merge: {err}"))
        }
    }
}

/// Everything that can be known before the first change.
fn recheck(
    journal: &Journal,
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    merge: &PreparedMerge,
) -> Result<Option<CommitOutcome>> {
    let stop = |reason: String| Ok(Some(CommitOutcome::Refused { reason }));
    let meta = &merge.meta;
    let db = journal.db();
    if journal.format() != FormatVersion::V3 {
        return stop("merging needs a workspace in format v3".into());
    }
    if let Some(reason) = moved_on(db, merge)? {
        return Ok(Some(CommitOutcome::Outdated { reason }));
    }

    // The plan may come from another process, so it is checked against the recorded tree.
    let mut tree = as_tree(db.list_tree_entries(&merge.target)?);
    if root_of(&tree) != meta.target_root {
        return stop("the plan was made for another state of the target".into());
    }
    for delta in &meta.deltas {
        if !matches!(router.route(&delta.rel_path), PathRoute::Tracked) {
            return stop(format!("'{}' is ignored or protected here", delta.rel_path));
        }
        if tree.get(&delta.rel_path) != delta.before.as_ref() {
            return stop(format!("the plan does not match '{}'", delta.rel_path));
        }
        match &delta.after {
            Some(after) => tree.insert(delta.rel_path.clone(), after.clone()),
            None => tree.remove(&delta.rel_path),
        };
    }
    if root_of(&tree) != meta.result_root {
        return stop("the plan does not lead to the result it promises".into());
    }

    if let Some(lock) = git_lock(work_dir)? {
        return stop(format!("Git is working in the target ('{lock}' exists)"));
    }
    let found = find_mismatches(work_dir, &meta.deltas);
    if !found.is_empty() {
        return stop(format!(
            "files of the target were changed without going through the mount; remount it or run `epochfs fsck` first: {}",
            listed(&found)
        ));
    }
    let tombstones = db.tombstoned_hash_set()?;
    let missing = unavailable_contents(cas, &tombstones, &merge.target, &meta.deltas);
    if !missing.is_empty() {
        return stop(format!(
            "some content is not in the store, so the merge could not be undone after a crash: {}",
            listed(&missing)
        ));
    }
    let needed: u64 = meta
        .deltas
        .iter()
        .filter_map(|d| d.after.as_ref())
        .map(|item| item.size)
        .sum::<u64>()
        .saturating_add(SPARE_DISK_BYTES);
    if let Some(free) = free_disk_bytes(work_dir)
        && free < needed
    {
        return stop(format!(
            "not enough disk space: {needed} bytes needed, {free} free"
        ));
    }
    Ok(None)
}

/// Why the plan no longer fits the branches, if it does not.
fn moved_on(db: &MetaDb, merge: &PreparedMerge) -> Result<Option<String>> {
    let meta = &merge.meta;
    let now = head(db, &merge.target)?.map(|v| v.seq);
    if now != Some(meta.target_seq) {
        return Ok(Some(format!(
            "'{}' has new commits since the check",
            merge.target
        )));
    }
    // New files in the source do not matter: this merges the version that was checked. But if it
    // merged the target in the meantime, the two merges would have no common base later on.
    let Some(source) = head(db, &meta.source_branch)? else {
        return Ok(Some(format!("'{}' is gone", meta.source_branch)));
    };
    let turned = events_between(db, &meta.source_branch, meta.source_seq, source.seq)?
        .iter()
        .any(|ev| matches!(ev.op, OpKind::Merge | OpKind::Restore));
    Ok(turned.then(|| {
        format!(
            "'{}' was merged into or restored since the check",
            meta.source_branch
        )
    }))
}

fn event_of(merge: &PreparedMerge) -> WorkspaceEvent {
    let meta = &merge.meta;
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: fsutil::now_unix_ns(),
        actor_id: merge.actor_id.clone(),
        session_id: merge.session_id.clone(),
        tool: merge.tool.clone(),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Merge,
        branch_id: merge.target.clone(),
        rel_path: RelPath::root(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(format!(
                "merge {}@seq:{}",
                meta.source_branch, meta.source_seq
            )),
            merge: Some(meta.clone()),
            ..EventMeta::default()
        },
    }
}

const fn refused(reason: String) -> Result<CommitOutcome> {
    Ok(CommitOutcome::Refused { reason })
}

fn listed(found: &[Mismatch]) -> String {
    let mut out: Vec<String> = found
        .iter()
        .take(MAX_LISTED)
        .map(|m| format!("'{}' {}", m.path, m.reason))
        .collect();
    if found.len() > MAX_LISTED {
        out.push(format!("and {} more", found.len() - MAX_LISTED));
    }
    out.join("; ")
}

fn git_lock(work_dir: &Path) -> Result<Option<String>> {
    let Some(dirs) = crate::git_bridge::resolve_git_dirs(work_dir) else {
        return Ok(None);
    };
    for name in ["index.lock", "HEAD.lock"] {
        let lock = dirs.git_dir.join(name);
        match std::fs::symlink_metadata(&lock) {
            Ok(_) => return Ok(Some(lock.display().to_string())),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }
    }
    Ok(None)
}

/// Free space for unprivileged users, or `None` where it cannot be told.
#[cfg(unix)]
fn free_disk_bytes(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is NUL-terminated and `stat` is large enough for the result.
    if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: a successful call has filled in `stat`.
    let stat = unsafe { stat.assume_init() };
    #[allow(clippy::useless_conversion, clippy::unnecessary_cast)]
    Some((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

#[cfg(not(unix))]
const fn free_disk_bytes(_dir: &Path) -> Option<u64> {
    None
}
