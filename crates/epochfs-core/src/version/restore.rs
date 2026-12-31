//! Restoring a branch, or selected paths, to an earlier revision.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::{PathRoute, PathRouter};
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, EpochError, EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind,
    RelPath, RestoreEventMeta, RestoreReport, Result, SessionId, ToolContext, TreeDeltaEntry,
    TreeItemSnapshot, TrustLevel, WorkspaceEvent,
};
use crate::security_gc::redact::redact_str;
use crate::wal_meta::{
    FormatVersion, Journal, RestoreApplyError, RestoreIntent, sync_unless_mounted, touch_needs_sync,
};

use super::availability::unavailable_content_error;
use super::materialize::{ancestor_rel_paths, materialize_tree, plan_content_sources};
use super::mutation::MutationLog;
use super::{
    RevisionSpec, RevisionTarget, TreeEntry, default_tool, matches_path_filter, resolve_db_revision,
};

/// Options for restoring or rolling back a branch's working tree to a target revision.
#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    pub rev: String,
    pub paths: Vec<RelPath>,
    pub force: bool,
    pub is_rollback: bool,
    pub actor_id: Option<ActorId>,
    pub session_id: Option<SessionId>,
    pub tool: Option<ToolContext>,
    pub trust_level: Option<TrustLevel>,
    pub evidence: Option<EvidenceSource>,
}

/// Restores (or rolls back) `work_dir` on `branch_id` using an already-open [`Journal`].
///
/// Everything that can be known in advance is checked before writing WAL `Prepare` or touching
/// `work_dir`: git locks, parents that are not directories, and content that cannot be obtained.
/// If applying the restore fails later, `work_dir` is rolled back before the transaction aborts.
/// Both cases are reported as errors that leave a live engine writable.
pub fn restore_with_journal(
    journal: &mut Journal,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    opts: &RestoreOptions,
) -> Result<RestoreReport> {
    restore_with_journal_checked(journal, work_dir, branch_id, cas, router, opts, None)
}

/// Apply only the revision and changes in the confirmed preview, if supplied.
pub fn restore_with_journal_checked(
    journal: &mut Journal,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    opts: &RestoreOptions,
    expected_preview: Option<&str>,
) -> Result<RestoreReport> {
    let spec = RevisionSpec::parse(&opts.rev)?;
    if spec.target == RevisionTarget::Work {
        return Err(EpochError::InvalidArgument(
            "cannot restore working tree to @work".into(),
        ));
    }

    check_git_locks(work_dir)?;
    let ((target_branch, target_seq, target_all), current_all) =
        journal.db().read_consistently(|db| {
            Ok((
                resolve_db_revision(db, branch_id, &spec)?,
                db.list_tree_entries(branch_id)?,
            ))
        })?;
    // Check the very trees we are about to apply. Re-resolving a moving target (e.g. another
    // branch's @head) after a successful check would open a second race.
    if let Some(expected) = expected_preview {
        let preview = super::preview::restore_from_trees(
            branch_id,
            &spec,
            &opts.paths,
            &current_all,
            &target_branch,
            target_seq,
            &target_all,
        )?;
        if preview.token != expected {
            return Err(EpochError::Conflict(super::preview::PREVIEW_STALE.into()));
        }
        // Whole-tree materialization also removes extra files from disk. A direct edit to
        // lower_dir may have no event. Never remove it on the strength of a DB-only preview.
        if opts.paths.is_empty() || opts.paths.iter().any(RelPath::is_root) {
            let disk = fsutil::with_readable_dirs(work_dir, || {
                super::diff::read_routed_work_tree(work_dir, branch_id, router)
            })
            .map_err(|e| EpochError::Conflict(format!("cannot verify working tree: {e}")))?;
            let same = disk.len() == current_all.len()
                && disk
                    .iter()
                    .zip(&current_all)
                    .all(|(a, b)| a.rel_path == b.rel_path && snapshot_of(a) == snapshot_of(b));
            if !same {
                return Err(EpochError::Conflict(super::preview::PREVIEW_STALE.into()));
            }
        }
    }

    let _dirs = crate::fsutil::open_recorded_unreadable_dirs(journal.db(), branch_id, work_dir)?;

    let mut target_map: BTreeMap<RelPath, TreeEntry> = BTreeMap::new();
    for entry in &target_all {
        if matches_path_filter(&entry.rel_path, &opts.paths) {
            target_map.insert(entry.rel_path.clone(), entry.clone());
        }
    }
    if !opts.paths.is_empty() {
        let all_target_by_path: BTreeMap<RelPath, TreeEntry> = target_all
            .iter()
            .map(|e| (e.rel_path.clone(), e.clone()))
            .collect();
        let all_current_by_path: BTreeMap<RelPath, TreeEntry> = current_all
            .iter()
            .map(|e| (e.rel_path.clone(), e.clone()))
            .collect();
        let missing_parents: Vec<TreeEntry> = target_map
            .keys()
            .flat_map(ancestor_rel_paths)
            .filter_map(|anc| {
                if !target_map.contains_key(&anc)
                    && !all_current_by_path.contains_key(&anc)
                    && let Some(dir_entry) = all_target_by_path.get(&anc)
                    && dir_entry.kind == FileKind::Dir
                {
                    return Some(dir_entry.clone());
                }
                None
            })
            .collect();
        for dir_entry in missing_parents {
            target_map.insert(dir_entry.rel_path.clone(), dir_entry);
        }
    }

    let mut current_map: BTreeMap<RelPath, TreeEntry> = BTreeMap::new();
    for entry in &current_all {
        if target_map.contains_key(&entry.rel_path)
            || matches_path_filter(&entry.rel_path, &opts.paths)
        {
            current_map.insert(entry.rel_path.clone(), entry.clone());
        }
    }

    let tombstones = journal.db().tombstoned_hash_set()?;
    let tombstoned_paths: HashSet<RelPath> = target_map
        .iter()
        .filter_map(|(path, entry)| {
            if matches!(entry.kind, FileKind::File | FileKind::Symlink)
                && entry
                    .content_hash
                    .is_some_and(|h| !cas.contains(&h) && tombstones.contains(&h))
            {
                Some(path.clone())
            } else {
                None
            }
        })
        .collect();
    for path in &tombstoned_paths {
        target_map.remove(path);
    }
    if !tombstoned_paths.is_empty() {
        eprintln!(
            "warning: skipping {} purged/tombstoned path(s) while restoring '{}'",
            tombstoned_paths.len(),
            opts.rev
        );
    }

    let target_list: Vec<TreeEntry> = target_map.values().cloned().collect();
    check_parents_are_dirs(work_dir, router, &target_map, &opts.rev)?;
    let (sources, unavailable) = plan_content_sources(
        work_dir,
        cas,
        router,
        &tombstones,
        &target_list,
        &current_all,
    );
    if !unavailable.is_empty() {
        return Err(unavailable_content_error(
            &format!("restore '{}'", opts.rev),
            &unavailable,
        ));
    }

    let mut deltas = Vec::new();
    let mut restored_files = 0u64;
    let mut deleted_files = 0u64;
    let mut all_paths: Vec<RelPath> = current_map
        .keys()
        .chain(target_map.keys())
        .cloned()
        .collect();
    all_paths.sort();
    all_paths.dedup();

    for rel_path in all_paths {
        // Skipped paths stay as they are on disk, including anything below them.
        if tombstoned_paths.contains(&rel_path)
            || ancestor_rel_paths(&rel_path)
                .iter()
                .any(|anc| tombstoned_paths.contains(anc))
        {
            continue;
        }
        match router.route(&rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => continue,
            PathRoute::Tracked => {}
        }
        let before = current_map.get(&rel_path).map(snapshot_of);
        let after = target_map.get(&rel_path).map(snapshot_of);
        if before != after {
            if after.as_ref().is_some_and(|a| a.kind != FileKind::Dir) {
                restored_files += 1;
            } else if after.is_none() && before.as_ref().is_some_and(|b| b.kind != FileKind::Dir) {
                deleted_files += 1;
            }
            deltas.push(TreeDeltaEntry {
                rel_path,
                before,
                after,
            });
        }
    }

    let mut skipped_paths: Vec<RelPath> = tombstoned_paths.iter().cloned().collect();
    skipped_paths.sort();
    let intent = RestoreIntent {
        branch_id: branch_id.clone(),
        target_rev: opts.rev.clone(),
        target_seq,
        paths: opts.paths.clone(),
    };

    check_event_fits(journal, &deltas, &opts.rev)?;

    let mut skipped_git = false;
    let mut skipped_bypass = false;
    let mut applied: Option<MutationLog> = None;
    let committed = journal.commit_restore_with_prepare(&intent, |_db, audit_seq| {
        let mut log = MutationLog::reversible();
        let mat = match materialize_tree(
            work_dir,
            cas,
            router,
            &target_list,
            &opts.paths,
            &tombstoned_paths,
            &sources,
            &mut log,
        ) {
            Ok(mat) => mat,
            Err(err) => {
                roll_back(log, cas, branch_id, &err)?;
                // Disk and metadata agree again, so this must not halt a live engine.
                return Err(RestoreApplyError::RolledBack(EpochError::Conflict(
                    format!(
                        "restore '{}' failed and was rolled back, nothing was changed: {err}",
                        opts.rev
                    ),
                )));
            }
        };
        applied = Some(log);
        if let Some(state_dir) = cas.cas_dir().parent() {
            sync_unless_mounted(state_dir, work_dir, branch_id)
                .map_err(RestoreApplyError::Diverged)?;
        }
        skipped_git = mat.skipped_git;
        skipped_bypass = mat.skipped_bypass;

        let verb = if opts.is_rollback {
            "rollback"
        } else {
            "restore"
        };
        let audit_reason = if tombstoned_paths.is_empty() {
            format!("{verb} {}", opts.rev)
        } else {
            format!(
                "{verb} {} (skipped_tombstoned={})",
                opts.rev,
                tombstoned_paths.len()
            )
        };
        Ok(WorkspaceEvent {
            seq: audit_seq,
            tx_id: 0,
            timestamp_ns: fsutil::now_unix_ns(),
            actor_id: opts
                .actor_id
                .clone()
                .unwrap_or_else(|| ActorId::new("system:epochfs")),
            session_id: opts
                .session_id
                .clone()
                .unwrap_or_else(|| SessionId::new("restore")),
            tool: opts.tool.clone().unwrap_or_else(|| default_tool(verb)),
            trust_level: opts.trust_level.unwrap_or(TrustLevel::L3),
            evidence: opts.evidence.unwrap_or(EvidenceSource::MountView),
            op: OpKind::Restore,
            branch_id: branch_id.clone(),
            rel_path: RelPath::root(),
            dst_path: None,
            inode_id: InodeId(0),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta {
                coalesced_count: 1,
                audit_reason: Some(redact_str(&audit_reason)),
                restore: Some(RestoreEventMeta {
                    target_rev: opts.rev.clone(),
                    target_seq,
                    paths: opts.paths.clone(),
                    restored_files,
                    deleted_files,
                    deltas,
                    target_branch: Some(target_branch.clone()),
                    skipped_paths: skipped_paths.clone(),
                }),
                ..EventMeta::default()
            },
        })
    });
    let receipt = match (committed, applied) {
        (Ok(receipt), log) => {
            if let Some(log) = log {
                log.finish();
            }
            receipt
        }
        (Err(err), Some(log)) => {
            // The WAL refused the commit. Its own error is kept: the journal needs reopening. After
            // a failed fsync the commit may still turn out durable, so let the next mount check.
            let marked = mark_for_sync(cas, branch_id);
            if !marked && journal.wal_mut().is_poisoned() {
                // Without the marker, a durable commit would make the rollback look like an
                // offline edit. The restored tree is right in that case, and otherwise the
                // unfinished transaction makes recovery undo it.
                return Err(err);
            }
            roll_back(log, cas, branch_id, &err)?;
            return Err(err);
        }
        (Err(err), None) => return Err(err),
    };

    Ok(RestoreReport {
        branch_id: branch_id.clone(),
        target_rev: opts.rev.clone(),
        target_seq,
        audit_seq: receipt.seqs[0],
        restored_files,
        deleted_files,
        skipped_git,
        skipped_bypass,
        detached_handles: 0,
    })
}

/// Opens the branch journal, CAS, and router, and restores `work_dir` on `branch_id`.
pub fn restore_workspace(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    opts: &RestoreOptions,
) -> Result<RestoreReport> {
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let (mut journal, _) = Journal::open_for_branch(state_dir, branch_id)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let router = PathRouter::load(work_dir)?;
    restore_with_journal(&mut journal, work_dir, branch_id, &cas, &router, opts)
}

/// Refuses a restore whose event the log cannot hold, before the work directory is touched.
fn check_event_fits(journal: &Journal, deltas: &[TreeDeltaEntry], rev: &str) -> Result<()> {
    // Everything else in the event: `target_rev` and the reason, which names it again.
    const REST: usize = 64 * 1024;
    // No path is longer than `PATH_MAX`, so fewer entries than this always fit.
    if deltas.len() < 500 {
        return Ok(());
    }
    let len = serde_json::to_vec(deltas)?.len();
    if len.saturating_add(REST) <= journal.max_event_len() {
        return Ok(());
    }
    let hint = match journal.format() {
        FormatVersion::V2 => "; `epochfs migrate` raises the limit",
        FormatVersion::V3 => "",
    };
    Err(EpochError::InvalidArgument(format!(
        "restore '{rev}' changes {} paths, too many for one history record ({} MiB of at most {}); restore fewer paths at a time with `--path`{hint}",
        deltas.len(),
        len >> 20,
        journal.max_event_len() >> 20
    )))
}

/// Undoes a failed restore. If that fails too, the next mount is told to converge the work
/// directory to `meta.db`, and the returned error halts a live engine.
fn roll_back(
    log: MutationLog,
    cas: &CasStore,
    branch_id: &BranchId,
    cause: &EpochError,
) -> Result<()> {
    log.rollback().map_err(|err| {
        let advice = if mark_for_sync(cas, branch_id) {
            "remount the workspace to repair it"
        } else {
            "run `epochfs fsck` to repair it"
        };
        EpochError::Storage(format!(
            "restore failed ({cause}) and could not be rolled back ({err}); {advice}"
        ))
    })
}

/// Tells the next mount to converge the work directory to `meta.db`; returns whether that worked.
fn mark_for_sync(cas: &CasStore, branch_id: &BranchId) -> bool {
    cas.cas_dir()
        .parent()
        .is_some_and(|state_dir| touch_needs_sync(state_dir, branch_id).is_ok())
}

/// Refuses a restore below something that is not a directory and is not part of the restore.
fn check_parents_are_dirs(
    work_dir: &Path,
    router: &PathRouter,
    target_map: &BTreeMap<RelPath, TreeEntry>,
    rev: &str,
) -> Result<()> {
    let mut blocking = BTreeSet::new();
    for path in target_map.keys() {
        if !matches!(router.route(path), PathRoute::Tracked) {
            continue;
        }
        for anc in ancestor_rel_paths(path) {
            if target_map
                .get(&anc)
                .is_some_and(|e| e.kind == FileKind::Dir)
            {
                continue;
            }
            match fs::symlink_metadata(work_dir.join(anc.as_str())) {
                Ok(meta) if !meta.is_dir() => {
                    blocking.insert(anc);
                    break;
                }
                _ => {}
            }
        }
    }
    if blocking.is_empty() {
        return Ok(());
    }
    let list: Vec<String> = blocking.iter().map(|p| format!("'{p}'")).collect();
    Err(EpochError::Conflict(format!(
        "cannot restore '{rev}': {} should be a directory but is not; include it in the restored paths (nothing was changed)",
        list.join(", ")
    )))
}

fn check_git_locks(work_dir: &Path) -> Result<()> {
    let Some(dirs) = crate::git_bridge::resolve_git_dirs(work_dir) else {
        return Ok(());
    };
    for name in ["index.lock", "HEAD.lock"] {
        let lock_path = dirs.git_dir.join(name);
        match fs::symlink_metadata(&lock_path) {
            Ok(_) => {
                return Err(EpochError::Conflict(format!(
                    "git lock present at '{}'; aborting restore",
                    lock_path.display()
                )));
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }
    }
    Ok(())
}

pub(super) fn snapshot_of(entry: &TreeEntry) -> TreeItemSnapshot {
    TreeItemSnapshot {
        kind: entry.kind,
        mode: entry.mode,
        size: entry.size,
        content_hash: entry.content_hash,
    }
}
