//! `SyncLower` phase: work-dir drift planning and repair.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::cas::CasStore;
use crate::coalesce::{PathRoute, PathRouter};
use crate::concurrency::is_conflict_sidecar_name;
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, ContentHash, EpochError, EventMeta, EvidenceSource, FileKind, FileState,
    InodeId, OpKind, RecoveryEventMeta, RelPath, Result, Seq, SessionId, ToolContext, TrustLevel,
    TxId, WorkspaceEvent,
};
use crate::staging::{
    PROMOTE_PREFIX, PromoteTmpGuard, is_internal_promote_name, metadata_mode,
    remove_file_clearing_readonly, replace_file_atomic,
};
use crate::version::{TreeEntry, materialize_tree_for_recovery};
use crate::wal_meta::frame::WalWatermarkCursor;
use crate::wal_meta::journal::{CommitReceipt, Journal};

use super::os_str_bytes;
use super::quarantine::{LostFoundRecorder, copy_private_file, quarantine_lower_entry};
use super::temp_clean::TempCleanReport;

const RECOVERY_PATHS_CAP: usize = 1000;

/// Lower work-directory convergence counters included in [`FsckReport`](super::FsckReport).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LowerSyncReport {
    pub triggered: bool,
    pub reason: Option<String>,
    pub checked_paths: usize,
    pub drifted_paths: usize,
    pub reverted_paths: usize,
    pub quarantined_paths: usize,
    pub lost_found_dir: Option<String>,
    pub recovery_event_seq: Option<Seq>,
}

pub(super) fn determine_sync_reason(
    mounted_exists: bool,
    current_implicated: bool,
    current_restore_interrupted: bool,
    needs_sync_exists: bool,
) -> Option<String> {
    if current_restore_interrupted {
        Some("interrupted_restore".to_string())
    } else if current_implicated {
        Some("incomplete_tx".to_string())
    } else if needs_sync_exists {
        Some("needs_sync".to_string())
    } else if mounted_exists {
        Some("unclean_shutdown".to_string())
    } else {
        None
    }
}

#[derive(Debug, Clone)]
struct DiskEntry {
    kind: FileKind,
    mode: u32,
    size: u64,
    content_hash: Option<ContentHash>,
}

enum DriftAction {
    RestoreFromCas {
        quarantine_disk: bool,
    },
    /// The committed bytes are not in CAS, but the file at `from`, where they do not belong, still
    /// holds them (rename interrupted before its commit): move that file back.
    RestoreFromExtra {
        from: RelPath,
        quarantine_disk: bool,
    },
    /// The committed bytes were never stored (see [`TargetContent::NeverStored`]) and exist nowhere:
    /// commit what is on disk instead of rolling back.
    KeepDisk,
    RemoveExtra {
        quarantine_disk: bool,
    },
    ModeOnly,
    SkipDangling,
}

/// Whether the committed content of a tree entry can be written back to `work_dir`.
enum TargetContent {
    Available,
    /// Hash-only by design: a large file in a v2 workspace, or one above the configured limit.
    NeverStored,
    /// Should be in CAS but is not.
    Dangling(String),
}

pub(super) struct LowerSyncPlan {
    pub(super) checked_paths: usize,
    pub(super) drifted_paths: usize,
    actions: Vec<(RelPath, DriftAction)>,
    /// Targets of `RestoreFromExtra`. Each file leaves its path before another one is moved there.
    move_order: Vec<RelPath>,
    skip_paths: HashSet<RelPath>,
    pub(super) dangling_errors: Vec<String>,
    disk: BTreeMap<RelPath, DiskEntry>,
}

pub(super) type LowerSyncPhaseOutput = (
    LowerSyncReport,
    bool,
    Option<(CommitReceipt, WalWatermarkCursor)>,
);

#[allow(clippy::too_many_arguments)]
pub(super) fn run_lower_sync_phase(
    journal: &mut Journal,
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    repair: bool,
    sync_reason: Option<String>,
    _mounted_exists: bool,
    _needs_sync_exists: bool,
    aborted_tx_ids: &[TxId],
    temp: &TempCleanReport,
    lost_found: &mut LostFoundRecorder,
    errors: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> Result<LowerSyncPhaseOutput> {
    let mut lower_sync = LowerSyncReport::default();
    let total_temp_quarantined = temp.staging_quarantined + temp.promote_quarantined;

    let Some(reason) = sync_reason else {
        let mut rec_commit = None;
        if repair && total_temp_quarantined > 0 {
            lost_found.write_manifest()?;
            let lf_dir = lost_found.dir_path_string();
            let (receipt, cursor) = commit_recovery_sync_event(
                journal,
                branch_id,
                lost_found.recovery_id(),
                aborted_tx_ids,
                &[],
                total_temp_quarantined,
                lf_dir.as_deref(),
            )?;
            lower_sync.lost_found_dir = lf_dir;
            lower_sync.recovery_event_seq = Some(receipt.seqs[0]);
            rec_commit = Some((receipt, cursor));
        }
        return Ok((lower_sync, true, rec_commit));
    };

    let target_entries = journal.db().list_tree_entries(branch_id)?;
    if target_entries.is_empty() && !journal.db().has_events()? {
        let mut rec_commit = None;
        if repair && total_temp_quarantined > 0 {
            lost_found.write_manifest()?;
            let lf_dir = lost_found.dir_path_string();
            let (receipt, cursor) = commit_recovery_sync_event(
                journal,
                branch_id,
                lost_found.recovery_id(),
                aborted_tx_ids,
                &[],
                total_temp_quarantined,
                lf_dir.as_deref(),
            )?;
            lower_sync.lost_found_dir = lf_dir;
            lower_sync.recovery_event_seq = Some(receipt.seqs[0]);
            rec_commit = Some((receipt, cursor));
        }
        return Ok((lower_sync, true, rec_commit));
    }

    lower_sync.triggered = true;
    lower_sync.reason = Some(reason.clone());

    let plan = plan_lower_sync(work_dir, cas, router, &target_entries)?;
    lower_sync.checked_paths = plan.checked_paths;
    lower_sync.drifted_paths = plan.drifted_paths;

    let had_dangling = !plan.dangling_errors.is_empty();
    for err in plan.dangling_errors {
        errors.push(err);
    }

    if !repair {
        if plan.drifted_paths > 0 {
            warnings.push(format!(
                "lower work tree differs from committed metadata on {} path(s) (check-only; not reverted)",
                plan.drifted_paths
            ));
        }
        return Ok((lower_sync, !had_dangling, None));
    }

    // Every step below may be interrupted by another crash. Nothing is committed until the disk
    // has converged, and each step leaves a disk state from which a fresh plan reaches the same
    // tree, so re-running recovery is always safe.
    let threshold = cas.config().large_file_threshold;
    let mut reverted_paths_list = Vec::new();
    let mut lower_quarantined = 0usize;
    let mut from_disk = HashMap::new();
    let mut move_back = Vec::new();
    let mut keep_events = Vec::new();
    let mut effective: BTreeMap<RelPath, TreeEntry> = target_entries
        .into_iter()
        .map(|e| (e.rel_path.clone(), e))
        .collect();

    for (rel_path, action) in &plan.actions {
        let quarantine = match action {
            DriftAction::RestoreFromCas { quarantine_disk }
            | DriftAction::RemoveExtra { quarantine_disk } => *quarantine_disk,
            DriftAction::RestoreFromExtra {
                from,
                quarantine_disk,
            } => {
                from_disk.insert(rel_path, work_dir.join(from.as_str()));
                *quarantine_disk
            }
            DriftAction::ModeOnly => false,
            DriftAction::KeepDisk => {
                let Some(target) = effective.get(rel_path).cloned() else {
                    continue;
                };
                let disk = plan.disk.get(rel_path);
                if let Some((hash, src)) = quarantined_source(cas, &target, disk, lost_found)? {
                    move_back.push((src, rel_path, Some(hash)));
                    disk.is_some_and(|d| d.kind != FileKind::Dir)
                } else {
                    effective.remove(rel_path);
                    let (events, kept) = keep_disk_state(work_dir, cas, &target, disk)?;
                    keep_events.extend(events);
                    let outcome = if kept.is_some() {
                        "kept and recorded the on-disk version"
                    } else {
                        "nothing is left on disk; recorded the removal"
                    };
                    warnings.push(format!(
                        "cannot roll back '{rel_path}': its committed content ({} bytes) exceeds \
                         the CAS size limit and was never stored; {outcome}",
                        target.size
                    ));
                    if let Some(entry) = kept {
                        effective.insert(rel_path.clone(), entry);
                    }
                    continue;
                }
            }
            DriftAction::SkipDangling => continue,
        };
        if quarantine {
            quarantine_lower_entry(work_dir, rel_path, &reason, threshold, lost_found)?;
            lower_quarantined += 1;
            crash_point()?;
        }
        reverted_paths_list.push(rel_path.clone());
    }

    let moves = plan.move_order.iter().filter_map(|to| {
        let src = from_disk.remove(to)?;
        Some((src, to, None))
    });
    move_back.splice(0..0, moves.collect::<Vec<_>>());

    // Some moves have to wait until everything else is in place: a directory is in the way, or the
    // target lies below a file that is itself waiting to be moved. Their files are set aside, which
    // is safe to interrupt: `CleanTemp` takes them to `lost+found`, where the next run finds them.
    let sources: HashSet<PathBuf> = move_back.iter().map(|(src, ..)| src.clone()).collect();
    let mut late = Vec::new();
    for (i, mv) in std::mem::take(&mut move_back).into_iter().enumerate() {
        let (src, to, quarantined) = mv;
        let dst = work_dir.join(to.as_str());
        let waits = plan.disk.get(to).is_some_and(|d| d.kind == FileKind::Dir)
            || dst.ancestors().skip(1).any(|dir| sources.contains(dir));
        if !waits {
            move_back.push((src, to, quarantined));
            continue;
        }
        let aside = if quarantined.is_none() {
            let aside = work_dir.join(format!("{PROMOTE_PREFIX}back.{}.{i}", std::process::id()));
            move_file(&src, &aside)?;
            crash_point()?;
            aside
        } else {
            src
        };
        late.push((aside, to, quarantined));
    }

    for (src, to, quarantined) in move_back {
        move_file_back(work_dir, &src, to)?;
        crash_point()?;
        if let Some(hash) = quarantined {
            lost_found.forget(&src, &hash)?;
        }
    }

    if !late.is_empty() {
        let without_late: Vec<TreeEntry> = effective
            .values()
            .filter(|e| late.iter().all(|(_, to, _)| **to != e.rel_path))
            .cloned()
            .collect();
        materialize_tree_for_recovery(work_dir, cas, router, &without_late, &plan.skip_paths)?;
        crash_point()?;
        for (src, to, quarantined) in late {
            move_file_back(work_dir, &src, to)?;
            crash_point()?;
            if let Some(hash) = quarantined {
                lost_found.forget(&src, &hash)?;
            }
        }
    }

    let effective: Vec<TreeEntry> = effective.into_values().collect();
    if !reverted_paths_list.is_empty() || !keep_events.is_empty() {
        materialize_tree_for_recovery(work_dir, cas, router, &effective, &plan.skip_paths)?;
        crash_point()?;
    }

    lower_sync.reverted_paths = reverted_paths_list.len();
    lower_sync.quarantined_paths = lower_quarantined;

    let total_quarantined = lower_quarantined + total_temp_quarantined;
    if total_quarantined > 0 {
        lost_found.write_manifest()?;
    }
    let lf_dir = lost_found.dir_path_string();
    lower_sync.lost_found_dir = lf_dir.clone();

    // Kept states and the `RecoverySync` summary commit in one transaction, after the disk.
    let mut events = keep_events;
    if !reverted_paths_list.is_empty() || total_quarantined > 0 {
        events.push(recovery_sync_event(
            branch_id,
            lost_found.recovery_id(),
            aborted_tx_ids,
            &reverted_paths_list,
            total_quarantined,
            lf_dir.as_deref(),
        ));
    }
    let mut rec_commit = None;
    if !events.is_empty() {
        let receipt = journal.commit(events)?;
        let cursor = journal.wal_watermark_cursor();
        lower_sync.recovery_event_seq = receipt.seqs.last().copied();
        rec_commit = Some((receipt, cursor));
        crash_point()?;
    }

    let _ = state_dir;
    Ok((lower_sync, !had_dangling, rec_commit))
}

pub(super) fn plan_lower_sync(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
) -> Result<LowerSyncPlan> {
    plan_lower_sync_with_watermark(work_dir, cas, router, target_entries, None)
}

pub(super) fn plan_lower_sync_with_watermark<'a>(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &'a [TreeEntry],
    watermark_seq: Option<Seq>,
) -> Result<LowerSyncPlan> {
    let threshold = cas.config().large_file_threshold;
    let mut target_map: BTreeMap<RelPath, &'a TreeEntry> = BTreeMap::new();
    for entry in target_entries {
        if matches!(router.route(&entry.rel_path), PathRoute::Tracked)
            && !is_conflict_sidecar_name(
                entry
                    .rel_path
                    .as_str()
                    .rsplit('/')
                    .next()
                    .unwrap_or(entry.rel_path.as_str()),
            )
        {
            target_map.insert(entry.rel_path.clone(), entry);
        }
    }

    let mut disk_map: BTreeMap<RelPath, DiskEntry> = BTreeMap::new();
    if fsutil::is_real_dir(work_dir)? {
        scan_work_dir_tracked(
            work_dir,
            work_dir,
            "",
            router,
            &target_map,
            watermark_seq,
            &mut disk_map,
        )?;
    }

    let mut all_paths: BTreeSet<RelPath> = BTreeSet::new();
    all_paths.extend(target_map.keys().cloned());
    all_paths.extend(disk_map.keys().cloned());

    let checked_paths = all_paths.len();
    let mut drifted_paths = 0usize;
    let mut actions = Vec::new();
    let mut skip_paths = HashSet::new();
    let mut dangling_errors = Vec::new();

    // Files above the threshold whose content does not belong at their path, by content: possible
    // sources for never-stored files. A rename leaves its file at a path that is not committed, or,
    // if it replaced or was exchanged with something, at one that is.
    let mut misplaced: HashMap<ContentHash, Vec<RelPath>> = HashMap::new();
    for (rel_path, disk) in &disk_map {
        if disk.kind == FileKind::File
            && disk.size > threshold
            && let Some(hash) = disk.content_hash
            && target_map
                .get(rel_path)
                .is_none_or(|t| t.kind != FileKind::File || t.content_hash != Some(hash))
        {
            misplaced.entry(hash).or_default().push(rel_path.clone());
        }
    }
    let mut never_stored: Vec<(&'a TreeEntry, bool)> = Vec::new();
    let mut restore_actions = Vec::new();

    let mut plan_content_restore = |target: &'a TreeEntry, disk: Option<&DiskEntry>| {
        let rel_path = target.rel_path.clone();
        let quarantine_disk =
            disk.is_some_and(|d| matches!(d.kind, FileKind::File | FileKind::Symlink));
        let action = match target_content(cas, target) {
            TargetContent::Available => DriftAction::RestoreFromCas { quarantine_disk },
            TargetContent::NeverStored => {
                never_stored.push((target, quarantine_disk));
                return;
            }
            TargetContent::Dangling(msg) => {
                skip_paths.insert(rel_path.clone());
                dangling_errors.push(msg);
                DriftAction::SkipDangling
            }
        };
        restore_actions.push((rel_path, action));
    };

    for rel_path in all_paths {
        let disk_opt = disk_map.get(&rel_path);
        let target_opt = target_map.get(&rel_path).copied();

        match (disk_opt, target_opt) {
            (None, Some(target)) => {
                drifted_paths += 1;
                plan_content_restore(target, None);
            }
            (Some(disk), None) => {
                drifted_paths += 1;
                let quarantine_disk = matches!(disk.kind, FileKind::File | FileKind::Symlink);
                actions.push((rel_path, DriftAction::RemoveExtra { quarantine_disk }));
            }
            (Some(disk), Some(target)) => {
                if disk.kind != target.kind {
                    drifted_paths += 1;
                    plan_content_restore(target, Some(disk));
                } else {
                    match target.kind {
                        FileKind::Dir => {
                            if (disk.mode & 0o7777) != (target.mode & 0o7777) {
                                drifted_paths += 1;
                                actions.push((rel_path, DriftAction::ModeOnly));
                            }
                        }
                        FileKind::File => {
                            let content_differs = disk.size != target.size
                                || disk.content_hash != target.content_hash;
                            if content_differs {
                                drifted_paths += 1;
                                plan_content_restore(target, Some(disk));
                            } else if (disk.mode & 0o7777) != (target.mode & 0o7777) {
                                drifted_paths += 1;
                                actions.push((rel_path, DriftAction::ModeOnly));
                            }
                        }
                        FileKind::Symlink => {
                            if disk.content_hash != target.content_hash {
                                drifted_paths += 1;
                                plan_content_restore(target, Some(disk));
                            }
                        }
                    }
                }
            }
            (None, None) => {}
        }
    }

    // A committed file may only give up its path if its own content can be put back there.
    // Otherwise it stays, and what the rename did is committed instead (`KeepDisk`).
    let mut stays: HashSet<RelPath> = never_stored
        .iter()
        .map(|(t, _)| t.rel_path.clone())
        .chain(skip_paths.iter().cloned())
        .collect();
    let mut moved: HashSet<RelPath> = HashSet::new();
    let mut move_order = Vec::new();
    loop {
        let before = never_stored.len();
        never_stored.retain(|&(target, quarantine_disk)| {
            let from = target.content_hash.and_then(|hash| {
                let paths = misplaced.get_mut(&hash)?;
                let i = paths.iter().rposition(|p| !stays.contains(p))?;
                Some(paths.remove(i))
            });
            let Some(from) = from else {
                return true;
            };
            stays.remove(&target.rel_path);
            moved.insert(from.clone());
            move_order.push(target.rel_path.clone());
            restore_actions.push((
                target.rel_path.clone(),
                DriftAction::RestoreFromExtra {
                    from,
                    quarantine_disk,
                },
            ));
            false
        });
        if never_stored.len() == before {
            break;
        }
    }
    move_order.reverse();
    for (target, _) in never_stored {
        restore_actions.push((target.rel_path.clone(), DriftAction::KeepDisk));
    }

    actions.extend(restore_actions);
    // The source of a move back leaves its path by the move, not through quarantine.
    for (rel_path, action) in &mut actions {
        if let DriftAction::RemoveExtra { quarantine_disk }
        | DriftAction::RestoreFromCas { quarantine_disk }
        | DriftAction::RestoreFromExtra {
            quarantine_disk, ..
        } = action
            && moved.contains(rel_path)
        {
            *quarantine_disk = false;
        }
    }
    actions.sort_by(|a, b| a.0.cmp(&b.0));

    Ok(LowerSyncPlan {
        checked_paths,
        drifted_paths,
        actions,
        move_order,
        skip_paths,
        dangling_errors,
        disk: disk_map,
    })
}

fn target_content(cas: &CasStore, target: &TreeEntry) -> TargetContent {
    if !matches!(target.kind, FileKind::File | FileKind::Symlink) {
        return TargetContent::Available;
    }
    if let Some(hash) = target.content_hash {
        // Chunks are checked in advance: an error halfway would keep the workspace from opening.
        if cas.has_single(&hash)
            || (cas.has_manifest(&hash) && cas.verify(&hash).is_ok_and(|intact| intact))
        {
            return TargetContent::Available;
        }
        if target.kind == FileKind::File
            && !cas.has_manifest(&hash)
            && cas.is_never_stored(&hash, target.size)
        {
            return TargetContent::NeverStored;
        }
    } else if target.kind == FileKind::File && target.size > cas.config().large_file_threshold {
        return TargetContent::NeverStored;
    }
    let missing = match target.content_hash {
        Some(hash) if cas.has_manifest(&hash) => {
            format!("chunks of large file {hash} are missing or damaged")
        }
        Some(hash) => format!("missing CAS object {hash}"),
        None => "missing content_hash".to_string(),
    };
    TargetContent::Dangling(format!(
        "cannot restore '{}' on branch '{}': {missing}",
        target.rel_path, target.branch_id
    ))
}

/// Builds the events that make committed metadata match what is on disk at `target.rel_path`, and
/// the resulting tree entry (`None` when nothing that can be kept is there). A kept file at or
/// below the size limit is stored in CAS first, so the new entry never dangles. A directory in
/// the way is not kept here: its files are ordinary extras and go to quarantine.
fn keep_disk_state(
    work_dir: &Path,
    cas: &CasStore,
    target: &TreeEntry,
    disk: Option<&DiskEntry>,
) -> Result<(Vec<WorkspaceEvent>, Option<TreeEntry>)> {
    let state = |kind, size, mode, content_hash| FileState {
        exists: true,
        kind: Some(kind),
        size,
        mode,
        content_hash,
    };
    let before = state(target.kind, target.size, target.mode, target.content_hash);
    let event = |op, before: &FileState, after: &FileState| {
        let mut ev = recovery_event(op, &target.branch_id, target.rel_path.clone());
        ev.before_state = before.clone();
        ev.after_state = after.clone();
        ev.meta.audit_reason = Some("RecoveryKeep(committed_content_never_stored)".to_string());
        ev
    };
    let gone = FileState::default();

    let abs = work_dir.join(target.rel_path.as_str());
    let (stored, after) = match disk {
        Some(d) if d.kind == FileKind::File => {
            let out = cas.put_file(&abs)?;
            (out.hash, state(d.kind, out.size, d.mode, Some(out.hash)))
        }
        Some(d) if d.kind == FileKind::Symlink => {
            let link = fs::read_link(&abs)?;
            let out = cas.put_bytes(os_str_bytes(link.as_os_str()))?;
            (out.hash, state(d.kind, out.size, d.mode, Some(out.hash)))
        }
        _ => return Ok((vec![event(OpKind::Unlink, &before, &gone)], None)),
    };
    let kind = after.kind.unwrap_or(target.kind);
    let events = if kind == FileKind::File {
        vec![event(OpKind::Write, &before, &after)]
    } else {
        vec![
            event(OpKind::Unlink, &before, &gone),
            event(OpKind::Symlink, &gone, &after),
        ]
    };
    let entry = TreeEntry {
        kind,
        size: after.size,
        mode: after.mode,
        content_hash: Some(stored),
        ..target.clone()
    };
    Ok((events, Some(entry)))
}

/// Looks in `lost+found` for the committed bytes of a never-stored file. An interrupted restore
/// leaves them there: it sets the file aside under a promote name, which `CleanTemp` quarantines.
/// Only used when the path is empty on disk, holds content that is already stored, or holds a
/// directory, whose files are quarantined; otherwise the disk holds a newer uncommitted write,
/// which is kept.
fn quarantined_source(
    cas: &CasStore,
    target: &TreeEntry,
    disk: Option<&DiskEntry>,
    lost_found: &LostFoundRecorder,
) -> Result<Option<(ContentHash, PathBuf)>> {
    let replaceable = disk.is_none_or(|d| {
        d.kind == FileKind::Dir || d.content_hash.is_some_and(|hash| cas.contains(&hash))
    });
    let Some(hash) = target.content_hash else {
        return Ok(None);
    };
    if !replaceable {
        return Ok(None);
    }
    let found = lost_found.find_content(&hash, target.size)?;
    Ok(found.map(|path| (hash, path)))
}

/// Moves `src` to the committed path `to`. Missing or displaced parent directories are
/// recreated; `materialize_tree_for_recovery` sets the final modes afterwards.
fn move_file_back(work_dir: &Path, src: &Path, to: &RelPath) -> Result<()> {
    let dst = work_dir.join(to.as_str());
    let mut dir = work_dir.to_path_buf();
    if let Some((parents, _)) = to.as_str().rsplit_once('/') {
        for comp in parents.split('/') {
            let parent = dir.clone();
            dir.push(comp);
            if fsutil::is_real_dir(&dir)? {
                continue;
            }
            with_writable_dir(&parent, || {
                // A file here is uncommitted and was quarantined with the other drifted entries.
                match remove_file_clearing_readonly(&dir) {
                    Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
                fs::create_dir(&dir)
            })?;
        }
    }
    move_file(src, &dst)
}

/// Renames `src` over `dst`, or copies it across filesystems, even in read-only directories.
fn move_file(src: &Path, dst: &Path) -> Result<()> {
    let (Some(src_parent), Some(dst_parent)) = (src.parent(), dst.parent()) else {
        return Err(EpochError::Storage("cannot move a root directory".into()));
    };
    if src_parent == dst_parent {
        with_writable_dir(src_parent, || replace_file_atomic(src, dst))?;
        // One sync after restoring permissions covers both directory entries.
        return fsutil::fsync_dir(src_parent);
    }
    let mut copied = false;
    with_writable_dir(src_parent, || {
        with_writable_dir(dst_parent, || match replace_file_atomic(src, dst) {
            Err(e) if e.kind() == ErrorKind::CrossesDevices => {
                let tmp = dst_parent.join(format!("{PROMOTE_PREFIX}{}.back", std::process::id()));
                copy_private_file(src, &tmp).map_err(std::io::Error::other)?;
                let mut cleanup = PromoteTmpGuard {
                    path: Some(tmp.clone()),
                };
                replace_file_atomic(&tmp, dst)?;
                cleanup.path = None;
                copied = true;
                Ok(())
            }
            res => res,
        })?;
        // Publish the new name durably before dropping the only other copy.
        fsutil::fsync_dir(dst_parent).map_err(std::io::Error::other)?;
        if copied {
            remove_file_clearing_readonly(src)?;
        }
        Ok(())
    })?;
    fsutil::fsync_dir(src_parent)
}

/// Runs `op` with owner `rwx` on `dir`, then puts the original mode back.
fn with_writable_dir(dir: &Path, op: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
    let mode = metadata_mode(&fs::symlink_metadata(dir)?);
    let widen = mode & 0o700 != 0o700;
    let set = |m| fsutil::set_path_mode(dir, m).map_err(std::io::Error::other);
    if widen {
        set(mode | 0o700)?;
    }
    let res = op();
    if widen {
        set(mode)?;
    }
    res
}

fn scan_work_dir_tracked(
    work_dir: &Path,
    dir: &Path,
    rel_prefix: &str,
    router: &PathRouter,
    target_map: &BTreeMap<RelPath, &TreeEntry>,
    watermark_seq: Option<Seq>,
    out: &mut BTreeMap<RelPath, DiskEntry>,
) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<std::result::Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let os_name = entry.file_name();
        let Some(name) = os_name.to_str() else {
            return Err(EpochError::InvalidPath {
                path: os_name.to_string_lossy().into_owned(),
                reason: "non-UTF-8 path component",
            });
        };
        if name == ".git" || is_internal_promote_name(name) || is_conflict_sidecar_name(name) {
            continue;
        }
        let rel_str = if rel_prefix.is_empty() {
            name.to_string()
        } else {
            format!("{rel_prefix}/{name}")
        };
        let rel_path = RelPath::new(&rel_str)?;
        match router.route(&rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => continue,
            PathRoute::Tracked => {}
        }

        let abs = entry.path();
        let meta = fs::symlink_metadata(&abs)?;
        let ft = meta.file_type();
        let mode = metadata_mode(&meta);
        if ft.is_dir() {
            out.insert(
                rel_path,
                DiskEntry {
                    kind: FileKind::Dir,
                    mode,
                    size: 0,
                    content_hash: None,
                },
            );
            scan_work_dir_tracked(
                work_dir,
                &abs,
                &rel_str,
                router,
                target_map,
                watermark_seq,
                out,
            )?;
        } else if ft.is_symlink() {
            let target = fs::read_link(&abs)?;
            let bytes = os_str_bytes(target.as_os_str());
            out.insert(
                rel_path,
                DiskEntry {
                    kind: FileKind::Symlink,
                    mode,
                    size: bytes.len() as u64,
                    content_hash: Some(ContentHash::of(bytes)),
                },
            );
        } else if ft.is_file() {
            let disk_size = meta.len();
            let fast_cached_hash = match (watermark_seq, target_map.get(&rel_path).copied()) {
                (Some(wm_seq), Some(target))
                    if target.kind == FileKind::File
                        && target.size == disk_size
                        && (target.mode & 0o7777) == (mode & 0o7777)
                        && target.updated_seq <= wm_seq
                        && target.content_hash.is_some() =>
                {
                    target.content_hash
                }
                _ => None,
            };
            let (hash, size) = match fast_cached_hash {
                Some(h) => (h, disk_size),
                None => fsutil::hash_path_blake3(&abs)?,
            };
            out.insert(
                rel_path,
                DiskEntry {
                    kind: FileKind::File,
                    mode,
                    size,
                    content_hash: Some(hash),
                },
            );
        }
    }
    let _ = work_dir;
    Ok(())
}

/// A system-attributed event with empty states, for the caller to fill in.
fn recovery_event(op: OpKind, branch_id: &BranchId, rel_path: RelPath) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: fsutil::now_unix_ns(),
        actor_id: ActorId::new("system:epochfs"),
        session_id: SessionId::new("recovery"),
        tool: ToolContext {
            tool_name: "epochfs-recovery".to_string(),
            pid: std::process::id(),
            ppid: fsutil::parent_pid(),
            exe_basename: "epochfs".to_string(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: branch_id.clone(),
        rel_path,
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            ..EventMeta::default()
        },
    }
}

fn recovery_sync_event(
    branch_id: &BranchId,
    recovery_id: &str,
    aborted_tx_ids: &[TxId],
    reverted_paths: &[RelPath],
    quarantined_count: usize,
    lost_found_dir: Option<&str>,
) -> WorkspaceEvent {
    let mut ev = recovery_event(OpKind::RecoverySync, branch_id, RelPath::root());
    ev.meta.audit_reason = Some("RecoverySync(reverted_uncommitted)".to_string());
    ev.meta.recovery = Some(RecoveryEventMeta {
        recovery_id: recovery_id.to_string(),
        aborted_txs: aborted_tx_ids.to_vec(),
        reverted_paths: reverted_paths
            .iter()
            .take(RECOVERY_PATHS_CAP)
            .cloned()
            .collect(),
        reverted_paths_truncated: reverted_paths.len() > RECOVERY_PATHS_CAP,
        quarantined_count,
        lost_found_dir: lost_found_dir.map(str::to_string),
    });
    ev
}

fn commit_recovery_sync_event(
    journal: &mut Journal,
    branch_id: &BranchId,
    recovery_id: &str,
    aborted_tx_ids: &[TxId],
    reverted_paths: &[RelPath],
    quarantined_count: usize,
    lost_found_dir: Option<&str>,
) -> Result<(CommitReceipt, WalWatermarkCursor)> {
    let ev = recovery_sync_event(
        branch_id,
        recovery_id,
        aborted_tx_ids,
        reverted_paths,
        quarantined_count,
        lost_found_dir,
    );
    let receipt = journal.commit(vec![ev])?;
    let cursor = journal.wal_watermark_cursor();
    Ok((receipt, cursor))
}

/// Test hook marking a place where recovery may be interrupted; does nothing in normal builds.
#[cfg(not(test))]
#[inline]
pub(super) fn crash_point() -> Result<()> {
    Ok(())
}

#[cfg(test)]
pub(super) use tests::crash_point;
#[cfg(all(test, unix))]
pub(crate) use tests::crash_recovery_at;

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::cas::CasConfig;
    use crate::wal_meta::recovery::{
        FsckMode, FsckReport, RecoveryOptions, mark_mounted, recover_branch,
    };

    thread_local! {
        /// Remaining `crash_point` hits before one fails; 0 disables the hook.
        static CRASH_IN: Cell<usize> = const { Cell::new(0) };
    }

    /// Makes recovery on this thread fail at its `n`-th crash point; 0 disarms. Returns whether the
    /// previously armed crash is still pending.
    #[cfg(unix)]
    pub(crate) fn crash_recovery_at(n: usize) -> bool {
        CRASH_IN.replace(n) != 0
    }

    pub(in crate::wal_meta::recovery) fn crash_point() -> Result<()> {
        CRASH_IN.with(|c| match c.get() {
            0 => Ok(()),
            1 => {
                c.set(0);
                Err(EpochError::Storage("injected crash".into()))
            }
            n => {
                c.set(n - 1);
                Ok(())
            }
        })
    }

    const LIMIT: u64 = 16;
    const BIG: &[u8] = b"big committed content, never stored in cas";
    const NEW: &[u8] = b"big committed content, never stored in cas + line";

    struct Ws {
        _tmp: TempDir,
        state: PathBuf,
        work: PathBuf,
        cas: CasStore,
        router: PathRouter,
        main: BranchId,
    }

    impl Ws {
        /// Commits `big`, `small`, `d/big`, `d/small`, then leaves the `.mounted` marker behind.
        fn crashed_after(mutate: impl Fn(&Path)) -> Self {
            let tmp = tempdir().unwrap();
            let (state, work) = (tmp.path().join("state"), tmp.path().join("lower"));
            fs::create_dir_all(work.join("d")).unwrap();
            fs::write(work.join("big"), BIG).unwrap();
            fs::write(work.join("small"), b"s").unwrap();
            fs::write(work.join("d/big"), [BIG, b" (d)"].concat()).unwrap();
            fs::write(work.join("d/small"), b"ds").unwrap();
            let ws = Self {
                cas: CasStore::open(&state, CasConfig::new(LIMIT)).unwrap(),
                router: PathRouter::load(&work).unwrap(),
                main: BranchId::new("main"),
                _tmp: tmp,
                state,
                work,
            };
            let (mut journal, _) = Journal::open_for_branch(&ws.state, &ws.main).unwrap();
            journal
                .ensure_baseline_seeded(&ws.work, &ws.cas, &ws.router, &ws.main)
                .unwrap();
            // A committed event, so that recovery does not take the workspace for a new one.
            let hash = ws.cas.put_bytes(b"s").unwrap().hash;
            let mut ev = recovery_event(OpKind::Write, &ws.main, RelPath::new("small").unwrap());
            ev.after_state = FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: 1,
                mode: metadata_mode(&fs::metadata(ws.work.join("small")).unwrap()),
                content_hash: Some(hash),
            };
            journal.commit(vec![ev]).unwrap();
            drop(journal);
            mark_mounted(&ws.state, &ws.main).unwrap();
            mutate(&ws.work);
            ws
        }

        fn recover(&self) -> Result<FsckReport> {
            let (mut journal, open) = Journal::open_for_branch(&self.state, &self.main)?;
            recover_branch(
                &mut journal,
                &open,
                &self.state,
                &self.work,
                &self.main,
                &self.cas,
                &self.router,
                &RecoveryOptions {
                    mode: FsckMode::OfflineRepair,
                    ..Default::default()
                },
            )
        }

        fn drifted(&self) -> usize {
            let (journal, _) = Journal::open_for_branch(&self.state, &self.main).unwrap();
            let entries = journal.db().list_tree_entries(&self.main).unwrap();
            plan_lower_sync(&self.work, &self.cas, &self.router, &entries)
                .unwrap()
                .drifted_paths
        }

        fn lost_found(&self) -> Vec<Vec<u8>> {
            files(&self.state.join("lost+found"))
        }

        fn read(&self, rel: &str) -> Option<Vec<u8>> {
            fs::read(self.work.join(rel)).ok()
        }
    }

    fn files(dir: &Path) -> Vec<Vec<u8>> {
        let Ok(entries) = fs::read_dir(dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for path in entries.map(|e| e.unwrap().path()) {
            let ft = fs::symlink_metadata(&path).unwrap().file_type();
            if ft.is_dir() {
                out.extend(files(&path));
            } else if ft.is_file() && !path.ends_with("manifest.json") {
                out.push(fs::read(&path).unwrap());
            }
        }
        out
    }

    /// Recovers from the crash left by `mutate`, crashing recovery itself at every crash point in
    /// turn, and requires each run to converge without losing or multiplying content.
    fn check(name: &str, mutate: impl Fn(&Path), expect: impl Fn(&Ws)) {
        for crash_at in 0.. {
            let ws = Ws::crashed_after(&mutate);
            let before = files(&ws.work);
            CRASH_IN.set(crash_at);
            let mut first = ws.recover();
            let crashed = crash_at > 0 && first.is_err();
            if crashed {
                // The second run is interrupted as well.
                CRASH_IN.set(crash_at);
                first = ws.recover();
            }
            CRASH_IN.set(0);
            let tag = format!("{name}, crash point {crash_at}");
            let rep = if crashed && first.is_err() {
                ws.recover()
            } else {
                first
            }
            .unwrap_or_else(|e| panic!("{tag}: workspace does not open: {e}"));
            assert!(rep.ok, "{tag}: {:?}", rep.errors);
            assert_eq!(ws.drifted(), 0, "{tag}: tree and disk differ");

            let lost = ws.lost_found();
            let kept = files(&ws.work);
            for content in &before {
                assert!(
                    kept.contains(content)
                        || lost.contains(content)
                        || ws.cas.contains(&ContentHash::of(content)),
                    "{tag}: lost {:?}",
                    String::from_utf8_lossy(content)
                );
                let copies = lost.iter().filter(|c| *c == content).count();
                assert!(
                    copies <= 1 || content.len() as u64 <= LIMIT,
                    "{tag}: {copies} copies in lost+found"
                );
            }
            expect(&ws);

            let again = ws.recover().unwrap();
            assert!(again.ok && !again.lower_sync.triggered, "{tag}");
            mark_mounted(&ws.state, &ws.main).unwrap();
            let unclean = ws.recover().unwrap();
            assert_eq!(unclean.lower_sync.drifted_paths, 0, "{tag}");
            assert_eq!(unclean.lower_sync.recovery_event_seq, None, "{tag}");
            assert_eq!(ws.lost_found(), lost, "{tag}: lost+found grew");
            if crash_at > 0 && !crashed {
                assert!(crash_at > 1, "{tag}: no crash point was reached");
                break;
            }
        }
    }

    #[test]
    fn unstorable_file_keeps_uncommitted_content() {
        check(
            "append",
            |w| fs::write(w.join("big"), NEW).unwrap(),
            |ws| {
                assert_eq!(ws.read("big").as_deref(), Some(NEW));
                assert!(ws.lost_found().is_empty());
            },
        );
        check(
            "shrunk below the limit",
            |w| fs::write(w.join("big"), b"tiny").unwrap(),
            |ws| {
                assert_eq!(ws.read("big").as_deref(), Some(&b"tiny"[..]));
                assert!(ws.cas.contains(&ContentHash::of(b"tiny")));
            },
        );
        check(
            "append next to an ordinary uncommitted write",
            |w| {
                fs::write(w.join("big"), NEW).unwrap();
                fs::write(w.join("small"), b"dirty").unwrap();
            },
            |ws| {
                assert_eq!(ws.read("big").as_deref(), Some(NEW));
                assert_eq!(ws.read("small").as_deref(), Some(&b"s"[..]));
                assert!(ws.lost_found().contains(&b"dirty".to_vec()));
            },
        );
    }

    #[test]
    fn unstorable_file_is_moved_back_after_interrupted_rename() {
        check(
            "rename file",
            |w| fs::rename(w.join("big"), w.join("moved")).unwrap(),
            |ws| {
                assert_eq!(ws.read("big").as_deref(), Some(BIG));
                assert_eq!(ws.read("moved"), None);
            },
        );
        check(
            "rename directory",
            |w| fs::rename(w.join("d"), w.join("e")).unwrap(),
            |ws| {
                assert!(ws.read("d/big").is_some() && ws.read("d/small").is_some());
                assert!(!ws.work.join("e").exists());
            },
        );
        check(
            "directory renamed and its name reused by a file",
            |w| {
                fs::rename(w.join("d"), w.join("e")).unwrap();
                fs::write(w.join("d"), NEW).unwrap();
            },
            |ws| assert!(ws.read("d/big").is_some() && ws.read("d/small").is_some()),
        );
        check(
            "rotate",
            |w| {
                fs::rename(w.join("big"), w.join("big.1")).unwrap();
                fs::write(w.join("big"), NEW).unwrap();
            },
            |ws| {
                assert_eq!(ws.read("big").as_deref(), Some(BIG));
                assert!(ws.lost_found().contains(&NEW.to_vec()));
            },
        );
    }

    /// Exchanges two paths; with a crash in between this is what `RENAME_EXCHANGE` leaves.
    fn exchange(w: &Path, a: &str, b: &str) {
        fs::rename(w.join(a), w.join("tmp")).unwrap();
        fs::rename(w.join(b), w.join(a)).unwrap();
        fs::rename(w.join("tmp"), w.join(b)).unwrap();
    }

    #[test]
    fn unstorable_file_stays_reachable_after_it_replaced_or_was_exchanged() {
        let big_d = [BIG, b" (d)"].concat();
        let rolled_back = |ws: &Ws| {
            assert_eq!(ws.read("big").as_deref(), Some(BIG));
            assert_eq!(ws.read("small").as_deref(), Some(&b"s"[..]));
            assert_eq!(ws.read("d/big"), Some([BIG, b" (d)"].concat()));
            assert_eq!(ws.read("d/small").as_deref(), Some(&b"ds"[..]));
            assert_eq!(files(&ws.work).len(), 4);
            let left = ws.lost_found();
            assert!(!left.iter().any(|f| f.starts_with(BIG)), "{left:?}");
        };
        let mv = |a: &'static str, b: &'static str| {
            move |w: &Path| fs::rename(w.join(a), w.join(b)).unwrap()
        };
        check("over a small file", mv("big", "small"), rolled_back);
        check("into a directory", mv("big", "d/small"), rolled_back);
        check("out of a directory", mv("d/big", "small"), rolled_back);
        check(
            "exchange with a small file",
            |w| exchange(w, "big", "small"),
            rolled_back,
        );
        check(
            "exchange across directories",
            |w| exchange(w, "d/big", "small"),
            rolled_back,
        );
        check(
            "exchange with a directory",
            |w| exchange(w, "big", "d"),
            rolled_back,
        );
        check(
            "chain of two renames",
            |w| {
                fs::rename(w.join("d/big"), w.join("small")).unwrap();
                fs::rename(w.join("big"), w.join("d/big")).unwrap();
            },
            rolled_back,
        );
        check(
            "chain that ends outside the tree",
            |w| {
                fs::rename(w.join("big"), w.join("new")).unwrap();
                fs::rename(w.join("d/big"), w.join("big")).unwrap();
            },
            rolled_back,
        );
        check(
            "subtree moved below a new directory that took the file's name",
            |w| {
                fs::rename(w.join("big"), w.join("d/small")).unwrap();
                fs::create_dir(w.join("big")).unwrap();
                fs::rename(w.join("d"), w.join("big/d")).unwrap();
            },
            rolled_back,
        );

        // The replaced content is gone for good, so the rename is completed instead.
        check(
            "over another unstorable file",
            mv("big", "d/big"),
            |ws: &Ws| {
                assert_eq!(ws.read("big"), None);
                assert_eq!(ws.read("d/big").as_deref(), Some(BIG));
            },
        );
        check(
            "exchange of two unstorable files",
            |w| exchange(w, "big", "d/big"),
            |ws: &Ws| {
                assert_eq!(ws.read("big").as_ref(), Some(&big_d));
                assert_eq!(ws.read("d/big").as_deref(), Some(BIG));
            },
        );
    }

    #[test]
    fn recovery_moves_a_large_file_over_a_readonly_placeholder() {
        check(
            "read-only placeholder",
            |w| {
                fs::rename(w.join("big"), w.join("moved")).unwrap();
                let placeholder = w.join("big");
                fs::write(&placeholder, b"x").unwrap();
                fs::hard_link(&placeholder, w.parent().unwrap().join("outside")).unwrap();
                fsutil::set_path_mode(&placeholder, 0o444).unwrap();
            },
            |ws| {
                assert_eq!(ws.read("big").as_deref(), Some(BIG));
                assert_eq!(ws.read("moved"), None);
                assert!(ws.lost_found().contains(&b"x".to_vec()));
                let outside = ws.work.parent().unwrap().join("outside");
                assert_eq!(fs::read(&outside).unwrap(), b"x");
                assert!(fs::metadata(outside).unwrap().permissions().readonly());
            },
        );
    }

    #[test]
    fn unstorable_file_set_aside_by_interrupted_restore_is_put_back() {
        let set_aside = |w: &Path| {
            fs::rename(w.join("d/big"), w.join("d/.epochfs-promote.undo.1")).unwrap();
        };
        let back = |ws: &Ws| {
            assert!(ws.read("d/big").is_some_and(|b| b.starts_with(BIG)));
            let left = ws.lost_found();
            assert!(!left.iter().any(|f| f.starts_with(BIG)), "{left:?}");
        };
        check("set aside", set_aside, back);
        check(
            "set aside and replaced by the restored version",
            |w| {
                set_aside(w);
                fs::write(w.join("d/big"), b"ds").unwrap();
            },
            back,
        );
    }

    #[test]
    fn quarantined_old_content_does_not_displace_a_newer_write() {
        let ws = Ws::crashed_after(|w| fs::write(w.join("big"), NEW).unwrap());
        let old = ws.state.join("lost+found/earlier/lower");
        fs::create_dir_all(&old).unwrap();
        fs::write(old.join("big"), BIG).unwrap();
        assert!(ws.recover().unwrap().ok);
        assert_eq!(ws.read("big").as_deref(), Some(NEW));
        assert_eq!(ws.lost_found(), [BIG]);
    }

    #[test]
    fn unstorable_file_removed_or_replaced_by_another_kind_still_opens() {
        let recorded_gone = |ws: &Ws| {
            let (journal, _) = Journal::open_for_branch(&ws.state, &ws.main).unwrap();
            let entries = journal.db().list_tree_entries(&ws.main).unwrap();
            assert!(entries.iter().all(|e| e.rel_path.as_str() != "big"));
        };
        check(
            "unlink",
            |w| fs::remove_file(w.join("big")).unwrap(),
            recorded_gone,
        );
        check(
            "replaced by a directory",
            |w| {
                fs::rename(w.join("big"), w.join("t")).unwrap();
                fs::create_dir(w.join("big")).unwrap();
                fs::rename(w.join("t"), w.join("big/inner")).unwrap();
            },
            // Once the directory is out of the way, a repeated recovery can put the file back.
            |ws| {
                if ws.read("big").as_deref() != Some(BIG) {
                    recorded_gone(ws);
                    assert!(ws.lost_found().contains(&BIG.to_vec()));
                }
            },
        );
        #[cfg(unix)]
        check(
            "replaced by a symlink",
            |w| {
                fs::remove_file(w.join("big")).unwrap();
                std::os::unix::fs::symlink("small", w.join("big")).unwrap();
            },
            |ws| {
                let link = fs::read_link(ws.work.join("big")).unwrap();
                assert_eq!(link, Path::new("small"));
            },
        );
    }

    #[test]
    fn uncommitted_large_files_reach_lost_found_exactly_once() {
        check(
            "new large file",
            |w| fs::write(w.join("fresh"), NEW).unwrap(),
            |ws| {
                assert_eq!(ws.read("fresh"), None);
                assert_eq!(ws.lost_found(), [NEW]);
            },
        );
        check(
            "small file grown past the limit",
            |w| fs::write(w.join("small"), NEW).unwrap(),
            |ws| {
                assert_eq!(ws.read("small").as_deref(), Some(&b"s"[..]));
                assert_eq!(ws.lost_found(), [NEW]);
            },
        );
    }

    #[test]
    fn interrupted_quarantine_preserves_one_private_copy_of_a_linked_large_file() {
        check(
            "extra large file linked outside the work tree",
            |w| {
                let fresh = w.join("fresh");
                fs::write(&fresh, NEW).unwrap();
                fs::hard_link(&fresh, w.parent().unwrap().join("outside")).unwrap();
                fsutil::set_path_mode(&fresh, 0o444).unwrap();
            },
            |ws| {
                assert_eq!(ws.read("fresh"), None);
                assert_eq!(ws.lost_found(), [NEW]);
                let outside = ws.work.parent().unwrap().join("outside");
                assert_eq!(fs::read(&outside).unwrap(), NEW);
                assert!(fs::metadata(outside).unwrap().permissions().readonly());
            },
        );
    }

    #[test]
    fn quarantine_does_not_touch_an_inode_shared_with_another_branch() {
        let ws = Ws::crashed_after(|w| fs::write(w.join("fresh"), NEW).unwrap());
        let sibling = ws.state.join("sibling");
        fs::hard_link(ws.work.join("fresh"), &sibling).unwrap();
        fsutil::set_path_mode(&sibling, 0o644).unwrap();
        let report = ws.recover().unwrap();
        assert!(report.ok);
        assert_eq!(ws.lost_found(), [NEW]);
        assert_eq!(metadata_mode(&fs::metadata(&sibling).unwrap()), 0o644);
        let root = report.lower_sync.lost_found_dir.unwrap();
        fs::write(Path::new(&root).join("lower/fresh"), b"edit").unwrap();
        assert_eq!(fs::read(sibling).unwrap(), NEW);
    }

    #[cfg(unix)]
    #[test]
    fn move_back_works_across_read_only_directories() {
        use std::os::unix::fs::PermissionsExt;
        let ro = |p: PathBuf| fs::set_permissions(p, fs::Permissions::from_mode(0o555)).unwrap();
        let ws = Ws::crashed_after(|w| {
            fs::create_dir(w.join("e")).unwrap();
            fs::rename(w.join("big"), w.join("e/big")).unwrap();
            ro(w.join("e"));
        });
        assert!(ws.recover().unwrap().ok);
        assert_eq!(ws.read("big").as_deref(), Some(BIG));
        assert_eq!(ws.drifted(), 0);
    }
}
