//! `SyncLower` phase: work-dir drift planning and repair.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::Path;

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
use crate::staging::{is_internal_promote_name, metadata_mode};
use crate::version::{TreeEntry, materialize_tree_for_recovery};
use crate::wal_meta::frame::WalWatermarkCursor;
use crate::wal_meta::journal::{CommitReceipt, Journal};

use super::os_str_bytes;
use super::quarantine::{LostFoundRecorder, quarantine_lower_entry};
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
    RestoreFromCas { quarantine_disk: bool },
    RemoveExtra { quarantine_disk: bool },
    ModeOnly,
    SkipDangling,
}

pub(super) struct LowerSyncPlan {
    pub(super) checked_paths: usize,
    pub(super) drifted_paths: usize,
    actions: Vec<(RelPath, DriftAction)>,
    skip_paths: HashSet<RelPath>,
    pub(super) dangling_errors: Vec<String>,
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
    let event_count = journal.db().event_count()?;
    if target_entries.is_empty() && event_count == 0 {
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

    let mut reverted_paths_list = Vec::new();
    let mut lower_quarantined = 0usize;

    for (rel_path, action) in &plan.actions {
        match action {
            DriftAction::RestoreFromCas { quarantine_disk } => {
                if *quarantine_disk {
                    quarantine_lower_entry(work_dir, rel_path, &reason, lost_found)?;
                    lower_quarantined += 1;
                }
                reverted_paths_list.push(rel_path.clone());
            }
            DriftAction::RemoveExtra { quarantine_disk } => {
                if *quarantine_disk {
                    quarantine_lower_entry(work_dir, rel_path, &reason, lost_found)?;
                    lower_quarantined += 1;
                }
                reverted_paths_list.push(rel_path.clone());
            }
            DriftAction::ModeOnly => {
                reverted_paths_list.push(rel_path.clone());
            }
            DriftAction::SkipDangling => {}
        }
    }

    if !reverted_paths_list.is_empty() {
        materialize_tree_for_recovery(work_dir, cas, router, &target_entries, &plan.skip_paths)?;
    }

    lower_sync.reverted_paths = reverted_paths_list.len();
    lower_sync.quarantined_paths = lower_quarantined;

    let total_quarantined = lower_quarantined + total_temp_quarantined;
    if total_quarantined > 0 {
        lost_found.write_manifest()?;
    }
    let lf_dir = lost_found.dir_path_string();
    lower_sync.lost_found_dir = lf_dir.clone();

    let mut rec_commit = None;
    if !reverted_paths_list.is_empty() || total_quarantined > 0 {
        let (receipt, cursor) = commit_recovery_sync_event(
            journal,
            branch_id,
            lost_found.recovery_id(),
            aborted_tx_ids,
            &reverted_paths_list,
            total_quarantined,
            lf_dir.as_deref(),
        )?;
        lower_sync.recovery_event_seq = Some(receipt.seqs[0]);
        rec_commit = Some((receipt, cursor));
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

pub(super) fn plan_lower_sync_with_watermark(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    watermark_seq: Option<Seq>,
) -> Result<LowerSyncPlan> {
    let threshold = cas.config().large_file_threshold;
    let mut target_map: BTreeMap<RelPath, &TreeEntry> = BTreeMap::new();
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

    for rel_path in all_paths {
        let disk_opt = disk_map.get(&rel_path);
        let target_opt = target_map.get(&rel_path).copied();

        match (disk_opt, target_opt) {
            (None, Some(target)) => {
                drifted_paths += 1;
                if let Some(msg) = check_target_cas_available(cas, target, threshold) {
                    skip_paths.insert(rel_path.clone());
                    dangling_errors.push(msg);
                    actions.push((rel_path, DriftAction::SkipDangling));
                } else {
                    actions.push((
                        rel_path,
                        DriftAction::RestoreFromCas {
                            quarantine_disk: false,
                        },
                    ));
                }
            }
            (Some(disk), None) => {
                drifted_paths += 1;
                let quarantine_disk = matches!(disk.kind, FileKind::File | FileKind::Symlink);
                actions.push((rel_path, DriftAction::RemoveExtra { quarantine_disk }));
            }
            (Some(disk), Some(target)) => {
                if disk.kind != target.kind {
                    drifted_paths += 1;
                    if let Some(msg) = check_target_cas_available(cas, target, threshold) {
                        skip_paths.insert(rel_path.clone());
                        dangling_errors.push(msg);
                        actions.push((rel_path, DriftAction::SkipDangling));
                    } else {
                        let quarantine_disk =
                            matches!(disk.kind, FileKind::File | FileKind::Symlink);
                        actions.push((rel_path, DriftAction::RestoreFromCas { quarantine_disk }));
                    }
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
                                if let Some(msg) =
                                    check_target_cas_available(cas, target, threshold)
                                {
                                    skip_paths.insert(rel_path.clone());
                                    dangling_errors.push(msg);
                                    actions.push((rel_path, DriftAction::SkipDangling));
                                } else {
                                    actions.push((
                                        rel_path,
                                        DriftAction::RestoreFromCas {
                                            quarantine_disk: true,
                                        },
                                    ));
                                }
                            } else if (disk.mode & 0o7777) != (target.mode & 0o7777) {
                                drifted_paths += 1;
                                actions.push((rel_path, DriftAction::ModeOnly));
                            }
                        }
                        FileKind::Symlink => {
                            if disk.content_hash != target.content_hash {
                                drifted_paths += 1;
                                if let Some(msg) =
                                    check_target_cas_available(cas, target, threshold)
                                {
                                    skip_paths.insert(rel_path.clone());
                                    dangling_errors.push(msg);
                                    actions.push((rel_path, DriftAction::SkipDangling));
                                } else {
                                    actions.push((
                                        rel_path,
                                        DriftAction::RestoreFromCas {
                                            quarantine_disk: true,
                                        },
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            (None, None) => {}
        }
    }

    Ok(LowerSyncPlan {
        checked_paths,
        drifted_paths,
        actions,
        skip_paths,
        dangling_errors,
    })
}

fn check_target_cas_available(
    cas: &CasStore,
    target: &TreeEntry,
    threshold: u64,
) -> Option<String> {
    if !matches!(target.kind, FileKind::File | FileKind::Symlink) {
        return None;
    }
    if target.kind == FileKind::File && target.size > threshold {
        return None;
    }
    match target.content_hash {
        Some(hash) => {
            if cas.contains(&hash) {
                None
            } else {
                Some(format!(
                    "cannot restore '{}' on branch '{}': missing CAS object {hash}",
                    target.rel_path, target.branch_id
                ))
            }
        }
        None => Some(format!(
            "cannot restore '{}' on branch '{}': missing content_hash",
            target.rel_path, target.branch_id
        )),
    }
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

fn commit_recovery_sync_event(
    journal: &mut Journal,
    branch_id: &BranchId,
    recovery_id: &str,
    aborted_tx_ids: &[TxId],
    reverted_paths: &[RelPath],
    quarantined_count: usize,
    lost_found_dir: Option<&str>,
) -> Result<(CommitReceipt, WalWatermarkCursor)> {
    let truncated = reverted_paths.len() > RECOVERY_PATHS_CAP;
    let capped_paths: Vec<RelPath> = reverted_paths
        .iter()
        .take(RECOVERY_PATHS_CAP)
        .cloned()
        .collect();

    let ev = WorkspaceEvent {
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
        op: OpKind::RecoverySync,
        branch_id: branch_id.clone(),
        rel_path: RelPath::root(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some("RecoverySync(reverted_uncommitted)".to_string()),
            recovery: Some(RecoveryEventMeta {
                recovery_id: recovery_id.to_string(),
                aborted_txs: aborted_tx_ids.to_vec(),
                reverted_paths: capped_paths,
                reverted_paths_truncated: truncated,
                quarantined_count,
                lost_found_dir: lost_found_dir.map(str::to_string),
            }),
            ..EventMeta::default()
        },
    };

    let receipt = journal.commit(vec![ev])?;
    let cursor = journal.wal_watermark_cursor();
    Ok((receipt, cursor))
}
