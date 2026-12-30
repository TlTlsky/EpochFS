//! `fsck` entry points and reports: offline recovery, offline check-only, and online verify.

use std::fmt;
use std::path::Path;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::concurrency::remove_resolved_sidecars;
use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, Result, Seq};
use crate::runtime::validate_ws_id;
use crate::security_gc::purge::resume_purge_in_recovery;
use crate::wal_meta::frame::TailState;
use crate::wal_meta::journal::{Journal, JournalOpenReport, try_acquire_commit_read_lock};
use crate::wal_meta::repair::detect_wal_damage;
use crate::wal_meta::segment::scan_log;
use crate::wal_meta::sqlite::MetaDb;

use super::cas_refs::{CasPhaseResult, verify_cas_references, verify_cas_references_incremental};
use super::lower_sync::{
    LowerSyncReport, crash_point, determine_sync_reason, plan_lower_sync,
    plan_lower_sync_with_watermark, run_lower_sync_phase,
};
use super::quarantine::LostFoundRecorder;
use super::temp_clean::{TempCleanReport, clean_temp_files};
use super::wal_phase::{
    FsckBranchWatermark, WalCheckReport, count_unreplayed_committed, covers_watermark,
    inspect_incomplete_tx, inspect_wal_read_only_with_watermark, persist_fsck_watermark,
    read_fsck_watermark, replay_unreplayed_to_ephemeral, run_wal_recovery_phase,
};
use super::{mounted_marker_path, needs_sync_marker_path, recovery_dir, regular_marker_exists};

/// Start of the warning emitted when `work_dir` and `tree_entries` disagree.
pub(super) const LOWER_DRIFT_WARNING: &str = "lower work tree differs from committed metadata";

/// Execution mode for [`recover_branch`] and [`verify_online`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FsckMode {
    /// Full offline repair: abort incomplete WAL txs, clean/quarantine temp residue, sync lower work tree.
    #[default]
    OfflineRepair,
    /// Read-only offline check: computes the full report without mutating WAL, CAS, or lower work tree.
    OfflineCheck,
    /// Live read-only verification against a mounted workspace (`meta.db` read-only + brief `commit.lock` WAL scan).
    OnlineVerify,
}

impl FsckMode {
    /// Returns the canonical snake_case string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OfflineRepair => "offline_repair",
            Self::OfflineCheck => "offline_check",
            Self::OnlineVerify => "online_verify",
        }
    }
}

impl fmt::Display for FsckMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Options controlling recovery and `fsck` verification behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecoveryOptions {
    pub mode: FsckMode,
    pub verify_content: bool,
    pub incremental: bool,
}

/// CAS reachability and optional BLAKE3 content-verification counters included in [`FsckReport`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CasVerifyReport {
    pub referenced_hashes: usize,
    pub objects_scanned: usize,
    pub objects_verified: usize,
    pub hash_mismatches: usize,
    /// Large files of which only the hash was kept, by setting or from before the v3 migration.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unstored_refs: usize,
}

const fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Missing CAS object referenced by committed metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DanglingRef {
    pub hash: ContentHash,
    pub references: Vec<String>,
}

/// Structured crash-recovery / `fsck` report.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FsckReport {
    pub ws_id: Option<String>,
    pub state_dir: String,
    pub branch: String,
    pub mode: FsckMode,
    #[serde(default)]
    pub incremental_requested: bool,
    #[serde(default)]
    pub incremental_used: bool,
    #[serde(default)]
    pub watermark_seq: Option<Seq>,
    pub wal: WalCheckReport,
    pub temp: TempCleanReport,
    pub cas: CasVerifyReport,
    pub dangling_refs: usize,
    #[serde(default)]
    pub tombstoned_refs: usize,
    pub dangling: Vec<DanglingRef>,
    pub damaged_checkpoints: Vec<String>,
    pub lower_sync: LowerSyncReport,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub ok: bool,
    pub duration_ms: u64,
}

/// Runs the crash-recovery / `fsck` state machine for `branch_id` while the caller holds the branch lock.
#[allow(clippy::too_many_arguments)]
pub fn recover_branch(
    journal: &mut Journal,
    open_report: &JournalOpenReport,
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    opts: &RecoveryOptions,
) -> Result<FsckReport> {
    recover(
        journal,
        open_report,
        state_dir,
        work_dir,
        branch_id,
        cas,
        router,
        opts,
        None,
    )
}

/// [`recover_branch`] as part of a mount.
///
/// In a v3 workspace it looks for the CAS objects of recent events only, so that the time does not
/// grow with the history. Objects are durable before the event that refers to them is committed, and
/// `fsck` checks them all.
#[allow(clippy::too_many_arguments)]
pub(super) fn recover_branch_at_mount(
    journal: &mut Journal,
    open_report: &JournalOpenReport,
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
) -> Result<FsckReport> {
    let cas_after = journal.segment_first_seq().map(|s| s.saturating_sub(1));
    recover(
        journal,
        open_report,
        state_dir,
        work_dir,
        branch_id,
        cas,
        router,
        &RecoveryOptions {
            mode: FsckMode::OfflineRepair,
            verify_content: false,
            incremental: false,
        },
        cas_after,
    )
}

/// `cas_after`: only events after this one have their CAS objects looked up.
#[allow(clippy::too_many_arguments)]
fn recover(
    journal: &mut Journal,
    open_report: &JournalOpenReport,
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    opts: &RecoveryOptions,
    cas_after: Option<Seq>,
) -> Result<FsckReport> {
    validate_ws_id(branch_id.as_str())?;
    if opts.mode == FsckMode::OnlineVerify {
        return verify_online(state_dir, work_dir, branch_id, opts);
    }
    if opts.mode == FsckMode::OfflineRepair {
        resume_purge_in_recovery(journal, state_dir, branch_id, cas)?;
    }

    let start = Instant::now();
    let repair = opts.mode == FsckMode::OfflineRepair;
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    // 1–2. ScanWAL / ReplayCommitted / AbortUnfinished under `wal/commit.lock`, capturing the
    // exact verified `(verified_seq, verified_wal_cursor)` baseline while holding `commit.lock`.
    let wal_phase = run_wal_recovery_phase(
        journal,
        open_report,
        state_dir,
        branch_id,
        repair,
        opts.incremental,
    )?;
    errors.extend(wal_phase.errors);
    warnings.extend(wal_phase.warnings);
    let active_wm = wal_phase.active_wm;
    if active_wm.is_some() {
        report_wal_damage(state_dir, &mut errors)?;
    }

    let recovery_id = allocate_recovery_id(state_dir, branch_id);
    let mounted_path = mounted_marker_path(state_dir, branch_id);
    let needs_sync_path = needs_sync_marker_path(state_dir, branch_id);
    let mounted_exists = regular_marker_exists(&mounted_path)?;
    let needs_sync_exists = regular_marker_exists(&needs_sync_path)?;

    let sync_reason = determine_sync_reason(
        mounted_exists,
        wal_phase.current_implicated,
        wal_phase.current_restore_interrupted,
        needs_sync_exists,
    );
    let item_reason = sync_reason
        .clone()
        .unwrap_or_else(|| "unclean_shutdown".to_string());
    let mut lost_found =
        LostFoundRecorder::new(state_dir, &recovery_id, branch_id, wal_phase.current_tx_id);

    // 3. CleanTemp.
    let temp = clean_temp_files(
        state_dir,
        work_dir,
        branch_id,
        opts.mode,
        &item_reason,
        &mut lost_found,
        &mut warnings,
    )?;

    // 4. VerifyCAS.
    let checked_seq = active_wm.as_ref().map(|wm| wm.verified_seq).or(cas_after);
    let cas_phase = match checked_seq {
        Some(seq) => {
            verify_cas_references_incremental(journal.db(), cas, opts.verify_content, seq)?
        }
        None => verify_cas_references(journal.db(), cas, opts.verify_content)?,
    };
    errors.extend(cas_phase.errors);

    // 5. SyncLower.
    let (mut lower_sync, lower_sync_ok, recovery_commit) = run_lower_sync_phase(
        journal,
        state_dir,
        work_dir,
        branch_id,
        cas,
        router,
        repair,
        sync_reason.clone(),
        mounted_exists,
        needs_sync_exists,
        &wal_phase.aborted_tx_ids,
        &temp,
        &mut lost_found,
        &mut errors,
        &mut warnings,
    )?;

    // On a clean offline branch, inspect `work_dir` against committed `tree_entries` (using the
    // fast metadata cache for pre-watermark unchanged files when `active_wm` is present).
    if sync_reason.is_none() {
        let target_entries = journal.db().list_tree_entries(branch_id)?;
        let wm_seq = active_wm.as_ref().map(|wm| wm.verified_seq);
        if !target_entries.is_empty() || wal_phase.verified_seq > 0 {
            let plan =
                plan_lower_sync_with_watermark(work_dir, cas, router, &target_entries, wm_seq)?;
            lower_sync.checked_paths = plan.checked_paths;
            lower_sync.drifted_paths = plan.drifted_paths;
            if plan.drifted_paths > 0 {
                let suffix = if repair {
                    ""
                } else {
                    " (check-only; not reverted)"
                };
                warnings.push(format!(
                    "{LOWER_DRIFT_WARNING} on {} path(s){suffix}",
                    plan.drifted_paths
                ));
            }
        }
    }

    // Reads that were only in memory when the daemon died are lost. This must be stored before the
    // marker, the only trace of the crash, is removed.
    if repair && mounted_exists {
        journal
            .db()
            .record_unclean_readset_gap(branch_id, fsutil::now_unix_ns())?;
    }

    if repair && lower_sync_ok {
        remove_resolved_sidecars(journal.db(), work_dir, branch_id)?;
        crash_point()?;
        if needs_sync_exists || mounted_exists {
            fsutil::sync_filesystem(work_dir)?;
        }
        if needs_sync_exists {
            fsutil::remove_if_exists(&needs_sync_path)?;
            crash_point()?;
        }
        if mounted_exists {
            fsutil::remove_if_exists(&mounted_path)?;
        }
        if needs_sync_exists || mounted_exists {
            // A marker that came back after a power loss would revert later offline edits.
            fsutil::fsync_dir(&recovery_dir(state_dir))?;
            crash_point()?;
        }
    }

    // Drift that this run did not converge is an inconsistency, even though nothing is broken.
    let ok =
        errors.is_empty() && (lower_sync.drifted_paths == 0 || (repair && lower_sync.triggered));
    if repair && ok && lower_sync.drifted_paths == 0 {
        let (verified_seq, verified_wal_cursor) = match recovery_commit {
            Some((ref receipt, rec_cursor))
                if receipt.materialized
                    && receipt.seqs.as_slice() == [wal_phase.verified_seq.saturating_add(1)]
                    && receipt.tx_id
                        == wal_phase
                            .verified_wal_cursor
                            .max_tx_id
                            .map_or(1, |t| t.saturating_add(1)) =>
            {
                (receipt.seqs[0], rec_cursor)
            }
            _ => (wal_phase.verified_seq, wal_phase.verified_wal_cursor),
        };
        persist_fsck_watermark(
            state_dir,
            branch_id,
            journal.db(),
            verified_seq,
            verified_wal_cursor,
        )?;
    }

    Ok(FsckReport {
        ws_id: None,
        state_dir: state_dir.display().to_string(),
        branch: branch_id.as_str().to_string(),
        mode: opts.mode,
        incremental_requested: opts.incremental,
        incremental_used: active_wm.is_some(),
        watermark_seq: active_wm.as_ref().map(|wm| wm.verified_seq),
        wal: wal_phase.report,
        temp,
        cas: cas_phase.report,
        dangling_refs: cas_phase.dangling.len(),
        tombstoned_refs: cas_phase.tombstoned_refs,
        dangling: cas_phase.dangling,
        damaged_checkpoints: cas_phase.damaged_checkpoints,
        lower_sync,
        errors,
        warnings,
        ok,
        duration_ms: start.elapsed().as_millis() as u64,
    })
}

/// Performs a strictly read-only offline `fsck` inspection (`OfflineCheck`) without opening
/// `WalWriter`, creating lock files, truncating torn WAL tails, or mutating `meta.db`, `staging`, or `work_dir`.
pub fn check_offline_read_only(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    verify_content: bool,
) -> Result<FsckReport> {
    check_offline_read_only_with_options(
        state_dir,
        work_dir,
        branch_id,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content,
            incremental: false,
        },
    )
}

/// Performs a strictly read-only offline `fsck` inspection (`OfflineCheck`) with full [`RecoveryOptions`]
/// (including `--incremental`), guaranteed never to write or modify `fsck_watermark.json` or any state file.
pub fn check_offline_read_only_with_options(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    opts: &RecoveryOptions,
) -> Result<FsckReport> {
    fsutil::with_readable_dirs(work_dir, || {
        check_offline_once(state_dir, work_dir, branch_id, opts)
    })
}

fn check_offline_once(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    opts: &RecoveryOptions,
) -> Result<FsckReport> {
    let verify_content = opts.verify_content;
    validate_ws_id(branch_id.as_str())?;
    let start = Instant::now();
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    let db_path = state_dir.join("meta.db");
    // `meta.db` is shared by all branches: if another branch still holds its lock (live writer),
    // use the normal locking reader instead of the lock-free offline snapshot.
    let db_res = if Journal::any_lock_held(state_dir)? {
        MetaDb::open_read_only(&db_path)
    } else {
        MetaDb::open_read_only_offline(&db_path)
    };
    let db_opt = match db_res {
        Ok(db) => Some(db),
        Err(EpochError::NotFound(_)) => {
            warnings.push(format!("meta.db not found at {}", db_path.display()));
            None
        }
        Err(err) => return Err(err),
    };

    let candidate_wm = match (opts.incremental, db_opt.as_ref()) {
        (true, Some(db)) => {
            let max_seq = db.max_seq()?.unwrap_or(0);
            read_fsck_watermark(state_dir, branch_id).filter(|wm| wm.verified_seq <= max_seq)
        }
        _ => None,
    };

    let materialized = db_opt.as_ref().map(MetaDb::max_seq).transpose()?.flatten();
    let cursor = candidate_wm.as_ref().map(FsckBranchWatermark::wal_cursor);
    let log = scan_log(state_dir, materialized, cursor)?;
    let wal_inc_used = covers_watermark(log.as_ref(), candidate_wm.as_ref());
    let active_wm = if wal_inc_used { candidate_wm } else { None };

    let (frames, valid_len, committed_txs, incomplete_txs, invalid_txs, tail) = match log.as_ref() {
        Some(log) => (
            log.frame_count(),
            log.tail.valid_len,
            log.committed_txs().count(),
            log.tail.incomplete_txs.clone(),
            log.tail.invalid_txs.clone(),
            log.tail.tail,
        ),
        None => (0, 0, 0, Vec::new(), Vec::new(), TailState::Clean),
    };

    match tail {
        TailState::Clean => {}
        TailState::Torn { offset, reason } => {
            warnings.push(format!(
                "WAL torn tail at offset {offset}: {reason:?} (check-only; not truncated)"
            ));
        }
        // Reported by `report_wal_damage` below.
        TailState::Corrupt { .. } => {}
    }
    report_wal_damage(state_dir, &mut errors)?;
    if !invalid_txs.is_empty() {
        errors.push(format!(
            "WAL contains {} invalid transaction(s): {:?}",
            invalid_txs.len(),
            invalid_txs
        ));
    }

    let unreplayed_committed = count_unreplayed_committed(log.as_ref(), db_opt.as_ref())?;
    if unreplayed_committed > 0 {
        warnings.push(format!(
            "WAL has {unreplayed_committed} committed transaction(s) pending replay into meta.db (check-only; not replayed)"
        ));
    }

    let mut current_implicated = false;
    let mut current_restore_interrupted = false;
    let mut current_tx_id = None;
    if !incomplete_txs.is_empty() {
        let frames_slice = log
            .as_ref()
            .map_or(&[][..], |log| log.tail.frames.as_slice());
        for &tx_id in &incomplete_txs {
            let info = inspect_incomplete_tx(frames_slice, tx_id)?;
            if info.work_dir_untouched {
                continue;
            }
            if info.unknown_branch {
                current_implicated = true;
                if current_tx_id.is_none() {
                    current_tx_id = Some(tx_id);
                }
            } else {
                for b in info.branches {
                    if &b == branch_id {
                        current_implicated = true;
                        if info.is_restore {
                            current_restore_interrupted = true;
                        }
                        if current_tx_id.is_none() {
                            current_tx_id = Some(tx_id);
                        }
                    }
                }
            }
        }
        warnings.push(format!(
            "WAL has {} incomplete transaction(s) (check-only; not aborted)",
            incomplete_txs.len()
        ));
    }

    let wal = WalCheckReport {
        frames,
        valid_len,
        torn_tail_repaired: false,
        committed_txs,
        replayed_txs: 0,
        incomplete_txs: incomplete_txs.len(),
        aborted_txs: 0,
        invalid_txs: invalid_txs.len(),
    };

    let mounted_exists = regular_marker_exists(&mounted_marker_path(state_dir, branch_id))?;
    let needs_sync_exists = regular_marker_exists(&needs_sync_marker_path(state_dir, branch_id))?;
    let sync_reason = determine_sync_reason(
        mounted_exists,
        current_implicated,
        current_restore_interrupted,
        needs_sync_exists,
    );
    let item_reason = sync_reason
        .clone()
        .unwrap_or_else(|| "unclean_shutdown".to_string());

    let mut dummy_lf =
        LostFoundRecorder::new(state_dir, "offline-check-noop", branch_id, current_tx_id);
    let temp = clean_temp_files(
        state_dir,
        work_dir,
        branch_id,
        FsckMode::OfflineCheck,
        &item_reason,
        &mut dummy_lf,
        &mut warnings,
    )?;

    let (ephemeral_db, _ephemeral_guard) = replay_unreplayed_to_ephemeral(
        unreplayed_committed,
        log.as_ref(),
        db_opt.as_ref(),
        &mut errors,
    )?;
    let effective_db = ephemeral_db.as_ref().or(db_opt.as_ref());

    let cas = CasStore::open_read_only(state_dir, CasConfig::default());
    let cas_phase = match (effective_db, active_wm.as_ref()) {
        (Some(db), Some(wm)) => {
            verify_cas_references_incremental(db, &cas, verify_content, wm.verified_seq)?
        }
        (Some(db), None) => verify_cas_references(db, &cas, verify_content)?,
        (None, _) => CasPhaseResult::empty(),
    };
    errors.extend(cas_phase.errors);

    let mut lower_sync = LowerSyncReport::default();
    if let (Some(reason), Some(db)) = (sync_reason, effective_db) {
        let target_entries = db.list_tree_entries(branch_id)?;
        let event_count = db.event_count()?;
        if !target_entries.is_empty() || event_count > 0 {
            let router = PathRouter::load(work_dir)?;
            lower_sync.triggered = true;
            lower_sync.reason = Some(reason);
            let plan = plan_lower_sync(work_dir, &cas, &router, &target_entries)?;
            lower_sync.checked_paths = plan.checked_paths;
            lower_sync.drifted_paths = plan.drifted_paths;
            for err in plan.dangling_errors {
                errors.push(err);
            }
            if plan.drifted_paths > 0 {
                warnings.push(format!(
                    "{LOWER_DRIFT_WARNING} on {} path(s) (check-only; not reverted)",
                    plan.drifted_paths
                ));
            }
        }
    } else if let Some(db) = effective_db {
        let target_entries = db.list_tree_entries(branch_id)?;
        let wm_seq = active_wm.as_ref().map(|wm| wm.verified_seq);
        if !target_entries.is_empty() || wm_seq.unwrap_or(0) > 0 || db.event_count()? > 0 {
            let router = PathRouter::load(work_dir)?;
            let plan =
                plan_lower_sync_with_watermark(work_dir, &cas, &router, &target_entries, wm_seq)?;
            lower_sync.checked_paths = plan.checked_paths;
            lower_sync.drifted_paths = plan.drifted_paths;
            if plan.drifted_paths > 0 {
                warnings.push(format!(
                    "{LOWER_DRIFT_WARNING} on {} path(s) (check-only; not reverted)",
                    plan.drifted_paths
                ));
            }
        }
    }

    let ok = errors.is_empty() && lower_sync.drifted_paths == 0;
    Ok(FsckReport {
        ws_id: None,
        state_dir: state_dir.display().to_string(),
        branch: branch_id.as_str().to_string(),
        mode: FsckMode::OfflineCheck,
        incremental_requested: opts.incremental,
        incremental_used: active_wm.is_some(),
        watermark_seq: active_wm.as_ref().map(|wm| wm.verified_seq),
        wal,
        temp,
        cas: cas_phase.report,
        dangling_refs: cas_phase.dangling.len(),
        tombstoned_refs: cas_phase.tombstoned_refs,
        dangling: cas_phase.dangling,
        damaged_checkpoints: cas_phase.damaged_checkpoints,
        lower_sync,
        errors,
        warnings,
        ok,
        duration_ms: start.elapsed().as_millis() as u64,
    })
}

/// Performs read-only `fsck` verification against a mounted workspace (`OnlineVerify`).
pub fn verify_online(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    opts: &RecoveryOptions,
) -> Result<FsckReport> {
    validate_ws_id(branch_id.as_str())?;
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let start = Instant::now();
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    let db_path = state_dir.join("meta.db");
    let db_res = if Journal::any_lock_held(state_dir)? {
        MetaDb::open_read_only(&db_path)
    } else {
        MetaDb::open_read_only_offline(&db_path)
    };
    let db_opt = match db_res {
        Ok(db) => Some(db),
        Err(EpochError::NotFound(_)) => {
            warnings.push(format!("meta.db not found at {}", db_path.display()));
            None
        }
        Err(err) => return Err(err),
    };

    let candidate_wm = match (opts.incremental, db_opt.as_ref()) {
        (true, Some(db)) => {
            let max_seq = db.max_seq()?.unwrap_or(0);
            read_fsck_watermark(state_dir, branch_id).filter(|wm| wm.verified_seq <= max_seq)
        }
        _ => None,
    };

    let (wal_report, log, wal_inc_used) = {
        let _lock = try_acquire_commit_read_lock(state_dir)?;
        inspect_wal_read_only_with_watermark(
            state_dir,
            db_opt.as_ref().map(MetaDb::max_seq).transpose()?.flatten(),
            candidate_wm.as_ref(),
            &mut errors,
            &mut warnings,
        )?
    };
    let active_wm = if wal_inc_used { candidate_wm } else { None };
    if errors.is_empty() {
        report_wal_damage(state_dir, &mut errors)?;
    }

    let unreplayed_committed = count_unreplayed_committed(log.as_ref(), db_opt.as_ref())?;
    if unreplayed_committed > 0 {
        warnings.push(format!(
            "WAL has {unreplayed_committed} committed transaction(s) pending replay into meta.db (check-only; not replayed)"
        ));
    }

    let (ephemeral_db, _ephemeral_guard) = replay_unreplayed_to_ephemeral(
        unreplayed_committed,
        log.as_ref(),
        db_opt.as_ref(),
        &mut errors,
    )?;
    let effective_db = ephemeral_db.as_ref().or(db_opt.as_ref());

    let cas = CasStore::open_read_only(state_dir, CasConfig::default());
    let mut dummy_lf = LostFoundRecorder::new(state_dir, "online-noop", branch_id, None);
    let temp = clean_temp_files(
        state_dir,
        work_dir,
        branch_id,
        FsckMode::OnlineVerify,
        "unclean_shutdown",
        &mut dummy_lf,
        &mut warnings,
    )?;

    let cas_phase = match (effective_db, active_wm.as_ref()) {
        (Some(db), Some(wm)) => {
            verify_cas_references_incremental(db, &cas, opts.verify_content, wm.verified_seq)?
        }
        (Some(db), None) => verify_cas_references(db, &cas, opts.verify_content)?,
        (None, _) => CasPhaseResult::empty(),
    };
    errors.extend(cas_phase.errors);

    let mut lower_sync = LowerSyncReport::default();
    if let Some(db) = effective_db {
        let target_entries = db.list_tree_entries(branch_id)?;
        let event_count = db.event_count()?;
        if !target_entries.is_empty() || event_count > 0 {
            let router = PathRouter::load(work_dir)?;
            let wm_seq = active_wm.as_ref().map(|wm| wm.verified_seq);
            let plan =
                plan_lower_sync_with_watermark(work_dir, &cas, &router, &target_entries, wm_seq)?;
            lower_sync.checked_paths = plan.checked_paths;
            lower_sync.drifted_paths = plan.drifted_paths;
            if plan.drifted_paths > 0 {
                warnings.push(format!(
                    "online lower work tree differs from committed metadata on {} path(s) (may reflect active coalesce window)",
                    plan.drifted_paths
                ));
            }
        }
    }

    // Unlike offline, drift alone is no failure: a write inside the coalesce window is on disk before
    // its event is committed, and nothing here can tell the two apart.
    let ok = errors.is_empty();
    Ok(FsckReport {
        ws_id: None,
        state_dir: state_dir.display().to_string(),
        branch: branch_id.as_str().to_string(),
        mode: FsckMode::OnlineVerify,
        incremental_requested: opts.incremental,
        incremental_used: active_wm.is_some(),
        watermark_seq: active_wm.as_ref().map(|wm| wm.verified_seq),
        wal: wal_report,
        temp,
        cas: cas_phase.report,
        dangling_refs: cas_phase.dangling.len(),
        tombstoned_refs: cas_phase.tombstoned_refs,
        dangling: cas_phase.dangling,
        damaged_checkpoints: cas_phase.damaged_checkpoints,
        lower_sync,
        errors,
        warnings,
        ok,
        duration_ms: start.elapsed().as_millis() as u64,
    })
}

/// Adds an error if any committed WAL frame is damaged, including frames that an incremental scan
/// skipped or that a full scan would take for a torn tail.
fn report_wal_damage(state_dir: &Path, errors: &mut Vec<String>) -> Result<()> {
    if let Some(d) = detect_wal_damage(state_dir)? {
        errors.push(format!(
            "WAL corrupt {d}; unmount all branches and run `epochfs fsck` to rebuild it from meta.db"
        ));
    }
    Ok(())
}

fn allocate_recovery_id(state_dir: &Path, branch_id: &BranchId) -> String {
    let ns = fsutil::now_unix_ns();
    let base = format!("{ns}-{}", branch_id.as_str());
    let lf_root = state_dir.join("lost+found");
    if !lf_root.join(&base).exists() {
        return base;
    }
    let mut seq = 1u64;
    loop {
        let cand = format!("{base}-{seq}");
        if !lf_root.join(&cand).exists() {
            return cand;
        }
        seq += 1;
    }
}
