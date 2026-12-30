//! WAL phase: scan, committed replay, unfinished-transaction abort, and verified watermarks.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::fsutil;
use crate::model::{BranchId, OpKind, Result, Seq, TxId, WorkspaceEvent};
use crate::runtime::validate_ws_id;
use crate::wal_meta::frame::{
    FrameKind, FrameSeq, SegmentId, TailState, WalWatermarkCursor, decode_event,
};
use crate::wal_meta::journal::{Journal, JournalOpenReport, PrepareIntent, acquire_commit_lock};
use crate::wal_meta::segment::{LogScan, scan_log};
use crate::wal_meta::sqlite::{EphemeralDbGuard, MetaDb};

use super::lower_sync::crash_point;
use super::mount::{OFFLINE_ACTOR, OFFLINE_CHANGE_REASON};
use super::{
    DIR_MODE, FILE_MODE, mounted_marker_path, needs_sync_marker_path, recovery_dir,
    regular_marker_exists,
};

/// Filename under `<state_dir>` storing per-branch verified `fsck` watermarks.
pub const FSCK_WATERMARK_FILE: &str = "fsck_watermark.json";

const fn default_watermark_version() -> u32 {
    1
}

/// Verified per-branch `fsck` watermark stored in `<state_dir>/fsck_watermark.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsckBranchWatermark {
    pub verified_seq: Seq,
    pub verified_wal_len: u64,
    #[serde(default)]
    pub verified_checkpoint: Option<String>,
    pub verified_at_ns: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_last_frame_offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_last_frame_seq: Option<FrameSeq>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_max_tx_id: Option<TxId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_segment: Option<SegmentId>,
}

impl FsckBranchWatermark {
    /// Converts the persisted WAL boundary fields into a [`WalWatermarkCursor`].
    #[must_use]
    pub const fn wal_cursor(&self) -> WalWatermarkCursor {
        WalWatermarkCursor {
            valid_len: self.verified_wal_len,
            last_frame_offset: self.verified_last_frame_offset,
            last_frame_seq: self.verified_last_frame_seq,
            max_tx_id: self.verified_max_tx_id,
            segment: self.verified_segment,
        }
    }
}

/// Multi-branch watermark document persisted atomically at `<state_dir>/fsck_watermark.json`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FsckWatermarkFile {
    #[serde(default = "default_watermark_version")]
    pub version: u32,
    #[serde(default)]
    pub branches: BTreeMap<String, FsckBranchWatermark>,
}

/// Reads the verified [`FsckBranchWatermark`] for `branch_id` from `<state_dir>/fsck_watermark.json`
/// without mutating or creating any files. Returns `None` if absent, unreadable, corrupt, or missing `branch_id`.
#[must_use]
pub fn read_fsck_watermark(state_dir: &Path, branch_id: &BranchId) -> Option<FsckBranchWatermark> {
    let path = state_dir.join(FSCK_WATERMARK_FILE);
    let meta = fs::symlink_metadata(&path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    let bytes = fs::read(&path).ok()?;
    let raw: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    if let Some(branches_obj) = raw.get("branches").and_then(serde_json::Value::as_object) {
        let entry_val = branches_obj.get(branch_id.as_str())?;
        return serde_json::from_value(entry_val.clone()).ok();
    }
    // Compatibility with flat single-branch JSON (`verified_seq` + optional `branch_id`/`branch`).
    if raw.get("verified_seq").is_some() && raw.get("verified_wal_len").is_some() {
        let flat_branch = raw
            .get("branch_id")
            .or_else(|| raw.get("branch"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("main");
        if flat_branch == branch_id.as_str() {
            return serde_json::from_value(raw).ok();
        }
    }
    None
}

pub(super) fn persist_fsck_watermark(
    state_dir: &Path,
    branch_id: &BranchId,
    db: &MetaDb,
    verified_seq: Seq,
    wal_cursor: WalWatermarkCursor,
) -> Result<FsckBranchWatermark> {
    let _commit_lock = acquire_commit_lock(state_dir)?;
    persist_fsck_watermark_locked(state_dir, branch_id, db, verified_seq, wal_cursor)
}

pub(super) fn persist_fsck_watermark_locked(
    state_dir: &Path,
    branch_id: &BranchId,
    db: &MetaDb,
    verified_seq: Seq,
    wal_cursor: WalWatermarkCursor,
) -> Result<FsckBranchWatermark> {
    let path = state_dir.join(FSCK_WATERMARK_FILE);
    let mut doc = match fs::symlink_metadata(&path) {
        Ok(m) if !m.file_type().is_symlink() && m.is_file() => fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice::<FsckWatermarkFile>(&b).ok())
            .filter(|d| !d.branches.is_empty())
            .unwrap_or_else(|| {
                // Preserve flat single-branch entry if previously hand-authored.
                let mut migrated = FsckWatermarkFile {
                    version: 1,
                    branches: BTreeMap::new(),
                };
                if let Ok(bytes) = fs::read(&path)
                    && let Ok(raw) = serde_json::from_slice::<serde_json::Value>(&bytes)
                    && raw.get("verified_seq").is_some()
                {
                    let b_name = raw
                        .get("branch_id")
                        .or_else(|| raw.get("branch"))
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("main")
                        .to_string();
                    if let Ok(wm) = serde_json::from_value::<FsckBranchWatermark>(raw) {
                        migrated.branches.insert(b_name, wm);
                    }
                }
                migrated
            }),
        _ => FsckWatermarkFile {
            version: 1,
            branches: BTreeMap::new(),
        },
    };
    if doc.version == 0 {
        doc.version = 1;
    }

    let verified_checkpoint = db
        .list_checkpoints(Some(branch_id))?
        .into_iter()
        .rfind(|cp| cp.seq <= verified_seq)
        .map(|cp| cp.name);
    let entry = FsckBranchWatermark {
        verified_seq,
        verified_wal_len: wal_cursor.valid_len,
        verified_checkpoint,
        verified_at_ns: fsutil::now_unix_ns(),
        verified_last_frame_offset: wal_cursor.last_frame_offset,
        verified_last_frame_seq: wal_cursor.last_frame_seq,
        verified_max_tx_id: wal_cursor.max_tx_id,
        verified_segment: wal_cursor.segment,
    };
    doc.branches
        .insert(branch_id.as_str().to_string(), entry.clone());
    let bytes = serde_json::to_vec_pretty(&doc)?;
    fsutil::write_private_file_atomic(&path, &bytes, FILE_MODE)?;
    Ok(entry)
}

/// WAL inspection and repair counters included in [`FsckReport`](super::FsckReport).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WalCheckReport {
    pub frames: usize,
    pub valid_len: u64,
    pub torn_tail_repaired: bool,
    pub committed_txs: usize,
    pub replayed_txs: usize,
    pub incomplete_txs: usize,
    pub aborted_txs: usize,
    pub invalid_txs: usize,
}

pub(super) struct WalPhaseResult {
    pub(super) report: WalCheckReport,
    pub(super) active_wm: Option<FsckBranchWatermark>,
    pub(super) verified_seq: Seq,
    pub(super) verified_wal_cursor: WalWatermarkCursor,
    pub(super) current_implicated: bool,
    pub(super) current_restore_interrupted: bool,
    pub(super) current_tx_id: Option<TxId>,
    pub(super) aborted_tx_ids: Vec<TxId>,
    pub(super) errors: Vec<String>,
    pub(super) warnings: Vec<String>,
}

pub(super) fn run_wal_recovery_phase(
    journal: &mut Journal,
    open_report: &JournalOpenReport,
    state_dir: &Path,
    branch_id: &BranchId,
    repair: bool,
    incremental: bool,
) -> Result<WalPhaseResult> {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    let _commit_lock = acquire_commit_lock(state_dir)?;
    journal.sync_with_external()?;
    if journal.pending_txs() > 0 {
        let _ = journal.materialize_pending();
    }
    let verified_seq = journal.db().max_seq()?.unwrap_or(0);
    let candidate_wm = if incremental {
        read_fsck_watermark(state_dir, branch_id).filter(|wm| wm.verified_seq <= verified_seq)
    } else {
        None
    };

    let cursor = candidate_wm.as_ref().map(FsckBranchWatermark::wal_cursor);
    let log = scan_log(state_dir, Some(verified_seq), cursor)?;
    let incremental_used = covers_watermark(log.as_ref(), candidate_wm.as_ref());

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
            warnings.push(format!("WAL torn tail at offset {offset}: {reason:?}"));
        }
        TailState::Corrupt { offset, reason } => {
            errors.push(format!("WAL corrupt at offset {offset}: {reason:?}"));
        }
    }
    if !invalid_txs.is_empty() {
        errors.push(format!(
            "WAL contains {} invalid transaction(s): {:?}",
            invalid_txs.len(),
            invalid_txs
        ));
    }

    let mut current_implicated = false;
    let mut current_restore_interrupted = false;
    let mut current_tx_id = None;
    let mut other_branches: BTreeSet<BranchId> = BTreeSet::new();
    let mut aborted_tx_ids = Vec::new();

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
                for b in journal.db().list_branches()? {
                    if &b.branch_id != branch_id {
                        other_branches.insert(b.branch_id);
                    }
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
                    } else {
                        other_branches.insert(b);
                    }
                }
            }
        }

        if repair {
            // Once aborted, a transaction no longer tells the next recovery that a work directory
            // was changed. The markers must be durable first, for the current branch too: this
            // recovery may be killed before it has converged `work_dir`.
            for other in &other_branches {
                touch_needs_sync(state_dir, other)?;
                crash_point()?;
            }
            if current_implicated {
                touch_needs_sync(state_dir, branch_id)?;
                crash_point()?;
            }
            for &tx_id in &incomplete_txs {
                journal.wal_mut().abort_incomplete_tx(tx_id)?;
                aborted_tx_ids.push(tx_id);
                crash_point()?;
            }
            journal.wal_mut().sync()?;
            crash_point()?;
        } else {
            warnings.push(format!(
                "WAL has {} incomplete transaction(s) (check-only; not aborted)",
                incomplete_txs.len()
            ));
        }
    }

    let verified_wal_cursor = journal.wal_watermark_cursor();
    let active_wm = if incremental_used { candidate_wm } else { None };

    Ok(WalPhaseResult {
        report: WalCheckReport {
            frames: if incremental_used {
                frames
            } else {
                frames.max(open_report.wal_frames)
            },
            valid_len,
            torn_tail_repaired: open_report.torn_tail_repaired,
            committed_txs,
            replayed_txs: open_report.replayed_txs,
            incomplete_txs: incomplete_txs.len(),
            aborted_txs: aborted_tx_ids.len(),
            invalid_txs: invalid_txs.len(),
        },
        active_wm,
        verified_seq,
        verified_wal_cursor,
        current_implicated,
        current_restore_interrupted,
        current_tx_id,
        aborted_tx_ids,
        errors,
        warnings,
    })
}

/// Whether everything before `watermark` is still vouched for by it, so that checks may start there.
///
/// In a v3 log the segment it points into may be finished or deleted by now. Both happen only after
/// its transactions reached `meta.db`.
pub(super) fn covers_watermark(
    log: Option<&LogScan>,
    watermark: Option<&FsckBranchWatermark>,
) -> bool {
    match (log, watermark) {
        (_, None) => false,
        (None, Some(wm)) => wm.verified_wal_len == 0,
        (Some(log), Some(wm)) => {
            log.used_cursor
                || log
                    .tail
                    .segment
                    .zip(wm.verified_segment)
                    .is_some_and(|(now, then)| {
                        now.log_id == then.log_id && now.generation > then.generation
                    })
        }
    }
}

pub(super) fn count_unreplayed_committed(
    log: Option<&LogScan>,
    db_opt: Option<&MetaDb>,
) -> Result<usize> {
    let mut pending = 0usize;
    for tx_id in log.iter().flat_map(|l| l.committed_txs()) {
        let applied = match db_opt {
            Some(db) => db.tx_exists(tx_id)?,
            None => false,
        };
        pending += usize::from(!applied);
    }
    Ok(pending)
}

pub(super) fn replay_unreplayed_to_ephemeral(
    unreplayed_committed: usize,
    log: Option<&LogScan>,
    db_opt: Option<&MetaDb>,
    errors: &mut Vec<String>,
) -> Result<(Option<MetaDb>, Option<EphemeralDbGuard>)> {
    let mut ephemeral_guard = None;
    let mut ephemeral_db = None;
    if unreplayed_committed > 0
        && let Some(log) = log
    {
        let mut replay_db = match db_opt {
            Some(db) => {
                let (cloned, guard) = db.clone_to_ephemeral()?;
                ephemeral_guard = Some(guard);
                cloned
            }
            None => MetaDb::open_in_memory()?,
        };
        let replayed = log
            .reports()
            .try_for_each(|r| replay_db.apply_committed(r).map(drop));
        match replayed {
            Ok(()) => ephemeral_db = Some(replay_db),
            Err(err) => {
                errors.push(err.to_string());
                if db_opt.is_some() || replay_db.event_count().unwrap_or(0) > 0 {
                    ephemeral_db = Some(replay_db);
                }
            }
        }
    }
    Ok((ephemeral_db, ephemeral_guard))
}

pub(super) fn inspect_wal_read_only_with_watermark(
    state_dir: &Path,
    materialized: Option<Seq>,
    watermark: Option<&FsckBranchWatermark>,
    errors: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> Result<(WalCheckReport, Option<LogScan>, bool)> {
    let cursor = watermark.map(FsckBranchWatermark::wal_cursor);
    let log = scan_log(state_dir, materialized, cursor)?;
    let inc_used = covers_watermark(log.as_ref(), watermark);
    let Some(log) = log else {
        return Ok((WalCheckReport::default(), None, inc_used));
    };
    let report = &log.tail;

    match report.tail {
        TailState::Clean => {}
        TailState::Torn { offset, reason } => {
            warnings.push(format!(
                "online WAL has torn tail at offset {offset}: {reason:?}"
            ));
        }
        TailState::Corrupt { offset, reason } => {
            errors.push(format!("WAL corrupt at offset {offset}: {reason:?}"));
        }
    }
    if !report.incomplete_txs.is_empty() {
        warnings.push(format!(
            "online WAL has {} pending/incomplete transaction(s)",
            report.incomplete_txs.len()
        ));
    }
    if !report.invalid_txs.is_empty() {
        errors.push(format!(
            "WAL contains {} invalid transaction(s): {:?}",
            report.invalid_txs.len(),
            report.invalid_txs
        ));
    }

    let wal_check = WalCheckReport {
        frames: log.frame_count(),
        valid_len: report.valid_len,
        torn_tail_repaired: false,
        committed_txs: log.committed_txs().count(),
        replayed_txs: 0,
        incomplete_txs: report.incomplete_txs.len(),
        aborted_txs: 0,
        invalid_txs: report.invalid_txs.len(),
    };
    Ok((wal_check, Some(log), inc_used))
}

pub(super) struct IncompleteTxInfo {
    pub(super) branches: BTreeSet<BranchId>,
    /// The transaction may have changed the work directory (restore, merge, conflict resolution).
    pub(super) is_restore: bool,
    pub(super) unknown_branch: bool,
    /// Only holds events that are committed without changing a work directory, so it says nothing
    /// about one. Differences found there may be offline edits and must not be reverted for it.
    pub(super) work_dir_untouched: bool,
}

pub(super) fn inspect_incomplete_tx(
    frames: &[crate::wal_meta::frame::WalFrame],
    tx_id: TxId,
) -> Result<IncompleteTxInfo> {
    let mut branches = BTreeSet::new();
    let mut is_restore = false;
    let mut events = 0usize;
    let mut recorded_only = true;
    for frame in frames {
        if frame.tx_id != tx_id {
            continue;
        }
        match frame.kind {
            FrameKind::Prepare if !frame.payload.is_empty() => {
                if let Some(intent) = PrepareIntent::decode(&frame.payload)? {
                    branches.insert(intent.branch_id().clone());
                    is_restore = true;
                }
                recorded_only = false;
            }
            FrameKind::Payload if !frame.payload.is_empty() => {
                events += 1;
                if let Ok(ev) = decode_event(&frame.payload) {
                    recorded_only &= is_recorded_only(&ev);
                    branches.insert(ev.branch_id);
                } else {
                    recorded_only = false;
                }
            }
            _ => {}
        }
    }
    let unknown_branch = branches.is_empty();
    Ok(IncompleteTxInfo {
        branches,
        is_restore,
        unknown_branch,
        work_dir_untouched: recorded_only && events > 0,
    })
}

/// Whether committing `ev` leaves the branch's work directory alone.
fn is_recorded_only(ev: &WorkspaceEvent) -> bool {
    matches!(
        ev.op,
        OpKind::Checkpoint | OpKind::Fork | OpKind::Purge | OpKind::RecoverySync
    ) || (ev.actor_id.as_str() == OFFLINE_ACTOR
        && ev.meta.audit_reason.as_deref() == Some(OFFLINE_CHANGE_REASON))
}

/// Makes the next mount of `branch_id` converge its work directory to `meta.db`.
pub(crate) fn touch_needs_sync(state_dir: &Path, branch_id: &BranchId) -> Result<()> {
    validate_ws_id(branch_id.as_str())?;
    let dir = recovery_dir(state_dir);
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    let path = needs_sync_marker_path(state_dir, branch_id);
    fsutil::write_private_file_atomic(&path, b"1\n", FILE_MODE)
}

/// Whether something already asked for [`touch_needs_sync`].
pub(crate) fn needs_sync_is_set(state_dir: &Path, branch_id: &BranchId) -> Result<bool> {
    validate_ws_id(branch_id.as_str())?;
    regular_marker_exists(&needs_sync_marker_path(state_dir, branch_id))
}

/// Writes `work_dir` to disk, unless the next mount repairs it anyway.
pub(crate) fn sync_unless_mounted(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
) -> Result<()> {
    if regular_marker_exists(&mounted_marker_path(state_dir, branch_id))? {
        return Ok(());
    }
    fsutil::sync_filesystem(work_dir)
}

/// Takes back [`touch_needs_sync`]. Only for whoever set the marker, once the work directory and the
/// WAL are known to agree.
pub(crate) fn clear_needs_sync(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
) -> Result<()> {
    validate_ws_id(branch_id.as_str())?;
    sync_unless_mounted(state_dir, work_dir, branch_id)?;
    fsutil::remove_if_exists(&needs_sync_marker_path(state_dir, branch_id))
}
