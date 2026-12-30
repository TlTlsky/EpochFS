//! Crash-recovery state machine, `fsck` verification, and `lost+found` quarantine.
//!
//! State machine flow:
//! `ScanWAL -> ReplayCommitted -> AbortUnfinished -> CleanTemp -> VerifyCAS -> SyncLower -> Ready`
//!
//! ## Guaranteed CAS-backed references (verified by `VerifyCAS`)
//! - `tree_entries` across ALL branches (`File`/`Symlink` with `size <= large_file_threshold`)
//! - Reconstructed checkpoint trees (`checkpoints` + `reconstruct_tree_at_seq`, `size <= threshold`)
//! - Tracked event `before_state` / `after_state` (`Create`, `Write`, `Truncate`, `Unlink`, `Rename`,
//!   `Symlink`, `Chmod`) and `Restore` `deltas` (`File`/`Symlink` with `size <= threshold`)
//! - `conflicts` records (`base_hash`, `prev_hash`, `curr_hash` with `size <= threshold`)
//!
//! Excluded from CAS existence checks: `BypassWrite`, `GitTransition`, `Read`, `Mkdir`, `Rmdir`,
//! `Checkpoint`, `Fork`, `RecoverySync`, `Purge`, oversized (`> large_file_threshold`) metadata-only entries,
//! and `readsets` (which may hold hashes of unsealed `O_RDWR` staging buffers).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::{self, Write as _};
use std::fs::{self, OpenOptions};
#[cfg(unix)]
use std::io;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::{PathRoute, PathRouter};
use crate::concurrency::is_conflict_sidecar_name;
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, BranchRecord, CheckpointRecord, ConflictStatusFilter, ContentHash,
    EpochError, EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind, RecoveryEventMeta,
    RelPath, Result, Seq, SessionId, ToolContext, TreeItemSnapshot, TrustLevel, TxId,
    WorkspaceEvent,
};
use crate::runtime::validate_ws_id;
use crate::staging::{is_internal_promote_name, metadata_mode};
use crate::version::{TreeEntry, materialize_tree_for_recovery};
use crate::wal_meta::frame::{
    FrameKind, FrameSeq, ScanReport, TailState, WalWatermarkCursor, decode_event, scan,
    scan_from_watermark,
};
use crate::wal_meta::journal::{
    CommitReceipt, Journal, JournalOpenReport, RestoreIntent, acquire_commit_lock,
    try_acquire_commit_read_lock,
};
use crate::wal_meta::sqlite::{EphemeralDbGuard, MetaDb};
use rusqlite::{params, types::ValueRef};

/// Filename under `<state_dir>` storing per-branch verified `fsck` watermarks.
pub const FSCK_WATERMARK_FILE: &str = "fsck_watermark.json";

const DIR_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;
const STREAM_BUF_SIZE: usize = 64 * 1024;
const RECOVERY_PATHS_CAP: usize = 1000;
const FORK_TMP_PREFIX: &str = ".fork-tmp-";
const WORKSPACE_TMP_PREFIX: &str = ".workspace.json.tmp.";
const SESSION_TMP_MARKER: &str = ".json.tmp.";
const CLEAN_UNMOUNT_VERSION: u32 = 1;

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

fn persist_fsck_watermark(
    state_dir: &Path,
    branch_id: &BranchId,
    db: &MetaDb,
    verified_seq: Seq,
    wal_cursor: WalWatermarkCursor,
) -> Result<FsckBranchWatermark> {
    let _commit_lock = acquire_commit_lock(state_dir)?;
    persist_fsck_watermark_locked(state_dir, branch_id, db, verified_seq, wal_cursor)
}

fn persist_fsck_watermark_locked(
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
    };
    doc.branches
        .insert(branch_id.as_str().to_string(), entry.clone());
    let bytes = serde_json::to_vec_pretty(&doc)?;
    fsutil::write_private_file_atomic(&path, &bytes, FILE_MODE)?;
    Ok(entry)
}

/// WAL inspection and repair counters included in [`FsckReport`].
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

/// Temporary-file cleanup and quarantine counters included in [`FsckReport`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TempCleanReport {
    pub cas_tmp_removed: usize,
    pub staging_quarantined: usize,
    pub promote_quarantined: usize,
    pub state_tmp_removed: usize,
    pub skipped_live: usize,
    pub residue_remaining: usize,
}

/// CAS reachability and optional BLAKE3 content-verification counters included in [`FsckReport`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CasVerifyReport {
    pub referenced_hashes: usize,
    pub objects_scanned: usize,
    pub objects_verified: usize,
    pub hash_mismatches: usize,
}

/// Missing CAS object referenced by committed metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DanglingRef {
    pub hash: ContentHash,
    pub references: Vec<String>,
}

/// Lower work-directory convergence counters included in [`FsckReport`].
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

/// Single quarantined item recorded in `state_dir/lost+found/<recovery_id>/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostFoundItem {
    pub kind: String,
    pub original_path: String,
    pub branch: String,
    pub size: u64,
    pub blake3: ContentHash,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_id: Option<TxId>,
}

/// Manifest written atomically to `state_dir/lost+found/<recovery_id>/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostFoundManifest {
    pub recovery_id: String,
    pub branch: String,
    pub created_ns: i64,
    pub items: Vec<LostFoundItem>,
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
    validate_ws_id(branch_id.as_str())?;
    if opts.mode == FsckMode::OnlineVerify {
        return verify_online(state_dir, work_dir, branch_id, opts);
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
    let cas_phase = match active_wm.as_ref() {
        Some(wm) => verify_cas_references_incremental(
            journal.db(),
            cas,
            opts.verify_content,
            wm.verified_seq,
        )?,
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
                    "lower work tree differs from committed metadata on {} path(s){suffix}",
                    plan.drifted_paths
                ));
            }
        }
    }

    if repair && lower_sync_ok {
        if needs_sync_exists {
            fsutil::remove_if_exists(&needs_sync_path)?;
        }
        if mounted_exists {
            fsutil::remove_if_exists(&mounted_path)?;
        }
    }

    let ok = errors.is_empty();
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

    let wal_path = state_dir.join("wal").join("wal.log");
    let (scan_report, wal_inc_used) = match fs::symlink_metadata(&wal_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "WAL path must be a regular non-symlink file: {}",
                wal_path.display()
            )));
        }
        Ok(_) => match candidate_wm.as_ref() {
            Some(wm) => match scan_from_watermark(&wal_path, wm.wal_cursor())? {
                Some(r) => (Some(r), true),
                None => (Some(scan(&wal_path)?), false),
            },
            None => (Some(scan(&wal_path)?), false),
        },
        Err(e) if e.kind() == ErrorKind::NotFound => (
            None,
            candidate_wm
                .as_ref()
                .is_some_and(|wm| wm.verified_wal_len == 0),
        ),
        Err(e) => return Err(EpochError::Io(e)),
    };
    let active_wm = if wal_inc_used { candidate_wm } else { None };

    let (frames, valid_len, committed_txs, incomplete_txs, invalid_txs, tail) =
        match scan_report.as_ref() {
            Some(r) => (
                r.frames.len(),
                r.valid_len,
                r.committed_txs.len(),
                r.incomplete_txs.clone(),
                r.invalid_txs.clone(),
                r.tail,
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

    let unreplayed_committed = count_unreplayed_committed(scan_report.as_ref(), db_opt.as_ref())?;
    if unreplayed_committed > 0 {
        warnings.push(format!(
            "WAL has {unreplayed_committed} committed transaction(s) pending replay into meta.db (check-only; not replayed)"
        ));
    }

    let mut current_implicated = false;
    let mut current_restore_interrupted = false;
    let mut current_tx_id = None;
    if !incomplete_txs.is_empty() {
        let frames_slice = scan_report
            .as_ref()
            .map_or(&[][..], |r| r.frames.as_slice());
        for &tx_id in &incomplete_txs {
            let info = inspect_incomplete_tx(frames_slice, tx_id);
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
        scan_report.as_ref(),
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
                    "lower work tree differs from committed metadata on {} path(s) (check-only; not reverted)",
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
                    "lower work tree differs from committed metadata on {} path(s) (check-only; not reverted)",
                    plan.drifted_paths
                ));
            }
        }
    }

    let ok = errors.is_empty();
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

    let (wal_report, scan_report, wal_inc_used) = {
        let wal_path = state_dir.join("wal").join("wal.log");
        let _lock = try_acquire_commit_read_lock(state_dir)?;
        inspect_wal_read_only_with_watermark(
            &wal_path,
            candidate_wm.as_ref(),
            &mut errors,
            &mut warnings,
        )?
    };
    let active_wm = if wal_inc_used { candidate_wm } else { None };

    let unreplayed_committed = count_unreplayed_committed(scan_report.as_ref(), db_opt.as_ref())?;
    if unreplayed_committed > 0 {
        warnings.push(format!(
            "WAL has {unreplayed_committed} committed transaction(s) pending replay into meta.db (check-only; not replayed)"
        ));
    }

    let (ephemeral_db, _ephemeral_guard) = replay_unreplayed_to_ephemeral(
        unreplayed_committed,
        scan_report.as_ref(),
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
            let plan = plan_lower_sync_with_watermark(
                work_dir,
                &cas,
                &router,
                &target_entries,
                active_wm.as_ref().map(|wm| wm.verified_seq),
            )?;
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DirFingerprint {
    name: String,
    dev: u64,
    ino: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CleanUnmountSeal {
    version: u32,
    branch: String,
    verified_seq: Seq,
    wal_cursor: WalWatermarkCursor,
    event_count: u64,
    tree_root: ContentHash,
    work_dir_root: DirFingerprint,
    top_level_dirs: Vec<DirFingerprint>,
    recorded_at_ns: i64,
}

/// Returns a verified WAL watermark cursor hint for O(1) `Journal::open_for_branch_with_watermark`
/// during mount startup ONLY when a consistent clean-unmount seal exists and no crash markers are present.
#[must_use]
pub fn clean_unmount_wal_cursor_hint(
    state_dir: &Path,
    branch_id: &BranchId,
) -> Option<WalWatermarkCursor> {
    if validate_ws_id(branch_id.as_str()).is_err() {
        return None;
    }
    if regular_marker_exists(&mounted_marker_path(state_dir, branch_id)).ok()?
        || regular_marker_exists(&needs_sync_marker_path(state_dir, branch_id)).ok()?
    {
        return None;
    }
    let seal = read_clean_unmount_seal(state_dir, branch_id).ok()??;
    let wm = read_fsck_watermark(state_dir, branch_id)?;
    if wm.verified_seq != seal.verified_seq || wm.wal_cursor() != seal.wal_cursor {
        return None;
    }
    Some(seal.wal_cursor)
}

/// Opens `Journal` for mount (using the clean-unmount WAL watermark hint when eligible) and runs
/// mount recovery. If the watermark-accelerated fast path rejects for any reason (including a
/// lagging/replaced `meta.db`), drops the watermark-opened `Journal`, reopens via full byte-0
/// `Journal::open_for_branch` so all committed WAL frames replay, and runs full `OfflineRepair`.
pub fn open_and_recover_branch_for_mount(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
) -> Result<(Journal, JournalOpenReport, FsckReport)> {
    validate_ws_id(branch_id.as_str())?;
    let start = Instant::now();
    let wm_cursor = clean_unmount_wal_cursor_hint(state_dir, branch_id);
    let (mut journal, mut open_report, wal_used_wm) =
        Journal::open_for_branch_with_watermark(state_dir, branch_id, wm_cursor)?;
    if let Some(fast_report) = try_clean_unmount_fast_mount(
        &mut journal,
        &open_report,
        state_dir,
        work_dir,
        branch_id,
        cas,
        start,
    )? {
        return Ok((journal, open_report, fast_report));
    }

    let seal_path = clean_unmount_marker_path(state_dir, branch_id);
    if regular_marker_exists(&seal_path)? {
        fsutil::remove_if_exists(&seal_path)?;
    }
    if wal_used_wm {
        drop(journal);
        let (full_journal, full_open_report) = Journal::open_for_branch(state_dir, branch_id)?;
        journal = full_journal;
        open_report = full_open_report;
    }
    let recovery_report = recover_branch(
        &mut journal,
        &open_report,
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
    )?;
    Ok((journal, open_report, recovery_report))
}

/// Mount-time recovery entry point: uses the O(1) clean-unmount fast verification path ONLY when
/// every seal, watermark, WAL, `meta.db`, temp-directory, and top-level `work_dir` fingerprint
/// invariant holds; otherwise automatically falls back 100% to full `OfflineRepair`.
#[allow(clippy::too_many_arguments)]
pub fn recover_branch_for_mount(
    journal: &mut Journal,
    open_report: &JournalOpenReport,
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
) -> Result<FsckReport> {
    validate_ws_id(branch_id.as_str())?;
    let start = Instant::now();
    if let Some(fast_report) = try_clean_unmount_fast_mount(
        journal,
        open_report,
        state_dir,
        work_dir,
        branch_id,
        cas,
        start,
    )? {
        return Ok(fast_report);
    }

    let seal_path = clean_unmount_marker_path(state_dir, branch_id);
    if regular_marker_exists(&seal_path)? {
        fsutil::remove_if_exists(&seal_path)?;
    }
    recover_branch(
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
    )
}

fn try_clean_unmount_fast_mount(
    journal: &mut Journal,
    open_report: &JournalOpenReport,
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    start: Instant,
) -> Result<Option<FsckReport>> {
    let Some(seal) = read_clean_unmount_seal(state_dir, branch_id)? else {
        return Ok(None);
    };
    if regular_marker_exists(&mounted_marker_path(state_dir, branch_id))?
        || regular_marker_exists(&needs_sync_marker_path(state_dir, branch_id))?
    {
        return Ok(None);
    }
    if open_report.torn_tail_repaired
        || open_report.replayed_txs != 0
        || !open_report.incomplete_txs.is_empty()
        || !open_report.invalid_txs.is_empty()
    {
        return Ok(None);
    }
    if has_state_temp_residue(state_dir, branch_id)? {
        return Ok(None);
    }
    let (root_fp, top_dirs, has_top_promote) = capture_work_dir_fingerprint(work_dir)?;
    if has_top_promote || root_fp != seal.work_dir_root || top_dirs != seal.top_level_dirs {
        return Ok(None);
    }

    let cas_phase = {
        let _commit_lock = acquire_commit_lock(state_dir)?;
        journal.sync_with_external()?;
        if journal.pending_txs() != 0 || journal.wal_watermark_cursor() != seal.wal_cursor {
            return Ok(None);
        }
        let wal_path = state_dir.join("wal").join("wal.log");
        match fs::symlink_metadata(&wal_path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => return Ok(None),
            Ok(m) => {
                if seal.wal_cursor.valid_len == 0 {
                    if m.len() != 0 {
                        return Ok(None);
                    }
                } else {
                    match scan_from_watermark(&wal_path, seal.wal_cursor)? {
                        Some(rep)
                            if rep.tail == TailState::Clean
                                && rep.frames.is_empty()
                                && rep.valid_len == seal.wal_cursor.valid_len
                                && rep.file_len == seal.wal_cursor.valid_len => {}
                        _ => return Ok(None),
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                if seal.wal_cursor.valid_len != 0 {
                    return Ok(None);
                }
            }
            Err(e) => return Err(EpochError::Io(e)),
        }

        let Some(wm) = read_fsck_watermark(state_dir, branch_id) else {
            return Ok(None);
        };
        if wm.verified_seq != seal.verified_seq || wm.wal_cursor() != seal.wal_cursor {
            return Ok(None);
        }
        if journal.db().max_seq()?.unwrap_or(0) != seal.verified_seq
            || journal.db().event_count()? != seal.event_count
            || compute_tree_root_fast(journal.db(), branch_id)? != seal.tree_root
        {
            return Ok(None);
        }

        let cas_phase =
            verify_cas_references_incremental(journal.db(), cas, false, seal.verified_seq)?;
        if !cas_phase.errors.is_empty()
            || !cas_phase.dangling.is_empty()
            || !cas_phase.damaged_checkpoints.is_empty()
        {
            return Ok(None);
        }
        cas_phase
    };

    Ok(Some(FsckReport {
        ws_id: None,
        state_dir: state_dir.display().to_string(),
        branch: branch_id.as_str().to_string(),
        mode: FsckMode::OfflineRepair,
        incremental_requested: true,
        incremental_used: true,
        watermark_seq: Some(seal.verified_seq),
        wal: WalCheckReport {
            frames: 0,
            valid_len: seal.wal_cursor.valid_len,
            torn_tail_repaired: false,
            committed_txs: 0,
            replayed_txs: 0,
            incomplete_txs: 0,
            aborted_txs: 0,
            invalid_txs: 0,
        },
        temp: TempCleanReport::default(),
        cas: cas_phase.report,
        dangling_refs: 0,
        tombstoned_refs: cas_phase.tombstoned_refs,
        dangling: Vec::new(),
        damaged_checkpoints: Vec::new(),
        lower_sync: LowerSyncReport::default(),
        errors: Vec::new(),
        warnings: Vec::new(),
        ok: true,
        duration_ms: start.elapsed().as_millis() as u64,
    }))
}

/// Verifies clean shutdown invariants under `wal/commit.lock`, checkpoints SQLite WAL when offline,
/// updates `fsck_watermark.json`, and atomically seals `state_dir/recovery/<branch>.clean_unmount.json`.
pub fn record_clean_unmount(state_dir: &Path, work_dir: &Path, branch_id: &BranchId) -> Result<()> {
    validate_ws_id(branch_id.as_str())?;
    let _commit_lock = acquire_commit_lock(state_dir)?;
    let res = record_clean_unmount_locked(state_dir, work_dir, branch_id);
    if res.is_err() {
        let seal_path = clean_unmount_marker_path(state_dir, branch_id);
        if matches!(regular_marker_exists(&seal_path), Ok(true)) {
            let _ = fsutil::remove_if_exists(&seal_path);
        }
    }
    res
}

fn record_clean_unmount_locked(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
) -> Result<()> {
    if Journal::is_branch_locked(state_dir, branch_id)? {
        return Err(EpochError::Conflict(format!(
            "cannot record clean unmount while branch '{}' lock is held",
            branch_id
        )));
    }
    if regular_marker_exists(&mounted_marker_path(state_dir, branch_id))? {
        return Err(EpochError::Storage(format!(
            "cannot record clean unmount while {}.mounted still exists",
            branch_id
        )));
    }
    if regular_marker_exists(&needs_sync_marker_path(state_dir, branch_id))? {
        return Err(EpochError::Storage(format!(
            "cannot record clean unmount while {}.needs_sync exists",
            branch_id
        )));
    }
    if has_state_temp_residue(state_dir, branch_id)? {
        return Err(EpochError::Storage(
            "cannot record clean unmount while temporary state residue exists".into(),
        ));
    }
    let (work_dir_root, top_level_dirs, has_top_promote) = capture_work_dir_fingerprint(work_dir)?;
    if has_top_promote {
        return Err(EpochError::Storage(
            "cannot record clean unmount while top-level promote residue exists".into(),
        ));
    }

    let db_path = state_dir.join("meta.db");
    match fs::symlink_metadata(&db_path) {
        Ok(m) if !m.file_type().is_symlink() && m.is_file() => {}
        Ok(_) => {
            return Err(EpochError::Storage(format!(
                "meta.db path must be a regular non-symlink file: {}",
                db_path.display()
            )));
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            return Err(EpochError::NotFound(format!(
                "meta.db not found at {}",
                db_path.display()
            )));
        }
        Err(e) => return Err(EpochError::Io(e)),
    }
    let db = if Journal::any_lock_held(state_dir)? {
        MetaDb::open_read_only(&db_path)?
    } else {
        let db = MetaDb::open(&db_path)?;
        let _ = db
            .conn()
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        db
    };
    if branch_id.as_str() != "main" && db.get_branch(branch_id)?.is_none() {
        return Err(EpochError::NotFound(format!(
            "branch '{}' not found in meta.db",
            branch_id
        )));
    }

    let wal_path = state_dir.join("wal").join("wal.log");
    let prev_cursor = read_fsck_watermark(state_dir, branch_id).map(|w| w.wal_cursor());
    let (scan_report, used_prior): (Option<ScanReport>, Option<WalWatermarkCursor>) =
        match fs::symlink_metadata(&wal_path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "WAL path must be a regular non-symlink file: {}",
                    wal_path.display()
                )));
            }
            Ok(_) => match prev_cursor {
                Some(cursor) => match scan_from_watermark(&wal_path, cursor)? {
                    Some(rep) => (Some(rep), Some(cursor)),
                    None => (Some(scan(&wal_path)?), None),
                },
                None => (Some(scan(&wal_path)?), None),
            },
            Err(e) if e.kind() == ErrorKind::NotFound => (None, None),
            Err(e) => return Err(EpochError::Io(e)),
        };

    let wal_cursor = match scan_report.as_ref() {
        Some(rep) => {
            if rep.tail != TailState::Clean
                || !rep.incomplete_txs.is_empty()
                || !rep.invalid_txs.is_empty()
            {
                return Err(EpochError::Storage(format!(
                    "cannot record clean unmount: WAL is not clean (tail={:?}, incomplete={}, invalid={})",
                    rep.tail,
                    rep.incomplete_txs.len(),
                    rep.invalid_txs.len()
                )));
            }
            let unreplayed = count_unreplayed_committed(Some(rep), Some(&db))?;
            if unreplayed > 0 {
                return Err(EpochError::Storage(format!(
                    "cannot record clean unmount: {unreplayed} committed WAL tx(s) not materialized"
                )));
            }
            rep.watermark_cursor(used_prior)
        }
        None => WalWatermarkCursor::default(),
    };

    let verified_seq = db.max_seq()?.unwrap_or(0);
    let event_count = db.event_count()?;
    let tree_root = compute_tree_root_fast(&db, branch_id)?;

    persist_fsck_watermark_locked(state_dir, branch_id, &db, verified_seq, wal_cursor)?;

    let rec_dir = recovery_dir(state_dir);
    fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
    let seal = CleanUnmountSeal {
        version: CLEAN_UNMOUNT_VERSION,
        branch: branch_id.as_str().to_string(),
        verified_seq,
        wal_cursor,
        event_count,
        tree_root,
        work_dir_root,
        top_level_dirs,
        recorded_at_ns: fsutil::now_unix_ns(),
    };
    let bytes = serde_json::to_vec_pretty(&seal)?;
    fsutil::write_private_file_atomic(
        &clean_unmount_marker_path(state_dir, branch_id),
        &bytes,
        FILE_MODE,
    )
}

/// Removes any clean-unmount seal first, then writes `state_dir/recovery/<branch>.mounted`
/// containing the current PID after mount recovery succeeds.
pub fn mark_mounted(state_dir: &Path, branch_id: &BranchId) -> Result<()> {
    validate_ws_id(branch_id.as_str())?;
    let rec_dir = recovery_dir(state_dir);
    fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
    let seal_path = clean_unmount_marker_path(state_dir, branch_id);
    if regular_marker_exists(&seal_path)? {
        fsutil::remove_if_exists(&seal_path)?;
        fsutil::fsync_dir(&rec_dir)?;
    }
    let path = mounted_marker_path(state_dir, branch_id);
    let body = format!("{}\n", std::process::id());
    fsutil::write_private_file_atomic(&path, body.as_bytes(), FILE_MODE)
}

/// Removes `state_dir/recovery/<branch>.mounted` on clean daemon shutdown after final WAL commit.
pub fn clear_mounted(state_dir: &Path, branch_id: &BranchId) -> Result<()> {
    validate_ws_id(branch_id.as_str())?;
    let path = mounted_marker_path(state_dir, branch_id);
    fsutil::remove_if_exists(&path)
}

struct WalPhaseResult {
    report: WalCheckReport,
    active_wm: Option<FsckBranchWatermark>,
    verified_seq: Seq,
    verified_wal_cursor: WalWatermarkCursor,
    current_implicated: bool,
    current_restore_interrupted: bool,
    current_tx_id: Option<TxId>,
    aborted_tx_ids: Vec<TxId>,
    errors: Vec<String>,
    warnings: Vec<String>,
}

fn run_wal_recovery_phase(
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

    let wal_path = state_dir.join("wal").join("wal.log");
    let (scan_report, incremental_used): (Option<ScanReport>, bool) =
        match fs::symlink_metadata(&wal_path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "WAL path must be a regular non-symlink file: {}",
                    wal_path.display()
                )));
            }
            Ok(_) => match candidate_wm.as_ref() {
                Some(wm) => match scan_from_watermark(&wal_path, wm.wal_cursor())? {
                    Some(r) => (Some(r), true),
                    None => (Some(scan(&wal_path)?), false),
                },
                None => (Some(scan(&wal_path)?), false),
            },
            Err(e) if e.kind() == ErrorKind::NotFound => (
                None,
                candidate_wm
                    .as_ref()
                    .is_some_and(|wm| wm.verified_wal_len == 0),
            ),
            Err(e) => return Err(EpochError::Io(e)),
        };

    let (frames, valid_len, committed_txs, incomplete_txs, invalid_txs, tail) =
        match scan_report.as_ref() {
            Some(r) => (
                r.frames.len(),
                r.valid_len,
                r.committed_txs.len(),
                r.incomplete_txs.clone(),
                r.invalid_txs.clone(),
                r.tail,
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
        let frames_slice = scan_report
            .as_ref()
            .map_or(&[][..], |r| r.frames.as_slice());
        for &tx_id in &incomplete_txs {
            let info = inspect_incomplete_tx(frames_slice, tx_id);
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

            if repair {
                journal.wal_mut().abort_incomplete_tx(tx_id)?;
                aborted_tx_ids.push(tx_id);
            }
        }

        if repair {
            if !aborted_tx_ids.is_empty() {
                journal.wal_mut().sync()?;
            }
            for other in &other_branches {
                touch_needs_sync(state_dir, other)?;
            }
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

fn count_unreplayed_committed(
    scan_report: Option<&ScanReport>,
    db_opt: Option<&MetaDb>,
) -> Result<usize> {
    match (scan_report, db_opt) {
        (Some(r), Some(db)) => {
            let mut pending = 0usize;
            for &tx_id in &r.committed_txs {
                if !db.tx_exists(tx_id)? {
                    pending += 1;
                }
            }
            Ok(pending)
        }
        (Some(r), None) => Ok(r.committed_txs.len()),
        (None, _) => Ok(0),
    }
}

fn replay_unreplayed_to_ephemeral(
    unreplayed_committed: usize,
    scan_report: Option<&ScanReport>,
    db_opt: Option<&MetaDb>,
    errors: &mut Vec<String>,
) -> Result<(Option<MetaDb>, Option<EphemeralDbGuard>)> {
    let mut ephemeral_guard = None;
    let mut ephemeral_db = None;
    if unreplayed_committed > 0
        && let Some(r) = scan_report
    {
        let mut replay_db = match db_opt {
            Some(db) => {
                let (cloned, guard) = db.clone_to_ephemeral()?;
                ephemeral_guard = Some(guard);
                cloned
            }
            None => MetaDb::open_in_memory()?,
        };
        match replay_db.apply_committed(r) {
            Ok(_) => ephemeral_db = Some(replay_db),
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

fn inspect_wal_read_only_with_watermark(
    wal_path: &Path,
    watermark: Option<&FsckBranchWatermark>,
    errors: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> Result<(WalCheckReport, Option<ScanReport>, bool)> {
    let (report, inc_used) = match fs::symlink_metadata(wal_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "WAL path must be a regular non-symlink file: {}",
                wal_path.display()
            )));
        }
        Ok(_) => match watermark {
            Some(wm) => match scan_from_watermark(wal_path, wm.wal_cursor())? {
                Some(r) => (r, true),
                None => (scan(wal_path)?, false),
            },
            None => (scan(wal_path)?, false),
        },
        Err(e) if e.kind() == ErrorKind::NotFound => {
            return Ok((
                WalCheckReport::default(),
                None,
                watermark.is_some_and(|wm| wm.verified_wal_len == 0),
            ));
        }
        Err(e) => return Err(EpochError::Io(e)),
    };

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
        frames: report.frames.len(),
        valid_len: report.valid_len,
        torn_tail_repaired: false,
        committed_txs: report.committed_txs.len(),
        replayed_txs: 0,
        incomplete_txs: report.incomplete_txs.len(),
        aborted_txs: 0,
        invalid_txs: report.invalid_txs.len(),
    };
    Ok((wal_check, Some(report), inc_used))
}

struct IncompleteTxInfo {
    branches: BTreeSet<BranchId>,
    is_restore: bool,
    unknown_branch: bool,
}

fn inspect_incomplete_tx(
    frames: &[crate::wal_meta::frame::WalFrame],
    tx_id: TxId,
) -> IncompleteTxInfo {
    let mut branches = BTreeSet::new();
    let mut is_restore = false;
    for frame in frames {
        if frame.tx_id != tx_id {
            continue;
        }
        match frame.kind {
            FrameKind::Prepare if !frame.payload.is_empty() => {
                if let Ok(intent) = serde_json::from_slice::<RestoreIntent>(&frame.payload) {
                    branches.insert(intent.branch_id);
                    is_restore = true;
                }
            }
            FrameKind::Payload if !frame.payload.is_empty() => {
                if let Ok(ev) = decode_event(&frame.payload) {
                    branches.insert(ev.branch_id);
                }
            }
            _ => {}
        }
    }
    let unknown_branch = branches.is_empty();
    IncompleteTxInfo {
        branches,
        is_restore,
        unknown_branch,
    }
}

fn determine_sync_reason(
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

fn clean_temp_files(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    mode: FsckMode,
    quarantine_reason: &str,
    lost_found: &mut LostFoundRecorder,
    warnings: &mut Vec<String>,
) -> Result<TempCleanReport> {
    let repair = mode == FsckMode::OfflineRepair;
    let is_online = mode == FsckMode::OnlineVerify;
    let mut report = TempCleanReport::default();
    let self_pid = std::process::id();

    // 1. cas/tmp/*.part
    let cas_tmp_dir = state_dir.join("cas").join("tmp");
    if fsutil::is_real_dir(&cas_tmp_dir)? {
        for entry in fs::read_dir(&cas_tmp_dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.ends_with(".part") {
                continue;
            }
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(name_str, '-')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.cas_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    // 2. Branch staging *.stage files -> quarantine into lost+found/staging/
    let branch_staging_dir = state_dir.join("staging").join(branch_id.as_str());
    clean_staging_dir_entries(
        &branch_staging_dir,
        repair,
        quarantine_reason,
        lost_found,
        &mut report,
    )?;
    if branch_id.as_str() == "main" {
        let legacy_staging_dir = state_dir.join("staging");
        clean_staging_dir_entries(
            &legacy_staging_dir,
            repair,
            quarantine_reason,
            lost_found,
            &mut report,
        )?;
    }

    // 3. Work dir `.epochfs-promote.*` temps -> quarantine into lost+found/promote/
    if fsutil::is_real_dir(work_dir)? {
        scan_promote_temps_recursive(
            work_dir,
            "",
            repair,
            quarantine_reason,
            lost_found,
            &mut report,
        )?;
    }

    // 4. Pure state-dir temps: staging/deferred/<branch>/*.pending, forks/.fork-tmp-*,
    // .workspace.json.tmp.*, sessions/.*.json.tmp.*
    let deferred_branch_dir = state_dir
        .join("staging")
        .join("deferred")
        .join(branch_id.as_str());
    if fsutil::is_real_dir(&deferred_branch_dir)? {
        for entry in fs::read_dir(&deferred_branch_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.ends_with(".pending") {
                continue;
            }
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if is_online {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    let forks_dir = state_dir.join("forks");
    if fsutil::is_real_dir(&forks_dir)? {
        for entry in fs::read_dir(&forks_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(rest) = name_str.strip_prefix(FORK_TMP_PREFIX) else {
                continue;
            };
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(rest, '-')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                if meta.is_dir() {
                    remove_dir_tree_best_effort(&path)?;
                } else {
                    fsutil::remove_if_exists(&path)?;
                }
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    if fsutil::is_real_dir(state_dir)? {
        for entry in fs::read_dir(state_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(rest) = name_str.strip_prefix(WORKSPACE_TMP_PREFIX) else {
                continue;
            };
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(rest, '.')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    let sessions_dir = state_dir.join("sessions");
    if fsutil::is_real_dir(&sessions_dir)? {
        for entry in fs::read_dir(&sessions_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some((_, rest)) = name_str.split_once(SESSION_TMP_MARKER) else {
                continue;
            };
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(rest, '.')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    if !repair && report.residue_remaining > 0 {
        warnings.push(format!(
            "detected {} temporary residue item(s) (read-only mode; not cleaned)",
            report.residue_remaining
        ));
    }

    Ok(report)
}

fn clean_staging_dir_entries(
    staging_dir: &Path,
    repair: bool,
    quarantine_reason: &str,
    lost_found: &mut LostFoundRecorder,
    report: &mut TempCleanReport,
) -> Result<()> {
    if !fsutil::is_real_dir(staging_dir)? {
        return Ok(());
    }
    let mut entries: Vec<_> =
        fs::read_dir(staging_dir)?.collect::<std::result::Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.ends_with(".stage") {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        if repair {
            lost_found.quarantine_move_file(
                &path,
                "staging",
                name_str,
                "staging_residue",
                &format!("staging/{name_str}"),
                quarantine_reason,
            )?;
            report.staging_quarantined += 1;
        } else {
            report.residue_remaining += 1;
        }
    }
    Ok(())
}

fn scan_promote_temps_recursive(
    dir: &Path,
    rel_prefix: &str,
    repair: bool,
    quarantine_reason: &str,
    lost_found: &mut LostFoundRecorder,
    report: &mut TempCleanReport,
) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<std::result::Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let os_name = entry.file_name();
        let Some(name) = os_name.to_str() else {
            continue;
        };
        if name == ".git" {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        let ft = meta.file_type();
        let rel_str = if rel_prefix.is_empty() {
            name.to_string()
        } else {
            format!("{rel_prefix}/{name}")
        };

        if ft.is_dir() {
            scan_promote_temps_recursive(
                &path,
                &rel_str,
                repair,
                quarantine_reason,
                lost_found,
                report,
            )?;
            continue;
        }

        if is_internal_promote_name(name) {
            if repair {
                if ft.is_symlink() {
                    let target = fs::read_link(&path)?;
                    let bytes = os_str_bytes(target.as_os_str());
                    lost_found.quarantine_bytes_to(
                        "promote",
                        &rel_str,
                        bytes,
                        "promote_residue",
                        &rel_str,
                        quarantine_reason,
                    )?;
                    fsutil::remove_if_exists(&path)?;
                } else if ft.is_file() {
                    lost_found.quarantine_move_file(
                        &path,
                        "promote",
                        &rel_str,
                        "promote_residue",
                        &rel_str,
                        quarantine_reason,
                    )?;
                }
                report.promote_quarantined += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }
    Ok(())
}

/// Reference provenance collected for a single [`ContentHash`] across workspace metadata.
#[derive(Debug, Default)]
pub struct CasRefInfo {
    pub references: BTreeSet<String>,
    pub checkpoints: BTreeSet<String>,
}

/// Aggregated CAS hash references and metadata integrity errors collected from `meta.db`.
#[derive(Debug, Default)]
pub struct CollectedCasRefs {
    pub ref_map: BTreeMap<ContentHash, CasRefInfo>,
    pub damaged_checkpoints: BTreeSet<String>,
    pub errors: Vec<String>,
}

struct CasPhaseResult {
    report: CasVerifyReport,
    tombstoned_refs: usize,
    dangling: Vec<DanglingRef>,
    damaged_checkpoints: Vec<String>,
    errors: Vec<String>,
}

impl CasPhaseResult {
    fn empty() -> Self {
        Self {
            report: CasVerifyReport::default(),
            tombstoned_refs: 0,
            dangling: Vec::new(),
            damaged_checkpoints: Vec::new(),
            errors: Vec::new(),
        }
    }
}

/// Collects all CAS hashes referenced by `tree_entries`, reconstructed `checkpoints`,
/// `conflicts`, and optionally `events` across ALL branches in `db`.
pub fn collect_cas_references(
    db: &MetaDb,
    threshold: u64,
    include_events: bool,
) -> Result<CollectedCasRefs> {
    let mut ref_map: BTreeMap<ContentHash, CasRefInfo> = BTreeMap::new();
    let mut damaged_cps: BTreeSet<String> = BTreeSet::new();
    let mut errors = Vec::new();

    let all_checkpoints = db.list_checkpoints(None)?;
    let (mut branch_states, mut branch_tree_errors) =
        prepare_checkpoint_unwind_states(db, all_checkpoints, &mut damaged_cps, &mut errors)?;

    // 1. tree_entries across ALL branches (also seeds per-branch HEAD maps for checkpoint unwind).
    {
        let mut stmt = db.conn().prepare(
            "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let branch = row_str(row, 0)?;
            let rel_path_raw = row_str(row, 1)?;
            let kind_str = row_str(row, 2)?;
            let mode_i64 = row_i64(row, 3)?;
            let size_i64 = row_i64(row, 4)?;
            let blake3_hex = row_opt_str(row, 5)?;
            let updated_seq_i64 = row_i64(row, 6)?;

            let kind = parse_file_kind(kind_str)?;
            let size = u64::try_from(size_i64).map_err(|_| {
                EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
            })?;

            let parsed_hash_for_refs = if matches!(kind, FileKind::File | FileKind::Symlink)
                && (kind == FileKind::Symlink || size <= threshold)
            {
                match blake3_hex.map(str::parse::<ContentHash>) {
                    Some(Ok(hash)) => {
                        ref_map
                            .entry(hash)
                            .or_default()
                            .references
                            .insert(format!("tree:{branch}:{rel_path_raw}"));
                        Some(Ok(hash))
                    }
                    Some(Err(err)) => {
                        errors.push(format!(
                            "invalid blake3 hash on tree_entries ({branch}:{rel_path_raw}): {err}"
                        ));
                        Some(Err(err))
                    }
                    None => {
                        errors.push(format!(
                            "missing blake3 hash on tree_entries ({branch}:{rel_path_raw})"
                        ));
                        None
                    }
                }
            } else {
                None
            };

            if let Some(st) = branch_states.get_mut(branch)
                && !st.failed
            {
                let entry_res = (|| -> Result<TreeEntry> {
                    let mode = u32::try_from(mode_i64).map_err(|_| {
                        EpochError::Storage(format!("mode out of range: {mode_i64}"))
                    })?;
                    let updated_seq = u64::try_from(updated_seq_i64).map_err(|_| {
                        EpochError::Storage(format!("negative updated_seq: {updated_seq_i64}"))
                    })?;
                    let content_hash = match parsed_hash_for_refs {
                        Some(Ok(h)) => Some(h),
                        Some(Err(err)) => return Err(err),
                        None => blake3_hex.map(ContentHash::from_str).transpose()?,
                    };
                    Ok(TreeEntry {
                        branch_id: BranchId::new(branch),
                        rel_path: RelPath::parse_or_root(rel_path_raw)?,
                        kind,
                        mode,
                        size,
                        content_hash,
                        updated_seq,
                    })
                })();
                match entry_res {
                    Ok(entry) => {
                        st.tree.insert(entry.rel_path.clone(), entry);
                    }
                    Err(err) => {
                        st.failed = true;
                        branch_tree_errors.insert(branch.to_string(), err.to_string());
                    }
                }
            }
        }
    }

    fail_damaged_branch_states(
        &mut branch_states,
        &branch_tree_errors,
        &mut damaged_cps,
        &mut errors,
    );

    // 2 & 3. Single-pass descending event scan unwinding all checkpoints (+ event CAS refs).
    if include_events {
        scan_events_single_pass_with_checkpoints(
            db,
            threshold,
            &mut branch_states,
            &mut ref_map,
            &mut damaged_cps,
            &mut errors,
        )?;
    } else {
        unwind_checkpoints_only(
            db,
            threshold,
            &mut branch_states,
            &mut ref_map,
            &mut damaged_cps,
            &mut errors,
        )?;
    }

    // 4. conflict records (base/prev/curr).
    collect_conflict_cas_refs(db, threshold, None, &mut ref_map)?;

    Ok(CollectedCasRefs {
        ref_map,
        damaged_checkpoints: damaged_cps,
        errors,
    })
}

fn verify_cas_references(
    db: &MetaDb,
    cas: &CasStore,
    verify_content: bool,
) -> Result<CasPhaseResult> {
    let CollectedCasRefs {
        ref_map,
        damaged_checkpoints: mut damaged_cps,
        mut errors,
    } = collect_cas_references(db, cas.config().large_file_threshold, true)?;
    let tombstones = db.tombstoned_hash_set()?;

    let objects_scanned = count_cas_objects_on_disk(cas.cas_dir())?;
    let mut objects_verified = 0usize;
    let mut hash_mismatches = 0usize;
    let mut tombstoned_refs = 0usize;
    let mut dangling = Vec::new();

    for (hash, info) in &ref_map {
        if !cas.contains(hash) {
            if tombstones.contains(hash) {
                tombstoned_refs += 1;
            } else {
                for cp in &info.checkpoints {
                    damaged_cps.insert(cp.clone());
                }
                let refs: Vec<String> = info.references.iter().cloned().collect();
                errors.push(format!(
                    "dangling CAS object {hash} referenced by {}",
                    refs.join(", ")
                ));
                dangling.push(DanglingRef {
                    hash: *hash,
                    references: refs,
                });
            }
        } else if verify_content {
            objects_verified += 1;
            match cas.verify(hash) {
                Ok(true) => {}
                Ok(false) => {
                    hash_mismatches += 1;
                    for cp in &info.checkpoints {
                        damaged_cps.insert(cp.clone());
                    }
                    errors.push(format!("CAS content hash mismatch for {hash}"));
                }
                Err(err) => {
                    hash_mismatches += 1;
                    for cp in &info.checkpoints {
                        damaged_cps.insert(cp.clone());
                    }
                    errors.push(format!("CAS verification error for {hash}: {err}"));
                }
            }
        }
    }

    Ok(CasPhaseResult {
        report: CasVerifyReport {
            referenced_hashes: ref_map.len(),
            objects_scanned,
            objects_verified,
            hash_mismatches,
        },
        tombstoned_refs,
        dangling,
        damaged_checkpoints: damaged_cps.into_iter().collect(),
        errors,
    })
}

fn collect_cas_references_incremental(
    db: &MetaDb,
    threshold: u64,
    after_seq: Seq,
) -> Result<CollectedCasRefs> {
    let mut ref_map: BTreeMap<ContentHash, CasRefInfo> = BTreeMap::new();
    let mut damaged_cps: BTreeSet<String> = BTreeSet::new();
    let mut errors = Vec::new();
    let after_seq_i64 = i64::try_from(after_seq).unwrap_or(i64::MAX);

    // 1. tree_entries updated strictly after `after_seq`.
    {
        let mut stmt = db.conn().prepare(
            "SELECT branch_id, rel_path, kind, size, blake3 FROM tree_entries WHERE updated_seq > ?1",
        )?;
        let mut rows = stmt.query(params![after_seq_i64])?;
        while let Some(row) = rows.next()? {
            let branch: String = row.get(0)?;
            let rel_path: String = row.get(1)?;
            let kind_str: String = row.get(2)?;
            let size_i64: i64 = row.get(3)?;
            let blake3_hex: Option<String> = row.get(4)?;

            let kind: FileKind = serde_json::from_value(serde_json::Value::String(kind_str))?;
            let size = u64::try_from(size_i64).map_err(|_| {
                EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
            })?;

            if matches!(kind, FileKind::File | FileKind::Symlink)
                && (kind == FileKind::Symlink || size <= threshold)
            {
                match blake3_hex.as_deref().map(str::parse::<ContentHash>) {
                    Some(Ok(hash)) => {
                        ref_map
                            .entry(hash)
                            .or_default()
                            .references
                            .insert(format!("tree:{branch}:{rel_path}"));
                    }
                    Some(Err(err)) => {
                        errors.push(format!(
                            "invalid blake3 hash on tree_entries ({branch}:{rel_path}): {err}"
                        ));
                    }
                    None => {
                        errors.push(format!(
                            "missing blake3 hash on tree_entries ({branch}:{rel_path})"
                        ));
                    }
                }
            }
        }
    }

    // 2. New checkpoints created after `after_seq` (single-pass backward unwind per branch).
    let new_checkpoints: Vec<CheckpointRecord> = db
        .list_checkpoints(None)?
        .into_iter()
        .filter(|cp| cp.seq > after_seq)
        .collect();
    if !new_checkpoints.is_empty() {
        let (mut branch_states, mut branch_tree_errors) =
            prepare_checkpoint_unwind_states(db, new_checkpoints, &mut damaged_cps, &mut errors)?;
        load_branch_trees_for_unwind(db, &mut branch_states, &mut branch_tree_errors)?;
        fail_damaged_branch_states(
            &mut branch_states,
            &branch_tree_errors,
            &mut damaged_cps,
            &mut errors,
        );
        unwind_checkpoints_only(
            db,
            threshold,
            &mut branch_states,
            &mut ref_map,
            &mut damaged_cps,
            &mut errors,
        )?;
    }

    // 3. New events with `seq > after_seq` (single streaming pass).
    {
        let mut stmt = db.conn().prepare(
            "SELECT seq, op, rel_path, before_state, after_state, meta FROM events WHERE seq > ?1 ORDER BY seq ASC",
        )?;
        let mut rows = stmt.query(params![after_seq_i64])?;
        while let Some(row) = rows.next()? {
            let seq_i64 = row_i64(row, 0)?;
            let seq = u64::try_from(seq_i64)
                .map_err(|_| EpochError::Storage(format!("negative seq in events: {seq_i64}")))?;
            let op = parse_op_kind(row_str(row, 1)?)?;
            if !op_has_event_cas_refs(op) {
                continue;
            }
            let rel_path = RelPath::parse_or_root(row_str(row, 2)?)?;
            if op == OpKind::Restore {
                let meta: EventMeta = serde_json::from_str(row_str(row, 5)?)?;
                collect_restore_meta_cas_refs(seq, &meta, threshold, &mut ref_map);
            } else {
                let before_state: FileState = serde_json::from_str(row_str(row, 3)?)?;
                let after_state: FileState = serde_json::from_str(row_str(row, 4)?)?;
                collect_tracked_event_cas_refs(
                    seq,
                    &rel_path,
                    &before_state,
                    &after_state,
                    threshold,
                    &mut ref_map,
                );
            }
        }
    }

    // 4. All currently `Open` conflicts plus any conflicts created after `after_seq`.
    collect_conflict_cas_refs(db, threshold, Some(after_seq), &mut ref_map)?;

    Ok(CollectedCasRefs {
        ref_map,
        damaged_checkpoints: damaged_cps,
        errors,
    })
}

fn verify_cas_references_incremental(
    db: &MetaDb,
    cas: &CasStore,
    verify_content: bool,
    after_seq: Seq,
) -> Result<CasPhaseResult> {
    let CollectedCasRefs {
        ref_map,
        damaged_checkpoints,
        errors,
    } = collect_cas_references_incremental(db, cas.config().large_file_threshold, after_seq)?;
    if !errors.is_empty() || !damaged_checkpoints.is_empty() {
        return verify_cas_references(db, cas, verify_content);
    }

    let tombstones = db.tombstoned_hash_set()?;
    let mut objects_verified = 0usize;
    let mut tombstoned_refs = 0usize;
    let mut found_anomaly = false;

    for hash in ref_map.keys() {
        if !cas.contains(hash) {
            if tombstones.contains(hash) {
                tombstoned_refs += 1;
            } else {
                found_anomaly = true;
                break;
            }
        } else if verify_content {
            objects_verified += 1;
            match cas.verify(hash) {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    found_anomaly = true;
                    break;
                }
            }
        }
    }

    // When a dangling or corrupt CAS object is detected, resolve full co-references across all
    // checkpoints/events so `dangling_refs`, `dangling`, `damaged_checkpoints`, and `errors`
    // match a full `fsck` report 100% identically.
    if found_anomaly {
        return verify_cas_references(db, cas, verify_content);
    }

    Ok(CasPhaseResult {
        report: CasVerifyReport {
            referenced_hashes: ref_map.len(),
            objects_scanned: ref_map.len(),
            objects_verified,
            hash_mismatches: 0,
        },
        tombstoned_refs,
        dangling: Vec::new(),
        damaged_checkpoints: Vec::new(),
        errors: Vec::new(),
    })
}

fn row_str<'a>(row: &'a rusqlite::Row<'_>, idx: usize) -> Result<&'a str> {
    row.get_ref(idx)?
        .as_str()
        .map_err(|e| EpochError::Storage(e.to_string()))
}

fn row_opt_str<'a>(row: &'a rusqlite::Row<'_>, idx: usize) -> Result<Option<&'a str>> {
    match row.get_ref(idx)? {
        ValueRef::Null => Ok(None),
        other => other
            .as_str()
            .map(Some)
            .map_err(|e| EpochError::Storage(e.to_string())),
    }
}

fn row_i64(row: &rusqlite::Row<'_>, idx: usize) -> Result<i64> {
    row.get_ref(idx)?
        .as_i64()
        .map_err(|e| EpochError::Storage(e.to_string()))
}

struct BranchUnwindState {
    branch_id: BranchId,
    tree: BTreeMap<RelPath, TreeEntry>,
    checkpoints: Vec<CheckpointRecord>,
    next_cp: usize,
    failed: bool,
}

fn parse_file_kind(raw: &str) -> Result<FileKind> {
    match raw {
        "File" => Ok(FileKind::File),
        "Dir" => Ok(FileKind::Dir),
        "Symlink" => Ok(FileKind::Symlink),
        other => Err(EpochError::Storage(format!(
            "invalid FileKind in meta.db: '{other}'"
        ))),
    }
}

fn parse_op_kind(raw: &str) -> Result<OpKind> {
    match raw {
        "Create" => Ok(OpKind::Create),
        "Write" => Ok(OpKind::Write),
        "Truncate" => Ok(OpKind::Truncate),
        "Unlink" => Ok(OpKind::Unlink),
        "Rename" => Ok(OpKind::Rename),
        "Mkdir" => Ok(OpKind::Mkdir),
        "Rmdir" => Ok(OpKind::Rmdir),
        "Symlink" => Ok(OpKind::Symlink),
        "Chmod" => Ok(OpKind::Chmod),
        "Read" => Ok(OpKind::Read),
        "Checkpoint" => Ok(OpKind::Checkpoint),
        "Restore" => Ok(OpKind::Restore),
        "Fork" => Ok(OpKind::Fork),
        "GitTransition" => Ok(OpKind::GitTransition),
        "BypassWrite" => Ok(OpKind::BypassWrite),
        "RecoverySync" => Ok(OpKind::RecoverySync),
        "Purge" => Ok(OpKind::Purge),
        other => Err(EpochError::Storage(format!(
            "invalid OpKind in meta.db: '{other}'"
        ))),
    }
}

const fn op_has_event_cas_refs(op: OpKind) -> bool {
    matches!(
        op,
        OpKind::Create
            | OpKind::Write
            | OpKind::Truncate
            | OpKind::Unlink
            | OpKind::Rename
            | OpKind::Symlink
            | OpKind::Chmod
            | OpKind::Restore
    )
}

const fn op_mutates_tree_on_unwind(op: OpKind) -> bool {
    matches!(
        op,
        OpKind::Create
            | OpKind::Write
            | OpKind::Truncate
            | OpKind::Unlink
            | OpKind::Rename
            | OpKind::Mkdir
            | OpKind::Rmdir
            | OpKind::Symlink
            | OpKind::Chmod
            | OpKind::Restore
    )
}

fn prepare_checkpoint_unwind_states(
    db: &MetaDb,
    checkpoints: Vec<CheckpointRecord>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<(
    BTreeMap<String, BranchUnwindState>,
    BTreeMap<String, String>,
)> {
    let mut states: BTreeMap<String, BranchUnwindState> = BTreeMap::new();
    let branch_tree_errors: BTreeMap<String, String> = BTreeMap::new();
    if checkpoints.is_empty() {
        return Ok((states, branch_tree_errors));
    }

    let max_seq = db.max_seq()?;
    let mut branch_cache: BTreeMap<String, Option<BranchRecord>> = BTreeMap::new();

    for cp in checkpoints {
        match resolve_checkpoint_unwind_branch(
            db,
            &mut branch_cache,
            &cp.branch_id,
            cp.seq,
            max_seq,
        ) {
            Ok(effective_branch) => {
                let entry = states
                    .entry(effective_branch.as_str().to_string())
                    .or_insert_with(|| BranchUnwindState {
                        branch_id: effective_branch,
                        tree: BTreeMap::new(),
                        checkpoints: Vec::new(),
                        next_cp: 0,
                        failed: false,
                    });
                entry.checkpoints.push(cp);
            }
            Err(err) => {
                damaged_cps.insert(cp.name.clone());
                errors.push(format!(
                    "checkpoint '{}' on branch '{}' failed tree reconstruction: {err}",
                    cp.name, cp.branch_id
                ));
            }
        }
    }

    for st in states.values_mut() {
        st.checkpoints
            .sort_by(|a, b| b.seq.cmp(&a.seq).then_with(|| a.cp_id.cmp(&b.cp_id)));
    }

    Ok((states, branch_tree_errors))
}

fn resolve_checkpoint_unwind_branch(
    db: &MetaDb,
    cache: &mut BTreeMap<String, Option<BranchRecord>>,
    branch_id: &BranchId,
    target_seq: Seq,
    max_seq: Option<Seq>,
) -> Result<BranchId> {
    if target_seq > 0 && max_seq.is_none_or(|m| target_seq > m) {
        return Err(EpochError::NotFound(format!(
            "target sequence {target_seq} is out of range (max_seq={max_seq:?})"
        )));
    }
    let mut cur = branch_id.clone();
    let mut visited = BTreeSet::new();
    while cur.as_str() != "main" {
        if !visited.insert(cur.as_str().to_string()) {
            return Err(EpochError::Storage(format!(
                "cyclic parent_branch metadata involving '{}'",
                cur
            )));
        }
        let rec_opt = if let Some(cached) = cache.get(cur.as_str()) {
            cached.clone()
        } else {
            let fetched = db.get_branch(&cur)?;
            cache.insert(cur.as_str().to_string(), fetched.clone());
            fetched
        };
        let branch_rec =
            rec_opt.ok_or_else(|| EpochError::NotFound(format!("branch '{}' not found", cur)))?;
        if let (Some(parent_branch), Some(parent_seq)) =
            (&branch_rec.parent_branch, branch_rec.parent_seq)
        {
            if target_seq <= parent_seq {
                cur = parent_branch.clone();
                continue;
            }
            if target_seq < branch_rec.fork_event_seq {
                return Err(EpochError::InvalidArgument(format!(
                    "target sequence {target_seq} lies between parent_seq {parent_seq} and fork_event_seq {} on branch '{}'",
                    branch_rec.fork_event_seq, cur
                )));
            }
        }
        break;
    }
    Ok(cur)
}

fn load_branch_trees_for_unwind(
    db: &MetaDb,
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    branch_tree_errors: &mut BTreeMap<String, String>,
) -> Result<()> {
    let mut stmt = db.conn().prepare(
        "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1",
    )?;
    for (branch_name, st) in branch_states.iter_mut() {
        if st.failed {
            continue;
        }
        let mut rows = stmt.query(params![branch_name.as_str()])?;
        while let Some(row) = rows.next()? {
            let entry_res = (|| -> Result<TreeEntry> {
                let rel_raw = row_str(row, 1)?;
                let kind = parse_file_kind(row_str(row, 2)?)?;
                let mode_i64 = row_i64(row, 3)?;
                let mode = u32::try_from(mode_i64)
                    .map_err(|_| EpochError::Storage(format!("mode out of range: {mode_i64}")))?;
                let size_i64 = row_i64(row, 4)?;
                let size = u64::try_from(size_i64).map_err(|_| {
                    EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
                })?;
                let blake3_hex = row_opt_str(row, 5)?;
                let updated_seq_i64 = row_i64(row, 6)?;
                let updated_seq = u64::try_from(updated_seq_i64).map_err(|_| {
                    EpochError::Storage(format!("negative updated_seq: {updated_seq_i64}"))
                })?;
                Ok(TreeEntry {
                    branch_id: st.branch_id.clone(),
                    rel_path: RelPath::parse_or_root(rel_raw)?,
                    kind,
                    mode,
                    size,
                    content_hash: blake3_hex.map(ContentHash::from_str).transpose()?,
                    updated_seq,
                })
            })();
            match entry_res {
                Ok(entry) => {
                    st.tree.insert(entry.rel_path.clone(), entry);
                }
                Err(err) => {
                    st.failed = true;
                    branch_tree_errors.insert(branch_name.clone(), err.to_string());
                    break;
                }
            }
        }
    }
    Ok(())
}

fn fail_damaged_branch_states(
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    branch_tree_errors: &BTreeMap<String, String>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) {
    for (branch_name, err_msg) in branch_tree_errors {
        if let Some(st) = branch_states.get_mut(branch_name) {
            st.failed = true;
            for cp in &st.checkpoints[st.next_cp..] {
                damaged_cps.insert(cp.name.clone());
                errors.push(format!(
                    "checkpoint '{}' on branch '{}' failed tree reconstruction: {err_msg}",
                    cp.name, cp.branch_id
                ));
            }
            st.next_cp = st.checkpoints.len();
        }
    }
}

fn emit_ready_checkpoints(
    st: &mut BranchUnwindState,
    ev_seq: Option<Seq>,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) {
    while st.next_cp < st.checkpoints.len() {
        let cp = &st.checkpoints[st.next_cp];
        if let Some(seq) = ev_seq
            && cp.seq < seq
        {
            break;
        }
        let computed_root = compute_tree_root_from_map(&st.tree);
        if computed_root != cp.tree_root {
            damaged_cps.insert(cp.name.clone());
            errors.push(format!(
                "checkpoint '{}' on branch '{}' tree_root mismatch: expected {}, got {}",
                cp.name, cp.branch_id, cp.tree_root, computed_root
            ));
        }
        for entry in st.tree.values() {
            if matches!(entry.kind, FileKind::File | FileKind::Symlink)
                && (entry.kind == FileKind::Symlink || entry.size <= threshold)
            {
                match entry.content_hash {
                    Some(hash) => {
                        let info = ref_map.entry(hash).or_default();
                        info.references.insert(format!(
                            "checkpoint:{}:{}:{}",
                            cp.branch_id, cp.name, entry.rel_path
                        ));
                        info.checkpoints.insert(cp.name.clone());
                    }
                    None => {
                        damaged_cps.insert(cp.name.clone());
                        errors.push(format!(
                            "checkpoint '{}' on branch '{}' entry '{}' missing content_hash",
                            cp.name, cp.branch_id, entry.rel_path
                        ));
                    }
                }
            }
        }
        st.next_cp += 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn process_event_row_for_refs_and_unwind(
    row: &rusqlite::Row<'_>,
    col_rel: usize,
    seq: Seq,
    op: OpKind,
    collect_refs: bool,
    unwind_state: Option<&mut BranchUnwindState>,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<()> {
    let needs_event_refs = collect_refs && op_has_event_cas_refs(op);
    let do_unwind = unwind_state
        .as_ref()
        .is_some_and(|st| !st.failed && st.next_cp < st.checkpoints.len())
        && op_mutates_tree_on_unwind(op);
    if !needs_event_refs && !do_unwind {
        return Ok(());
    }

    let rel_path = RelPath::parse_or_root(row_str(row, col_rel)?)?;
    let dst_path = if do_unwind && op == OpKind::Rename {
        row_opt_str(row, col_rel + 1)?
            .map(RelPath::parse_or_root)
            .transpose()?
    } else {
        None
    };
    let before_state = if op != OpKind::Restore {
        Some(serde_json::from_str::<FileState>(row_str(
            row,
            col_rel + 2,
        )?)?)
    } else {
        None
    };
    let after_state = if (needs_event_refs && op != OpKind::Restore)
        || (do_unwind
            && matches!(
                op,
                OpKind::Create | OpKind::Write | OpKind::Truncate | OpKind::Rename
            )) {
        Some(serde_json::from_str::<FileState>(row_str(
            row,
            col_rel + 3,
        )?)?)
    } else {
        None
    };
    let meta = if op == OpKind::Restore || (do_unwind && op == OpKind::Rename) {
        Some(serde_json::from_str::<EventMeta>(row_str(
            row,
            col_rel + 4,
        )?)?)
    } else {
        None
    };

    if needs_event_refs {
        if op == OpKind::Restore {
            if let Some(ref m) = meta {
                collect_restore_meta_cas_refs(seq, m, threshold, ref_map);
            }
        } else if let (Some(before), Some(after)) = (before_state.as_ref(), after_state.as_ref()) {
            collect_tracked_event_cas_refs(seq, &rel_path, before, after, threshold, ref_map);
        }
    }

    if do_unwind
        && let Some(st) = unwind_state
        && let Err(err) = unwind_tree_event_fields(
            &mut st.tree,
            &st.branch_id,
            seq,
            op,
            &rel_path,
            dst_path.as_ref(),
            before_state.as_ref(),
            after_state.as_ref(),
            meta.as_ref(),
        )
    {
        st.failed = true;
        for cp in &st.checkpoints[st.next_cp..] {
            damaged_cps.insert(cp.name.clone());
            errors.push(format!(
                "checkpoint '{}' on branch '{}' failed tree reconstruction: {err}",
                cp.name, cp.branch_id
            ));
        }
        st.next_cp = st.checkpoints.len();
    }
    Ok(())
}

fn scan_events_single_pass_with_checkpoints(
    db: &MetaDb,
    threshold: u64,
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<()> {
    let mut stmt = db.conn().prepare(
        "SELECT seq, op, branch_id, rel_path, dst_path, before_state, after_state, meta FROM events ORDER BY seq DESC",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let seq_i64 = row_i64(row, 0)?;
        let seq = u64::try_from(seq_i64)
            .map_err(|_| EpochError::Storage(format!("negative seq in events: {seq_i64}")))?;
        let op = parse_op_kind(row_str(row, 1)?)?;
        let branch_name = row_str(row, 2)?;

        let st_opt = branch_states.get_mut(branch_name);
        if let Some(st) = st_opt {
            if !st.failed && st.next_cp < st.checkpoints.len() {
                emit_ready_checkpoints(st, Some(seq), threshold, ref_map, damaged_cps, errors);
            }
            process_event_row_for_refs_and_unwind(
                row,
                3,
                seq,
                op,
                true,
                Some(st),
                threshold,
                ref_map,
                damaged_cps,
                errors,
            )?;
        } else {
            process_event_row_for_refs_and_unwind(
                row,
                3,
                seq,
                op,
                true,
                None,
                threshold,
                ref_map,
                damaged_cps,
                errors,
            )?;
        }
    }

    for st in branch_states.values_mut() {
        if !st.failed {
            emit_ready_checkpoints(st, None, threshold, ref_map, damaged_cps, errors);
        }
    }
    Ok(())
}

fn unwind_checkpoints_only(
    db: &MetaDb,
    threshold: u64,
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<()> {
    let mut stmt = db.conn().prepare(
        "SELECT seq, op, rel_path, dst_path, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 ORDER BY seq DESC",
    )?;
    for (branch_name, st) in branch_states.iter_mut() {
        if st.failed || st.next_cp >= st.checkpoints.len() {
            continue;
        }
        let min_cp_seq = st.checkpoints.last().map_or(0, |cp| cp.seq);
        let min_cp_seq_i64 = i64::try_from(min_cp_seq).unwrap_or(i64::MAX);
        let mut rows = stmt.query(params![branch_name.as_str(), min_cp_seq_i64])?;
        while let Some(row) = rows.next()? {
            let seq_i64 = row_i64(row, 0)?;
            let seq = u64::try_from(seq_i64)
                .map_err(|_| EpochError::Storage(format!("negative seq in events: {seq_i64}")))?;
            emit_ready_checkpoints(st, Some(seq), threshold, ref_map, damaged_cps, errors);
            if st.failed || st.next_cp >= st.checkpoints.len() {
                break;
            }
            let op = parse_op_kind(row_str(row, 1)?)?;
            process_event_row_for_refs_and_unwind(
                row,
                2,
                seq,
                op,
                false,
                Some(st),
                threshold,
                ref_map,
                damaged_cps,
                errors,
            )?;
            if st.failed {
                break;
            }
        }
        if !st.failed {
            emit_ready_checkpoints(st, None, threshold, ref_map, damaged_cps, errors);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn unwind_tree_event_fields(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    branch_id: &BranchId,
    seq: Seq,
    op: OpKind,
    rel_path: &RelPath,
    dst_path: Option<&RelPath>,
    before_state: Option<&FileState>,
    after_state: Option<&FileState>,
    meta: Option<&EventMeta>,
) -> Result<()> {
    let prev_seq = seq.saturating_sub(1);
    let make_entry = |rp: &RelPath, default_kind: FileKind, state: &FileState| TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rp.clone(),
        kind: state.kind.unwrap_or(default_kind),
        mode: state.mode,
        size: state.size,
        content_hash: state.content_hash,
        updated_seq: prev_seq,
    };
    let make_snap_entry = |rp: &RelPath, snap: &TreeItemSnapshot| TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rp.clone(),
        kind: snap.kind,
        mode: snap.mode,
        size: snap.size,
        content_hash: snap.content_hash,
        updated_seq: prev_seq,
    };

    match op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if matches!(op, OpKind::Create | OpKind::Write | OpKind::Truncate)
                && !after_state.is_some_and(|s| s.exists)
            {
                return Ok(());
            }
            if !rel_path.is_root() {
                if let Some(before) = before_state.filter(|s| s.exists) {
                    let default_kind = match op {
                        OpKind::Mkdir => FileKind::Dir,
                        OpKind::Symlink => FileKind::Symlink,
                        _ => FileKind::File,
                    };
                    map.insert(rel_path.clone(), make_entry(rel_path, default_kind, before));
                } else {
                    map.remove(rel_path);
                }
            }
        }
        OpKind::Unlink | OpKind::Rmdir => {
            if !rel_path.is_root()
                && let Some(before) = before_state.filter(|s| s.exists)
            {
                let default_kind = if op == OpKind::Rmdir {
                    FileKind::Dir
                } else {
                    FileKind::File
                };
                map.insert(rel_path.clone(), make_entry(rel_path, default_kind, before));
            }
        }
        OpKind::Rename => {
            let dst = dst_path.ok_or_else(|| {
                EpochError::InvalidArgument("Rename event missing dst_path".into())
            })?;
            let is_exchange =
                meta.and_then(|m| m.audit_reason.as_deref()) == Some("rename_exchange");
            if is_exchange {
                if rel_path == dst {
                    if let Some(before) = before_state.filter(|s| s.exists)
                        && !rel_path.is_root()
                    {
                        map.insert(
                            rel_path.clone(),
                            make_entry(rel_path, FileKind::File, before),
                        );
                    }
                    return Ok(());
                }
                let src_desc = extract_descendants_from_map(map, rel_path);
                let dst_desc = extract_descendants_from_map(map, dst);
                let src_entry = map.remove(rel_path);
                let dst_entry = map.remove(dst);
                if let Some(mut e) = dst_entry {
                    e.rel_path = rel_path.clone();
                    map.insert(rel_path.clone(), e);
                }
                if let Some(mut e) = src_entry {
                    e.rel_path = dst.clone();
                    map.insert(dst.clone(), e);
                }
                insert_descendants_into_map(map, rel_path, dst_desc)?;
                insert_descendants_into_map(map, dst, src_desc)?;
            } else if rel_path == dst {
                if let Some(before) = before_state.filter(|s| s.exists)
                    && !rel_path.is_root()
                {
                    map.insert(
                        rel_path.clone(),
                        make_entry(rel_path, FileKind::File, before),
                    );
                }
            } else {
                let moved_desc = extract_descendants_from_map(map, dst);
                map.remove(dst);
                let _ = extract_descendants_from_map(map, rel_path);
                map.remove(rel_path);
                insert_descendants_into_map(map, rel_path, moved_desc)?;

                if let Some(after) = after_state.filter(|s| s.exists)
                    && !rel_path.is_root()
                {
                    map.insert(
                        rel_path.clone(),
                        make_entry(rel_path, FileKind::File, after),
                    );
                }
                if let Some(before) = before_state.filter(|s| s.exists)
                    && !dst.is_root()
                {
                    map.insert(dst.clone(), make_entry(dst, FileKind::File, before));
                }
            }
        }
        OpKind::Restore => {
            if let Some(rm) = meta.and_then(|m| m.restore.as_ref()) {
                for delta in &rm.deltas {
                    if delta.rel_path.is_root() {
                        continue;
                    }
                    if let Some(ref before) = delta.before {
                        map.insert(
                            delta.rel_path.clone(),
                            make_snap_entry(&delta.rel_path, before),
                        );
                    } else {
                        map.remove(&delta.rel_path);
                    }
                }
            }
        }
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::GitTransition
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
    Ok(())
}

fn extract_descendants_from_map(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    prefix: &RelPath,
) -> Vec<(String, TreeEntry)> {
    let slash = format!("{}/", prefix.as_str());
    let keys: Vec<RelPath> = map
        .keys()
        .filter(|k| k.as_str().starts_with(&slash))
        .cloned()
        .collect();
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(entry) = map.remove(&key)
            && let Some(suffix) = key.as_str().strip_prefix(&slash)
        {
            out.push((suffix.to_owned(), entry));
        }
    }
    out
}

fn insert_descendants_into_map(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    new_prefix: &RelPath,
    items: Vec<(String, TreeEntry)>,
) -> Result<()> {
    for (suffix, mut entry) in items {
        let new_rel = RelPath::new(&format!("{}/{}", new_prefix.as_str(), suffix))?;
        entry.rel_path = new_rel.clone();
        map.insert(new_rel, entry);
    }
    Ok(())
}

fn collect_conflict_cas_refs(
    db: &MetaDb,
    threshold: u64,
    after_seq_filter: Option<Seq>,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) -> Result<()> {
    for c in db.list_conflicts(None, ConflictStatusFilter::All, None)? {
        if let Some(after_seq) = after_seq_filter
            && c.status != "Open"
            && c.event_seq <= after_seq
        {
            continue;
        }
        if let Some(h) = c.base_hash
            && c.base_size.unwrap_or(0) <= threshold
        {
            ref_map.entry(h).or_default().references.insert(format!(
                "conflict:{}:{}:{}:base",
                c.conflict_id, c.branch_id, c.rel_path
            ));
        }
        if let Some(h) = c.prev_hash
            && c.prev_size.unwrap_or(0) <= threshold
        {
            ref_map.entry(h).or_default().references.insert(format!(
                "conflict:{}:{}:{}:prev",
                c.conflict_id, c.branch_id, c.rel_path
            ));
        }
        if let Some(h) = c.curr_hash
            && c.curr_size.unwrap_or(0) <= threshold
        {
            ref_map.entry(h).or_default().references.insert(format!(
                "conflict:{}:{}:{}:curr",
                c.conflict_id, c.branch_id, c.rel_path
            ));
        }
    }
    Ok(())
}

/// Extracts all CAS [`ContentHash`]es referenced by `ev` within `threshold` (reusable by `fsck` and `gc`).
pub fn collect_event_cas_hashes(ev: &WorkspaceEvent, threshold: u64) -> Vec<ContentHash> {
    let mut map = BTreeMap::new();
    collect_event_cas_refs(ev, threshold, &mut map);
    map.into_keys().collect()
}

fn collect_event_cas_refs(
    ev: &WorkspaceEvent,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Unlink
        | OpKind::Rename
        | OpKind::Symlink
        | OpKind::Chmod => {
            collect_tracked_event_cas_refs(
                ev.seq,
                &ev.rel_path,
                &ev.before_state,
                &ev.after_state,
                threshold,
                ref_map,
            );
        }
        OpKind::Restore => {
            collect_restore_meta_cas_refs(ev.seq, &ev.meta, threshold, ref_map);
        }
        OpKind::BypassWrite
        | OpKind::GitTransition
        | OpKind::Read
        | OpKind::Mkdir
        | OpKind::Rmdir
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
}

fn collect_tracked_event_cas_refs(
    seq: Seq,
    rel_path: &RelPath,
    before_state: &FileState,
    after_state: &FileState,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    if before_state.exists {
        record_file_state_ref(
            before_state,
            threshold,
            || format!("event:{seq}:before:{rel_path}"),
            ref_map,
        );
    }
    if after_state.exists || after_state.content_hash.is_some() {
        record_file_state_ref(
            after_state,
            threshold,
            || format!("event:{seq}:after:{rel_path}"),
            ref_map,
        );
    }
}

fn collect_restore_meta_cas_refs(
    seq: Seq,
    meta: &EventMeta,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    if let Some(ref rm) = meta.restore {
        for delta in &rm.deltas {
            if let Some(ref snap) = delta.before
                && matches!(snap.kind, FileKind::File | FileKind::Symlink)
                && (snap.kind == FileKind::Symlink || snap.size <= threshold)
                && let Some(hash) = snap.content_hash
            {
                ref_map
                    .entry(hash)
                    .or_default()
                    .references
                    .insert(format!("event:{seq}:restore_before:{}", delta.rel_path));
            }
            if let Some(ref snap) = delta.after
                && matches!(snap.kind, FileKind::File | FileKind::Symlink)
                && (snap.kind == FileKind::Symlink || snap.size <= threshold)
                && let Some(hash) = snap.content_hash
            {
                ref_map
                    .entry(hash)
                    .or_default()
                    .references
                    .insert(format!("event:{seq}:restore_after:{}", delta.rel_path));
            }
        }
    }
}

fn record_file_state_ref<F: FnOnce() -> String>(
    state: &FileState,
    threshold: u64,
    label_fn: F,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    if matches!(state.kind, Some(FileKind::File | FileKind::Symlink))
        && (state.kind == Some(FileKind::Symlink) || state.size <= threshold)
        && let Some(hash) = state.content_hash
    {
        ref_map
            .entry(hash)
            .or_default()
            .references
            .insert(label_fn());
    }
}

fn compute_tree_root_from_map(tree: &BTreeMap<RelPath, TreeEntry>) -> ContentHash {
    if tree.is_empty() {
        return ContentHash::of(b"");
    }
    let mut hasher = blake3::Hasher::new();
    let mut mode_buf = String::with_capacity(16);
    for entry in tree.values() {
        let kind_str = match entry.kind {
            FileKind::File => "File",
            FileKind::Dir => "Dir",
            FileKind::Symlink => "Symlink",
        };
        mode_buf.clear();
        let _ = write!(&mut mode_buf, "{:o}", entry.mode);
        hasher.update(entry.rel_path.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(kind_str.as_bytes());
        hasher.update(b"\0");
        hasher.update(mode_buf.as_bytes());
        hasher.update(b"\0");
        if let Some(ref h) = entry.content_hash {
            hasher.update(h.to_hex().as_bytes());
        }
        hasher.update(b"\n");
    }
    ContentHash::from_bytes(*hasher.finalize().as_bytes())
}

fn compute_tree_root_fast(db: &MetaDb, branch_id: &BranchId) -> Result<ContentHash> {
    let mut stmt = db.conn().prepare_cached(
        "SELECT rel_path, kind, mode, blake3 FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
    )?;
    let mut rows = stmt.query(params![branch_id.as_str()])?;
    let mut hasher = blake3::Hasher::new();
    let mut count = 0usize;
    let mut mode_buf = String::with_capacity(16);
    while let Some(row) = rows.next()? {
        let rel_path = row_str(row, 0)?;
        let kind_str = row_str(row, 1)?;
        let mode_i64 = row_i64(row, 2)?;
        let mode = u32::try_from(mode_i64).map_err(|_| {
            EpochError::Storage(format!("invalid mode in tree_entries: {mode_i64}"))
        })?;
        let blake3_or_empty = row_opt_str(row, 3)?.unwrap_or("");
        mode_buf.clear();
        let _ = write!(&mut mode_buf, "{mode:o}");
        hasher.update(rel_path.as_bytes());
        hasher.update(b"\0");
        hasher.update(kind_str.as_bytes());
        hasher.update(b"\0");
        hasher.update(mode_buf.as_bytes());
        hasher.update(b"\0");
        hasher.update(blake3_or_empty.as_bytes());
        hasher.update(b"\n");
        count += 1;
    }
    if count == 0 {
        return Ok(ContentHash::of(b""));
    }
    Ok(ContentHash::from_bytes(*hasher.finalize().as_bytes()))
}

fn count_cas_objects_on_disk(cas_dir: &Path) -> Result<usize> {
    if !fsutil::is_real_dir(cas_dir)? {
        return Ok(0);
    }
    let mut count = 0usize;
    for shard_entry in fs::read_dir(cas_dir)? {
        let shard_entry = shard_entry?;
        let shard_name = shard_entry.file_name();
        let Some(shard_str) = shard_name.to_str() else {
            continue;
        };
        if shard_str == "tmp"
            || shard_str.len() != 2
            || !shard_str.bytes().all(|b| b.is_ascii_hexdigit())
        {
            continue;
        }
        let shard_path = shard_entry.path();
        if !fsutil::is_real_dir(&shard_path)? {
            continue;
        }
        for obj_entry in fs::read_dir(&shard_path)? {
            let obj_entry = obj_entry?;
            let obj_path = obj_entry.path();
            let meta = fs::symlink_metadata(&obj_path)?;
            if !meta.file_type().is_symlink() && meta.is_file() {
                count += 1;
            }
        }
    }
    Ok(count)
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

struct LowerSyncPlan {
    checked_paths: usize,
    drifted_paths: usize,
    actions: Vec<(RelPath, DriftAction)>,
    skip_paths: HashSet<RelPath>,
    dangling_errors: Vec<String>,
}

type LowerSyncPhaseOutput = (
    LowerSyncReport,
    bool,
    Option<(CommitReceipt, WalWatermarkCursor)>,
);

#[allow(clippy::too_many_arguments)]
fn run_lower_sync_phase(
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

fn plan_lower_sync(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
) -> Result<LowerSyncPlan> {
    plan_lower_sync_with_watermark(work_dir, cas, router, target_entries, None)
}

fn plan_lower_sync_with_watermark(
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

fn quarantine_lower_entry(
    work_dir: &Path,
    rel_path: &RelPath,
    reason: &str,
    lost_found: &mut LostFoundRecorder,
) -> Result<()> {
    let abs = work_dir.join(rel_path.as_str());
    let meta = fs::symlink_metadata(&abs)?;
    if meta.file_type().is_symlink() {
        let target = fs::read_link(&abs)?;
        let bytes = os_str_bytes(target.as_os_str());
        lost_found.quarantine_bytes_to(
            "lower",
            rel_path.as_str(),
            bytes,
            "lower_dirty",
            rel_path.as_str(),
            reason,
        )
    } else if meta.is_file() {
        lost_found.quarantine_copy_file(
            &abs,
            "lower",
            rel_path.as_str(),
            "lower_dirty",
            rel_path.as_str(),
            reason,
        )
    } else {
        Ok(())
    }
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

struct LostFoundRecorder {
    base_dir: PathBuf,
    recovery_id: String,
    branch: String,
    tx_id: Option<TxId>,
    created: bool,
    items: Vec<LostFoundItem>,
}

impl LostFoundRecorder {
    fn new(state_dir: &Path, recovery_id: &str, branch_id: &BranchId, tx_id: Option<TxId>) -> Self {
        Self {
            base_dir: state_dir.join("lost+found").join(recovery_id),
            recovery_id: recovery_id.to_string(),
            branch: branch_id.as_str().to_string(),
            tx_id,
            created: false,
            items: Vec::new(),
        }
    }

    fn recovery_id(&self) -> &str {
        &self.recovery_id
    }

    fn dir_path_string(&self) -> Option<String> {
        self.created.then(|| self.base_dir.display().to_string())
    }

    fn ensure_root(&mut self) -> Result<()> {
        if !self.created {
            if let Some(parent) = self.base_dir.parent() {
                fsutil::ensure_private_dir(parent, DIR_MODE)?;
            }
            fsutil::ensure_private_dir(&self.base_dir, DIR_MODE)?;
            self.created = true;
        }
        Ok(())
    }

    fn ensure_dest_parent(&mut self, subdir: &str, rel_path: &str) -> Result<PathBuf> {
        self.ensure_root()?;
        let sub_root = self.base_dir.join(subdir);
        fsutil::ensure_private_dir(&sub_root, DIR_MODE)?;
        let dst = sub_root.join(rel_path);
        if let Some(parent) = dst.parent() {
            ensure_private_dir_tree(&sub_root, parent)?;
        }
        Ok(dst)
    }

    fn quarantine_copy_file(
        &mut self,
        src: &Path,
        subdir: &str,
        rel_path: &str,
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        let dst = self.ensure_dest_parent(subdir, rel_path)?;
        let (size, blake3) = copy_private_file(src, &dst)?;
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size,
            blake3,
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        Ok(())
    }

    fn quarantine_move_file(
        &mut self,
        src: &Path,
        subdir: &str,
        rel_path: &str,
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        let dst = self.ensure_dest_parent(subdir, rel_path)?;
        let (hash, size) = fsutil::hash_path_blake3(src)?;
        match fs::rename(src, &dst) {
            Ok(()) => {
                fsutil::set_path_mode(&dst, FILE_MODE)?;
                if let Some(parent) = dst.parent() {
                    let _ = fsutil::fsync_dir(parent);
                }
            }
            Err(_) => {
                copy_private_file(src, &dst)?;
                fsutil::remove_if_exists(src)?;
            }
        }
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size,
            blake3: hash,
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        Ok(())
    }

    fn quarantine_bytes_to(
        &mut self,
        subdir: &str,
        rel_path: &str,
        bytes: &[u8],
        kind: &str,
        original_path: &str,
        reason: &str,
    ) -> Result<()> {
        let dst = self.ensure_dest_parent(subdir, rel_path)?;
        fsutil::write_private_file_atomic(&dst, bytes, FILE_MODE)?;
        self.items.push(LostFoundItem {
            kind: kind.to_string(),
            original_path: original_path.to_string(),
            branch: self.branch.clone(),
            size: bytes.len() as u64,
            blake3: ContentHash::of(bytes),
            reason: reason.to_string(),
            tx_id: self.tx_id,
        });
        Ok(())
    }

    fn write_manifest(&mut self) -> Result<()> {
        if self.items.is_empty() {
            return Ok(());
        }
        self.ensure_root()?;
        let manifest = LostFoundManifest {
            recovery_id: self.recovery_id.clone(),
            branch: self.branch.clone(),
            created_ns: fsutil::now_unix_ns(),
            items: self.items.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let manifest_path = self.base_dir.join("manifest.json");
        fsutil::write_private_file_atomic(&manifest_path, &bytes, FILE_MODE)
    }
}

fn recovery_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("recovery")
}

fn mounted_marker_path(state_dir: &Path, branch_id: &BranchId) -> PathBuf {
    recovery_dir(state_dir).join(format!("{}.mounted", branch_id.as_str()))
}

fn needs_sync_marker_path(state_dir: &Path, branch_id: &BranchId) -> PathBuf {
    recovery_dir(state_dir).join(format!("{}.needs_sync", branch_id.as_str()))
}

fn clean_unmount_marker_path(state_dir: &Path, branch_id: &BranchId) -> PathBuf {
    recovery_dir(state_dir).join(format!("{}.clean_unmount.json", branch_id.as_str()))
}

fn read_clean_unmount_seal(
    state_dir: &Path,
    branch_id: &BranchId,
) -> Result<Option<CleanUnmountSeal>> {
    let path = clean_unmount_marker_path(state_dir, branch_id);
    if !regular_marker_exists(&path)? {
        return Ok(None);
    }
    let Ok(bytes) = fs::read(&path) else {
        return Ok(None);
    };
    let Ok(seal) = serde_json::from_slice::<CleanUnmountSeal>(&bytes) else {
        return Ok(None);
    };
    if seal.version != CLEAN_UNMOUNT_VERSION || seal.branch != branch_id.as_str() {
        return Ok(None);
    }
    Ok(Some(seal))
}

fn metadata_dir_fingerprint(name: String, meta: &fs::Metadata) -> DirFingerprint {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        DirFingerprint {
            name,
            dev: meta.dev(),
            ino: meta.ino(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
        }
    }
    #[cfg(not(unix))]
    {
        let (mtime_sec, mtime_nsec) = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or((0, 0), |d| {
                (
                    i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
                    i64::from(d.subsec_nanos()),
                )
            });
        DirFingerprint {
            name,
            dev: 0,
            ino: 0,
            mtime_sec,
            mtime_nsec,
        }
    }
}

fn capture_work_dir_fingerprint(
    work_dir: &Path,
) -> Result<(DirFingerprint, Vec<DirFingerprint>, bool)> {
    let root_meta = fs::symlink_metadata(work_dir)?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "work_dir must be a regular non-symlink directory: {}",
            work_dir.display()
        )));
    }
    let root_fp = metadata_dir_fingerprint(String::new(), &root_meta);
    let mut top_dirs = Vec::new();
    let mut has_top_promote = false;
    for entry in fs::read_dir(work_dir)? {
        let entry = entry?;
        let os_name = entry.file_name();
        let Some(name) = os_name.to_str() else {
            has_top_promote = true;
            continue;
        };
        if name == ".git" {
            continue;
        }
        if is_internal_promote_name(name) {
            has_top_promote = true;
            continue;
        }
        let ft = entry.file_type()?;
        if ft.is_dir() {
            let meta = fs::symlink_metadata(entry.path())?;
            if !meta.file_type().is_symlink() && meta.is_dir() {
                top_dirs.push(metadata_dir_fingerprint(name.to_string(), &meta));
            }
        }
    }
    top_dirs.sort_by(|a, b| a.name.cmp(&b.name));
    Ok((root_fp, top_dirs, has_top_promote))
}

fn dir_has_matching_file<F: Fn(&str) -> bool>(dir: &Path, match_name: F) -> Result<bool> {
    if !fsutil::is_real_dir(dir)? {
        return Ok(false);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !match_name(name_str) {
            continue;
        }
        let meta = fs::symlink_metadata(entry.path())?;
        if !meta.file_type().is_symlink() && meta.is_file() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn has_state_temp_residue(state_dir: &Path, branch_id: &BranchId) -> Result<bool> {
    if dir_has_matching_file(&state_dir.join("cas").join("tmp"), |n| n.ends_with(".part"))? {
        return Ok(true);
    }
    if dir_has_matching_file(&state_dir.join("staging").join(branch_id.as_str()), |n| {
        n.ends_with(".stage")
    })? {
        return Ok(true);
    }
    if branch_id.as_str() == "main"
        && dir_has_matching_file(&state_dir.join("staging"), |n| n.ends_with(".stage"))?
    {
        return Ok(true);
    }
    if dir_has_matching_file(
        &state_dir
            .join("staging")
            .join("deferred")
            .join(branch_id.as_str()),
        |n| n.ends_with(".pending"),
    )? {
        return Ok(true);
    }
    let forks_dir = state_dir.join("forks");
    if fsutil::is_real_dir(&forks_dir)? {
        for entry in fs::read_dir(&forks_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|n| n.starts_with(FORK_TMP_PREFIX))
            {
                let meta = fs::symlink_metadata(entry.path())?;
                if !meta.file_type().is_symlink() {
                    return Ok(true);
                }
            }
        }
    }
    if dir_has_matching_file(state_dir, |n| n.starts_with(WORKSPACE_TMP_PREFIX))? {
        return Ok(true);
    }
    if dir_has_matching_file(&state_dir.join("sessions"), |n| {
        n.contains(SESSION_TMP_MARKER)
    })? {
        return Ok(true);
    }
    Ok(false)
}

fn touch_needs_sync(state_dir: &Path, branch_id: &BranchId) -> Result<()> {
    validate_ws_id(branch_id.as_str())?;
    let dir = recovery_dir(state_dir);
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    let path = needs_sync_marker_path(state_dir, branch_id);
    fsutil::write_private_file_atomic(&path, b"1\n", FILE_MODE)
}

fn regular_marker_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => Err(EpochError::Storage(format!(
            "recovery marker path must be a regular non-symlink file: {}",
            path.display()
        ))),
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(EpochError::Io(e)),
    }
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

fn ensure_private_dir_tree(root: &Path, target: &Path) -> Result<()> {
    let rel = target
        .strip_prefix(root)
        .map_err(|_| EpochError::Storage("lost+found path escaped root".into()))?;
    let mut cur = root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        fsutil::ensure_private_dir(&cur, DIR_MODE)?;
    }
    Ok(())
}

fn copy_private_file(src: &Path, dst: &Path) -> Result<(u64, ContentHash)> {
    let mut ropts = OpenOptions::new();
    ropts.read(true);
    fsutil::open_nofollow(&mut ropts);
    let mut in_file = ropts.open(src)?;

    let mut wopts = OpenOptions::new();
    wopts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        wopts.mode(FILE_MODE);
    }
    fsutil::open_nofollow(&mut wopts);
    let mut out_file = wopts.open(dst)?;

    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; STREAM_BUF_SIZE];
    let mut total = 0u64;
    loop {
        let n = in_file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        out_file.write_all(&buf[..n])?;
        total += n as u64;
    }
    fsutil::set_file_mode(&out_file, FILE_MODE)?;
    out_file.sync_all()?;
    if let Some(parent) = dst.parent() {
        let _ = fsutil::fsync_dir(parent);
    }
    Ok((
        total,
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
    ))
}

fn remove_dir_tree_best_effort(dir: &Path) -> Result<()> {
    let _ = fsutil::make_dir_writable_recursive(dir);
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn parse_leading_pid(s: &str, sep: char) -> Option<u32> {
    let head = s.split(sep).next()?;
    let pid = head.parse::<u32>().ok()?;
    (pid > 0).then_some(pid)
}

fn is_pid_live(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let Ok(raw_pid) = i32::try_from(pid) else {
            return false;
        };
        if raw_pid <= 0 {
            return false;
        }
        let rc = unsafe { libc::kill(raw_pid as libc::pid_t, 0) };
        if rc == 0 {
            return true;
        }
        matches!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM))
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

fn os_str_bytes(s: &std::ffi::OsStr) -> &[u8] {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        s.as_bytes()
    }
    #[cfg(not(unix))]
    {
        s.to_str().unwrap_or("").as_bytes()
    }
}
