//! Mount-time recovery, the clean-unmount seal, and the mounted marker.

use std::fmt::Write as _;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::time::Instant;

use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::cas::CasStore;
use crate::coalesce::PathRouter;
use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, Result, Seq};
use crate::runtime::validate_ws_id;
use crate::staging::is_internal_promote_name;
use crate::wal_meta::frame::{
    ScanReport, TailState, WalWatermarkCursor, scan, scan_from_watermark,
};
use crate::wal_meta::journal::{Journal, JournalOpenReport, acquire_commit_lock};
use crate::wal_meta::sqlite::MetaDb;

use super::cas_refs::verify_cas_references_incremental;
use super::fsck::{FsckMode, FsckReport, RecoveryOptions, recover_branch};
use super::lower_sync::LowerSyncReport;
use super::temp_clean::{TempCleanReport, has_state_temp_residue};
use super::wal_phase::{
    WalCheckReport, count_unreplayed_committed, persist_fsck_watermark_locked, read_fsck_watermark,
};
use super::{
    DIR_MODE, FILE_MODE, clean_unmount_marker_path, mounted_marker_path, needs_sync_marker_path,
    recovery_dir, regular_marker_exists, row_i64, row_opt_str, row_str,
};

const CLEAN_UNMOUNT_VERSION: u32 = 1;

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
