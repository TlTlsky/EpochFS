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

mod cas_refs;
mod fsck;
mod lower_sync;
mod mount;
mod quarantine;
mod temp_clean;
mod unwind;
mod wal_phase;

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use rusqlite::types::ValueRef;

use crate::model::{BranchId, EpochError, Result};

pub(super) use cas_refs::missing_cas_objects;
pub use cas_refs::{
    CasRefInfo, CollectedCasRefs, collect_cas_references, collect_event_cas_hashes,
};
pub use fsck::{
    CasVerifyReport, DanglingRef, FsckMode, FsckReport, RecoveryOptions, check_offline_read_only,
    check_offline_read_only_with_options, recover_branch, verify_online,
};
pub use lower_sync::LowerSyncReport;
#[cfg(all(test, unix))]
pub(crate) use lower_sync::crash_recovery_at;
pub(super) use mount::{SealEvidence, clean_unmount_seal_evidence};
pub use mount::{
    clean_unmount_wal_cursor_hint, clear_mounted, mark_mounted, open_and_recover_branch_for_mount,
    record_clean_unmount, recover_branch_for_mount,
};
pub use quarantine::{LostFoundItem, LostFoundManifest};
pub use temp_clean::TempCleanReport;
pub use wal_phase::{
    FSCK_WATERMARK_FILE, FsckBranchWatermark, FsckWatermarkFile, WalCheckReport,
    read_fsck_watermark,
};
pub(crate) use wal_phase::{
    clear_needs_sync, needs_sync_is_set, sync_unless_mounted, touch_needs_sync,
};

const DIR_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;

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
