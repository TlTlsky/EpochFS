//! Runtime failpoint injection for crash-recovery testing.
//!
//! Configured once per process via `EPOCHFS_FAILPOINT`, a comma-separated list of
//! `name[@N]` entries where `N` (1-based, default `1`) specifies which hit triggers
//! immediate process termination (`SIGKILL`, with `std::process::abort()` fallback).
//!
//! Supported failpoint names and aliases:
//! - [`CAS_TMP_PARTIAL`] (`"cas_tmp_partial"`, alias `"FI-1"`)
//! - [`BEFORE_WAL_COMMIT`] (`"before_wal_commit"`, alias `"FI-2"`)
//! - [`CHECKPOINT_MID_WRITE`] (`"checkpoint_mid_write"`, alias `"FI-3"`)
//! - [`RESTORE_MID_APPLY`] (`"restore_mid_apply"`, alias `"FI-4"`)
//! - [`AFTER_WAL_COMMIT_BEFORE_SQLITE`] (`"after_wal_commit_before_sqlite"`)
//! - [`CHUNK_TMP_PARTIAL`], [`CHUNK_LINKED`], [`CHUNK_BEFORE_MANIFEST`], [`CHUNK_MANIFEST_PARTIAL`],
//!   [`CHUNK_AFTER_MANIFEST`]: storing a large file, in this order

use std::io::Write;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// FI-1: inside `CasStore::finalize_tmp_file` before `sync_all` and `hard_link`.
pub const CAS_TMP_PARTIAL: &str = "cas_tmp_partial";
/// FI-2: inside `Journal::write_wal_frames` after `Prepare`/`Payload` frames and before `Commit`.
pub const BEFORE_WAL_COMMIT: &str = "before_wal_commit";
/// FI-3: same WAL point as FI-2, only when the transaction batch contains `OpKind::Checkpoint`.
pub const CHECKPOINT_MID_WRITE: &str = "checkpoint_mid_write";
/// FI-4: inside `materialize_tree` after roughly half of planned entries are applied.
pub const RESTORE_MID_APPLY: &str = "restore_mid_apply";
/// Extra failpoint: after WAL `Commit` + `fsync`, before SQLite `meta.db` materialization.
pub const AFTER_WAL_COMMIT_BEFORE_SQLITE: &str = "after_wal_commit_before_sqlite";
/// Merge: the new contents are stored, the target is untouched.
pub const MERGE_AFTER_STORE: &str = "merge_after_store";
/// Merge: the private copy for the test is complete, the command has not started.
pub const MERGE_BEFORE_TEST: &str = "merge_before_test";
/// Merge: `.needs_sync` is durable, nothing is in the WAL yet.
pub const MERGE_AFTER_MARKER: &str = "merge_after_marker";
/// Merge: `Prepare` is durable, the work directory is untouched.
pub const MERGE_AFTER_PREPARE: &str = "merge_after_prepare";
/// Merge: hit after every path that was changed in the work directory.
pub const MERGE_APPLY_STEP: &str = "merge_apply_step";
/// Merge: the work directory is complete, `Commit` is not written.
pub const MERGE_AFTER_APPLY: &str = "merge_after_apply";
/// Merge: committed and in SQLite, the kept originals are still there.
pub const MERGE_BEFORE_CLEANUP: &str = "merge_before_cleanup";
/// Merge: the kept originals are gone, `.needs_sync` is still there.
pub const MERGE_BEFORE_UNMARK: &str = "merge_before_unmark";

/// Not a crash: v3 log segments end after 4 KiB, and 64 KiB of them are enough for a snapshot.
pub const SEGMENT_SMALL: &str = "segment_small";
/// v3 segment: header written to a temporary file.
pub const SEGMENT_TMP_WRITTEN: &str = "segment_tmp_written";
/// v3 segment: renamed into place, directory not synced.
pub const SEGMENT_RENAMED: &str = "segment_renamed";
/// v3 segment: `Seal` frame written, not synced.
pub const SEGMENT_SEAL_WRITTEN: &str = "segment_seal_written";
/// v3 segment: sealed durably, no successor yet.
pub const SEGMENT_SEALED: &str = "segment_sealed";

/// v3 snapshot: log cut and rotated, nothing written.
pub const SNAPSHOT_CUT: &str = "snapshot_cut";
/// v3 snapshot: `meta.db` copied to a temporary file.
pub const SNAPSHOT_COPIED: &str = "snapshot_copied";
/// v3 snapshot: compressed file written, not renamed.
pub const SNAPSHOT_FILE_WRITTEN: &str = "snapshot_file_written";
/// v3 snapshot: file in place, not referenced.
pub const SNAPSHOT_FILE_READY: &str = "snapshot_file_ready";
/// v3 snapshot: `meta.db` made durable.
pub const SNAPSHOT_BARRIER: &str = "snapshot_barrier";
/// v3 snapshot: `MANIFEST` replaced, old files still there.
pub const SNAPSHOT_COMMITTED: &str = "snapshot_committed";
/// v3 snapshot: first obsolete file deleted.
pub const SNAPSHOT_MID_DELETE: &str = "snapshot_mid_delete";
/// v3 `meta.db` rebuild: new file complete, old one in place.
pub const REBUILD_DB_READY: &str = "rebuild_db_ready";
/// v3 `meta.db` rebuild: old file moved away.
pub const REBUILD_DB_MOVED: &str = "rebuild_db_moved";
/// v3 `meta.db` rebuild: new file renamed into place.
pub const REBUILD_DB_INSTALLED: &str = "rebuild_db_installed";
/// v3 migration: v2 files copied.
pub const MIGRATE_BACKED_UP: &str = "migrate_backed_up";
/// v3 migration: v3 log complete, still format 2.
pub const MIGRATE_LOG_READY: &str = "migrate_log_ready";
/// v3 migration: `schema_version` is 3, old log untouched.
pub const MIGRATE_COMMITTED: &str = "migrate_committed";
/// v3 migration: marker appended to the old log.
pub const MIGRATE_LOG_MARKED: &str = "migrate_log_marked";
/// v3 migration: about to swap the old log for the placeholder directory.
pub const MIGRATE_LOG_RETIRED: &str = "migrate_log_retired";
/// v3 migration: placeholder directory in place.
pub const MIGRATE_PLACEHOLDER: &str = "migrate_placeholder";
/// v3 conversion to v2: v3 writes disabled.
pub const TO_V2_STARTED: &str = "to_v2_started";
/// v3 conversion to v2: new log written.
pub const TO_V2_LOG_READY: &str = "to_v2_log_ready";
/// v3 conversion to v2: new log in place, still format 3.
pub const TO_V2_LOG_INSTALLED: &str = "to_v2_log_installed";
/// v3 conversion to v2: `schema_version` is 2, `wal/v3` still there.
pub const TO_V2_COMMITTED: &str = "to_v2_committed";
/// v3 return to backup: recorded in the manifest.
pub const RESTORE_BACKUP_STARTED: &str = "restore_backup_started";
/// v3 return to backup: v3 `meta.db` moved away.
pub const RESTORE_BACKUP_DB_MOVED: &str = "restore_backup_db_moved";
/// v3 return to backup: v2 `meta.db` in place.
pub const RESTORE_BACKUP_DB_READY: &str = "restore_backup_db_ready";
/// v3 return to backup: v2 log in place.
pub const RESTORE_BACKUP_COMMITTED: &str = "restore_backup_committed";
/// v3 dropping the backup: no longer in the manifest.
pub const BACKUP_FORGOTTEN: &str = "backup_forgotten";
/// A chunk of a large file is written, but neither synced nor named.
pub const CHUNK_TMP_PARTIAL: &str = "chunk_tmp_partial";
/// A chunk has its name, but the shard directory is not synced yet.
pub const CHUNK_LINKED: &str = "chunk_linked";
/// All chunks are durable, there is no manifest yet.
pub const CHUNK_BEFORE_MANIFEST: &str = "chunk_before_manifest";
/// The manifest is written, but neither synced nor named.
pub const CHUNK_MANIFEST_PARTIAL: &str = "chunk_manifest_partial";
/// The manifest is durable, the WAL event is not written yet.
pub const CHUNK_AFTER_MANIFEST: &str = "chunk_after_manifest";
/// `gc`: tombstones written, nothing deleted.
pub const GC_TOMBSTONED: &str = "gc_tombstoned";
/// `gc`: chunk manifests deleted, objects still there.
pub const GC_MID_DELETE: &str = "gc_mid_delete";
/// v3 `purge`: recorded as pending.
pub const PURGE_RECORDED: &str = "purge_recorded";
/// v3 `purge`: event and tombstones written, no snapshot.
pub const PURGE_TOMBSTONED: &str = "purge_tombstoned";
/// v3 `purge`: snapshot taken, nothing wiped.
pub const PURGE_BEFORE_WIPE: &str = "purge_before_wipe";
/// v3 `purge`: everything wiped, still recorded as pending.
pub const PURGE_WIPED: &str = "purge_wiped";

/// Every failpoint, with its aliases. New ones are named `<module>_<step>` and only need a line here.
const FAILPOINTS: &[(&str, &[&str])] = &[
    (CAS_TMP_PARTIAL, &["FI-1", "fi-1"]),
    (BEFORE_WAL_COMMIT, &["FI-2", "fi-2"]),
    (CHECKPOINT_MID_WRITE, &["FI-3", "fi-3"]),
    (RESTORE_MID_APPLY, &["FI-4", "fi-4"]),
    (AFTER_WAL_COMMIT_BEFORE_SQLITE, &[]),
    (SEGMENT_SMALL, &[]),
    (SEGMENT_TMP_WRITTEN, &[]),
    (SEGMENT_RENAMED, &[]),
    (SEGMENT_SEAL_WRITTEN, &[]),
    (SEGMENT_SEALED, &[]),
    (SNAPSHOT_CUT, &[]),
    (SNAPSHOT_COPIED, &[]),
    (SNAPSHOT_FILE_WRITTEN, &[]),
    (SNAPSHOT_FILE_READY, &[]),
    (SNAPSHOT_BARRIER, &[]),
    (SNAPSHOT_COMMITTED, &[]),
    (SNAPSHOT_MID_DELETE, &[]),
    (REBUILD_DB_READY, &[]),
    (REBUILD_DB_MOVED, &[]),
    (REBUILD_DB_INSTALLED, &[]),
    (MIGRATE_BACKED_UP, &[]),
    (MIGRATE_LOG_READY, &[]),
    (MIGRATE_COMMITTED, &[]),
    (MIGRATE_LOG_MARKED, &[]),
    (MIGRATE_LOG_RETIRED, &[]),
    (MIGRATE_PLACEHOLDER, &[]),
    (TO_V2_STARTED, &[]),
    (TO_V2_LOG_READY, &[]),
    (TO_V2_LOG_INSTALLED, &[]),
    (TO_V2_COMMITTED, &[]),
    (RESTORE_BACKUP_STARTED, &[]),
    (RESTORE_BACKUP_DB_MOVED, &[]),
    (RESTORE_BACKUP_DB_READY, &[]),
    (RESTORE_BACKUP_COMMITTED, &[]),
    (BACKUP_FORGOTTEN, &[]),
    (GC_TOMBSTONED, &[]),
    (GC_MID_DELETE, &[]),
    (PURGE_RECORDED, &[]),
    (PURGE_TOMBSTONED, &[]),
    (PURGE_BEFORE_WIPE, &[]),
    (PURGE_WIPED, &[]),
    (CHUNK_TMP_PARTIAL, &[]),
    (CHUNK_LINKED, &[]),
    (CHUNK_BEFORE_MANIFEST, &[]),
    (CHUNK_MANIFEST_PARTIAL, &[]),
    (CHUNK_AFTER_MANIFEST, &[]),
    (MERGE_AFTER_STORE, &[]),
    (MERGE_BEFORE_TEST, &[]),
    (MERGE_AFTER_MARKER, &[]),
    (MERGE_AFTER_PREPARE, &[]),
    (MERGE_APPLY_STEP, &[]),
    (MERGE_AFTER_APPLY, &[]),
    (MERGE_BEFORE_CLEANUP, &[]),
    (MERGE_BEFORE_UNMARK, &[]),
];
const SLOT_COUNT: usize = FAILPOINTS.len();

#[derive(Debug)]
struct FailpointSlot {
    target_hit: AtomicU64,
    hits: AtomicU64,
}

impl FailpointSlot {
    const fn disabled() -> Self {
        Self {
            target_hit: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }
    }
}

#[derive(Debug)]
struct FailpointConfig {
    slots: [FailpointSlot; SLOT_COUNT],
}

impl FailpointConfig {
    fn empty() -> Self {
        Self {
            slots: [const { FailpointSlot::disabled() }; SLOT_COUNT],
        }
    }
}

static CONFIG: OnceLock<Option<FailpointConfig>> = OnceLock::new();

fn slot_index(name: &str) -> Option<(usize, &'static str)> {
    FAILPOINTS
        .iter()
        .position(|(canonical, aliases)| *canonical == name || aliases.contains(&name))
        .map(|i| (i, FAILPOINTS[i].0))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedConfig {
    targets: [u64; SLOT_COUNT],
    unknown: Vec<String>,
}

fn parse_spec(raw: &str) -> ParsedConfig {
    let mut targets = [0u64; SLOT_COUNT];
    let mut unknown = Vec::new();
    for item in raw.split(',') {
        let token = item.trim();
        if token.is_empty() {
            continue;
        }
        let (name_raw, nth) = match token.split_once('@') {
            Some((name_part, count_part)) => {
                let name_trimmed = name_part.trim();
                let Ok(n) = count_part.trim().parse::<u64>() else {
                    unknown.push(token.to_string());
                    continue;
                };
                if n == 0 {
                    unknown.push(token.to_string());
                    continue;
                }
                (name_trimmed, n)
            }
            None => (token, 1u64),
        };
        if let Some((idx, _)) = slot_index(name_raw) {
            targets[idx] = nth;
        } else {
            unknown.push(token.to_string());
        }
    }
    ParsedConfig { targets, unknown }
}

fn active_config() -> Option<&'static FailpointConfig> {
    CONFIG
        .get_or_init(|| {
            let raw = std::env::var("EPOCHFS_FAILPOINT").ok()?;
            if raw.trim().is_empty() {
                return None;
            }
            let parsed = parse_spec(&raw);
            for bad in &parsed.unknown {
                eprintln!("epochfs: warning: ignoring unknown failpoint spec '{bad}'");
            }
            if parsed.targets.iter().all(|&n| n == 0) {
                return None;
            }
            let cfg = FailpointConfig::empty();
            for (idx, &target) in parsed.targets.iter().enumerate() {
                cfg.slots[idx].target_hit.store(target, Ordering::Relaxed);
            }
            Some(cfg)
        })
        .as_ref()
}

/// Returns `true` if failpoint `name` is configured and has not yet passed its trigger count.
#[must_use]
pub fn armed(name: &str) -> bool {
    let Some(cfg) = active_config() else {
        return false;
    };
    let Some((idx, _)) = slot_index(name) else {
        return false;
    };
    let slot = &cfg.slots[idx];
    let target = slot.target_hit.load(Ordering::Relaxed);
    if target == 0 {
        return false;
    }
    slot.hits.load(Ordering::Acquire) < target
}

/// Records a failpoint hit for `name` and terminates the process with `SIGKILL` if its hit count matches.
pub fn hit(name: &str) {
    let Some(cfg) = active_config() else {
        return;
    };
    let Some((idx, canonical)) = slot_index(name) else {
        return;
    };
    let slot = &cfg.slots[idx];
    let target = slot.target_hit.load(Ordering::Relaxed);
    if target == 0 {
        return;
    }
    let count = slot.hits.fetch_add(1, Ordering::AcqRel) + 1;
    if count == target {
        trigger_crash(canonical);
    }
}

#[cold]
fn trigger_crash(canonical: &str) -> ! {
    eprintln!(
        "epochfs: FAILPOINT {canonical} triggered pid={}",
        std::process::id()
    );
    let _ = std::io::stderr().flush();
    #[cfg(unix)]
    unsafe {
        libc::kill(libc::getpid(), libc::SIGKILL);
    }
    std::process::abort();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_spec_supports_aliases_counts_and_unknown_warnings() {
        let parsed = parse_spec("FI-1, before_wal_commit@3 , fi-3@2, FI-4, unknown_fp, bad@0");
        assert_eq!(parsed.targets[0], 1);
        assert_eq!(parsed.targets[1], 3);
        assert_eq!(parsed.targets[2], 2);
        assert_eq!(parsed.targets[3], 1);
        assert_eq!(parsed.targets[4], 0);
        assert_eq!(parsed.unknown, vec!["unknown_fp", "bad@0"]);
    }

    #[test]
    fn parse_spec_handles_empty_and_extra_failpoint() {
        let empty = parse_spec(" , , ");
        assert_eq!(empty.targets, [0; SLOT_COUNT]);
        assert!(empty.unknown.is_empty());

        let extra = parse_spec("after_wal_commit_before_sqlite@4");
        assert_eq!(extra.targets[4], 4);
        assert!(extra.unknown.is_empty());
    }

    #[test]
    fn armed_and_hit_are_noops_when_unset() {
        assert!(!armed(CAS_TMP_PARTIAL));
        assert!(!armed(BEFORE_WAL_COMMIT));
        assert!(!armed(CHECKPOINT_MID_WRITE));
        assert!(!armed(RESTORE_MID_APPLY));
        assert!(!armed(AFTER_WAL_COMMIT_BEFORE_SQLITE));
        assert!(!armed("nonexistent"));
        hit(CAS_TMP_PARTIAL);
        hit("nonexistent");
    }
}
