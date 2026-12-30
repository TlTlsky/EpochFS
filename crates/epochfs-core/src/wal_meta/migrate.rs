//! Changing a workspace between formats 2 and 3, on explicit request only.
//!
//! See `docs/format-v3.md` sections 10 and 11. None of this reads or writes the user's files. Each
//! change has one commit point; [`settle`] finishes or undoes what a crash left behind, and runs
//! whenever the log is opened for writing.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::cas::{CasConfig, CasStore};
use crate::failpoint;
use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, Result, Seq};
use crate::security_gc::purge::has_pending_purge;

use super::frame::{FrameCodec, SegmentId, TailState, WalWriter, encode_event, scan};
use super::frame::{MAX_PAYLOAD_LEN, decode_event};
use super::journal::{CommitLockGuard, acquire_commit_lock, acquire_state_lock};
use super::recovery::{collect_cas_references, missing_cas_objects};
use super::repair::{
    Salvage, WalDamage, detect_wal_damage, find_gaps, salvage_frames, stale_marker_paths,
    write_rebuilt_log,
};
use super::segment::{
    FileDigest, LogLayout, LogScan, Manifest, ManifestState, SegmentHeader, V2Backup, scan_log,
    v2_log_path, v3_dir,
};
use super::snapshot::{
    SnapshotLock, active_manifest, clean_unreferenced, metadata_problems, move_meta_db_away,
    new_log_id, write_snapshot,
};
use super::sqlite::{FormatVersion, MetaDb};

const DIR_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;
const BACKUP_DIR: &str = "v2-backup";
const BACKUP_INFO: &str = "backup.json";
/// Upgraded copy of `meta.db` that the first snapshot is made from. [`clean_unreferenced`] knows it.
const UPGRADED_DB: &str = "snapshot-db.tmp-v3";
const NEW_LOG: &str = "wal.log.rebuild";
const PLACEHOLDER: &str = "wal.log.placeholder";
const NEW_DB: &str = "meta.db.rebuild";
/// Overwrites the start of the old `wal.log`. A v2 program that still has the file open finds neither
/// the length nor the frames it knows and refuses to write.
const POISON: &[u8; 64] = b"EpochFS format 3: this log is retired, see wal/v3. Do not edit.\n";
const MAX_LISTED: usize = 20;

/// Outcome of a format change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MigrateReport {
    pub from: &'static str,
    pub to: &'static str,
    pub events: u64,
    /// Where the v2 files from before the migration are kept.
    pub backup_dir: Option<String>,
    /// Branch directories moved to `recovery/` because the restored history does not know them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub moved_branches: Vec<String>,
}

/// All locks of a workspace. Every other process is shut out except old programs, whose `fork` does not
/// take a branch lock before it opens the log.
struct WorkspaceLocks {
    snapshot: SnapshotLock,
    _branches: Vec<File>,
    _commit: CommitLockGuard,
}

impl WorkspaceLocks {
    fn acquire(state_dir: &Path) -> Result<Self> {
        let snapshot = SnapshotLock::try_acquire(state_dir)?.ok_or_else(|| {
            EpochError::Conflict("another process is working on the log of this workspace".into())
        })?;
        let locks_dir = state_dir.join("locks");
        let mut names: Vec<String> = Vec::new();
        let db_path = state_dir.join("meta.db");
        // Missing if going back to the backup was interrupted: [`settle_all`] finishes that first.
        if fsutil::is_regular_file(&db_path)? {
            for b in MetaDb::open_read_only(&db_path)?.list_branches()? {
                names.push(b.branch_id.as_str().to_owned());
            }
        }
        if fsutil::is_real_dir(&locks_dir)? {
            for entry in fs::read_dir(&locks_dir)? {
                let path = entry?.path();
                if path.extension().is_some_and(|e| e == "lock")
                    && let Some(name) = path.file_stem().and_then(|s| s.to_str())
                {
                    names.push(name.to_owned());
                }
            }
        }
        names.retain(|n| n != "main");
        names.sort_unstable();
        names.dedup();
        let mut branches = vec![acquire_state_lock(&state_dir.join("lock"), state_dir)?];
        for name in names {
            fsutil::ensure_private_dir(&locks_dir, DIR_MODE)?;
            branches.push(acquire_state_lock(
                &locks_dir.join(format!("{name}.lock")),
                &locks_dir,
            )?);
        }
        Ok(Self {
            snapshot,
            _branches: branches,
            _commit: acquire_commit_lock(state_dir)?,
        })
    }
}

/// [`settle`] for a command that then works on `meta.db`, which must not create an empty one.
fn settle_all(state_dir: &Path) -> Result<LogLayout> {
    let layout = settle(state_dir)?;
    let db_path = state_dir.join("meta.db");
    if fsutil::is_regular_file(&db_path)? {
        return Ok(layout);
    }
    Err(EpochError::NotFound(format!(
        "meta.db not found: {}; run `epochfs fsck` first",
        db_path.display()
    )))
}

/// Upgrades the workspace at `state_dir` to format 3 and keeps a backup of the v2 files.
///
/// All branches must be unmounted cleanly and the workspace must pass `fsck`. Otherwise the reasons are
/// returned as an [`EpochError::Conflict`] and nothing is changed.
pub fn migrate_to_v3(state_dir: &Path) -> Result<MigrateReport> {
    let locks = WorkspaceLocks::acquire(state_dir)?;
    if let LogLayout::V3(m) = settle_all(state_dir)? {
        return report(state_dir, "3", "3", m.v2.as_ref());
    }
    let mut db = MetaDb::open(state_dir.join("meta.db"))?;
    refuse_unless_empty(v2_obstacles(state_dir, &db)?, "cannot migrate to format 3")?;

    // 1. Backup.
    let backup = back_up_v2(state_dir, &db)?;
    failpoint::hit(failpoint::MIGRATE_BACKED_UP);

    // 2. A complete v3 log next to the v2 one.
    let cut_seq = db.max_seq()?.unwrap_or(0);
    let next_tx = WalWriter::open(v2_log_path(state_dir))?
        .0
        .watermark_cursor()
        .max_tx_id
        .max(db.last_applied_tx()?)
        .unwrap_or(0)
        + 1;
    let now_ns = fsutil::now_unix_ns();
    let cas = CasStore::open_read_only(state_dir, CasConfig::default());
    let manifest = build_v3_log(state_dir, &db, &cas, cut_seq, next_tx, now_ns, backup)?;
    failpoint::hit(failpoint::MIGRATE_LOG_READY);

    // 3. Commit point.
    db.migrate_schema_to_v3(now_ns, &cas)?;
    drop(db);
    fsutil::fsync_dir(state_dir)?;
    failpoint::hit(failpoint::MIGRATE_COMMITTED);

    // 4 to 6.
    let LogLayout::V3(m) = finish_to_v3(state_dir, manifest)? else {
        return Err(EpochError::Storage(
            "the old log changed during the migration; the workspace is still in format 2".into(),
        ));
    };
    drop(locks);
    report(state_dir, "2", "3", m.v2.as_ref())
}

fn report(
    state_dir: &Path,
    from: &'static str,
    to: &'static str,
    backup: Option<&V2Backup>,
) -> Result<MigrateReport> {
    Ok(MigrateReport {
        from,
        to,
        events: MetaDb::open_read_only(state_dir.join("meta.db"))?.event_count()?,
        backup_dir: backup.map(|b| state_dir.join(&b.dir).display().to_string()),
        moved_branches: Vec::new(),
    })
}

fn refuse_unless_empty(reasons: Vec<String>, what: &str) -> Result<()> {
    if reasons.is_empty() {
        return Ok(());
    }
    Err(EpochError::Conflict(format!(
        "{what}, nothing was changed: {}",
        reasons.join("; ")
    )))
}

/// Conditions that both directions need: clean unmounts, an intact log, and consistent metadata.
fn common_obstacles(state_dir: &Path, db: &MetaDb) -> Result<(Vec<String>, Option<LogScan>)> {
    let mut out = Vec::new();
    let rec_dir = state_dir.join("recovery");
    if fsutil::is_real_dir(&rec_dir)? {
        for entry in fs::read_dir(&rec_dir)? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            for suffix in [".mounted", ".needs_sync"] {
                if let Some(branch) = name.strip_suffix(suffix) {
                    out.push(format!(
                        "branch '{branch}' was not unmounted cleanly; mount and unmount it first"
                    ));
                }
            }
        }
    }
    if has_pending_purge(state_dir)? {
        out.push("a purge was interrupted; run `epochfs fsck` to finish it".into());
    }
    if let Some(d) = detect_wal_damage(state_dir)? {
        out.push(damage_text(&d));
        return Ok((out, None));
    }
    let log = scan_log(state_dir, None, None)?;
    if let Some(log) = &log {
        let tail = &log.tail;
        if tail.tail != TailState::Clean
            || !tail.incomplete_txs.is_empty()
            || log.reports().any(|r| !r.invalid_txs.is_empty())
        {
            out.push("the log has an unfinished end; run `epochfs fsck` first".into());
        }
        for tx_id in log.committed_txs() {
            if !db.tx_exists(tx_id)? {
                out.push("meta.db lacks committed transactions; run `epochfs fsck` first".into());
                break;
            }
        }
    }
    Ok((out, log))
}

fn damage_text(d: &WalDamage) -> String {
    format!("the log is damaged {d}; run `epochfs fsck` first")
}

fn v2_obstacles(state_dir: &Path, db: &MetaDb) -> Result<Vec<String>> {
    let (mut out, log) = common_obstacles(state_dir, db)?;
    if db.format()? != FormatVersion::V2 {
        out.push("meta.db is not in format 2".into());
        return Ok(out);
    }
    let log_path = v2_log_path(state_dir);
    if log.is_some() {
        let bytes = fs::read(&log_path)?;
        out.extend(find_gaps(
            db,
            &salvage_frames(&bytes, &FrameCodec::V2),
            &[],
        )?);
    }
    let cas = CasStore::open_read_only(state_dir, CasConfig::default());
    out.extend(missing_cas_objects(db, &cas)?.into_iter().take(MAX_LISTED));
    let len = |p: &Path| fs::metadata(p).map_or(0, |m| m.len());
    let mut used = len(&log_path);
    for name in ["meta.db", "meta.db-wal"] {
        used += len(&state_dir.join(name));
    }
    if let Some(free) = free_space(state_dir)
        && free < used.saturating_mul(3)
    {
        out.push(format!(
            "{free} bytes are free, but the migration needs {}",
            used * 3
        ));
    }
    Ok(out)
}

#[cfg(unix)]
fn free_space(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut st = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is NUL-terminated and `st` is large enough; it is read only after success.
    let st = unsafe {
        if libc::statvfs(path.as_ptr(), st.as_mut_ptr()) != 0 {
            return None;
        }
        st.assume_init()
    };
    #[allow(clippy::unnecessary_cast)] // the field types differ between platforms
    Some((st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
}

#[cfg(not(unix))]
fn free_space(_dir: &Path) -> Option<u64> {
    None
}

/// Copies `meta.db` and `wal.log`. A copy and never a hard link or rename: the original file is
/// overwritten later.
fn back_up_v2(state_dir: &Path, db: &MetaDb) -> Result<V2Backup> {
    let rec_dir = state_dir.join("recovery");
    fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
    let dir = rec_dir.join(BACKUP_DIR);
    if fsutil::is_real_dir(&dir)? {
        if fsutil::is_regular_file(&dir.join(BACKUP_INFO))? {
            // Complete, so it may be from a migration that the user went back from.
            fs::rename(
                &dir,
                rec_dir.join(format!("{BACKUP_DIR}-until-{}", fsutil::now_unix_ns())),
            )?;
        } else {
            fs::remove_dir_all(&dir)?;
        }
    }
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    let (db_copy, log_copy) = (dir.join("meta.db"), dir.join("wal.log"));
    db.vacuum_into(&db_copy)?;
    fsutil::set_path_mode(&db_copy, FILE_MODE)?;
    let log = v2_log_path(state_dir);
    if fsutil::is_regular_file(&log)? {
        fs::copy(&log, &log_copy)?;
    } else {
        File::create(&log_copy)?;
    }
    fsutil::set_path_mode(&log_copy, FILE_MODE)?;
    for path in [&db_copy, &log_copy] {
        File::open(path)?.sync_all()?;
    }
    let backup = V2Backup {
        dir: format!("recovery/{BACKUP_DIR}"),
        meta_db: FileDigest::of(&db_copy)?,
        wal_log: FileDigest::of(&log_copy)?,
        purged: Vec::new(),
    };
    if fsutil::is_regular_file(&log)? && FileDigest::of(&log)? != backup.wal_log {
        return Err(EpochError::Storage(
            "the backup of wal.log does not match the original; nothing was changed".into(),
        ));
    }
    let copy = MetaDb::open_read_only_offline(&db_copy)?;
    if copy.max_seq()? != db.max_seq()? || !metadata_problems(&copy)?.is_empty() {
        return Err(EpochError::Storage(
            "the backup of meta.db cannot be read back; nothing was changed".into(),
        ));
    }
    drop(copy);
    fsutil::write_private_file_atomic(
        &dir.join(BACKUP_INFO),
        &serde_json::to_vec_pretty(&backup)?,
        FILE_MODE,
    )?;
    fsutil::fsync_dir(&dir)?;
    fsutil::fsync_dir(&rec_dir)?;
    fsutil::fsync_dir(state_dir)?;
    Ok(backup)
}

fn build_v3_log(
    state_dir: &Path,
    db: &MetaDb,
    cas: &CasStore,
    cut_seq: Seq,
    next_tx: u64,
    now_ns: i64,
    backup: V2Backup,
) -> Result<Manifest> {
    remove_v3_log(state_dir)?;
    let dir = v3_dir(state_dir);
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    let log_id = new_log_id()?;
    SegmentHeader {
        id: SegmentId {
            log_id,
            generation: 1,
        },
        first_frame_seq: 1,
        first_tx: next_tx,
        first_event_seq: cut_seq + 1,
        prev: (0, 0, [0; 32]),
    }
    .create(state_dir)?;
    let upgraded_path = dir.join(UPGRADED_DB);
    db.vacuum_into(&upgraded_path)?;
    let mut upgraded = MetaDb::open(&upgraded_path)?;
    upgraded.migrate_schema_to_v3(now_ns, cas)?;
    let snapshot = write_snapshot(state_dir, &upgraded, log_id, 1, cut_seq, next_tx - 1)?;
    drop(upgraded);
    let mut manifest = Manifest::new(log_id, snapshot, ManifestState::Migrating);
    manifest.v2 = Some(backup);
    clean_unreferenced(state_dir, &manifest)?;
    manifest.write(state_dir)?;
    fsutil::fsync_dir(&state_dir.join("wal"))?;
    Ok(manifest)
}

/// Deletes `wal/v3`, the manifest first so that a crash never leaves one that names missing files.
fn remove_v3_log(state_dir: &Path) -> Result<()> {
    let dir = v3_dir(state_dir);
    if !fsutil::is_real_dir(&dir)? {
        return Ok(());
    }
    fsutil::remove_if_exists(&dir.join("MANIFEST"))?;
    fsutil::fsync_dir(&dir)?;
    fs::remove_dir_all(&dir)?;
    fsutil::fsync_dir(&state_dir.join("wal"))
}

/// Finishes or undoes an interrupted format change and returns the layout that is valid now.
///
/// Needs `commit.lock`. A live migration holds it all the time, so whoever gets here with a state other
/// than `active` knows that the process doing it is gone.
pub(super) fn settle(state_dir: &Path) -> Result<LogLayout> {
    let manifest = match LogLayout::read(state_dir)? {
        LogLayout::Interrupted(m) => *m,
        settled => return Ok(settled),
    };
    let db_path = state_dir.join("meta.db");
    let db_format = if fsutil::is_regular_file(&db_path)? {
        Some(MetaDb::open_read_only(&db_path)?.format()?)
    } else {
        None
    };
    match (manifest.state, db_format) {
        (ManifestState::Active, _) => Ok(LogLayout::V3(Box::new(manifest))),
        (ManifestState::Migrating, Some(FormatVersion::V3)) => finish_to_v3(state_dir, manifest),
        (ManifestState::Migrating, None) if old_log(state_dir, &manifest)? != OldLog::Intact => {
            finish_to_v3(state_dir, manifest)
        }
        // Before the commit point, and after the one of a conversion back.
        (ManifestState::Migrating, _)
        | (ManifestState::ConvertingToV2, Some(FormatVersion::V2)) => {
            remove_log_leftovers(state_dir)?;
            remove_v3_log(state_dir)?;
            Ok(LogLayout::V2)
        }
        (ManifestState::ConvertingToV2, _) => {
            install_placeholder(state_dir)?;
            activate(state_dir, manifest)
        }
        (ManifestState::RestoringBackup, _) => {
            finish_restoring_backup(state_dir, &manifest)?;
            Ok(LogLayout::V2)
        }
    }
}

fn activate(state_dir: &Path, mut manifest: Manifest) -> Result<LogLayout> {
    manifest.state = ManifestState::Active;
    Ok(LogLayout::V3(Box::new(manifest.replace(state_dir)?)))
}

/// What became of the v2 log after the commit point of a migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OldLog {
    /// As it was when the backup was made.
    Intact,
    /// Our marker is (partly) at the start, the rest is as it was.
    HalfRetired,
    /// Only our marker is left.
    Retired,
    /// Replaced by the placeholder directory, or gone.
    Replaced,
    /// An old program appended to it.
    Extended { head_overwritten: bool },
}

fn old_log(state_dir: &Path, manifest: &Manifest) -> Result<OldLog> {
    let path = v2_log_path(state_dir);
    if !fsutil::is_regular_file(&path)? {
        return Ok(OldLog::Replaced);
    }
    let backup = backup_of(manifest)?;
    let mut now = File::open(&path)?;
    let len = now.metadata()?.len();
    let mut head = vec![0u8; usize::try_from(len).unwrap_or(usize::MAX).min(POISON.len())];
    now.read_exact(&mut head)?;
    if head == POISON && len == POISON.len() as u64 {
        return Ok(OldLog::Retired);
    }
    if len == backup.wal_log.len && FileDigest::of(&path)? == backup.wal_log {
        return Ok(OldLog::Intact);
    }
    // Compare everything but the start, which a crash may have left half overwritten.
    let mut old = File::open(state_dir.join(&backup.dir).join("wal.log"))?;
    let skip = POISON.len() as u64;
    let same_rest = len >= backup.wal_log.len && {
        old.seek(SeekFrom::Start(skip))?;
        now.seek(SeekFrom::Start(skip))?;
        same_bytes(&mut old, &mut now, backup.wal_log.len.saturating_sub(skip))?
    };
    if !same_rest {
        return Err(EpochError::Storage(
            "wal/wal.log changed in an unexpected way during a migration; nothing was changed, the state before is in recovery/v2-backup"
                .into(),
        ));
    }
    if len == backup.wal_log.len.max(POISON.len() as u64) {
        return Ok(OldLog::HalfRetired);
    }
    let mut old_head = vec![0u8; head.len()];
    old.seek(SeekFrom::Start(0))?;
    let head_overwritten = old.read_exact(&mut old_head).is_err() || old_head != head;
    Ok(OldLog::Extended { head_overwritten })
}

fn same_bytes(a: &mut File, b: &mut File, mut len: u64) -> Result<bool> {
    let (mut x, mut y) = (vec![0u8; 256 * 1024], vec![0u8; 256 * 1024]);
    while len > 0 {
        let n = usize::try_from(len).unwrap_or(usize::MAX).min(x.len());
        a.read_exact(&mut x[..n])?;
        b.read_exact(&mut y[..n])?;
        if x[..n] != y[..n] {
            return Ok(false);
        }
        len -= n as u64;
    }
    Ok(true)
}

fn backup_of(manifest: &Manifest) -> Result<&V2Backup> {
    manifest.v2.as_ref().ok_or_else(|| {
        EpochError::NotFound("there is no backup from before the migration to format 3".into())
    })
}

/// Steps after the commit point of a migration. Returns [`LogLayout::V2`] if an old program wrote to the
/// log in the meantime; the migration is undone then and that write is kept.
fn finish_to_v3(state_dir: &Path, manifest: Manifest) -> Result<LogLayout> {
    let path = v2_log_path(state_dir);
    match old_log(state_dir, &manifest)? {
        OldLog::Intact | OldLog::HalfRetired => {
            // The same file, not a new one: a v2 `fork` that waits for `commit.lock` has it open. It
            // must keep its length until the marker is in, so that a crash in between leaves something
            // that `old_log` can tell from an old program's write.
            let mut file = OpenOptions::new().write(true).open(&path)?;
            file.write_all(POISON)?;
            file.sync_all()?;
            failpoint::hit(failpoint::MIGRATE_LOG_MARKED);
            file.set_len(POISON.len() as u64)?;
            file.sync_all()?;
        }
        OldLog::Extended { head_overwritten } => {
            if head_overwritten {
                let backup = backup_of(&manifest)?;
                let mut head = Vec::new();
                File::open(state_dir.join(&backup.dir).join("wal.log"))?
                    .take(POISON.len() as u64)
                    .read_to_end(&mut head)?;
                let mut file = OpenOptions::new().write(true).open(&path)?;
                file.write_all(&head)?;
                file.sync_all()?;
            }
            MetaDb::open(state_dir.join("meta.db"))?.downgrade_schema_to_v2()?;
            fsutil::fsync_dir(state_dir)?;
            remove_v3_log(state_dir)?;
            eprintln!(
                "epochfs: warning: an older version of epochfs wrote to this workspace during the migration to format 3; the migration was undone, run `epochfs migrate` again"
            );
            return Ok(LogLayout::V2);
        }
        OldLog::Retired | OldLog::Replaced => {}
    }
    failpoint::hit(failpoint::MIGRATE_LOG_RETIRED);
    install_placeholder(state_dir)?;
    failpoint::hit(failpoint::MIGRATE_PLACEHOLDER);
    activate(state_dir, manifest)
}

/// Puts an empty directory at `wal/wal.log`: old programs refuse to open it, and unlike with a file or
/// nothing there, their `fsck` cannot build a new log in its place.
fn install_placeholder(state_dir: &Path) -> Result<()> {
    let log = v2_log_path(state_dir);
    if !fsutil::is_real_dir(&log)? {
        let dir = state_dir.join("wal").join(PLACEHOLDER);
        remove_any(&dir)?;
        fsutil::ensure_private_dir(&dir, DIR_MODE)?;
        replace_path(&dir, &log)?;
    }
    remove_log_leftovers(state_dir)
}

/// Deletes what an interrupted [`replace_path`] left beside `wal/wal.log`.
fn remove_log_leftovers(state_dir: &Path) -> Result<()> {
    let wal_dir = state_dir.join("wal");
    for name in [NEW_LOG, PLACEHOLDER] {
        remove_any(&wal_dir.join(name))?;
    }
    fsutil::fsync_dir(&wal_dir)
}

/// Moves `src` to `dst`, also between file and directory, and deletes what was at `dst`.
fn replace_path(src: &Path, dst: &Path) -> Result<()> {
    let exists = fs::symlink_metadata(dst).is_ok();
    if exists && exchange(src, dst)? {
        return remove_any(src);
    }
    // Without an atomic exchange a crash can leave nothing at `dst`; `settle` handles that.
    remove_any(dst)?;
    Ok(fs::rename(src, dst)?)
}

fn remove_any(path: &Path) -> Result<()> {
    if fsutil::is_real_dir(path)? {
        // Only ever an empty placeholder; fail rather than delete anything else.
        return Ok(fs::remove_dir(path)?);
    }
    fsutil::remove_if_exists(path)
}

/// Swaps two paths atomically, `false` if this system cannot do it.
#[cfg(target_os = "linux")]
fn exchange(a: &Path, b: &Path) -> Result<bool> {
    use std::os::unix::ffi::OsStrExt;
    let c_path = |p: &Path| {
        std::ffi::CString::new(p.as_os_str().as_bytes())
            .map_err(|_| EpochError::InvalidArgument("path contains a NUL byte".into()))
    };
    let (a, b) = (c_path(a)?, c_path(b)?);
    // SAFETY: both paths are NUL-terminated and outlive the call.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            a.as_ptr(),
            libc::AT_FDCWD,
            b.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if rc == 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ENOSYS | libc::EINVAL) => Ok(false),
        _ => Err(EpochError::Io(err)),
    }
}

#[cfg(not(target_os = "linux"))]
fn exchange(_a: &Path, _b: &Path) -> Result<bool> {
    Ok(false)
}

/// Converts back to format 2 without losing history, or lists what format 2 cannot hold.
///
/// Read sources, directory listings, and gap records are dropped: format 2 has no place for them.
pub fn migrate_to_v2(state_dir: &Path) -> Result<MigrateReport> {
    let _locks = WorkspaceLocks::acquire(state_dir)?;
    let LogLayout::V3(manifest) = settle_all(state_dir)? else {
        return report(state_dir, "2", "2", None);
    };
    let mut db = MetaDb::open(state_dir.join("meta.db"))?;
    refuse_unless_empty(v3_obstacles(state_dir, &db)?, "cannot convert to format 2")?;
    let next_tx = {
        let log = scan_log(state_dir, db.max_seq()?, None)?;
        let used = log.and_then(|l| l.tail.watermark_cursor(None).max_tx_id);
        used.max(db.last_applied_tx()?)
            .max(Some(manifest.next_tx - 1))
            .unwrap_or(0)
    };

    // 1. No more v3 writes.
    let mut manifest = *manifest;
    manifest.state = ManifestState::ConvertingToV2;
    let manifest = manifest.replace(state_dir)?;
    failpoint::hit(failpoint::TO_V2_STARTED);

    // 2. A v2 log with every event.
    let wal_dir = state_dir.join("wal");
    let new_log = wal_dir.join(NEW_LOG);
    remove_log_leftovers(state_dir)?;
    write_rebuilt_log(&new_log, &db, &Salvage::with_max_tx(next_tx), &[])?;
    compare_log(&new_log, &db)?;
    failpoint::hit(failpoint::TO_V2_LOG_READY);

    // 3. In place of the placeholder. Old programs still refuse because of `schema_version`.
    replace_path(&new_log, &v2_log_path(state_dir))?;
    fsutil::fsync_dir(&wal_dir)?;
    // Their offsets are into v3 segments, and an old program would apply them to the new log.
    remove_markers(state_dir)?;
    failpoint::hit(failpoint::TO_V2_LOG_INSTALLED);

    // 4. Commit point.
    db.downgrade_schema_to_v2()?;
    drop(db);
    fsutil::fsync_dir(state_dir)?;
    failpoint::hit(failpoint::TO_V2_COMMITTED);

    // 5.
    remove_v3_log(state_dir)?;
    report(state_dir, "3", "2", manifest.v2.as_ref())
}

fn remove_markers(state_dir: &Path) -> Result<()> {
    for path in stale_marker_paths(state_dir)? {
        fsutil::remove_if_exists(&path)?;
    }
    let rec_dir = state_dir.join("recovery");
    if fsutil::is_real_dir(&rec_dir)? {
        fsutil::fsync_dir(&rec_dir)?;
    }
    fsutil::fsync_dir(state_dir)
}

fn v3_obstacles(state_dir: &Path, db: &MetaDb) -> Result<Vec<String>> {
    let (mut out, _) = common_obstacles(state_dir, db)?;
    out.extend(metadata_problems(db)?);
    out.extend(collect_cas_references(db, u64::MAX, false)?.errors);
    let mut stmt = db
        .conn()
        .prepare("SELECT seq, op, LENGTH(meta) FROM events WHERE op = 'Merge' OR LENGTH(meta) > ?1 ORDER BY seq")?;
    // Leaves room for the other fields of the event.
    let limit = (MAX_PAYLOAD_LEN - 1024 * 1024) as i64;
    let mut rows = stmt.query([limit])?;
    while let Some(row) = rows.next()? {
        let (seq, op): (u64, String) = (
            u64::try_from(row.get::<_, i64>(0)?).unwrap_or(0),
            row.get(1)?,
        );
        if op == "Merge" {
            out.push(format!("event {seq} is a merge"));
        } else if let Some(ev) = db.events_after(seq.saturating_sub(1), 1)?.first()
            && encode_event(ev)?.len() > MAX_PAYLOAD_LEN
        {
            out.push(format!("event {seq} is larger than 16 MiB"));
        }
        if out.len() > MAX_LISTED {
            out.push("...".into());
            break;
        }
    }
    let cas = CasStore::open_read_only(state_dir, CasConfig::default());
    let chunked = cas.list_manifests()?.len();
    if chunked > 0 {
        out.push(format!(
            "{chunked} large file version(s) are stored in chunks"
        ));
    }
    Ok(out)
}

/// Checks that the v2 log at `path` holds exactly the events in `db`.
fn compare_log(path: &Path, db: &MetaDb) -> Result<()> {
    let differs = || {
        EpochError::Storage(
            "the converted log does not match meta.db; run the command again".into(),
        )
    };
    let log = scan(path)?;
    if log.tail != TailState::Clean || !log.invalid_txs.is_empty() || !log.incomplete_txs.is_empty()
    {
        return Err(differs());
    }
    let mut seq = 0;
    let mut expected = Vec::new().into_iter();
    for (tx_id, payloads) in log.committed_tx_payloads() {
        for payload in payloads {
            if expected.len() == 0 {
                expected = db.events_after(seq, 4096)?.into_iter();
            }
            let ev = decode_event(&payload)?;
            if ev.tx_id != tx_id || expected.next().as_ref() != Some(&ev) {
                return Err(differs());
            }
            seq = ev.seq;
        }
    }
    if seq != db.max_seq()?.unwrap_or(0) {
        return Err(differs());
    }
    Ok(())
}

/// Returns to the files saved by [`migrate_to_v3`]. All history since then is lost.
///
/// The user's files stay as they are; the next mount records the difference as one offline change.
pub fn restore_v2_backup(state_dir: &Path) -> Result<MigrateReport> {
    let _locks = WorkspaceLocks::acquire(state_dir)?;
    let LogLayout::V3(manifest) = settle_all(state_dir)? else {
        return report(state_dir, "2", "2", None);
    };
    let backup = backup_of(&manifest)?.clone();
    let mut reasons = Vec::new();
    {
        // With one of these markers, v2 recovery would revert the user's files to the backup.
        let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
        reasons.extend(
            common_obstacles(state_dir, &db)?
                .0
                .into_iter()
                .filter(|r| r.contains("not unmounted cleanly") || r.contains("purge")),
        );
    }
    let dir = state_dir.join(&backup.dir);
    for (name, digest) in [("meta.db", &backup.meta_db), ("wal.log", &backup.wal_log)] {
        if FileDigest::of(&dir.join(name)).ok().as_ref() != Some(digest) {
            reasons.push(format!(
                "{} is missing or damaged",
                dir.join(name).display()
            ));
        }
    }
    refuse_unless_empty(reasons, "cannot go back to the backup")?;

    let mut manifest = *manifest;
    manifest.state = ManifestState::RestoringBackup;
    let manifest = manifest.replace(state_dir)?;
    failpoint::hit(failpoint::RESTORE_BACKUP_STARTED);
    let moved = finish_restoring_backup(state_dir, &manifest)?;
    let mut out = report(state_dir, "3", "2", Some(&backup))?;
    out.moved_branches = moved;
    Ok(out)
}

/// Every step can be repeated. `meta.db` changes first and the placeholder last, so that an old program
/// cannot open the workspace before both match.
fn finish_restoring_backup(state_dir: &Path, manifest: &Manifest) -> Result<Vec<String>> {
    let wal_dir = state_dir.join("wal");
    let backup = state_dir.join(&backup_of(manifest)?.dir);
    let mut moved = Vec::new();
    if fsutil::is_real_dir(&v2_log_path(state_dir))? {
        moved = move_unknown_branches(state_dir, &backup.join("meta.db"))?;
        remove_markers(state_dir)?;
        copy_durably(&backup.join("wal.log"), &wal_dir.join(NEW_LOG))?;
        let db_path = state_dir.join("meta.db");
        let switched = fsutil::is_regular_file(&db_path)?
            && MetaDb::open_read_only(&db_path)?.format()? == FormatVersion::V2;
        if !switched {
            copy_durably(&backup.join("meta.db"), &state_dir.join(NEW_DB))?;
            move_meta_db_away(state_dir)?;
            failpoint::hit(failpoint::RESTORE_BACKUP_DB_MOVED);
            fs::rename(state_dir.join(NEW_DB), &db_path)?;
            fsutil::fsync_dir(state_dir)?;
        }
        failpoint::hit(failpoint::RESTORE_BACKUP_DB_READY);
        replace_path(&wal_dir.join(NEW_LOG), &v2_log_path(state_dir))?;
        fsutil::fsync_dir(&wal_dir)?;
        failpoint::hit(failpoint::RESTORE_BACKUP_COMMITTED);
    }
    remove_log_leftovers(state_dir)?;
    remove_v3_log(state_dir)?;
    Ok(moved)
}

fn copy_durably(src: &Path, dst: &Path) -> Result<()> {
    remove_any(dst)?;
    fs::copy(src, dst)?;
    fsutil::set_path_mode(dst, FILE_MODE)?;
    Ok(File::open(dst)?.sync_all()?)
}

/// Moves the work directories of branches that `backup_db` does not know to `recovery/`.
fn move_unknown_branches(state_dir: &Path, backup_db: &Path) -> Result<Vec<String>> {
    let known: Vec<BranchId> = MetaDb::open_read_only_offline(backup_db)?
        .list_branches()?
        .into_iter()
        .map(|b| b.branch_id)
        .collect();
    let mut moved = Vec::new();
    let db_path = state_dir.join("meta.db");
    if !fsutil::is_regular_file(&db_path)? {
        return Ok(moved);
    }
    let rec_dir = state_dir.join("recovery");
    for b in MetaDb::open_read_only(&db_path)?.list_branches()? {
        let id = b.branch_id;
        if id.as_str() == "main" || known.contains(&id) {
            continue;
        }
        let work_dir: PathBuf = state_dir.join("forks").join(id.as_str());
        if fsutil::is_real_dir(&work_dir)? {
            fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
            let dst = rec_dir.join(format!("branch-{id}-{}", fsutil::now_unix_ns()));
            fs::rename(&work_dir, &dst)?;
            fsutil::fsync_dir(&rec_dir)?;
            if let Some(parent) = work_dir.parent() {
                fsutil::fsync_dir(parent)?;
            }
            moved.push(format!("{id}: {}", dst.display()));
        }
    }
    Ok(moved)
}

/// Deletes the backup made by [`migrate_to_v3`]. Returns whether there was one.
pub fn drop_v2_backup(state_dir: &Path) -> Result<bool> {
    let locks = WorkspaceLocks::acquire(state_dir)?;
    let LogLayout::V3(manifest) = settle_all(state_dir)? else {
        return Err(EpochError::InvalidArgument(
            "only a format 3 workspace has a migration backup to drop".into(),
        ));
    };
    let mut manifest = *manifest;
    let had = manifest.v2.take().is_some();
    if had {
        manifest.replace(state_dir)?;
    }
    failpoint::hit(failpoint::BACKUP_FORGOTTEN);
    let dir = state_dir.join("recovery").join(BACKUP_DIR);
    let present = fsutil::is_real_dir(&dir)?;
    if present {
        fs::remove_dir_all(&dir)?;
        fsutil::fsync_dir(&state_dir.join("recovery"))?;
    }
    drop(locks.snapshot);
    Ok(had || present)
}

/// Content that only the backup may refer to by now, so that `gc` keeps it.
pub(crate) fn v2_backup_references(state_dir: &Path) -> Result<Vec<ContentHash>> {
    let Some(backup) = active_manifest(state_dir)?.and_then(|m| m.v2) else {
        return Ok(Vec::new());
    };
    let db = MetaDb::open_read_only_offline(state_dir.join(&backup.dir).join("meta.db"))?;
    let refs = collect_cas_references(&db, u64::MAX, true)?;
    Ok(refs.ref_map.into_keys().collect())
}

/// Records that `hashes` are no longer available to someone who goes back to the backup.
pub(crate) fn note_purged_in_v2_backup(state_dir: &Path, hashes: &[ContentHash]) -> Result<()> {
    let _commit_lock = acquire_commit_lock(state_dir)?;
    let Some(mut manifest) = active_manifest(state_dir)? else {
        return Ok(());
    };
    let Some(backup) = manifest.v2.as_mut() else {
        return Ok(());
    };
    let known = backup.purged.len();
    for hash in hashes {
        if !backup.purged.contains(hash) {
            backup.purged.push(*hash);
        }
    }
    if backup.purged.len() > known {
        manifest.replace(state_dir)?;
    }
    Ok(())
}

/// Deletes nothing: the backup recorded in the directory itself, for a manifest that had to be rebuilt.
pub(super) fn find_backup(state_dir: &Path) -> Option<V2Backup> {
    let path = state_dir
        .join("recovery")
        .join(BACKUP_DIR)
        .join(BACKUP_INFO);
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}
