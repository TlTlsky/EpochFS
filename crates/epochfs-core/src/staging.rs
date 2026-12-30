//! Platform-independent per-handle staging manager under `<state_dir>/staging/`.
//!
//! Ensures staged writes stay isolated in `<fh>.stage` until `flush`/`fsync`/`release`,
//! then promotes bytes atomically to `lower_dir` via `<lower_parent>/.epochfs-promote.<pid>.<seq>`
//! so `<fh>.stage`, `lower_path`, and CAS remain three distinct inodes.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::cas::{CasStore, PutOutcome};
use crate::model::{BranchId, ContentHash, EpochError, RelPath, Result};
use crate::runtime::validate_ws_id;
use crate::{ensure_private_dir, fsutil};

pub(crate) const STAGE_COPY_BUF: usize = 64 * 1024;
pub(crate) const PROMOTE_PREFIX: &str = ".epochfs-promote.";

/// Returns `true` if `name` is an internal EpochFS promotion temporary file name.
#[must_use]
pub fn is_internal_promote_name(name: &str) -> bool {
    name.starts_with(PROMOTE_PREFIX)
}

/// Converts an [`EpochError`] into an [`io::Error`] preserving underlying OS error codes.
#[must_use]
pub fn epoch_error_to_io(err: EpochError) -> io::Error {
    match err {
        EpochError::Io(e) => e,
        other => io::Error::other(other.to_string()),
    }
}

/// OS-neutral timestamp specification for staged and backing file `utimens` updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PendingFileTime {
    /// Leave this timestamp unchanged (`UTIME_OMIT`).
    #[default]
    Omit,
    /// Set this timestamp to the current wall-clock time (`UTIME_NOW`).
    Now,
    /// Set this timestamp to an explicit Unix timestamp `(secs, nsecs)`.
    Exact { secs: i64, nsecs: i64 },
}

impl PendingFileTime {
    /// Returns `true` when this specification leaves the timestamp unchanged.
    #[must_use]
    pub const fn is_omit(self) -> bool {
        matches!(self, Self::Omit)
    }

    /// Returns `true` when this specification updates the timestamp (`Now` or `Exact`).
    #[must_use]
    pub const fn is_some(self) -> bool {
        !self.is_omit()
    }

    /// Converts a [`SystemTime`] into [`PendingFileTime::Exact`], handling pre-1970 timestamps.
    #[must_use]
    pub fn from_system_time(st: SystemTime) -> Self {
        match st.duration_since(UNIX_EPOCH) {
            Ok(d) => Self::Exact {
                secs: i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
                nsecs: i64::from(d.subsec_nanos()),
            },
            Err(err) => {
                let d = err.duration();
                let s = i64::try_from(d.as_secs()).unwrap_or(i64::MAX);
                let ns = i64::from(d.subsec_nanos());
                if ns == 0 {
                    Self::Exact { secs: -s, nsecs: 0 }
                } else {
                    Self::Exact {
                        secs: -s - 1,
                        nsecs: 1_000_000_000 - ns,
                    }
                }
            }
        }
    }

    /// Resolves `self` to a concrete [`SystemTime`], or `None` when [`Self::Omit`].
    #[must_use]
    pub fn to_system_time(self) -> Option<SystemTime> {
        match self {
            Self::Omit => None,
            Self::Now => Some(SystemTime::now()),
            Self::Exact { secs, nsecs } => Some(system_time_from_unix(secs, nsecs)),
        }
    }

    #[cfg(unix)]
    #[must_use]
    pub(crate) const fn to_libc_timespec(self) -> libc::timespec {
        match self {
            Self::Omit => libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_OMIT,
            },
            Self::Now => libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_NOW,
            },
            Self::Exact { secs, nsecs } => libc::timespec {
                tv_sec: secs as libc::time_t,
                tv_nsec: nsecs as libc::c_long,
            },
        }
    }
}

impl From<Option<PendingFileTime>> for PendingFileTime {
    fn from(opt: Option<PendingFileTime>) -> Self {
        opt.unwrap_or(Self::Omit)
    }
}

/// Converts `(secs, nsecs)` relative to `UNIX_EPOCH` into a [`SystemTime`].
#[must_use]
pub(crate) fn system_time_from_unix(secs: i64, nsecs: i64) -> SystemTime {
    let nsec = nsecs.clamp(0, 999_999_999) as u32;
    if secs >= 0 {
        UNIX_EPOCH + Duration::new(secs as u64, nsec)
    } else {
        UNIX_EPOCH - Duration::new(secs.unsigned_abs(), 0) + Duration::new(0, nsec)
    }
}

/// Manages `<state_dir>/staging/` and generates unique file-handle and promotion IDs.
#[derive(Debug)]
pub struct StagingManager {
    staging_dir: PathBuf,
    deferred_dir: PathBuf,
    promote_seq: AtomicU64,
    deferred_seq: AtomicU64,
    next_fh: AtomicU64,
    inject_parent_fsync_eio: AtomicU64,
}

#[derive(Debug)]
struct DeferredCasInner {
    pending_path: PathBuf,
    expected_hash: ContentHash,
    expected_size: u64,
    verified_hash: bool,
    solidified: AtomicBool,
}

impl Drop for DeferredCasInner {
    fn drop(&mut self) {
        if !self.solidified.load(Ordering::Acquire) && !self.pending_path.as_os_str().is_empty() {
            let _ = remove_file_clearing_readonly(&self.pending_path);
        }
    }
}

/// Lightweight hardlink snapshot at `<state_dir>/staging/deferred/<branch>/<safe_key>.pending`
/// deferring `cas/` write and `fsync` until coalesce window expiry or a solidification barrier.
#[derive(Debug, Clone)]
pub struct DeferredCasBlob {
    inner: Arc<DeferredCasInner>,
}

/// Alias for [`DeferredCasBlob`] used by write-coalescer deferred solidification flows.
pub type DeferredCasSource = DeferredCasBlob;

impl DeferredCasBlob {
    /// Wraps an existing `.pending` file path with its pre-computed BLAKE3 digest and byte size.
    #[must_use]
    pub fn from_existing(
        pending_path: PathBuf,
        expected_hash: ContentHash,
        expected_size: u64,
    ) -> Self {
        Self::from_existing_inner(pending_path, expected_hash, expected_size, false)
    }

    fn from_existing_inner(
        pending_path: PathBuf,
        expected_hash: ContentHash,
        expected_size: u64,
        verified_hash: bool,
    ) -> Self {
        Self {
            inner: Arc::new(DeferredCasInner {
                pending_path,
                expected_hash,
                expected_size,
                verified_hash,
                solidified: AtomicBool::new(false),
            }),
        }
    }

    /// Returns `true` when `expected_hash` was computed directly from an exclusive locked
    /// [`StagedFile`] snapshot whose `.pending` hardlink is private under `<state_dir>/staging/deferred/`.
    #[must_use]
    pub(crate) fn is_verified_hash(&self) -> bool {
        self.inner.verified_hash
    }

    /// Returns the `<state_dir>/staging/deferred/<branch>/<safe_key>.pending` file path.
    #[must_use]
    pub fn pending_path(&self) -> &Path {
        &self.inner.pending_path
    }

    /// Returns the BLAKE3 digest computed when the staged handle was closed.
    #[must_use]
    pub fn expected_hash(&self) -> ContentHash {
        self.inner.expected_hash
    }

    /// Returns the byte length of the deferred snapshot.
    #[must_use]
    pub fn expected_size(&self) -> u64 {
        self.inner.expected_size
    }

    /// Returns `true` if this deferred snapshot has already been solidified or discarded.
    #[must_use]
    pub fn is_solidified(&self) -> bool {
        self.inner.solidified.load(Ordering::Acquire)
    }

    /// Discards and unlinks the `.pending` snapshot without writing to `cas/` (when superseded).
    pub fn discard_pending(&self) {
        if !self.inner.solidified.swap(true, Ordering::AcqRel)
            && !self.inner.pending_path.as_os_str().is_empty()
        {
            let _ = fsutil::remove_if_exists(&self.inner.pending_path);
        }
    }

    /// Atomically ingests `.pending` into `cas` via [`CasStore::put_file`] (with `fsync`) and
    /// removes `.pending`.
    pub fn solidify(&self, cas: &CasStore) -> Result<PutOutcome> {
        if self.inner.solidified.load(Ordering::Acquire) {
            let stored = self.inner.expected_size <= cas.config().large_file_threshold;
            return Ok(PutOutcome {
                hash: self.inner.expected_hash,
                size: self.inner.expected_size,
                deduped: true,
                stored,
            });
        }
        let outcome = if self.inner.expected_size == 0 {
            cas.put_bytes(b"")?
        } else {
            cas.put_file(&self.inner.pending_path)?
        };
        if outcome.hash != self.inner.expected_hash || outcome.size != self.inner.expected_size {
            return Err(EpochError::Storage(format!(
                "deferred CAS snapshot '{}' drifted: expected ({}, {}B), got ({}, {}B)",
                self.inner.pending_path.display(),
                self.inner.expected_hash,
                self.inner.expected_size,
                outcome.hash,
                outcome.size,
            )));
        }
        let _ = fsutil::remove_if_exists(&self.inner.pending_path);
        self.inner.solidified.store(true, Ordering::Release);
        Ok(outcome)
    }
}

/// Post-`rename` directory-sync status returned once `lower_path` has already been replaced.
#[derive(Debug)]
pub(crate) enum PromoteOutcome {
    Complete,
    ParentDirSyncFailed(io::Error),
}

impl StagingManager {
    /// Opens or creates `<state_dir>/staging` (`0700`) and removes leftover `*.stage` files.
    pub fn open(state_dir: &Path) -> Result<Self> {
        let staging_dir = state_dir.join("staging");
        ensure_private_dir(&staging_dir, 0o700)?;
        let deferred_root = staging_dir.join("deferred");
        ensure_private_dir(&deferred_root, 0o700)?;
        let deferred_dir = deferred_root.join("main");
        ensure_private_dir(&deferred_dir, 0o700)?;
        clean_leftover_stage_files(&staging_dir)?;
        clean_leftover_deferred_files(&deferred_dir)?;
        Ok(Self {
            staging_dir,
            deferred_dir,
            promote_seq: AtomicU64::new(1),
            deferred_seq: AtomicU64::new(1),
            next_fh: AtomicU64::new(1),
            inject_parent_fsync_eio: AtomicU64::new(0),
        })
    }

    /// Opens or creates `<state_dir>/staging/<branch_id>` (`0700`) and cleans leftover `*.stage`
    /// files solely inside that branch's directory (`CONC-5`).
    pub fn open_for_branch(state_dir: &Path, branch_id: &BranchId) -> Result<Self> {
        validate_ws_id(branch_id.as_str())?;
        let base_dir = state_dir.join("staging");
        ensure_private_dir(&base_dir, 0o700)?;
        let staging_dir = base_dir.join(branch_id.as_str());
        ensure_private_dir(&staging_dir, 0o700)?;
        let deferred_root = base_dir.join("deferred");
        ensure_private_dir(&deferred_root, 0o700)?;
        let deferred_dir = deferred_root.join(branch_id.as_str());
        ensure_private_dir(&deferred_dir, 0o700)?;
        clean_leftover_stage_files(&staging_dir)?;
        clean_leftover_deferred_files(&deferred_dir)?;
        Ok(Self {
            staging_dir,
            deferred_dir,
            promote_seq: AtomicU64::new(1),
            deferred_seq: AtomicU64::new(1),
            next_fh: AtomicU64::new(1),
            inject_parent_fsync_eio: AtomicU64::new(0),
        })
    }

    /// Arms `count` deterministic `EIO` failures on subsequent parent-directory `fsync` calls
    /// after staged `rename` promotion (for fault-injection testing).
    #[doc(hidden)]
    pub fn inject_parent_fsync_eio(&self, count: u64) {
        self.inject_parent_fsync_eio.store(count, Ordering::SeqCst);
    }

    pub(crate) fn sync_parent_dir(&self, parent: &Path) -> io::Result<()> {
        loop {
            let cur = self.inject_parent_fsync_eio.load(Ordering::Relaxed);
            if cur == 0 {
                break;
            }
            if self
                .inject_parent_fsync_eio
                .compare_exchange_weak(cur, cur - 1, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                #[cfg(unix)]
                return Err(io::Error::from_raw_os_error(libc::EIO));
                #[cfg(not(unix))]
                return Err(io::Error::other("injected parent dir fsync EIO"));
            }
        }
        fsutil::fsync_dir(parent).map_err(epoch_error_to_io)
    }

    /// Allocates a globally unique file-handle ID across all views sharing this `StagingManager`.
    #[must_use]
    pub fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the `<state_dir>/staging` directory path.
    #[must_use]
    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    /// Returns the `<state_dir>/staging/deferred/<branch>` directory path.
    #[must_use]
    pub fn deferred_dir(&self) -> &Path {
        &self.deferred_dir
    }

    /// Retains a lightweight hardlink snapshot of `staged` at
    /// `<state_dir>/staging/deferred/<branch>/<safe_key>.pending` with zero byte copy and zero `fsync`.
    pub fn create_deferred_snapshot(
        &self,
        staged: &mut StagedFile,
        rel_path: &RelPath,
        expected_hash: ContentHash,
        expected_size: u64,
    ) -> io::Result<DeferredCasBlob> {
        let seq = self.deferred_seq.fetch_add(1, Ordering::Relaxed);
        let safe_key = format_deferred_safe_key(rel_path, seq);
        let pending_path = self.deferred_dir.join(format!("{safe_key}.pending"));
        let _ = fsutil::remove_if_exists(&pending_path);
        match fs::hard_link(&staged.path, &pending_path) {
            Ok(()) => {
                staged.shared_with_deferred = true;
            }
            Err(_) => {
                let dst = open_new_nofollow(&pending_path, false, true, 0o600)?;
                if let Err(err) = copy_file_range_or_fallback(&staged.file, 0, &dst, 0, None) {
                    drop(dst);
                    let _ = remove_file_clearing_readonly(&pending_path);
                    return Err(err);
                }
            }
        }
        Ok(DeferredCasBlob::from_existing_inner(
            pending_path,
            expected_hash,
            expected_size,
            true,
        ))
    }

    fn stage_path(&self, fh: u64) -> PathBuf {
        self.staging_dir.join(format!("{fh}.stage"))
    }

    pub(crate) fn next_promote_seq(&self) -> u64 {
        self.promote_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Creates an empty `<fh>.stage` file (`0600`, `O_NOFOLLOW | O_CLOEXEC` on Unix).
    pub fn create_empty(&self, fh: u64, append_mode: bool, mode: u32) -> io::Result<StagedFile> {
        let path = self.stage_path(fh);
        let _ = fsutil::remove_if_exists(&path);
        let file = open_new_nofollow(&path, true, true, 0o600)?;
        Ok(StagedFile {
            path,
            file,
            staged_len: 0,
            append_mode,
            mode: mode & 0o7777,
            shared_with_deferred: false,
            seq_hasher: Some(SequentialBlake3State::new()),
        })
    }

    /// Lazily materializes `<fh>.stage` as a copy-on-write snapshot of `lower_file`.
    pub fn materialize_from_file(
        &self,
        fh: u64,
        lower_file: &File,
        append_mode: bool,
    ) -> io::Result<StagedFile> {
        let meta = lower_file.metadata()?;
        let mode = metadata_mode(&meta);
        let path = self.stage_path(fh);
        let _ = fsutil::remove_if_exists(&path);
        let stage_file = open_new_nofollow(&path, true, true, 0o600)?;

        let copied = match copy_file_range_or_fallback(lower_file, 0, &stage_file, 0, None) {
            Ok(n) => n,
            Err(err) => {
                drop(stage_file);
                let _ = remove_file_clearing_readonly(&path);
                return Err(err);
            }
        };

        Ok(StagedFile {
            path,
            file: stage_file,
            staged_len: copied,
            append_mode,
            mode,
            shared_with_deferred: false,
            seq_hasher: (copied == 0).then(SequentialBlake3State::new),
        })
    }

    /// Materializes a fresh append-mode [`StagedFile`] seeded from `base_file` (when `Some`)
    /// followed by `old_staged[delta_offset..old_staged.len()]`, returning `(new_staged, base_len)`.
    pub fn rebase_append_stage(
        &self,
        base_file: Option<&File>,
        old_staged: &StagedFile,
        delta_offset: u64,
        mode: u32,
    ) -> io::Result<(StagedFile, u64)> {
        let stage_id = self.alloc_fh();
        let path = self.stage_path(stage_id);
        let _ = fsutil::remove_if_exists(&path);
        let stage_file = open_new_nofollow(&path, true, true, 0o600)?;

        let base_len = if let Some(bf) = base_file {
            match copy_file_range_or_fallback(bf, 0, &stage_file, 0, None) {
                Ok(n) => n,
                Err(err) => {
                    drop(stage_file);
                    let _ = remove_file_clearing_readonly(&path);
                    return Err(err);
                }
            }
        } else {
            0
        };

        let old_len = old_staged.len();
        let delta_pos = delta_offset.min(old_len);
        let delta_len = old_len.saturating_sub(delta_pos);
        let delta_copied = if delta_len > 0 {
            match copy_file_range_or_fallback(
                &old_staged.file,
                delta_pos,
                &stage_file,
                base_len,
                Some(delta_len),
            ) {
                Ok(n) => n,
                Err(err) => {
                    drop(stage_file);
                    let _ = remove_file_clearing_readonly(&path);
                    return Err(err);
                }
            }
        } else {
            0
        };
        let total_len = base_len + delta_copied;

        Ok((
            StagedFile {
                path,
                file: stage_file,
                staged_len: total_len,
                append_mode: true,
                mode: mode & 0o7777,
                shared_with_deferred: false,
                seq_hasher: None,
            },
            base_len,
        ))
    }

    /// Atomically truncates or extends `target_path` to `new_len` via `.epochfs-promote.<pid>.<seq>`.
    pub fn atomic_truncate_file(
        &self,
        target_path: &Path,
        new_len: u64,
        mode: u32,
        fsync: bool,
    ) -> io::Result<()> {
        self.atomic_truncate_file_inner(target_path, new_len, mode, fsync, None, None)?;
        Ok(())
    }

    /// Atomically truncates or extends `target_path` to `new_len` while persisting the resulting
    /// payload in `cas`, falling back to `before_hash` when `target_path` is unreadable.
    pub fn atomic_truncate_with_cas(
        &self,
        target_path: &Path,
        new_len: u64,
        mode: u32,
        fsync: bool,
        cas: &CasStore,
        before_hash: Option<&ContentHash>,
    ) -> io::Result<PutOutcome> {
        let outcome = self.atomic_truncate_file_inner(
            target_path,
            new_len,
            mode,
            fsync,
            Some(cas),
            before_hash,
        )?;
        Ok(outcome.expect("CAS put outcome present when cas is Some"))
    }

    fn atomic_truncate_file_inner(
        &self,
        target_path: &Path,
        new_len: u64,
        mode: u32,
        fsync: bool,
        cas: Option<&CasStore>,
        before_hash: Option<&ContentHash>,
    ) -> io::Result<Option<PutOutcome>> {
        let parent = target_path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "target_path must have a parent directory",
            )
        })?;
        let src_meta = fs::symlink_metadata(target_path)?;
        if src_meta.file_type().is_symlink() {
            return Err(eloop_error());
        }
        let src_len = src_meta.len();
        let copy_len = src_len.min(new_len);
        let src = if copy_len > 0 {
            match open_readonly_nofollow(target_path) {
                Ok(file) => Some(file),
                Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                    if let (Some(cas_ref), Some(hash)) = (cas, before_hash) {
                        Some(cas_ref.open_object(hash).map_err(epoch_error_to_io)?)
                    } else {
                        return Err(err);
                    }
                }
                Err(err) => return Err(err),
            }
        } else {
            None
        };
        let target_mode = mode & 0o7777;
        let initial_mode = if cas.is_some() {
            target_mode | 0o400
        } else {
            target_mode
        };
        let _dir_guard = fsutil::TempWritableDirGuard::acquire(parent)?;
        let seq = self.next_promote_seq();
        let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq}", std::process::id()));
        let mut tmp_guard = PromoteTmpGuard {
            path: Some(tmp_path.clone()),
        };

        let tmp_file = open_new_nofollow(&tmp_path, false, true, initial_mode)?;
        #[cfg(unix)]
        if metadata_mode(&tmp_file.metadata()?) != initial_mode {
            set_file_permissions_io(&tmp_file, initial_mode)?;
        }

        let offset = if let Some(ref src_file) = src {
            copy_file_range_or_fallback(src_file, 0, &tmp_file, 0, Some(copy_len))?
        } else {
            0
        };
        if new_len > offset {
            tmp_file.set_len(new_len)?;
        }
        if fsync {
            tmp_file.sync_all()?;
        }
        let outcome = if let Some(cas_ref) = cas {
            Some(cas_ref.put_file(&tmp_path).map_err(epoch_error_to_io)?)
        } else {
            None
        };
        #[cfg(unix)]
        if metadata_mode(&tmp_file.metadata()?) != target_mode {
            set_file_permissions_io(&tmp_file, target_mode)?;
            if cas.is_some() && fsync {
                tmp_file.sync_all()?;
            }
        }
        drop(tmp_file);
        drop(src);

        replace_file_atomic(&tmp_path, target_path)?;
        tmp_guard.path = None;
        #[cfg(not(unix))]
        fsutil::set_path_mode(target_path, target_mode).map_err(epoch_error_to_io)?;

        if fsync {
            fsutil::fsync_dir(parent).map_err(epoch_error_to_io)?;
        }
        Ok(outcome)
    }
}

/// Incremental BLAKE3 state valid strictly for contiguous writes starting at offset `0`.
struct SequentialBlake3State {
    hasher: blake3::Hasher,
    hashed_len: u64,
}

impl SequentialBlake3State {
    fn new() -> Self {
        Self {
            hasher: blake3::Hasher::new(),
            hashed_len: 0,
        }
    }
}

impl fmt::Debug for SequentialBlake3State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SequentialBlake3State")
            .field("hashed_len", &self.hashed_len)
            .finish()
    }
}

/// Per-handle isolated staging file backed by `<state_dir>/staging/<fh>.stage`.
#[derive(Debug)]
pub struct StagedFile {
    path: PathBuf,
    file: File,
    staged_len: u64,
    append_mode: bool,
    mode: u32,
    shared_with_deferred: bool,
    seq_hasher: Option<SequentialBlake3State>,
}

impl StagedFile {
    /// Breaks any hardlink shared with a deferred `.pending` snapshot before mutating `<fh>.stage`.
    pub fn ensure_exclusive(&mut self) -> io::Result<()> {
        if !self.shared_with_deferred {
            return Ok(());
        }
        static STAGE_COW_SEQ: AtomicU64 = AtomicU64::new(1);
        let cow_id = STAGE_COW_SEQ.fetch_add(1, Ordering::Relaxed);
        let parent = self.path.parent().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "stage path missing parent")
        })?;
        let stem = self
            .path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("fh.stage");
        let tmp_cow = parent.join(format!(".cow-{cow_id}-{stem}"));
        let new_file = open_new_nofollow(&tmp_cow, true, true, 0o600)?;
        let offset =
            match copy_file_range_or_fallback(&self.file, 0, &new_file, 0, Some(self.staged_len)) {
                Ok(n) => n,
                Err(err) => {
                    drop(new_file);
                    let _ = remove_file_clearing_readonly(&tmp_cow);
                    return Err(err);
                }
            };
        if offset < self.staged_len
            && let Err(err) = new_file.set_len(self.staged_len)
        {
            drop(new_file);
            let _ = remove_file_clearing_readonly(&tmp_cow);
            return Err(err);
        }
        if let Err(err) = replace_file_atomic(&tmp_cow, &self.path) {
            drop(new_file);
            let _ = remove_file_clearing_readonly(&tmp_cow);
            return Err(err);
        }
        self.file = new_file;
        self.shared_with_deferred = false;
        Ok(())
    }
    /// Returns the underlying stage file descriptor.
    #[must_use]
    pub fn file(&self) -> &File {
        &self.file
    }

    /// Returns the `<fh>.stage` file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the tracked byte length of the staged file.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.staged_len
    }

    /// Returns `true` when the staged file is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.staged_len == 0
    }

    /// Returns the POSIX permission mode bits (`0o7777` masked).
    #[must_use]
    pub const fn mode(&self) -> u32 {
        self.mode
    }

    /// Updates the tracked POSIX permission mode bits for promotion.
    pub fn set_mode(&mut self, mode: u32) {
        self.mode = mode & 0o7777;
    }

    /// Returns `true` if `O_APPEND` semantics are active for this handle.
    #[must_use]
    pub const fn append_mode(&self) -> bool {
        self.append_mode
    }

    /// Reads up to `size` bytes starting at `offset` from `<fh>.stage`.
    pub fn read_at(&self, offset: u64, size: u32) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; size as usize];
        let mut total = 0usize;
        while total < buf.len() {
            match file_read_at(&self.file, &mut buf[total..], offset + total as u64) {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        buf.truncate(total);
        Ok(buf)
    }

    /// Writes `data` at `offset` (or at `staged_len` when `append_mode` is `true`).
    pub fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<usize> {
        self.ensure_exclusive()?;
        if data.is_empty() {
            return Ok(0);
        }
        let write_offset = if self.append_mode {
            self.staged_len
        } else {
            offset
        };
        let mut written = 0usize;
        while written < data.len() {
            match file_write_at(&self.file, &data[written..], write_offset + written as u64) {
                Ok(0) => {
                    if written > 0 {
                        let partial_end = write_offset + written as u64;
                        if partial_end > self.staged_len {
                            self.staged_len = partial_end;
                        }
                        self.seq_hasher = None;
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "short write to staging file",
                    ));
                }
                Ok(n) => written += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    if written > 0 {
                        let partial_end = write_offset + written as u64;
                        if partial_end > self.staged_len {
                            self.staged_len = partial_end;
                        }
                        self.seq_hasher = None;
                    }
                    return Err(err);
                }
            }
        }
        let end = write_offset + written as u64;
        if end > self.staged_len {
            self.staged_len = end;
        }
        if let Some(ref mut state) = self.seq_hasher {
            if write_offset == state.hashed_len {
                state.hasher.update(&data[..written]);
                state.hashed_len += written as u64;
            } else {
                self.seq_hasher = None;
            }
        }
        Ok(written)
    }

    /// Truncates or extends `<fh>.stage` to `new_len` bytes.
    pub fn set_len(&mut self, new_len: u64) -> io::Result<()> {
        self.ensure_exclusive()?;
        self.file.set_len(new_len)?;
        self.staged_len = new_len;
        if new_len == 0 {
            self.seq_hasher = Some(SequentialBlake3State::new());
        } else {
            self.seq_hasher = None;
        }
        Ok(())
    }

    /// Flushes `<fh>.stage` file data/metadata to disk.
    pub fn sync(&self, datasync: bool) -> io::Result<()> {
        if datasync {
            self.file.sync_data()
        } else {
            self.file.sync_all()
        }
    }

    /// Returns the verified `(ContentHash, staged_len)` when all bytes `[0..staged_len]` were
    /// written sequentially from offset `0`.
    #[must_use]
    pub fn sequential_blake3_hint(&self) -> Option<(ContentHash, u64)> {
        let state = self.seq_hasher.as_ref()?;
        if state.hashed_len != self.staged_len {
            return None;
        }
        Some((
            ContentHash::from_bytes(*state.hasher.finalize().as_bytes()),
            self.staged_len,
        ))
    }

    /// Stores the staged payload into `cas`, passing the verified streaming BLAKE3 hint when
    /// available so Linux `copy_file_range` skips post-copy full-file re-reads.
    pub fn store_in_cas(&self, cas: &CasStore) -> Result<PutOutcome> {
        if let Some((hash, size)) = self.sequential_blake3_hint() {
            cas.put_file_with_verified_hash(&self.path, hash, size)
        } else {
            cas.put_file(&self.path)
        }
    }

    /// Atomically promotes `<fh>.stage` over `lower_path` via
    /// `<lower_parent>/.epochfs-promote.<pid>.<seq>`, keeping `<fh>.stage` intact as a
    /// distinct inode so post-flush writes on shared fds never mutate `lower_path`.
    pub fn promote_to_lower(
        &self,
        mgr: &StagingManager,
        lower_path: &Path,
        eff_mode: Option<u32>,
        fsync: bool,
        atime: impl Into<PendingFileTime>,
        mtime: impl Into<PendingFileTime>,
    ) -> io::Result<()> {
        match self.promote_to_lower_outcome(mgr, lower_path, eff_mode, fsync, atime, mtime)? {
            PromoteOutcome::Complete => Ok(()),
            PromoteOutcome::ParentDirSyncFailed(err) => Err(err),
        }
    }

    pub(crate) fn promote_to_lower_outcome(
        &self,
        mgr: &StagingManager,
        lower_path: &Path,
        eff_mode: Option<u32>,
        fsync: bool,
        atime: impl Into<PendingFileTime>,
        mtime: impl Into<PendingFileTime>,
    ) -> io::Result<PromoteOutcome> {
        let lower_parent = lower_path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "lower_path must have a parent directory",
            )
        })?;
        let target_mode = eff_mode.unwrap_or(self.mode) & 0o7777;
        let seq = mgr.next_promote_seq();
        let tmp_path = lower_parent.join(format!("{PROMOTE_PREFIX}{}.{seq}", std::process::id()));

        let mut tmp_guard = PromoteTmpGuard {
            path: Some(tmp_path.clone()),
        };

        let tmp_file = open_new_nofollow(&tmp_path, false, true, target_mode)?;
        #[cfg(unix)]
        if metadata_mode(&tmp_file.metadata()?) != target_mode {
            set_file_permissions_io(&tmp_file, target_mode)?;
        }

        copy_file_range_or_fallback(&self.file, 0, &tmp_file, 0, None)?;

        let at = atime.into();
        let mt = mtime.into();
        apply_file_times(&tmp_file, at, mt)?;

        if fsync {
            tmp_file.sync_all()?;
        }
        drop(tmp_file);

        replace_file_atomic(&tmp_path, lower_path)?;
        tmp_guard.path = None;
        #[cfg(not(unix))]
        fsutil::set_path_mode(lower_path, target_mode).map_err(epoch_error_to_io)?;

        if fsync && let Err(err) = mgr.sync_parent_dir(lower_parent) {
            return Ok(PromoteOutcome::ParentDirSyncFailed(err));
        }
        Ok(PromoteOutcome::Complete)
    }

    /// Removes `<fh>.stage` from disk.
    pub fn discard(mut self) -> io::Result<()> {
        let path = std::mem::take(&mut self.path);
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        #[cfg(not(unix))]
        let _ = set_regular_readonly_non_unix(&path, false);
        fsutil::remove_if_exists(&path).map_err(epoch_error_to_io)
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.path.as_os_str().is_empty() {
            let _ = remove_file_clearing_readonly(&self.path);
        }
    }
}

pub(crate) struct PromoteTmpGuard {
    pub(crate) path: Option<PathBuf>,
}

impl Drop for PromoteTmpGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = remove_file_clearing_readonly(&path);
        }
    }
}

pub(crate) fn metadata_mode(meta: &fs::Metadata) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.mode() & 0o7777
    }
    #[cfg(not(unix))]
    {
        if meta.file_type().is_dir() {
            0o755
        } else if meta.permissions().readonly() {
            0o444
        } else {
            0o644
        }
    }
}

pub(crate) fn set_file_permissions_io(file: &File, mode: u32) -> io::Result<()> {
    fsutil::set_file_mode(file, mode & 0o7777).map_err(epoch_error_to_io)
}

#[cfg_attr(unix, allow(dead_code))]
fn remove_file_clearing_readonly_with<FIsReadonly, FClearReadonly, FRemove>(
    mut is_regular_readonly: FIsReadonly,
    mut clear_readonly: FClearReadonly,
    mut remove: FRemove,
) -> io::Result<()>
where
    FIsReadonly: FnMut() -> io::Result<bool>,
    FClearReadonly: FnMut() -> io::Result<()>,
    FRemove: FnMut() -> io::Result<()>,
{
    match remove() {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            if matches!(is_regular_readonly(), Ok(true)) {
                let _ = clear_readonly();
                remove()
            } else {
                Err(err)
            }
        }
        Err(err) => Err(err),
    }
}

#[cfg_attr(unix, allow(dead_code))]
fn replace_file_atomic_with<FIsReadonly, FSetReadonly, FRename>(
    mut dst_is_regular_readonly: FIsReadonly,
    mut set_dst_readonly: FSetReadonly,
    mut rename: FRename,
) -> io::Result<()>
where
    FIsReadonly: FnMut() -> io::Result<bool>,
    FSetReadonly: FnMut(bool) -> io::Result<()>,
    FRename: FnMut() -> io::Result<()>,
{
    match rename() {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            if matches!(dst_is_regular_readonly(), Ok(true)) {
                let _ = set_dst_readonly(false);
                match rename() {
                    Ok(()) => Ok(()),
                    Err(retry_err) => {
                        let _ = set_dst_readonly(true);
                        Err(retry_err)
                    }
                }
            } else {
                Err(err)
            }
        }
        Err(err) => Err(err),
    }
}

#[cfg(not(unix))]
fn is_regular_readonly_non_unix(path: &Path) -> io::Result<bool> {
    let meta = fs::symlink_metadata(path)?;
    Ok(!meta.file_type().is_symlink() && meta.is_file() && meta.permissions().readonly())
}

#[cfg(not(unix))]
fn set_regular_readonly_non_unix(path: &Path, readonly: bool) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Ok(());
    }
    let mut perms = meta.permissions();
    perms.set_readonly(readonly);
    fs::set_permissions(path, perms)
}

/// Removes `path`, transparently clearing Windows `FILE_ATTRIBUTE_READONLY` on regular files
/// when `DeleteFileW` fails with `PermissionDenied`.
pub(crate) fn remove_file_clearing_readonly(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::remove_file(path)
    }
    #[cfg(not(unix))]
    {
        remove_file_clearing_readonly_with(
            || is_regular_readonly_non_unix(path),
            || set_regular_readonly_non_unix(path, false),
            || fs::remove_file(path),
        )
    }
}

/// Atomically renames `from` over `to`, clearing Windows `FILE_ATTRIBUTE_READONLY` on an existing
/// regular `to` if `MoveFileExW` fails with `PermissionDenied` (and restoring it on retry failure).
pub(crate) fn replace_file_atomic(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::rename(from, to)
    }
    #[cfg(not(unix))]
    {
        replace_file_atomic_with(
            || is_regular_readonly_non_unix(to),
            |ro| set_regular_readonly_non_unix(to, ro),
            || fs::rename(from, to),
        )
    }
}

pub(crate) fn open_new_nofollow(
    path: &Path,
    read: bool,
    write: bool,
    mode: u32,
) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(read).write(write).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode & 0o7777);
    }
    #[cfg(not(unix))]
    let _ = mode;
    fsutil::open_nofollow(&mut opts);
    opts.open(path)
}

pub(crate) fn open_readonly_nofollow(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    opts.open(path)
}

pub(crate) fn file_read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut clone = file.try_clone()?;
        clone.seek(SeekFrom::Start(offset))?;
        clone.read(buf)
    }
}

pub(crate) fn file_write_at(file: &File, buf: &[u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut clone = file.try_clone()?;
        clone.seek(SeekFrom::Start(offset))?;
        clone.write(buf)
    }
}

#[cfg(all(test, target_os = "linux"))]
static STAGE_COPY_RANGE_BYTES: AtomicU64 = AtomicU64::new(0);

#[cfg(target_os = "linux")]
fn is_copy_file_range_fallback_errno(raw: i32) -> bool {
    matches!(
        raw,
        libc::EXDEV | libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP | libc::EPERM | libc::EBADF
    )
}

/// Copies up to `max_len` bytes (or until EOF when `None`) from `(src, src_offset)` to
/// `(dst, dst_offset)`, preferring Linux `libc::copy_file_range` with seamless 64 KiB
/// `STAGE_COPY_BUF` `pread`/`pwrite` fallback on `EXDEV | ENOSYS | EINVAL | EOPNOTSUPP | EPERM | EBADF`.
/// Never alters the seek position of `src` or `dst`.
fn copy_file_range_or_fallback(
    src: &File,
    src_offset: u64,
    dst: &File,
    dst_offset: u64,
    max_len: Option<u64>,
) -> io::Result<u64> {
    copy_file_range_or_fallback_with_hook(src, src_offset, dst, dst_offset, max_len, None)
}

fn copy_file_range_or_fallback_with_hook(
    src: &File,
    src_offset: u64,
    dst: &File,
    dst_offset: u64,
    max_len: Option<u64>,
    #[allow(unused_variables)] injected_cfr_errno: Option<i32>,
) -> io::Result<u64> {
    let mut copied = 0u64;

    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        const CFR_CHUNK: u64 = 16 * 1024 * 1024;
        loop {
            let chunk = match max_len {
                Some(limit) if copied >= limit => return Ok(copied),
                Some(limit) => (limit - copied).min(CFR_CHUNK) as usize,
                None => CFR_CHUNK as usize,
            };
            if let Some(raw) = injected_cfr_errno {
                if is_copy_file_range_fallback_errno(raw) {
                    break;
                }
                return Err(io::Error::from_raw_os_error(raw));
            }
            let Ok(mut off_in) = i64::try_from(src_offset.saturating_add(copied)) else {
                break;
            };
            let Ok(mut off_out) = i64::try_from(dst_offset.saturating_add(copied)) else {
                break;
            };
            // SAFETY: `src` and `dst` are valid open descriptors; `off_in`/`off_out` are valid pointers.
            let n = unsafe {
                libc::copy_file_range(
                    src.as_raw_fd(),
                    &mut off_in,
                    dst.as_raw_fd(),
                    &mut off_out,
                    chunk,
                    0,
                )
            };
            if n == 0 {
                return Ok(copied);
            }
            if n > 0 {
                copied += n as u64;
                #[cfg(test)]
                STAGE_COPY_RANGE_BYTES.fetch_add(n as u64, Ordering::Relaxed);
                continue;
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(raw) if is_copy_file_range_fallback_errno(raw) => break,
                _ => return Err(err),
            }
        }
    }

    let mut buf = [0u8; STAGE_COPY_BUF];
    loop {
        let want = match max_len {
            Some(limit) if copied >= limit => break,
            Some(limit) => ((limit - copied) as usize).min(STAGE_COPY_BUF),
            None => STAGE_COPY_BUF,
        };
        match file_read_at(src, &mut buf[..want], src_offset + copied) {
            Ok(0) => break,
            Ok(n) => {
                let mut written = 0usize;
                while written < n {
                    match file_write_at(dst, &buf[written..n], dst_offset + copied + written as u64)
                    {
                        Ok(0) => {
                            return Err(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "short write during staging copy fallback",
                            ));
                        }
                        Ok(w) => written += w,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(err) => return Err(err),
                    }
                }
                copied += n as u64;
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(copied)
}

pub(crate) fn apply_file_times(
    file: &File,
    atime: PendingFileTime,
    mtime: PendingFileTime,
) -> io::Result<()> {
    if atime.is_omit() && mtime.is_omit() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let times = [atime.to_libc_timespec(), mtime.to_libc_timespec()];
        // SAFETY: `file.as_raw_fd()` is a valid open file descriptor and `times` has 2 initialized elements.
        let rc = unsafe { libc::futimens(file.as_raw_fd(), times.as_ptr()) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let mut ft = fs::FileTimes::new();
        if let Some(at) = atime.to_system_time() {
            ft = ft.set_accessed(at);
        }
        if let Some(mt) = mtime.to_system_time() {
            ft = ft.set_modified(mt);
        }
        file.set_times(ft)
    }
}

fn eloop_error() -> io::Error {
    #[cfg(unix)]
    {
        io::Error::from_raw_os_error(libc::ELOOP)
    }
    #[cfg(not(unix))]
    {
        io::Error::new(io::ErrorKind::InvalidInput, "refusing symlink target")
    }
}

fn clean_leftover_stage_files(staging_dir: &Path) -> Result<()> {
    for entry in fs::read_dir(staging_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("stage")
            && entry.file_type()?.is_file()
        {
            fsutil::remove_if_exists(&path)?;
        }
    }
    Ok(())
}

fn clean_leftover_deferred_files(deferred_dir: &Path) -> Result<()> {
    for entry in fs::read_dir(deferred_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("pending")
            && entry.file_type()?.is_file()
        {
            fsutil::remove_if_exists(&path)?;
        }
    }
    Ok(())
}

fn format_deferred_safe_key(rel_path: &RelPath, seq: u64) -> String {
    let mut stem = String::with_capacity(48);
    for ch in rel_path.as_str().chars() {
        if stem.len() >= 48 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            stem.push(ch);
        } else if ch == '/' {
            stem.push_str("__");
        } else {
            stem.push('_');
        }
    }
    while stem.starts_with('.') {
        stem.remove(0);
    }
    if stem.is_empty() {
        stem.push_str("file");
    }
    let path_tag = &ContentHash::of(rel_path.as_str().as_bytes()).to_hex()[..12];
    format!("{stem}-{path_tag}-{seq}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas::CasConfig;

    #[test]
    fn open_cleans_leftover_stage_files_and_enforces_0700() {
        let dir = tempfile::TempDir::new().unwrap();
        let stage_dir = dir.path().join("staging");
        fs::create_dir_all(&stage_dir).unwrap();
        fs::write(stage_dir.join("11.stage"), b"stale").unwrap();
        fs::write(stage_dir.join("keep.txt"), b"unrelated").unwrap();

        let mgr = StagingManager::open(dir.path()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(mgr.staging_dir())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        let _ = mgr.staging_dir();
        assert!(!stage_dir.join("11.stage").exists());
        assert!(stage_dir.join("keep.txt").exists());
    }

    #[cfg(unix)]
    #[test]
    fn open_rejects_symlinked_staging_dir() {
        let dir = tempfile::TempDir::new().unwrap();
        let target = dir.path().join("real_target");
        fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, dir.path().join("staging")).unwrap();

        assert!(StagingManager::open(dir.path()).is_err());
    }

    #[test]
    fn append_mode_ignores_stale_kernel_offset_and_promotes_separate_inodes() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let lower_path = lower_dir.join("notes.txt");
        fs::write(&lower_path, b"v1\n").unwrap();

        let mgr = StagingManager::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        let lower_file = File::open(&lower_path).unwrap();
        let mut staged = mgr.materialize_from_file(7, &lower_file, true).unwrap();
        assert_eq!(staged.len(), 3);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(staged.path()).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        // Even with offset=0 (typical under FOPEN_DIRECT_IO + O_APPEND), append_mode appends at staged_len.
        staged.write_at(0, b"line2\n").unwrap();
        staged.write_at(1, b"line3\n").unwrap();
        assert_eq!(staged.len(), 15);
        assert_eq!(staged.read_at(0, 64).unwrap(), b"v1\nline2\nline3\n");

        // Lower file remains untouched before promotion.
        assert_eq!(fs::read(&lower_path).unwrap(), b"v1\n");

        // Promote to lower and store in CAS: verify 3 distinct inodes!
        let cas_out = staged.store_in_cas(&cas).unwrap();
        assert_eq!(cas_out.hash, ContentHash::of(b"v1\nline2\nline3\n"));
        staged
            .promote_to_lower(
                &mgr,
                &lower_path,
                Some(0o640),
                true,
                PendingFileTime::Exact {
                    secs: 1_700_000_111,
                    nsecs: 0,
                },
                PendingFileTime::Exact {
                    secs: 1_700_000_222,
                    nsecs: 0,
                },
            )
            .unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let lower_meta = fs::metadata(&lower_path).unwrap();
            assert_eq!(lower_meta.permissions().mode() & 0o777, 0o640);
            assert_eq!(lower_meta.atime(), 1_700_000_111);
            assert_eq!(lower_meta.mtime(), 1_700_000_222);

            let stage_ino = fs::metadata(staged.path()).unwrap().ino();
            let lower_ino = lower_meta.ino();
            let cas_ino = fs::metadata(cas.object_path(&cas_out.hash)).unwrap().ino();
            assert_ne!(stage_ino, lower_ino);
            assert_ne!(stage_ino, cas_ino);
            assert_ne!(lower_ino, cas_ino);
        }
        assert_eq!(fs::read(&lower_path).unwrap(), b"v1\nline2\nline3\n");

        // Post-flush write on the same staged handle must NOT mutate the already promoted lower_path or CAS!
        staged.write_at(0, b"post-flush\n").unwrap();
        assert_eq!(fs::read(&lower_path).unwrap(), b"v1\nline2\nline3\n");
        assert_eq!(cas.get(&cas_out.hash).unwrap(), b"v1\nline2\nline3\n");

        let stage_path = staged.path().to_path_buf();
        staged.discard().unwrap();
        assert!(!stage_path.exists());
    }

    #[test]
    fn create_empty_and_set_len_work_and_pending_file_time_roundtrips() {
        let dir = tempfile::TempDir::new().unwrap();
        let mgr = StagingManager::open(dir.path()).unwrap();

        let mut staged = mgr.create_empty(99, false, 0o644).unwrap();
        staged.write_at(0, b"abcdef").unwrap();
        assert_eq!(staged.len(), 6);
        staged.set_len(3).unwrap();
        assert_eq!(staged.len(), 3);
        assert_eq!(staged.read_at(0, 16).unwrap(), b"abc");
        staged.set_len(5).unwrap();
        assert_eq!(staged.len(), 5);
        assert_eq!(staged.read_at(0, 16).unwrap(), b"abc\0\0");

        let post_epoch = UNIX_EPOCH + Duration::new(1_700_000_333, 123_456_789);
        // Windows `SystemTime` stores 100ns FILETIME ticks, truncating sub-100ns digits.
        #[cfg(windows)]
        let expected_post_nsecs = 123_456_700;
        #[cfg(not(windows))]
        let expected_post_nsecs = 123_456_789;
        let post_pft = PendingFileTime::from_system_time(post_epoch);
        assert_eq!(
            post_pft,
            PendingFileTime::Exact {
                secs: 1_700_000_333,
                nsecs: expected_post_nsecs,
            }
        );
        assert_eq!(post_pft.to_system_time(), Some(post_epoch));
        let pre_epoch = UNIX_EPOCH - Duration::new(5, 250_000_000);
        let pft = PendingFileTime::from_system_time(pre_epoch);
        assert_eq!(
            pft,
            PendingFileTime::Exact {
                secs: -6,
                nsecs: 750_000_000,
            }
        );
        assert_eq!(pft.to_system_time(), Some(pre_epoch));
    }

    #[cfg(unix)]
    #[test]
    fn atomic_truncate_with_cas_supports_unreadable_modes() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let mgr = StagingManager::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        let p200 = lower_dir.join("mode200.bin");
        fs::write(&p200, b"0123456789").unwrap();
        let seed_out = cas.put_file(&p200).unwrap();
        fs::set_permissions(&p200, fs::Permissions::from_mode(0o200)).unwrap();

        let shrink_out = mgr
            .atomic_truncate_with_cas(&p200, 4, 0o200, true, &cas, Some(&seed_out.hash))
            .unwrap();
        assert_eq!(shrink_out.size, 4);
        assert_eq!(shrink_out.hash, ContentHash::of(b"0123"));
        assert_eq!(
            fs::metadata(&p200).unwrap().permissions().mode() & 0o7777,
            0o200
        );
        assert_eq!(cas.get(&shrink_out.hash).unwrap(), b"0123");
        fs::set_permissions(&p200, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(fs::read(&p200).unwrap(), b"0123");

        let p000 = lower_dir.join("mode000.bin");
        fs::write(&p000, b"").unwrap();
        fs::set_permissions(&p000, fs::Permissions::from_mode(0o000)).unwrap();
        let ext_out = mgr
            .atomic_truncate_with_cas(&p000, 5, 0o000, true, &cas, None)
            .unwrap();
        assert_eq!(ext_out.size, 5);
        assert_eq!(ext_out.hash, ContentHash::of(b"\0\0\0\0\0"));
        assert_eq!(
            fs::metadata(&p000).unwrap().permissions().mode() & 0o7777,
            0o000
        );
        assert_eq!(cas.get(&ext_out.hash).unwrap(), b"\0\0\0\0\0");
    }

    #[test]
    fn alloc_fh_is_globally_unique_and_starts_at_one() {
        use std::collections::HashSet;
        use std::sync::Arc;
        use std::thread;

        let dir = tempfile::TempDir::new().unwrap();
        let mgr = Arc::new(StagingManager::open(dir.path()).unwrap());
        assert_eq!(mgr.alloc_fh(), 1);
        assert_eq!(mgr.alloc_fh(), 2);

        let threads: Vec<_> = (0..8)
            .map(|_| {
                let m = Arc::clone(&mgr);
                thread::spawn(move || {
                    let mut ids = Vec::with_capacity(64);
                    for _ in 0..64 {
                        let fh = m.alloc_fh();
                        let mut st = m.create_empty(fh, false, 0o600).unwrap();
                        st.write_at(0, format!("fh={fh}").as_bytes()).unwrap();
                        assert_eq!(st.read_at(0, 32).unwrap(), format!("fh={fh}").as_bytes());
                        st.discard().unwrap();
                        ids.push(fh);
                    }
                    ids
                })
            })
            .collect();

        let mut seen = HashSet::from([1u64, 2u64]);
        for t in threads {
            for fh in t.join().unwrap() {
                assert!(seen.insert(fh), "duplicate fh allocated: {fh}");
            }
        }
        assert_eq!(seen.len(), 2 + 8 * 64);
    }

    #[test]
    fn sequential_blake3_state_tracks_contiguous_writes_and_invalidates_nonsequential_mutations() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let mgr = StagingManager::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        // 1. Contiguous sequential append from offset 0 across multiple chunks + intermediate flush check.
        let mut st = mgr.create_empty(100, false, 0o644).unwrap();
        assert_eq!(st.sequential_blake3_hint(), Some((ContentHash::of(b""), 0)));
        let chunk1: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let chunk2: Vec<u8> = (0..150_000u32).map(|i| ((i * 7) % 239) as u8).collect();
        st.write_at(0, &chunk1).unwrap();
        assert_eq!(
            st.sequential_blake3_hint(),
            Some((ContentHash::of(&chunk1), chunk1.len() as u64))
        );
        st.write_at(chunk1.len() as u64, &chunk2).unwrap();
        let mut full = chunk1.clone();
        full.extend_from_slice(&chunk2);
        let expected_full = ContentHash::of(&full);
        assert_eq!(
            st.sequential_blake3_hint(),
            Some((expected_full, full.len() as u64))
        );
        let out1 = st.store_in_cas(&cas).unwrap();
        assert_eq!(out1.hash, expected_full);
        assert_eq!(out1.size, full.len() as u64);
        assert!(!out1.deduped);
        assert!(cas.verify(&out1.hash).unwrap());
        #[cfg(target_os = "linux")]
        assert_eq!(
            cas.post_copy_reread_count(),
            0,
            "sequential StagedFile must skip CAS post-copy re-read"
        );
        // Second store with identical content hits CAS dedup!
        let out2 = st.store_in_cas(&cas).unwrap();
        assert!(out2.deduped);
        assert_eq!(out2.hash, expected_full);

        // 2. Random backward overwrite invalidates streaming hasher immediately; CAS still gets exact hash!
        st.write_at(128, b"OVERWRITE").unwrap();
        assert_eq!(st.sequential_blake3_hint(), None);
        full[128..137].copy_from_slice(b"OVERWRITE");
        let out_ow = st.store_in_cas(&cas).unwrap();
        assert_eq!(out_ow.hash, ContentHash::of(&full));
        assert!(cas.verify(&out_ow.hash).unwrap());

        // 3. truncate(0) resets to fresh 0-byte hasher; sequential writes resume cleanly!
        st.set_len(0).unwrap();
        assert_eq!(st.sequential_blake3_hint(), Some((ContentHash::of(b""), 0)));
        st.write_at(0, b"hello").unwrap();
        st.write_at(5, b"-world").unwrap();
        assert_eq!(
            st.sequential_blake3_hint(),
            Some((ContentHash::of(b"hello-world"), 11))
        );

        // 4. Sparse hole (offset > hashed_len) invalidates streaming hasher immediately!
        st.write_at(16, b"tail").unwrap();
        assert_eq!(st.sequential_blake3_hint(), None);
        let expected_sparse = b"hello-world\0\0\0\0\0tail";
        let out_sp = st.store_in_cas(&cas).unwrap();
        assert_eq!(out_sp.hash, ContentHash::of(expected_sparse));
        assert_eq!(out_sp.size, expected_sparse.len() as u64);

        // 5. Partial non-zero truncate (both shrink & extend) invalidates streaming hasher!
        st.set_len(0).unwrap();
        st.write_at(0, b"abcdefghij").unwrap();
        assert!(st.sequential_blake3_hint().is_some());
        st.set_len(4).unwrap();
        assert_eq!(st.sequential_blake3_hint(), None);
        assert_eq!(
            st.store_in_cas(&cas).unwrap().hash,
            ContentHash::of(b"abcd")
        );
        st.set_len(0).unwrap();
        st.write_at(0, b"ab").unwrap();
        assert!(st.sequential_blake3_hint().is_some());
        st.set_len(6).unwrap();
        assert_eq!(st.sequential_blake3_hint(), None);
        assert_eq!(
            st.store_in_cas(&cas).unwrap().hash,
            ContentHash::of(b"ab\0\0\0\0")
        );

        // 6. Unhashed rebase invalidates streaming hasher and still hashes accurately!
        let base_path = dir.path().join("base.bin");
        fs::write(&base_path, b"BASE-").unwrap();
        let base_file = File::open(&base_path).unwrap();
        let mut app_st = mgr.create_empty(101, true, 0o644).unwrap();
        app_st.write_at(0, b"DELTA").unwrap();
        let (rebased, base_len) = mgr
            .rebase_append_stage(Some(&base_file), &app_st, 0, 0o644)
            .unwrap();
        assert_eq!(base_len, 5);
        assert_eq!(rebased.sequential_blake3_hint(), None);
        assert_eq!(
            rebased.store_in_cas(&cas).unwrap().hash,
            ContentHash::of(b"BASE-DELTA")
        );
    }

    #[test]
    fn copy_file_range_staging_paths_keep_distinct_inodes_and_fallback_cleanly() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        let mgr = StagingManager::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        let seed: Vec<u8> = (0..300_000u32).map(|i| ((i * 13) % 251) as u8).collect();
        let lower_path = lower_dir.join("big.bin");
        fs::write(&lower_path, &seed).unwrap();
        let lower_file = File::open(&lower_path).unwrap();

        // 1. materialize_from_file + promote_to_lower_outcome + CAS -> 3 distinct inodes, 0400 CAS.
        let mut st = mgr.materialize_from_file(201, &lower_file, true).unwrap();
        assert_eq!(st.sequential_blake3_hint(), None);
        st.write_at(0, b"-APPENDED").unwrap();
        let mut expected = seed.clone();
        expected.extend_from_slice(b"-APPENDED");
        let cas_out = st.store_in_cas(&cas).unwrap();
        assert_eq!(cas_out.hash, ContentHash::of(&expected));
        st.promote_to_lower(
            &mgr,
            &lower_path,
            Some(0o640),
            true,
            PendingFileTime::Omit,
            PendingFileTime::Omit,
        )
        .unwrap();
        assert_eq!(fs::read(&lower_path).unwrap(), expected);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let s_ino = fs::metadata(st.path()).unwrap().ino();
            let l_ino = fs::metadata(&lower_path).unwrap().ino();
            let c_meta = fs::metadata(cas.object_path(&cas_out.hash)).unwrap();
            assert_ne!(s_ino, l_ino);
            assert_ne!(s_ino, c_meta.ino());
            assert_ne!(l_ino, c_meta.ino());
            assert_eq!(c_meta.permissions().mode() & 0o777, 0o400);
        }

        // 2. rebase_append_stage copies >256 KiB cleanly.
        let base_file = File::open(&lower_path).unwrap();
        let mut delta_st = mgr.create_empty(202, true, 0o644).unwrap();
        let delta = vec![0x5Au8; 100_000];
        delta_st.write_at(0, &delta).unwrap();
        let (rebased, base_len) = mgr
            .rebase_append_stage(Some(&base_file), &delta_st, 0, 0o644)
            .unwrap();
        assert_eq!(base_len, expected.len() as u64);
        assert_eq!(rebased.len(), (expected.len() + delta.len()) as u64);
        let mut rebased_expected = expected.clone();
        rebased_expected.extend_from_slice(&delta);
        assert_eq!(
            rebased.store_in_cas(&cas).unwrap().hash,
            ContentHash::of(&rebased_expected)
        );

        // 3. atomic_truncate_with_cas (shrink then extend) copies cleanly.
        let trunc_out = mgr
            .atomic_truncate_with_cas(&lower_path, 150_000, 0o640, true, &cas, Some(&cas_out.hash))
            .unwrap();
        assert_eq!(trunc_out.size, 150_000);
        assert_eq!(trunc_out.hash, ContentHash::of(&expected[..150_000]));
        assert_eq!(fs::read(&lower_path).unwrap(), &expected[..150_000]);

        let ext_out = mgr
            .atomic_truncate_with_cas(
                &lower_path,
                150_032,
                0o640,
                true,
                &cas,
                Some(&trunc_out.hash),
            )
            .unwrap();
        assert_eq!(ext_out.size, 150_032);
        let mut ext_expected = expected[..150_000].to_vec();
        ext_expected.extend_from_slice(&[0u8; 32]);
        assert_eq!(ext_out.hash, ContentHash::of(&ext_expected));

        // 4. On Linux, verify copy_file_range was actively used AND all 6 fallback errnos seamlessly fall back.
        #[cfg(target_os = "linux")]
        {
            assert!(
                STAGE_COPY_RANGE_BYTES.load(Ordering::Relaxed) >= 300_000,
                "staging operations must exercise Linux copy_file_range"
            );
            let src_f = File::open(&lower_path).unwrap();
            for raw in [
                libc::EXDEV,
                libc::ENOSYS,
                libc::EINVAL,
                libc::EOPNOTSUPP,
                libc::EPERM,
                libc::EBADF,
            ] {
                let dst_path = dir.path().join(format!("fb_{raw}.bin"));
                let dst_f = open_new_nofollow(&dst_path, true, true, 0o600).unwrap();
                let n = copy_file_range_or_fallback_with_hook(
                    &src_f,
                    1024,
                    &dst_f,
                    0,
                    Some(100_000),
                    Some(raw),
                )
                .unwrap();
                assert_eq!(n, 100_000);
                assert_eq!(fs::read(&dst_path).unwrap(), &ext_expected[1024..101_024]);
            }
        }
    }

    #[test]
    fn non_unix_readonly_remove_and_atomic_replace_clear_readonly_and_restore_on_error() {
        use std::cell::Cell;

        // 1. Removing a FILE_ATTRIBUTE_READONLY regular file clears readonly and retries DeleteFileW.
        let readonly = Cell::new(true);
        let removed = Cell::new(false);
        remove_file_clearing_readonly_with(
            || Ok(readonly.get()),
            || {
                readonly.set(false);
                Ok(())
            },
            || {
                if readonly.get() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "DeleteFileW denied on readonly",
                    ));
                }
                removed.set(true);
                Ok(())
            },
        )
        .expect("readonly regular file must be removed after clearing readonly");
        assert!(!readonly.get());
        assert!(removed.get());

        // 2. Non-readonly PermissionDenied (e.g. dir ACL or symlink) propagates without clearing.
        let clear_called = Cell::new(false);
        let err = remove_file_clearing_readonly_with(
            || Ok(false),
            || {
                clear_called.set(true);
                Ok(())
            },
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "acl")),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(!clear_called.get());

        // 3. Atomic replace over an existing FILE_ATTRIBUTE_READONLY dst clears readonly and succeeds.
        let dst_readonly = Cell::new(true);
        let renamed = Cell::new(false);
        replace_file_atomic_with(
            || Ok(dst_readonly.get()),
            |ro| {
                dst_readonly.set(ro);
                Ok(())
            },
            || {
                if dst_readonly.get() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "MoveFileExW denied on readonly dst",
                    ));
                }
                renamed.set(true);
                Ok(())
            },
        )
        .expect("atomic replace over readonly dst must clear readonly and retry");
        assert!(!dst_readonly.get());
        assert!(renamed.get());

        // 4. If retry rename still fails (e.g. file locked), dst readonly is restored.
        let dst_readonly = Cell::new(true);
        let attempts = Cell::new(0usize);
        let err = replace_file_atomic_with(
            || Ok(dst_readonly.get()),
            |ro| {
                dst_readonly.set(ro);
                Ok(())
            },
            || {
                let n = attempts.get();
                attempts.set(n + 1);
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "sharing violation",
                ))
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(attempts.get(), 2);
        assert!(
            dst_readonly.get(),
            "failed rename retry must restore dst readonly bit"
        );
    }
}
