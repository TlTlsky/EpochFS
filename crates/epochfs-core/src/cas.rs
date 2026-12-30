//! BLAKE3 content-addressed object store (`tmp -> fsync -> link`) and deduplication.
//!
//! Layout inside `<state_dir>`:
//! - `cas/` (`0700`): sharded immutable object store
//! - `cas/tmp/` (`0700`): staging area for `<pid>-<nanos>-<seq>.part` files
//! - `cas/<xx>/<64-hex>` (`0400`): content-addressed object keyed by lowercase BLAKE3 hex digest
//!
//! Files larger than [`CasConfig::large_file_threshold`] (default 64 MiB) are hashed only so
//! callers can record metadata-only markers without copying their payload bytes.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::failpoint;
use crate::fsutil;
use crate::model::{ContentHash, EpochError, Result};

/// Default threshold above which files are metadata-hashed only and not copied into CAS (64 MiB).
pub const DEFAULT_LARGE_FILE_THRESHOLD: u64 = 64 * 1024 * 1024;

const STREAM_BUF_SIZE: usize = 64 * 1024;
/// Files up to this size are read into memory once by [`CasStore::put_file`] (dedup without temp).
const SMALL_FILE_MAX: usize = STREAM_BUF_SIZE;
const DIR_MODE: u32 = 0o700;
#[cfg(unix)]
const TMP_FILE_MODE: u32 = 0o600;
const OBJECT_FILE_MODE: u32 = 0o400;

static TMP_PART_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Configuration parameters for [`CasStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CasConfig {
    /// Maximum payload size (in bytes) stored as a physical CAS object.
    pub large_file_threshold: u64,
}

impl CasConfig {
    /// Creates a configuration with the given `large_file_threshold` in bytes.
    #[must_use]
    pub const fn new(large_file_threshold: u64) -> Self {
        Self {
            large_file_threshold,
        }
    }
}

impl Default for CasConfig {
    fn default() -> Self {
        Self::new(DEFAULT_LARGE_FILE_THRESHOLD)
    }
}

/// Result of inserting bytes or a file into [`CasStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutOutcome {
    /// BLAKE3 digest of the full input payload.
    pub hash: ContentHash,
    /// Total input size in bytes.
    pub size: u64,
    /// `true` if the object was already present in CAS before this insert completed.
    pub deduped: bool,
    /// `true` if the object bytes are stored in CAS; `false` when skipped due to threshold.
    pub stored: bool,
}

impl PutOutcome {
    const fn stored(hash: ContentHash, size: u64, deduped: bool) -> Self {
        Self {
            hash,
            size,
            deduped,
            stored: true,
        }
    }

    const fn skipped(hash: ContentHash, size: u64) -> Self {
        Self {
            hash,
            size,
            deduped: false,
            stored: false,
        }
    }
}

/// Immutable BLAKE3 content-addressed object store under `<state_dir>/cas/`.
#[derive(Debug, Clone)]
pub struct CasStore {
    cas_dir: PathBuf,
    tmp_dir: PathBuf,
    cfg: CasConfig,
    /// 256-bit mask of `00..ff` shard directories linked via `put_file_deferred_shard_sync`
    /// awaiting batched `fsync_dir` prior to the next group-commit WAL `fsync`.
    dirty_shards: std::sync::Arc<[AtomicU64; 4]>,
    #[cfg(test)]
    post_copy_rereads: std::sync::Arc<AtomicU64>,
}

impl CasStore {
    /// Opens or initializes `<state_dir>/cas/` and `<state_dir>/cas/tmp/` with mode `0700`.
    pub fn open(state_dir: impl AsRef<Path>, cfg: CasConfig) -> Result<Self> {
        let state_dir = state_dir.as_ref();
        fsutil::ensure_private_dir(state_dir, DIR_MODE)?;

        let cas_dir = state_dir.join("cas");
        let tmp_dir = cas_dir.join("tmp");
        fsutil::ensure_private_dir(&cas_dir, DIR_MODE)?;
        fsutil::ensure_private_dir(&tmp_dir, DIR_MODE)?;
        Ok(Self {
            cas_dir,
            tmp_dir,
            cfg,
            dirty_shards: std::sync::Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
            #[cfg(test)]
            post_copy_rereads: std::sync::Arc::new(AtomicU64::new(0)),
        })
    }

    /// Constructs a read-only [`CasStore`] view without creating or modifying directories.
    #[must_use]
    pub fn open_read_only(state_dir: impl AsRef<Path>, cfg: CasConfig) -> Self {
        let cas_dir = state_dir.as_ref().join("cas");
        let tmp_dir = cas_dir.join("tmp");
        Self {
            cas_dir,
            tmp_dir,
            cfg,
            dirty_shards: std::sync::Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
            #[cfg(test)]
            post_copy_rereads: std::sync::Arc::new(AtomicU64::new(0)),
        }
    }

    /// Returns the active store configuration.
    #[must_use]
    pub const fn config(&self) -> &CasConfig {
        &self.cfg
    }

    /// Returns the `<state_dir>/cas` root directory path.
    #[must_use]
    pub fn cas_dir(&self) -> &Path {
        &self.cas_dir
    }

    /// Returns the `<state_dir>/cas/tmp` staging directory path.
    #[must_use]
    pub fn tmp_dir(&self) -> &Path {
        &self.tmp_dir
    }

    /// Computes the canonical sharded object path `cas/<first 2 hex>/<64 hex>` for `hash`.
    #[must_use]
    pub fn object_path(&self, hash: &ContentHash) -> PathBuf {
        let hex = hash.to_hex();
        self.cas_dir.join(&hex[..2]).join(&hex)
    }

    /// Returns `true` if the CAS object for `hash` exists on disk as a regular non-symlink file.
    #[must_use]
    pub fn contains(&self, hash: &ContentHash) -> bool {
        fsutil::is_regular_file(&self.object_path(hash)).unwrap_or(false)
    }

    /// Stores an in-memory byte slice using atomic `tmp -> fsync -> link` durability.
    pub fn put_bytes(&self, data: &[u8]) -> Result<PutOutcome> {
        self.put_bytes_inner(data, true)
    }

    /// Streams `path` in a single pass into `cas/tmp/<unique>.part` while computing its BLAKE3
    /// digest, then `sync_all`s and atomically promotes (or deduplicates) the object.
    ///
    /// Files up to [`SMALL_FILE_MAX`] are read once into memory so a dedup hit creates no temp file.
    pub fn put_file(&self, path: &Path) -> Result<PutOutcome> {
        self.put_file_inner(path, true)
    }

    /// Like [`Self::put_file`], but with a caller-known `(hash, size)`: above-threshold sizes are
    /// skipped and already-stored hashes deduplicated in `O(1)` without opening `path`; otherwise the
    /// bytes are copied (Linux `copy_file_range` when possible) and the object is keyed by the BLAKE3
    /// of the bytes actually copied, so a stale hint can never mislabel content.
    pub fn put_file_with_hint(
        &self,
        path: &Path,
        known_hash: Option<(ContentHash, u64)>,
    ) -> Result<PutOutcome> {
        self.put_file_with_hint_inner(path, known_hash, true, false)
    }

    /// Like [`Self::put_file_with_hint`], for a caller-verified `(hash, expected_size)` (e.g.
    /// from [`crate::staging::StagedFile::sequential_blake3_hint`]) so Linux `copy_file_range`
    /// can skip the post-copy `seek(0)` full-file re-read when exact copied length matches.
    pub fn put_file_with_verified_hash(
        &self,
        path: &Path,
        hash: ContentHash,
        expected_size: u64,
    ) -> Result<PutOutcome> {
        self.put_file_with_hint_inner(path, Some((hash, expected_size)), true, true)
    }

    pub(crate) fn put_file_with_verified_hash_deferred_shard_sync(
        &self,
        path: &Path,
        hash: ContentHash,
        expected_size: u64,
    ) -> Result<PutOutcome> {
        self.put_file_with_hint_inner(path, Some((hash, expected_size)), false, true)
    }

    #[cfg(test)]
    pub(crate) fn post_copy_reread_count(&self) -> u64 {
        self.post_copy_rereads.load(Ordering::Relaxed)
    }

    /// Stores `path` into `cas/` with immediate `0400` file-data `sync_all()`, deferring the
    /// shard directory `fsync_dir` to [`Self::sync_dirty_shards`] right before the group-commit
    /// leader writes/syncs `wal.log`.
    pub(crate) fn put_file_deferred_shard_sync(
        &self,
        path: &Path,
        known_hash: Option<(ContentHash, u64)>,
    ) -> Result<PutOutcome> {
        self.put_file_with_hint_inner(path, known_hash, false, false)
    }

    /// `fsync`s all shard directories dirtied via [`Self::put_file_deferred_shard_sync`].
    /// Re-marks any shard whose `fsync_dir` fails so no pending directory sync is ever lost.
    pub(crate) fn sync_dirty_shards(&self) -> Result<()> {
        for (word_idx, slot) in self.dirty_shards.iter().enumerate() {
            let mut bits = slot.swap(0, Ordering::AcqRel);
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                let mask = 1u64 << bit;
                bits &= !mask;
                let shard_byte = (word_idx * 64 + bit) as u8;
                let shard_dir = self.cas_dir.join(format!("{shard_byte:02x}"));
                if let Err(err) = fsutil::fsync_dir(&shard_dir) {
                    slot.fetch_or(mask | bits, Ordering::Release);
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    fn mark_shard_dirty(&self, hash: &ContentHash) {
        let shard = hash.as_bytes()[0] as usize;
        self.dirty_shards[shard / 64].fetch_or(1u64 << (shard % 64), Ordering::Release);
    }

    fn sync_shard_if_dirty(&self, hash: &ContentHash) -> Result<()> {
        let shard = hash.as_bytes()[0] as usize;
        let slot = &self.dirty_shards[shard / 64];
        let mask = 1u64 << (shard % 64);
        if (slot.load(Ordering::Acquire) & mask) != 0
            && (slot.fetch_and(!mask, Ordering::AcqRel) & mask) != 0
        {
            let shard_dir = self.cas_dir.join(format!("{shard:02x}"));
            if let Err(err) = fsutil::fsync_dir(&shard_dir) {
                slot.fetch_or(mask, Ordering::Release);
                return Err(err);
            }
        }
        Ok(())
    }

    fn put_file_with_hint_inner(
        &self,
        path: &Path,
        known_hash: Option<(ContentHash, u64)>,
        sync_shard_now: bool,
        verified_hint: bool,
    ) -> Result<PutOutcome> {
        let Some((hash, size)) = known_hash else {
            return self.put_file_inner(path, sync_shard_now);
        };
        if size > self.cfg.large_file_threshold {
            return Ok(PutOutcome::skipped(hash, size));
        }
        if fsutil::is_regular_file(&self.object_path(&hash))? {
            if sync_shard_now {
                self.sync_shard_if_dirty(&hash)?;
            }
            return Ok(PutOutcome::stored(hash, size, true));
        }
        #[cfg(target_os = "linux")]
        if size > SMALL_FILE_MAX as u64
            && let Some(out) = self.put_file_copy_range(
                path,
                sync_shard_now,
                verified_hint.then_some((hash, size)),
            )?
        {
            return Ok(out);
        }
        let _ = verified_hint;
        self.put_file_inner(path, sync_shard_now)
    }

    fn put_file_inner(&self, path: &Path, sync_shard_now: bool) -> Result<PutOutcome> {
        let mut src = open_regular_source(path)?;
        let len = src.metadata()?.len();
        if len <= SMALL_FILE_MAX as u64 {
            let mut data = Vec::with_capacity(len as usize);
            (&mut src)
                .take(SMALL_FILE_MAX as u64 + 1)
                .read_to_end(&mut data)?;
            if data.len() <= SMALL_FILE_MAX {
                return self.put_bytes_inner(&data, sync_shard_now);
            }
            src.seek(SeekFrom::Start(0))?;
        }

        let mut hasher = blake3::Hasher::new();
        if len > self.cfg.large_file_threshold {
            let (hash, size) = hash_reader_from(&mut src, hasher, 0)?;
            return Ok(PutOutcome::skipped(hash, size));
        }

        let (tmp_path, mut tmp_file) = self.create_tmp_part()?;
        let mut guard = TempPartGuard::new(tmp_path);
        let (within_threshold, copied) = stream_copy_and_hash(
            &mut src,
            &mut tmp_file,
            &mut hasher,
            self.cfg.large_file_threshold,
        )?;
        if !within_threshold {
            drop(tmp_file);
            guard.remove_now()?;
            let (hash, full_size) = hash_reader_from(&mut src, hasher, copied)?;
            return Ok(PutOutcome::skipped(hash, full_size));
        }

        let hash = ContentHash::from_bytes(*hasher.finalize().as_bytes());
        let deduped = self.finalize_tmp_file_opts(tmp_file, guard, &hash, sync_shard_now)?;
        Ok(PutOutcome::stored(hash, copied, deduped))
    }

    fn put_bytes_inner(&self, data: &[u8], sync_shard_now: bool) -> Result<PutOutcome> {
        let size = data.len() as u64;
        let hash = ContentHash::of(data);
        if size > self.cfg.large_file_threshold {
            return Ok(PutOutcome::skipped(hash, size));
        }
        if fsutil::is_regular_file(&self.object_path(&hash))? {
            if sync_shard_now {
                self.sync_shard_if_dirty(&hash)?;
            }
            return Ok(PutOutcome::stored(hash, size, true));
        }

        let (tmp_path, mut tmp_file) = self.create_tmp_part()?;
        let guard = TempPartGuard::new(tmp_path);
        tmp_file.write_all(data)?;
        let deduped = self.finalize_tmp_file_opts(tmp_file, guard, &hash, sync_shard_now)?;
        Ok(PutOutcome::stored(hash, size, deduped))
    }

    /// Copies `path` into `cas/tmp/*.part` with `copy_file_range`, then hashes the copy in one pass.
    /// Returns `Ok(None)` (temp removed) when the kernel/filesystem cannot copy or the file outgrew
    /// the threshold, so the caller falls back to the streaming path.
    #[cfg(target_os = "linux")]
    fn put_file_copy_range(
        &self,
        path: &Path,
        sync_shard_now: bool,
        verified_hint: Option<(ContentHash, u64)>,
    ) -> Result<Option<PutOutcome>> {
        use std::os::fd::AsRawFd;

        let src = open_regular_source(path)?;
        let (tmp_path, mut tmp_file) = self.create_tmp_part()?;
        let mut guard = TempPartGuard::new(tmp_path);
        let mut copied = 0u64;
        loop {
            let chunk = self
                .cfg
                .large_file_threshold
                .saturating_sub(copied)
                .saturating_add(1)
                .min(16 * 1024 * 1024) as usize;
            let n = unsafe {
                libc::copy_file_range(
                    src.as_raw_fd(),
                    std::ptr::null_mut(),
                    tmp_file.as_raw_fd(),
                    std::ptr::null_mut(),
                    chunk,
                    0,
                )
            };
            if n == 0 {
                break;
            }
            if n < 0 {
                let err = io::Error::last_os_error();
                match err.raw_os_error() {
                    Some(libc::EINTR) => continue,
                    Some(
                        libc::EXDEV
                        | libc::ENOSYS
                        | libc::EINVAL
                        | libc::EOPNOTSUPP
                        | libc::EPERM
                        | libc::EBADF,
                    ) => {
                        drop(tmp_file);
                        guard.remove_now()?;
                        return Ok(None);
                    }
                    _ => return Err(EpochError::Io(err)),
                }
            }
            copied += n as u64;
            if copied > self.cfg.large_file_threshold {
                drop(tmp_file);
                guard.remove_now()?;
                return Ok(None);
            }
        }
        let (hash, size) = match verified_hint {
            Some((expected_hash, expected_size)) if copied == expected_size => {
                (expected_hash, copied)
            }
            _ => {
                #[cfg(test)]
                self.post_copy_rereads.fetch_add(1, Ordering::Relaxed);
                tmp_file.seek(SeekFrom::Start(0))?;
                hash_reader_from(&mut tmp_file, blake3::Hasher::new(), 0)?
            }
        };
        let deduped = self.finalize_tmp_file_opts(tmp_file, guard, &hash, sync_shard_now)?;
        Ok(Some(PutOutcome::stored(hash, size, deduped)))
    }

    /// Reads the full raw bytes of the stored object identified by `hash`.
    pub fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        let mut file = self.open_object(hash)?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        Ok(buf)
    }

    /// Opens a read-only handle to the stored object identified by `hash`.
    pub fn open_object(&self, hash: &ContentHash) -> Result<File> {
        let obj_path = self.object_path(hash);
        let mut opts = OpenOptions::new();
        opts.read(true);
        fsutil::open_nofollow(&mut opts);
        match opts.open(&obj_path) {
            Ok(file) => {
                if !file.metadata()?.is_file() {
                    return Err(EpochError::Storage(format!(
                        "CAS object is not a regular file: {hash}"
                    )));
                }
                Ok(file)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                Err(EpochError::NotFound(format!("CAS object {hash}")))
            }
            Err(err) => Err(EpochError::Io(err)),
        }
    }

    /// Re-hashes the on-disk CAS object for `hash` and returns `true` iff it matches.
    pub fn verify(&self, hash: &ContentHash) -> Result<bool> {
        let mut file = self.open_object(hash)?;
        let (actual, _) = hash_reader_from(&mut file, blake3::Hasher::new(), 0)?;
        Ok(actual == *hash)
    }

    /// Removes leftover `*.part` staging files in `cas/tmp/` and returns how many were removed.
    pub fn clean_tmp(&self) -> Result<usize> {
        let mut removed = 0usize;
        for entry in fs::read_dir(&self.tmp_dir)? {
            let entry = entry?;
            let path = entry.path();
            let is_part = path.extension().and_then(|e| e.to_str()) == Some("part");
            if is_part && entry.file_type()?.is_file() {
                match crate::staging::remove_file_clearing_readonly(&path) {
                    Ok(()) => removed += 1,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(EpochError::Io(err)),
                }
            }
        }
        Ok(removed)
    }

    fn create_tmp_part(&self) -> Result<(PathBuf, File)> {
        let pid = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seq = TMP_PART_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = self.tmp_dir.join(format!("{pid}-{nanos}-{seq}.part"));
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(TMP_FILE_MODE);
        }
        fsutil::open_nofollow(&mut opts);
        let file = opts.open(&path)?;
        Ok((path, file))
    }

    fn finalize_tmp_file_opts(
        &self,
        tmp_file: File,
        mut guard: TempPartGuard,
        hash: &ContentHash,
        sync_shard_now: bool,
    ) -> Result<bool> {
        failpoint::hit(failpoint::CAS_TMP_PARTIAL);
        #[cfg(unix)]
        fsutil::set_file_mode(&tmp_file, OBJECT_FILE_MODE)?;
        tmp_file.sync_all()?;
        drop(tmp_file);
        self.commit_tmp_object(&mut guard, hash, sync_shard_now)
    }

    fn commit_tmp_object(
        &self,
        guard: &mut TempPartGuard,
        hash: &ContentHash,
        sync_shard_now: bool,
    ) -> Result<bool> {
        let obj_path = self.object_path(hash);
        let shard_dir = obj_path
            .parent()
            .ok_or_else(|| EpochError::Storage("CAS object path missing shard parent".into()))?;
        fsutil::ensure_child_dir(shard_dir, &self.cas_dir, DIR_MODE)?;
        if fsutil::is_regular_file(&obj_path)? {
            if sync_shard_now {
                self.sync_shard_if_dirty(hash)?;
            }
            guard.remove_now()?;
            return Ok(true);
        }

        let tmp_path = guard
            .path()
            .ok_or_else(|| EpochError::Storage("temporary CAS staging path disarmed".into()))?;
        #[cfg(unix)]
        {
            match fs::hard_link(tmp_path, &obj_path) {
                Ok(()) => {
                    if sync_shard_now {
                        fsutil::fsync_dir(shard_dir)?;
                    } else {
                        self.mark_shard_dirty(hash);
                    }
                    guard.remove_now()?;
                    Ok(false)
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    if fsutil::is_regular_file(&obj_path)? {
                        if sync_shard_now {
                            self.sync_shard_if_dirty(hash)?;
                        }
                        guard.remove_now()?;
                        Ok(true)
                    } else {
                        Err(EpochError::Storage(format!(
                            "CAS object path is not a regular file: {}",
                            obj_path.display()
                        )))
                    }
                }
                Err(err) => Err(EpochError::Io(err)),
            }
        }
        #[cfg(not(unix))]
        {
            let tmp_path = tmp_path.to_path_buf();
            commit_cas_tmp_non_unix(
                || fs::hard_link(&tmp_path, &obj_path),
                || fs::rename(&tmp_path, &obj_path),
                || fsutil::is_regular_file(&obj_path),
                |action| match action {
                    NonUnixTmpFinish::Remove => guard.remove_now(),
                    NonUnixTmpFinish::Disarm => {
                        guard.disarm();
                        Ok(())
                    }
                },
                || fsutil::set_path_mode(&obj_path, OBJECT_FILE_MODE),
                |deduped| {
                    if deduped {
                        if sync_shard_now {
                            self.sync_shard_if_dirty(hash)?;
                        }
                    } else if sync_shard_now {
                        fsutil::fsync_dir(shard_dir)?;
                    } else {
                        self.mark_shard_dirty(hash);
                    }
                    Ok(())
                },
                &obj_path,
            )
        }
    }
}

#[cfg_attr(unix, allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NonUnixTmpFinish {
    Remove,
    Disarm,
}

#[cfg_attr(unix, allow(dead_code))]
#[allow(clippy::too_many_arguments)]
fn commit_cas_tmp_non_unix<FLink, FRename, FIsReg, FFinishTmp, FSetReadonly, FSyncShard>(
    mut hard_link: FLink,
    mut rename: FRename,
    mut is_obj_regular: FIsReg,
    mut finish_tmp: FFinishTmp,
    mut set_obj_readonly: FSetReadonly,
    mut sync_or_mark_shard: FSyncShard,
    obj_path: &Path,
) -> Result<bool>
where
    FLink: FnMut() -> io::Result<()>,
    FRename: FnMut() -> io::Result<()>,
    FIsReg: FnMut() -> Result<bool>,
    FFinishTmp: FnMut(NonUnixTmpFinish) -> Result<()>,
    FSetReadonly: FnMut() -> Result<()>,
    FSyncShard: FnMut(bool) -> Result<()>,
{
    // On Windows NTFS, hardlinks share FILE_ATTRIBUTE_READONLY across all links and DeleteFileW
    // fails with ERROR_ACCESS_DENIED on readonly files. Unlink/rename the writable `.part` file
    // FIRST, then mark `obj_path` immutable (`OBJECT_FILE_MODE`).
    match hard_link() {
        Ok(()) => {
            finish_tmp(NonUnixTmpFinish::Remove)?;
            set_obj_readonly()?;
            sync_or_mark_shard(false)?;
            Ok(false)
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            if is_obj_regular()? {
                sync_or_mark_shard(true)?;
                finish_tmp(NonUnixTmpFinish::Remove)?;
                Ok(true)
            } else {
                Err(EpochError::Storage(format!(
                    "CAS object path is not a regular file: {}",
                    obj_path.display()
                )))
            }
        }
        Err(err)
            if err.kind() == io::ErrorKind::Unsupported
                || matches!(err.raw_os_error(), Some(1 | 50)) =>
        {
            match rename() {
                Ok(()) => {
                    finish_tmp(NonUnixTmpFinish::Disarm)?;
                    set_obj_readonly()?;
                    sync_or_mark_shard(false)?;
                    Ok(false)
                }
                Err(_) if is_obj_regular()? => {
                    sync_or_mark_shard(true)?;
                    finish_tmp(NonUnixTmpFinish::Remove)?;
                    Ok(true)
                }
                Err(rerr) => Err(EpochError::Io(rerr)),
            }
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Opens `path` read-only without following symlinks, requiring a regular file.
fn open_regular_source(path: &Path) -> Result<File> {
    let lmeta = fs::symlink_metadata(path)?;
    if lmeta.file_type().is_symlink() || !lmeta.is_file() {
        return Err(EpochError::InvalidArgument(format!(
            "cas put_file expects a regular non-symlink file: {}",
            path.display()
        )));
    }
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let src = opts.open(path)?;
    if !src.metadata()?.is_file() {
        return Err(EpochError::InvalidArgument(format!(
            "cas put_file expects a regular file: {}",
            path.display()
        )));
    }
    Ok(src)
}

fn stream_copy_and_hash(
    src: &mut impl Read,
    dst: &mut impl Write,
    hasher: &mut blake3::Hasher,
    threshold: u64,
) -> Result<(bool, u64)> {
    let mut buf = [0u8; STREAM_BUF_SIZE];
    let mut size = 0u64;
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            return Ok((true, size));
        }
        let chunk = &buf[..n];
        hasher.update(chunk);
        size += n as u64;
        if size > threshold {
            return Ok((false, size));
        }
        dst.write_all(chunk)?;
    }
}

fn hash_reader_from(
    reader: &mut impl Read,
    mut hasher: blake3::Hasher,
    mut size: u64,
) -> Result<(ContentHash, u64)> {
    let mut buf = [0u8; STREAM_BUF_SIZE];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        size += n as u64;
    }
    Ok((ContentHash::from_bytes(*hasher.finalize().as_bytes()), size))
}

struct TempPartGuard {
    path: Option<PathBuf>,
}

impl TempPartGuard {
    const fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    #[cfg(not(unix))]
    fn disarm(&mut self) {
        self.path = None;
    }

    fn remove_now(&mut self) -> Result<()> {
        if let Some(path) = self.path.take() {
            match crate::staging::remove_file_clearing_readonly(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(EpochError::Io(err)),
            }
        }
        Ok(())
    }
}

impl Drop for TempPartGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = crate::staging::remove_file_clearing_readonly(&path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Instant;
    use tempfile::tempdir;

    fn count_files_recursive(dir: &Path) -> usize {
        let mut total = 0;
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let ft = entry.file_type().unwrap();
            if ft.is_dir() {
                total += count_files_recursive(&entry.path());
            } else if ft.is_file() {
                total += 1;
            }
        }
        total
    }

    fn count_tmp_entries(store: &CasStore) -> usize {
        fs::read_dir(store.tmp_dir()).unwrap().count()
    }

    #[test]
    fn dedup_put_bytes_and_put_file() {
        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::default()).unwrap();

        let payload = b"hello epochfs cas deduplication";
        let first = store.put_bytes(payload).unwrap();
        assert!(first.stored);
        assert!(!first.deduped);
        assert_eq!(first.size, payload.len() as u64);
        assert_eq!(first.hash, ContentHash::of(payload));

        let second = store.put_bytes(payload).unwrap();
        assert!(second.stored);
        assert!(second.deduped);
        assert_eq!(second.hash, first.hash);

        let src_path = tmp.path().join("sample.bin");
        fs::write(&src_path, payload).unwrap();
        let third = store.put_file(&src_path).unwrap();
        assert!(third.stored);
        assert!(third.deduped);
        assert_eq!(third.hash, first.hash);

        assert!(store.contains(&first.hash));
        assert_eq!(count_files_recursive(store.cas_dir()), 1);
        assert_eq!(count_tmp_entries(&store), 0);
    }

    #[test]
    fn test_demo_dedup_8mib_timings() {
        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::default()).unwrap();

        let src_path = tmp.path().join("payload-8mib.bin");
        let data: Vec<u8> = (0..(8 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
        fs::write(&src_path, &data).unwrap();

        let t0 = Instant::now();
        let first = store.put_file(&src_path).unwrap();
        let elapsed_first = t0.elapsed();

        let t1 = Instant::now();
        let second = store.put_file(&src_path).unwrap();
        let elapsed_second = t1.elapsed();

        assert!(first.stored);
        assert!(!first.deduped);
        assert!(second.stored);
        assert!(second.deduped);
        assert_eq!(first.hash, second.hash);
        assert_eq!(first.size, 8 * 1024 * 1024);
        assert_eq!(count_files_recursive(store.cas_dir()), 1);
        assert_eq!(count_tmp_entries(&store), 0);

        println!(
            "[cas-dedup-demo] 8 MiB put #1 (cold): {:?}, put #2 (dedup): {:?}, hash={}",
            elapsed_first, elapsed_second, first.hash
        );
    }

    #[test]
    fn concurrent_8_threads_same_content() {
        let tmp = tempdir().unwrap();
        let store = Arc::new(CasStore::open(tmp.path(), CasConfig::default()).unwrap());
        let payload = Arc::new(vec![0xABu8; 256 * 1024]);
        let expected_hash = ContentHash::of(&payload);

        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let store = Arc::clone(&store);
            let payload = Arc::clone(&payload);
            handles.push(thread::spawn(move || store.put_bytes(&payload).unwrap()));
        }

        let mut outcomes = Vec::with_capacity(8);
        for h in handles {
            let out = h.join().unwrap();
            assert!(out.stored);
            assert_eq!(out.hash, expected_hash);
            assert_eq!(out.size, payload.len() as u64);
            outcomes.push(out);
        }

        assert_eq!(outcomes.iter().filter(|o| !o.deduped).count(), 1);
        assert_eq!(outcomes.iter().filter(|o| o.deduped).count(), 7);
        assert!(store.contains(&expected_hash));
        assert!(store.verify(&expected_hash).unwrap());
        assert_eq!(count_files_recursive(store.cas_dir()), 1);
        assert_eq!(count_tmp_entries(&store), 0);
    }

    #[test]
    fn get_roundtrip_and_missing() {
        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::default()).unwrap();

        for sample in [b"".as_slice(), b"epochfs-v2", &vec![42u8; 131_072]] {
            let out = store.put_bytes(sample).unwrap();
            assert_eq!(store.get(&out.hash).unwrap(), sample);
        }

        let missing = ContentHash::of(b"never-inserted");
        assert!(!store.contains(&missing));
        assert!(matches!(store.get(&missing), Err(EpochError::NotFound(_))));
    }

    #[test]
    fn verify_detects_tampering() {
        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::default()).unwrap();

        let out = store.put_bytes(b"integrity-protected-payload").unwrap();
        assert!(store.verify(&out.hash).unwrap());

        let obj_path = store.object_path(&out.hash);
        fsutil::set_path_mode(&obj_path, 0o600).unwrap();
        let mut raw = fs::read(&obj_path).unwrap();
        raw[0] ^= 0xff;
        fs::write(&obj_path, &raw).unwrap();
        fsutil::set_path_mode(&obj_path, OBJECT_FILE_MODE).unwrap();

        assert!(!store.verify(&out.hash).unwrap());

        let missing = ContentHash::of(b"absent");
        assert!(matches!(
            store.verify(&missing),
            Err(EpochError::NotFound(_))
        ));
    }

    #[test]
    fn above_threshold_skips_storage_but_computes_hash() {
        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::new(1024)).unwrap();

        let exact = vec![1u8; 1024];
        let exact_out = store.put_bytes(&exact).unwrap();
        assert!(exact_out.stored);
        assert!(store.contains(&exact_out.hash));

        let big_bytes = vec![7u8; 1025];
        let out_bytes = store.put_bytes(&big_bytes).unwrap();
        assert!(!out_bytes.stored);
        assert!(!out_bytes.deduped);
        assert_eq!(out_bytes.size, 1025);
        assert_eq!(out_bytes.hash, ContentHash::of(&big_bytes));
        assert!(!store.contains(&out_bytes.hash));

        let big_file = tmp.path().join("over-threshold.bin");
        let big_file_data = vec![9u8; 4096];
        fs::write(&big_file, &big_file_data).unwrap();
        let out_file = store.put_file(&big_file).unwrap();
        assert!(!out_file.stored);
        assert!(!out_file.deduped);
        assert_eq!(out_file.size, 4096);
        assert_eq!(out_file.hash, ContentHash::of(&big_file_data));
        assert!(!store.contains(&out_file.hash));
        assert_eq!(count_tmp_entries(&store), 0);
    }

    #[test]
    fn clean_tmp_removes_stale_part_files() {
        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::default()).unwrap();

        fs::write(store.tmp_dir().join("stale-1.part"), b"partial").unwrap();
        fs::write(store.tmp_dir().join("stale-2.part"), b"partial").unwrap();
        fs::write(store.tmp_dir().join("keep.note"), b"unrelated").unwrap();

        let removed = store.clean_tmp().unwrap();
        assert_eq!(removed, 2);
        assert!(!store.tmp_dir().join("stale-1.part").exists());
        assert!(!store.tmp_dir().join("stale-2.part").exists());
        assert!(store.tmp_dir().join("keep.note").exists());
    }

    #[cfg(unix)]
    #[test]
    fn unix_permissions_enforced() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path(), CasConfig::default()).unwrap();
        let out = store.put_bytes(b"perm-check").unwrap();
        let obj_path = store.object_path(&out.hash);
        let shard_dir = obj_path.parent().unwrap();

        let mode_of = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode_of(store.cas_dir()), 0o700);
        assert_eq!(mode_of(store.tmp_dir()), 0o700);
        assert_eq!(mode_of(shard_dir), 0o700);
        assert_eq!(mode_of(&obj_path), 0o400);
    }

    #[cfg(unix)]
    #[test]
    fn put_file_with_hint_dedups_in_o1_and_copies_into_private_0400_inode() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path().join("state"), CasConfig::default()).unwrap();
        let src = tmp.path().join("src.bin");
        let data: Vec<u8> = (0..300_000u32).map(|i| (i % 253) as u8).collect();
        fs::write(&src, &data).unwrap();
        let hash = ContentHash::of(&data);
        let size = data.len() as u64;

        // Not yet stored: copied (copy_file_range or streaming fallback) into a distinct inode.
        let first = store.put_file_with_hint(&src, Some((hash, size))).unwrap();
        assert_eq!(
            (first.hash, first.size, first.stored, first.deduped),
            (hash, size, true, false)
        );
        let obj = store.object_path(&hash);
        let obj_meta = fs::metadata(&obj).unwrap();
        assert_ne!(obj_meta.ino(), fs::metadata(&src).unwrap().ino());
        assert_eq!(obj_meta.nlink(), 1);
        assert_eq!(obj_meta.permissions().mode() & 0o777, 0o400);
        assert!(store.verify(&hash).unwrap());
        assert_eq!(count_tmp_entries(&store), 0);

        // Known (hash, size) already present: O(1) dedup, source is never opened.
        fs::remove_file(&src).unwrap();
        let again = store.put_file_with_hint(&src, Some((hash, size))).unwrap();
        assert_eq!(
            (again.hash, again.stored, again.deduped),
            (hash, true, true)
        );

        // A stale hint never mislabels bytes: the object is keyed by the content actually copied.
        let other = tmp.path().join("other.bin");
        fs::write(&other, b"actual-bytes").unwrap();
        let wrong = ContentHash::of(b"claimed-bytes");
        let out = store.put_file_with_hint(&other, Some((wrong, 12))).unwrap();
        assert_eq!(out.hash, ContentHash::of(b"actual-bytes"));
        assert!(!store.contains(&wrong));
        assert!(store.verify(&out.hash).unwrap());

        // Above-threshold hint skips storage without reading the file.
        let small = CasStore::open(tmp.path().join("state2"), CasConfig::new(4)).unwrap();
        let skipped = small.put_file_with_hint(&src, Some((hash, size))).unwrap();
        assert_eq!((skipped.hash, skipped.stored), (hash, false));

        // No hint behaves exactly like put_file (including small-file dedup fast path).
        let plain = store.put_file_with_hint(&other, None).unwrap();
        assert_eq!((plain.hash, plain.deduped), (out.hash, true));
        assert_eq!(count_tmp_entries(&store), 0);
    }

    #[cfg(unix)]
    #[test]
    fn put_file_with_verified_hash_skips_post_copy_reread_and_checks_size_mismatch() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let tmp = tempdir().unwrap();
        let store = CasStore::open(tmp.path().join("state"), CasConfig::default()).unwrap();
        let src = tmp.path().join("seq_300k.bin");
        let data: Vec<u8> = (0..300_000u32).map(|i| ((i * 31) % 251) as u8).collect();
        fs::write(&src, &data).unwrap();
        let hash = ContentHash::of(&data);
        let size = data.len() as u64;

        let out = store.put_file_with_verified_hash(&src, hash, size).unwrap();
        assert_eq!(
            (out.hash, out.size, out.stored, out.deduped),
            (hash, size, true, false)
        );
        #[cfg(target_os = "linux")]
        assert_eq!(
            store.post_copy_reread_count(),
            0,
            "verified hash must skip post-copy_file_range full-file seek(0) re-read"
        );
        let obj = store.object_path(&hash);
        let obj_meta = fs::metadata(&obj).unwrap();
        assert_ne!(obj_meta.ino(), fs::metadata(&src).unwrap().ino());
        assert_eq!(obj_meta.permissions().mode() & 0o777, 0o400);
        assert!(store.verify(&hash).unwrap());
        assert_eq!(count_tmp_entries(&store), 0);

        // Second put with verified hash deduplicates in O(1).
        let dedup = store.put_file_with_verified_hash(&src, hash, size).unwrap();
        assert!(dedup.deduped);
        assert!(dedup.stored);

        // Size mismatch safety net: if copied length != expected_size, re-hashes safely and never mislabels.
        let src2 = tmp.path().join("mismatch.bin");
        let data2: Vec<u8> = (0..200_000u32).map(|i| ((i * 17) % 241) as u8).collect();
        fs::write(&src2, &data2).unwrap();
        let bogus_hash = ContentHash::of(b"wrong");
        let safe_out = store
            .put_file_with_verified_hash(&src2, bogus_hash, data2.len() as u64 + 7)
            .unwrap();
        assert_eq!(safe_out.hash, ContentHash::of(&data2));
        assert_eq!(safe_out.size, data2.len() as u64);
        assert!(!store.contains(&bogus_hash));
        assert!(store.verify(&safe_out.hash).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn put_file_rejects_symlink_to_outside_file() {
        use std::os::unix::fs::symlink;

        let outside = tempdir().unwrap();
        let secret = outside.path().join("secret.txt");
        let secret_bytes = b"outside-store-secret";
        fs::write(&secret, secret_bytes).unwrap();

        let state = tempdir().unwrap();
        let store = CasStore::open(state.path(), CasConfig::default()).unwrap();

        let link = state.path().join("link.txt");
        symlink(&secret, &link).unwrap();

        let err = store.put_file(&link).unwrap_err();
        assert!(matches!(err, EpochError::InvalidArgument(_)));
        assert!(!store.contains(&ContentHash::of(secret_bytes)));
        assert_eq!(count_files_recursive(store.cas_dir()), 0);
        assert_eq!(count_tmp_entries(&store), 0);
    }

    #[cfg(unix)]
    #[test]
    fn open_rejects_symlinked_state_dir_and_subdirectories() {
        use std::os::unix::fs::symlink;

        let tmp = tempdir().unwrap();
        let real_dir = tmp.path().join("real");
        fs::create_dir(&real_dir).unwrap();
        let sym_state = tmp.path().join("sym_state");
        symlink(&real_dir, &sym_state).unwrap();

        let err = CasStore::open(&sym_state, CasConfig::default()).unwrap_err();
        assert!(matches!(err, EpochError::Storage(_)));

        let state_cas_link = tmp.path().join("state_cas_link");
        fs::create_dir(&state_cas_link).unwrap();
        symlink(&real_dir, state_cas_link.join("cas")).unwrap();
        let err = CasStore::open(&state_cas_link, CasConfig::default()).unwrap_err();
        assert!(matches!(err, EpochError::Storage(_)));
    }

    #[cfg(unix)]
    #[test]
    fn symlink_at_object_path_is_not_treated_as_present() {
        use std::os::unix::fs::symlink;

        let tmp = tempdir().unwrap();
        let outside = tmp.path().join("outside.bin");
        let payload = b"planted-symlink-payload";
        fs::write(&outside, payload).unwrap();
        let hash = ContentHash::of(payload);

        let state = tmp.path().join("state");
        let store = CasStore::open(&state, CasConfig::default()).unwrap();
        let obj_path = store.object_path(&hash);
        fs::create_dir_all(obj_path.parent().unwrap()).unwrap();
        symlink(&outside, &obj_path).unwrap();

        assert!(!store.contains(&hash));
        assert!(matches!(
            store.put_bytes(payload),
            Err(EpochError::Storage(_))
        ));
    }

    #[test]
    fn non_unix_cas_commit_removes_tmp_before_setting_readonly_and_handles_dedup_and_rename_fallback()
     {
        use std::cell::RefCell;

        #[derive(Default)]
        struct NtfsSim {
            tmp_present: bool,
            tmp_readonly: bool,
            obj_present: bool,
            obj_readonly: bool,
            shared_inode: bool,
            disarmed: bool,
            shard_synced: usize,
        }

        // 1. Hardlink fresh object: NTFS hardlinks share FILE_ATTRIBUTE_READONLY across both links,
        //    and DeleteFileW fails with PermissionDenied if the target link is readonly.
        let sim = RefCell::new(NtfsSim {
            tmp_present: true,
            ..Default::default()
        });
        let deduped = commit_cas_tmp_non_unix(
            || {
                let mut s = sim.borrow_mut();
                s.obj_present = true;
                s.shared_inode = true;
                Ok(())
            },
            || unreachable!("hard_link succeeded"),
            || Ok(sim.borrow().obj_present),
            |action| {
                let mut s = sim.borrow_mut();
                match action {
                    NonUnixTmpFinish::Remove => {
                        if s.tmp_readonly {
                            return Err(EpochError::Io(io::Error::new(
                                io::ErrorKind::PermissionDenied,
                                "DeleteFileW denied on FILE_ATTRIBUTE_READONLY .part",
                            )));
                        }
                        s.tmp_present = false;
                        s.shared_inode = false;
                        Ok(())
                    }
                    NonUnixTmpFinish::Disarm => {
                        s.disarmed = true;
                        Ok(())
                    }
                }
            },
            || {
                let mut s = sim.borrow_mut();
                s.obj_readonly = true;
                if s.shared_inode {
                    s.tmp_readonly = true;
                }
                Ok(())
            },
            |_| {
                sim.borrow_mut().shard_synced += 1;
                Ok(())
            },
            Path::new("cas/ab/obj"),
        )
        .expect("hardlink commit must unlink tmp before setting FILE_ATTRIBUTE_READONLY");
        assert!(!deduped);
        let s = sim.borrow();
        assert!(!s.tmp_present);
        assert!(s.obj_present);
        assert!(s.obj_readonly, "committed CAS object must be readonly");
        assert_eq!(s.shard_synced, 1);

        // 2. Hardlink AlreadyExists dedup: tmp is deleted while obj stays readonly.
        let sim = RefCell::new(NtfsSim {
            tmp_present: true,
            obj_present: true,
            obj_readonly: true,
            ..Default::default()
        });
        let deduped = commit_cas_tmp_non_unix(
            || Err(io::Error::new(io::ErrorKind::AlreadyExists, "exists")),
            || unreachable!("AlreadyExists must not rename"),
            || Ok(sim.borrow().obj_present),
            |action| {
                assert_eq!(action, NonUnixTmpFinish::Remove);
                let mut s = sim.borrow_mut();
                if s.tmp_readonly {
                    return Err(EpochError::Io(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "DeleteFileW denied",
                    )));
                }
                s.tmp_present = false;
                Ok(())
            },
            || unreachable!("existing CAS object already readonly"),
            |is_dedup| {
                assert!(is_dedup);
                sim.borrow_mut().shard_synced += 1;
                Ok(())
            },
            Path::new("cas/ab/obj"),
        )
        .unwrap();
        assert!(deduped);
        assert!(!sim.borrow().tmp_present);
        assert!(sim.borrow().obj_readonly);

        // 3. FAT/exFAT rename fallback: disarms tmp and applies OBJECT_FILE_MODE to obj_path.
        let sim = RefCell::new(NtfsSim {
            tmp_present: true,
            ..Default::default()
        });
        let deduped = commit_cas_tmp_non_unix(
            || Err(io::Error::new(io::ErrorKind::Unsupported, "no hardlinks")),
            || {
                let mut s = sim.borrow_mut();
                s.tmp_present = false;
                s.obj_present = true;
                Ok(())
            },
            || Ok(sim.borrow().obj_present),
            |action| {
                assert_eq!(action, NonUnixTmpFinish::Disarm);
                sim.borrow_mut().disarmed = true;
                Ok(())
            },
            || {
                sim.borrow_mut().obj_readonly = true;
                Ok(())
            },
            |_| {
                sim.borrow_mut().shard_synced += 1;
                Ok(())
            },
            Path::new("cas/ab/obj"),
        )
        .unwrap();
        assert!(!deduped);
        let s = sim.borrow();
        assert!(s.disarmed);
        assert!(!s.tmp_present);
        assert!(s.obj_present);
        assert!(s.obj_readonly, "rename fallback must set obj_path readonly");
    }
}
