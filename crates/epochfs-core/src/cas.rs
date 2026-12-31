//! BLAKE3 content-addressed object store (`tmp -> fsync -> link`) and deduplication.
//!
//! Layout inside `<state_dir>`:
//! - `cas/` (`0700`): sharded immutable object store
//! - `cas/tmp/` (`0700`): staging area for `<pid>-<nanos>-<seq>.part` files
//! - `cas/<xx>/<64-hex>` (`0400`): content-addressed object keyed by lowercase BLAKE3 hex digest
//! - `cas/<xx>/<64-hex>.chunks` (`0400`): list of the objects that make up a large file
//!
//! Files larger than [`CasConfig::large_file_threshold`] (default 64 MiB) are stored in chunks in a
//! v3 workspace (see `chunk.rs`). In a v2 workspace they are hashed only, so callers record
//! metadata-only markers without copying their payload bytes.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::chunk::{DEFAULT_CHUNK_SIZE, LargeFilesCell, ObjectReader};
use crate::failpoint;
use crate::fsutil;
use crate::model::{ContentHash, EpochError, Result};

/// Default threshold above which files are not stored as a single object (64 MiB).
pub const DEFAULT_LARGE_FILE_THRESHOLD: u64 = 64 * 1024 * 1024;

const STREAM_BUF_SIZE: usize = 64 * 1024;
/// Files up to this size are read into memory once by [`CasStore::put_file`] (dedup without temp).
/// Bound the per-writer payload to one default chunk, independent of the configured threshold.
const SMALL_FILE_MAX: usize = DEFAULT_CHUNK_SIZE as usize;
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
    /// Chunk size (in bytes) for larger files in a v3 workspace.
    pub chunk_size: u32,
}

impl CasConfig {
    /// Creates a configuration with the given `large_file_threshold` in bytes.
    #[must_use]
    pub const fn new(large_file_threshold: u64) -> Self {
        Self {
            large_file_threshold,
            chunk_size: DEFAULT_CHUNK_SIZE,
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
    pub(crate) const fn stored(hash: ContentHash, size: u64, deduped: bool) -> Self {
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
    // The store creates shard directories but never removes them. A visible
    // directory may still be awaiting its creator's sync of the CAS root.
    durable_shards: std::sync::Arc<[AtomicU64; 4]>,
    pub(crate) large_files: LargeFilesCell,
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
            durable_shards: Default::default(),
            large_files: LargeFilesCell::default(),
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
            durable_shards: Default::default(),
            large_files: LargeFilesCell::default(),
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
        let mut path = PathBuf::with_capacity(self.cas_dir.as_os_str().len() + hex.len() + 4);
        path.push(&self.cas_dir);
        path.push(&hex[..2]);
        path.push(hex);
        path
    }

    /// Returns `true` if `hash` is stored, as a single object or through a chunk manifest.
    ///
    /// For a manifest this does not check that it is readable or that its chunks exist; see
    /// [`Self::is_complete`].
    #[must_use]
    pub fn contains(&self, hash: &ContentHash) -> bool {
        self.has_single(hash) || self.has_manifest(hash)
    }

    pub(crate) fn has_single(&self, hash: &ContentHash) -> bool {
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

    /// Like [`Self::put_file`], but with a caller-known `(hash, size)`: sizes that are not stored are
    /// skipped and already-stored hashes deduplicated in `O(1)` without opening `path`; otherwise the
    /// bytes are copied (Linux `copy_file_range` when possible) and the object is keyed by the BLAKE3
    /// of the bytes actually copied, so a stale hint can never mislabel content.
    pub fn put_file_with_hint(
        &self,
        path: &Path,
        known_hash: Option<(ContentHash, u64)>,
    ) -> Result<PutOutcome> {
        self.put_file_with_hint_inner(path, known_hash, true)
    }

    /// Stores `path` into `cas/` with immediate `0400` file-data `sync_all()`, deferring the
    /// shard directory `fsync_dir` to [`Self::sync_dirty_shards`] right before the group-commit
    /// leader writes/syncs `wal.log`.
    pub(crate) fn put_file_deferred_shard_sync(
        &self,
        path: &Path,
        known_hash: Option<(ContentHash, u64)>,
    ) -> Result<PutOutcome> {
        self.put_file_with_hint_inner(path, known_hash, false)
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
                if let Err(err) = self.sync_shard(shard_byte) {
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

    // Even an existing link may belong to a writer still doing its first sync,
    // including one with independent dirty bits. Cover our own WAL dependency.
    fn require_shard_sync(&self, hash: &ContentHash, immediate: bool) -> Result<()> {
        if immediate {
            self.sync_shard(hash.as_bytes()[0])
        } else {
            self.mark_shard_dirty(hash);
            Ok(())
        }
    }

    fn ensure_shard(&self, path: &Path, shard: u8) -> Result<()> {
        if fsutil::ensure_child_dir(path, &self.cas_dir, DIR_MODE)? {
            // The creator has already synced the parent directory.
            self.durable_shards[usize::from(shard) / 64]
                .fetch_or(1u64 << (shard % 64), Ordering::Release);
        }
        Ok(())
    }

    /// `fsync`s one shard directory. On failure it stays marked for the next group commit.
    pub(crate) fn sync_shard(&self, shard: u8) -> Result<()> {
        let slot = &self.dirty_shards[usize::from(shard) / 64];
        let mask = 1u64 << (shard % 64);
        // Only the group-commit leader takes bits. Other syncs can still be
        // in progress when that leader checks the mask before syncing the WAL.
        let parent = &self.durable_shards[usize::from(shard) / 64];
        fsutil::fsync_dir(&self.cas_dir.join(format!("{shard:02x}")))
            .and_then(|()| {
                if parent.load(Ordering::Acquire) & mask == 0 {
                    fsutil::fsync_dir(&self.cas_dir)?;
                    parent.fetch_or(mask, Ordering::Release);
                }
                Ok(())
            })
            .inspect_err(|_| {
                slot.fetch_or(mask, Ordering::Release);
            })
    }

    fn put_file_with_hint_inner(
        &self,
        path: &Path,
        known_hash: Option<(ContentHash, u64)>,
        sync_shard_now: bool,
    ) -> Result<PutOutcome> {
        let Some((hash, size)) = known_hash else {
            return self.put_file_inner(path, sync_shard_now);
        };
        if size > self.cfg.large_file_threshold {
            if !self.stores_size(size)? {
                return Ok(PutOutcome::skipped(hash, size));
            }
            if self.reuse_large(&hash)? {
                self.sync_shard(hash.as_bytes()[0])?;
                return Ok(PutOutcome::stored(hash, size, true));
            }
            return self.put_file_inner(path, sync_shard_now);
        }
        if reusable_object(&self.object_path(&hash))? {
            self.require_shard_sync(&hash, sync_shard_now)?;
            return Ok(PutOutcome::stored(hash, size, true));
        }
        #[cfg(target_os = "linux")]
        if size > STREAM_BUF_SIZE as u64
            && let Some(out) = self.put_file_copy_range(path, sync_shard_now)?
        {
            return Ok(out);
        }
        self.put_file_inner(path, sync_shard_now)
    }

    fn put_file_inner(&self, path: &Path, sync_shard_now: bool) -> Result<PutOutcome> {
        let (src, meta) = open_regular_source(path)?;
        self.put_open_file(src, meta.len(), sync_shard_now)
    }

    /// Read through a fresh descriptor (independent cursor), but bind it to the stage
    /// used for promotion. A replacement at the same pathname must not supply the CAS bytes.
    #[cfg(unix)]
    pub(crate) fn put_staged_file(&self, path: &Path, stage: &File) -> Result<PutOutcome> {
        use std::os::unix::fs::MetadataExt;

        let (src, meta) = open_regular_source(path)?;
        let held = stage.metadata()?;
        if (meta.dev(), meta.ino()) != (held.dev(), held.ino()) {
            return Err(EpochError::Storage("staging file was replaced".into()));
        }
        self.put_open_file(src, meta.len(), true)
    }

    // The stage is locked during a seal. Use its actual file object even if
    // the name was replaced. Staging I/O always specifies an explicit offset.
    #[cfg(not(unix))]
    pub(crate) fn put_staged_file(&self, _path: &Path, stage: &File) -> Result<PutOutcome> {
        let mut src = stage.try_clone()?;
        src.seek(SeekFrom::Start(0))?;
        self.put_open_file(src, stage.metadata()?.len(), true)
    }

    fn put_open_file(&self, mut src: File, len: u64, sync_shard_now: bool) -> Result<PutOutcome> {
        if len <= SMALL_FILE_MAX as u64 && len <= self.cfg.large_file_threshold {
            // Leave room for the EOF probe, even for files exactly as long as reported.
            let mut data = Vec::with_capacity(len as usize + 1);
            (&mut src)
                .take(SMALL_FILE_MAX as u64 + 1)
                .read_to_end(&mut data)?;
            if data.len() <= SMALL_FILE_MAX {
                return self.put_bytes_inner(&data, sync_shard_now);
            }
            src.seek(SeekFrom::Start(0))?;
        }

        if len > self.cfg.large_file_threshold {
            return self.put_large(&mut src, len);
        }
        let mut hasher = blake3::Hasher::new();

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
            // The file grew past the threshold while it was being read.
            let len = src.metadata()?.len().max(copied);
            src.seek(SeekFrom::Start(0))?;
            return self.put_large(&mut src, len);
        }

        let hash = ContentHash::from_bytes(*hasher.finalize().as_bytes());
        let deduped = self.finalize_tmp_file_opts(tmp_file, guard, &hash, sync_shard_now)?;
        Ok(PutOutcome::stored(hash, copied, deduped))
    }

    /// Stores a file above the threshold in chunks, or only hashes it where that is not done.
    fn put_large(&self, src: &mut impl Read, len: u64) -> Result<PutOutcome> {
        if self.stores_size(len)? {
            return self.put_chunked(src);
        }
        let (hash, size) = hash_reader_from(src, blake3::Hasher::new(), 0)?;
        Ok(PutOutcome::skipped(hash, size))
    }

    fn put_bytes_inner(&self, data: &[u8], sync_shard_now: bool) -> Result<PutOutcome> {
        let size = data.len() as u64;
        if size > self.cfg.large_file_threshold {
            return self.put_large(&mut &data[..], size);
        }
        let hash = ContentHash::of(data);
        if reusable_object(&self.object_path(&hash))? {
            self.require_shard_sync(&hash, sync_shard_now)?;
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
    fn put_file_copy_range(&self, path: &Path, sync_shard_now: bool) -> Result<Option<PutOutcome>> {
        use std::os::fd::AsRawFd;

        let (src, _) = open_regular_source(path)?;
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
                        libc::EXDEV | libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP | libc::EPERM,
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
        tmp_file.seek(SeekFrom::Start(0))?;
        let (hash, size) = hash_reader_from(&mut tmp_file, blake3::Hasher::new(), 0)?;
        let deduped = self.finalize_tmp_file_opts(tmp_file, guard, &hash, sync_shard_now)?;
        Ok(Some(PutOutcome::stored(hash, size, deduped)))
    }

    /// Reads the full raw bytes of the stored object identified by `hash`.
    pub fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        // Dispatch once so File can reserve for the whole object before reading.
        match self.open_reader(hash)? {
            ObjectReader::Single(mut file) => file.read_to_end(&mut buf)?,
            ObjectReader::Chunked(mut chunks) => chunks.read_to_end(&mut buf)?,
        };
        Ok(buf)
    }

    /// Opens a read-only handle to the stored content identified by `hash`.
    ///
    /// A chunked file is first put together in an unnamed temporary file. To read it once from start
    /// to end, [`Self::open_reader`] is cheaper.
    pub fn open_object(&self, hash: &ContentHash) -> Result<File> {
        match self.open_reader(hash)? {
            ObjectReader::Single(file) => Ok(file),
            ObjectReader::Chunked(reader) => self.assemble(hash, reader),
        }
    }

    pub(crate) fn open_single(&self, hash: &ContentHash) -> Result<File> {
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

    /// Re-hashes the stored content of `hash` and returns `true` iff it matches. Fails if a chunk
    /// manifest or one of its chunks is missing or damaged.
    pub fn verify(&self, hash: &ContentHash) -> Result<bool> {
        let mut reader = self.open_reader(hash)?;
        let (actual, _) = hash_reader_from(&mut reader, blake3::Hasher::new(), 0)?;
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

    pub(crate) fn create_tmp_part(&self) -> Result<(PathBuf, File)> {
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
        self.commit_tmp_object(tmp_file, &mut guard, hash, sync_shard_now)
    }

    /// Makes a finished temporary file read-only and syncs it. Only then may it get its name.
    pub(crate) fn seal_tmp(&self, tmp_file: File) -> Result<()> {
        fsutil::set_file_mode(&tmp_file, OBJECT_FILE_MODE)?;
        Ok(tmp_file.sync_all()?)
    }

    /// Gives a sealed temporary file its name in a shard directory, which the caller must sync.
    /// An existing file of that name stays if `keep` accepts it and is replaced otherwise.
    pub(crate) fn link_tmp(
        &self,
        guard: &mut TempPartGuard,
        path: &Path,
        shard: u8,
        keep: impl Fn(&fs::Metadata) -> bool,
    ) -> Result<()> {
        let shard_dir = path
            .parent()
            .ok_or_else(|| EpochError::Storage("CAS object path missing shard parent".into()))?;
        self.ensure_shard(shard_dir, shard)?;
        let tmp_path = guard
            .path()
            .ok_or_else(|| EpochError::Storage("temporary CAS staging path disarmed".into()))?;
        let replacing = match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() && keep(&meta) => {
                #[cfg(not(unix))]
                protect_existing(path, &meta)?;
                return guard.remove_now();
            }
            Ok(meta) if !meta.is_file() => {
                return Err(EpochError::Storage(format!(
                    "CAS object path is not a regular file: {}",
                    path.display()
                )));
            }
            Ok(_) => true,
            Err(err) if err.kind() == io::ErrorKind::NotFound => false,
            Err(err) => return Err(EpochError::Io(err)),
        };
        // Everything under this name has the same content, so replacing a file that another writer
        // linked in the meantime is harmless.
        // If a Windows peer won the race, its freshly sealed object is read-only.
        // Do not clear its attributes to replace it: validate the winner and dedup.
        let result = if replacing {
            crate::staging::replace_file_atomic(tmp_path, path)
        } else {
            fs::rename(tmp_path, path)
        };
        if let Err(err) = result {
            #[cfg(not(unix))]
            if matches!(
                err.kind(),
                io::ErrorKind::AlreadyExists | io::ErrorKind::PermissionDenied
            ) && let Ok(meta) = fs::symlink_metadata(path)
                && meta.is_file()
                && keep(&meta)
            {
                protect_existing(path, &meta)?;
                return guard.remove_now();
            }
            return Err(EpochError::Io(err));
        }
        guard.disarm();
        Ok(())
    }

    fn commit_tmp_object(
        &self,
        tmp_file: File,
        guard: &mut TempPartGuard,
        hash: &ContentHash,
        sync_shard_now: bool,
    ) -> Result<bool> {
        let obj_path = self.object_path(hash);
        let shard_dir = obj_path
            .parent()
            .ok_or_else(|| EpochError::Storage("CAS object path missing shard parent".into()))?;
        self.ensure_shard(shard_dir, hash.as_bytes()[0])?;
        if reusable_object(&obj_path)? {
            // A streaming writer learns the digest only after copying. No caller will
            // observe this redundant .part file, so it needs neither chmod nor fsync.
            drop(tmp_file);
            self.require_shard_sync(hash, sync_shard_now)?;
            guard.remove_now()?;
            return Ok(true);
        }

        #[cfg(unix)]
        {
            self.seal_tmp(tmp_file)?;
            let tmp_path = guard
                .path()
                .ok_or_else(|| EpochError::Storage("temporary CAS staging path disarmed".into()))?;
            match fs::hard_link(tmp_path, &obj_path) {
                Ok(()) => {
                    self.require_shard_sync(hash, sync_shard_now)?;
                    guard.remove_now()?;
                    Ok(false)
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    if reusable_object(&obj_path)? {
                        self.require_shard_sync(hash, sync_shard_now)?;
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
            tmp_file.sync_all()?;
            drop(tmp_file);
            let deduped = commit_cas_tmp_non_unix(
                guard,
                &obj_path,
                |src, dst| fs::hard_link(src, dst),
                |src, dst| fs::rename(src, dst),
            )?;
            self.require_shard_sync(hash, sync_shard_now)?;
            Ok(deduped)
        }
    }
}

/// Repair older Windows objects, including a write interrupted between
/// unlinking the temporary hardlink and setting the final attribute.
pub(crate) fn reusable_object(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => {
            #[cfg(not(unix))]
            protect_existing(path, &meta)?;
            Ok(true)
        }
        Ok(_) => Ok(false),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[cfg(not(unix))]
pub(crate) fn protect_existing(path: &Path, meta: &fs::Metadata) -> Result<()> {
    if !meta.permissions().readonly() {
        // Legacy objects may have writable aliases outside the store.
        fsutil::break_hardlink_if_shared(path)?;
        fsutil::set_path_mode(path, OBJECT_FILE_MODE)?;
    }
    Ok(())
}

/// Windows shares FILE_ATTRIBUTE_READONLY across hardlinks. Publish synced bytes,
/// unlink the writable .part alias, then protect the object. A v3 chunk or manifest
/// instead uses link_tmp, which renames the already protected file without aliasing.
#[cfg(any(not(unix), test))]
fn commit_cas_tmp_non_unix(
    guard: &mut TempPartGuard,
    obj: &Path,
    hard_link: impl FnOnce(&Path, &Path) -> io::Result<()>,
    rename: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> Result<bool> {
    let tmp = guard
        .path()
        .ok_or_else(|| EpochError::Storage("temporary CAS staging path disarmed".into()))?;
    match hard_link(tmp, obj) {
        Ok(()) => {
            let removed = guard.remove_now();
            // A failed cleanup must not leave a published object writable.
            fsutil::set_path_mode(obj, OBJECT_FILE_MODE)?;
            removed?;
            return Ok(false);
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            if !reusable_object(obj)? {
                return Err(EpochError::Storage(format!(
                    "CAS object path is not a regular file: {}",
                    obj.display()
                )));
            }
        }
        // FAT/exFAT do not support hardlinks.
        Err(err)
            if err.kind() == io::ErrorKind::Unsupported
                || matches!(err.raw_os_error(), Some(1 | 50)) =>
        {
            match rename(tmp, obj) {
                Ok(()) => {
                    guard.disarm();
                    fsutil::set_path_mode(obj, OBJECT_FILE_MODE)?;
                    return Ok(false);
                }
                Err(_) if reusable_object(obj)? => {}
                Err(err) => return Err(EpochError::Io(err)),
            }
        }
        Err(err) => return Err(EpochError::Io(err)),
    }
    guard.remove_now()?;
    Ok(true)
}

/// Opens `path` read-only without following symlinks, requiring a regular file.
fn open_regular_source(path: &Path) -> Result<(File, fs::Metadata)> {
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
    let meta = src.metadata()?;
    if !meta.is_file() {
        return Err(EpochError::InvalidArgument(format!(
            "cas put_file expects a regular file: {}",
            path.display()
        )));
    }
    Ok((src, meta))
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

pub(crate) struct TempPartGuard {
    path: Option<PathBuf>,
}

impl TempPartGuard {
    pub(crate) const fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    fn disarm(&mut self) {
        self.path = None;
    }

    pub(crate) fn remove_now(&mut self) -> Result<()> {
        if let Some(path) = self.path.as_ref() {
            match crate::staging::remove_file_clearing_readonly(path) {
                Ok(()) => self.disarm(),
                Err(err) if err.kind() == io::ErrorKind::NotFound => self.disarm(),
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
    fn a_visible_shard_still_needs_a_durable_parent_after_failed_creation() {
        let root = tempdir().unwrap();
        let store = CasStore::open(root.path(), CasConfig::default()).unwrap();
        let data = b"retry first shard";
        fsutil::FAIL_DIR_SYNC.set(Some(store.cas_dir().to_owned()));
        let first = store.put_bytes(data);
        let retry = store.put_bytes(data);
        fsutil::FAIL_DIR_SYNC.set(None);
        assert!(first.is_err());
        assert!(
            retry.is_err(),
            "a visible shard name does not imply the root was synced"
        );
        assert!(store.put_bytes(data).is_ok());
    }

    #[test]
    fn pending_root_sync_survives_repeated_group_failures() {
        let root = tempdir().unwrap();
        let data = b"deferred shard";
        let first = CasStore::open(root.path(), CasConfig::default()).unwrap();
        let out = first.put_bytes(data).unwrap();
        let peer = CasStore::open(root.path(), CasConfig::default()).unwrap();
        peer.put_file_deferred_shard_sync(
            &first.object_path(&out.hash),
            Some((out.hash, out.size)),
        )
        .unwrap();
        fsutil::FAIL_DIR_SYNC.set(Some(peer.cas_dir().to_owned()));
        let attempt = peer.sync_dirty_shards();
        let retry = peer.clone().sync_dirty_shards();
        fsutil::FAIL_DIR_SYNC.set(None);
        assert!(attempt.is_err() && retry.is_err());
        peer.sync_dirty_shards().unwrap();
    }

    #[test]
    fn immediate_put_does_not_steal_a_pending_group_sync() {
        let root = tempdir().unwrap();
        let store = CasStore::open(root.path(), CasConfig::default()).unwrap();
        let data = b"shared shard";
        let hash = ContentHash::of(data);
        store.mark_shard_dirty(&hash);
        store.put_bytes(data).unwrap();
        assert!(store.put_bytes(data).unwrap().deduped);
        store.sync_shard(hash.as_bytes()[0]).unwrap();
        fsutil::FAIL_DIR_SYNC.set(Some(store.object_path(&hash).parent().unwrap().to_owned()));
        let flush = store.sync_dirty_shards();
        fsutil::FAIL_DIR_SYNC.set(None);
        assert!(flush.is_err());
        store.sync_dirty_shards().unwrap();
    }

    #[test]
    fn dedup_covers_a_visible_link_before_its_publishers_directory_sync() {
        let root = tempdir().unwrap();
        let data = b"concurrent publication";
        let hash = ContentHash::of(data);
        let first = CasStore::open(root.path(), CasConfig::default()).unwrap();
        let peer = CasStore::open(root.path(), CasConfig::default()).unwrap();
        let path = first.object_path(&hash);
        fsutil::FAIL_DIR_SYNC.set(Some(path.parent().unwrap().to_owned()));
        // The link is visible but no directory sync has succeeded. The peer
        // cannot rely on the first writer's private dirty bits.
        assert!(first.put_bytes(data).is_err());
        assert!(path.is_file());
        let grouped = peer
            .put_file_deferred_shard_sync(&path, Some((hash, data.len() as u64)))
            .unwrap();
        assert!(grouped.deduped);
        let group = peer.sync_dirty_shards();
        let direct = CasStore::open(root.path(), CasConfig::default())
            .unwrap()
            .put_bytes(data);
        fsutil::FAIL_DIR_SYNC.set(None);
        assert!(group.is_err() && direct.is_err());
        peer.sync_dirty_shards().unwrap();
        assert!(peer.put_bytes(data).unwrap().deduped);
    }

    #[test]
    fn dedup_retries_failed_shard_sync() {
        let root = tempdir().unwrap();
        let store = CasStore::open(root.path(), CasConfig::default()).unwrap();
        let data = b"durable after retry";
        let path = store.object_path(&ContentHash::of(data));
        fsutil::FAIL_DIR_SYNC.set(Some(path.parent().unwrap().to_owned()));
        assert!(store.put_bytes(data).is_err());
        assert!(path.is_file());
        let retry = store.put_bytes(data);
        fsutil::FAIL_DIR_SYNC.set(None);
        assert!(
            retry.is_err(),
            "a visible link still needs its directory synced"
        );
        assert!(store.put_bytes(data).unwrap().deduped);
        assert_eq!(store.get(&ContentHash::of(data)).unwrap(), data);
    }

    #[test]
    fn medium_dedup_does_not_need_a_writable_tmp_directory() {
        let dir = tempdir().unwrap();
        let store = CasStore::open(dir.path(), CasConfig::default()).unwrap();
        let src = dir.path().join("medium.bin");
        let data = vec![0x3b; 1024 * 1024];
        fs::write(&src, &data).unwrap();
        let first = store.put_file(&src).unwrap();
        assert!(!first.deduped);
        // More reliable than chmod when running the tests as root.
        fs::remove_dir(store.tmp_dir()).unwrap();
        let hit = store.put_file(&src).unwrap();
        assert!(hit.deduped && hit.stored);
        assert_eq!((hit.hash, hit.size), (first.hash, first.size));
        assert_eq!(store.get(&hit.hash).unwrap(), data);
        fs::write(&src, vec![0x9c; data.len()]).unwrap();
        assert!(store.put_file(&src).is_err());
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

    #[cfg(not(unix))]
    #[test]
    fn non_unix_dedup_repairs_unprotected_cas_object() {
        let dir = tempdir().unwrap();
        let store = CasStore::open(dir.path(), CasConfig::default()).unwrap();
        let obj = store.object_path(&ContentHash::of(b"content"));
        fs::create_dir_all(obj.parent().unwrap()).unwrap();
        fs::write(&obj, b"content").unwrap();
        assert!(store.put_bytes(b"content").unwrap().deduped);
        assert!(fs::metadata(obj).unwrap().permissions().readonly());
    }

    #[test]
    fn non_unix_cas_commit_removes_tmp_before_setting_readonly_and_handles_dedup_and_rename_fallback()
     {
        let dir = tempdir().unwrap();
        let obj = dir.path().join("obj");
        let tmp = dir.path().join("tmp.part");
        for (fallback, existing) in [(false, false), (false, true), (true, true), (true, false)] {
            if !existing {
                fsutil::remove_if_exists(&obj).unwrap();
            }
            fs::write(&tmp, b"object").unwrap();
            let mut guard = TempPartGuard::new(tmp.clone());
            let dedup = commit_cas_tmp_non_unix(
                &mut guard,
                &obj,
                |src, dst| {
                    assert!(!fs::metadata(src)?.permissions().readonly());
                    if fallback {
                        Err(io::ErrorKind::Unsupported.into())
                    } else {
                        fs::hard_link(src, dst)
                    }
                },
                |src, dst| {
                    assert!(fallback);
                    if existing {
                        Err(io::ErrorKind::AlreadyExists.into())
                    } else {
                        fs::rename(src, dst)
                    }
                },
            )
            .unwrap();
            assert_eq!(dedup, existing);
            assert!(guard.path().is_none());
            assert!(!tmp.exists());
            assert!(fs::metadata(&obj).unwrap().permissions().readonly());
            assert_eq!(fs::read(&obj).unwrap(), b"object");
        }
    }
}
