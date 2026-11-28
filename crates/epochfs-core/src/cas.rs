//! Day 1 (§7.1): BLAKE3 content-addressed object store (`tmp -> fsync -> rename`) and deduplication.
//!
//! Layout inside `<state_dir>`:
//! - `cas/` (`0700`): sharded immutable object store
//! - `cas/tmp/` (`0700`): staging area for `<pid>-<nanos>-<seq>.part` files
//! - `cas/<xx>/<64-hex>` (`0400`): content-addressed object keyed by lowercase BLAKE3 hex digest
//!
//! Files larger than [`CasConfig::large_file_threshold`] (default 64 MiB) are hashed only so
//! callers can record metadata-only markers (§5.3.1, §5.9) without copying their payload bytes.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::model::{ContentHash, EpochError, Result};

/// Default threshold above which files are metadata-hashed only and not copied into CAS (64 MiB).
pub const DEFAULT_LARGE_FILE_THRESHOLD: u64 = 64 * 1024 * 1024;

const STREAM_BUF_SIZE: usize = 64 * 1024;
const DIR_MODE: u32 = 0o700;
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
}

impl CasStore {
    /// Opens or initializes `<state_dir>/cas/` and `<state_dir>/cas/tmp/` with mode `0700`.
    pub fn open(state_dir: impl AsRef<Path>, cfg: CasConfig) -> Result<Self> {
        let state_dir = state_dir.as_ref();
        ensure_dir_mode(state_dir, DIR_MODE)?;

        let cas_dir = state_dir.join("cas");
        let tmp_dir = cas_dir.join("tmp");
        let created_cas = ensure_dir_mode(&cas_dir, DIR_MODE)?;
        let created_tmp = ensure_dir_mode(&tmp_dir, DIR_MODE)?;
        if created_cas {
            fsync_dir(state_dir)?;
        }
        if created_tmp {
            fsync_dir(&cas_dir)?;
        }
        Ok(Self {
            cas_dir,
            tmp_dir,
            cfg,
        })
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

    /// Returns `true` if the CAS object for `hash` exists on disk as a regular file.
    #[must_use]
    pub fn contains(&self, hash: &ContentHash) -> bool {
        self.object_path(hash).is_file()
    }

    /// Stores an in-memory byte slice using atomic `tmp -> fsync -> rename` durability.
    pub fn put_bytes(&self, data: &[u8]) -> Result<PutOutcome> {
        let size = data.len() as u64;
        let hash = ContentHash::of(data);
        if size > self.cfg.large_file_threshold {
            return Ok(PutOutcome::skipped(hash, size));
        }
        if self.object_path(&hash).try_exists()? {
            return Ok(PutOutcome::stored(hash, size, true));
        }

        let (tmp_path, mut tmp_file) = self.create_tmp_part()?;
        let guard = TempPartGuard::new(tmp_path);
        tmp_file.write_all(data)?;
        let deduped = self.finalize_tmp_file(tmp_file, guard, &hash)?;
        Ok(PutOutcome::stored(hash, size, deduped))
    }

    /// Streams `path` in a single pass into `cas/tmp/<unique>.part` while computing its BLAKE3
    /// digest, then `sync_all`s and atomically promotes (or deduplicates) the object.
    pub fn put_file(&self, path: &Path) -> Result<PutOutcome> {
        let mut src = File::open(path)?;
        let meta = src.metadata()?;
        if !meta.is_file() {
            return Err(EpochError::InvalidArgument(format!(
                "cas put_file expects a regular file: {}",
                path.display()
            )));
        }

        let mut hasher = blake3::Hasher::new();
        if meta.len() > self.cfg.large_file_threshold {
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
        let deduped = self.finalize_tmp_file(tmp_file, guard, &hash)?;
        Ok(PutOutcome::stored(hash, copied, deduped))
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
        match File::open(self.object_path(hash)) {
            Ok(file) => Ok(file),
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
                match fs::remove_file(&path) {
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
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(TMP_FILE_MODE);
        }
        let file = opts.open(&path)?;
        Ok((path, file))
    }

    fn finalize_tmp_file(
        &self,
        tmp_file: File,
        mut guard: TempPartGuard,
        hash: &ContentHash,
    ) -> Result<bool> {
        set_file_mode(&tmp_file, OBJECT_FILE_MODE)?;
        tmp_file.sync_all()?;
        drop(tmp_file);
        self.commit_tmp_object(&mut guard, hash)
    }

    fn commit_tmp_object(&self, guard: &mut TempPartGuard, hash: &ContentHash) -> Result<bool> {
        let obj_path = self.object_path(hash);
        let shard_dir = obj_path
            .parent()
            .ok_or_else(|| EpochError::Storage("CAS object path missing shard parent".into()))?;
        if ensure_dir_mode(shard_dir, DIR_MODE)? {
            fsync_dir(&self.cas_dir)?;
        }
        if obj_path.try_exists()? {
            guard.remove_now()?;
            return Ok(true);
        }

        let tmp_path = guard
            .path()
            .ok_or_else(|| EpochError::Storage("temporary CAS staging path disarmed".into()))?;
        match fs::rename(tmp_path, &obj_path) {
            Ok(()) => {
                guard.disarm();
                fsync_dir(shard_dir)?;
                Ok(false)
            }
            Err(_) if obj_path.is_file() => {
                guard.remove_now()?;
                Ok(true)
            }
            Err(err) => Err(EpochError::Io(err)),
        }
    }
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

    fn disarm(&mut self) {
        self.path = None;
    }

    fn remove_now(&mut self) -> Result<()> {
        if let Some(path) = self.path.take() {
            match fs::remove_file(path) {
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
            let _ = fs::remove_file(path);
        }
    }
}

fn ensure_dir_mode(dir: &Path, mode: u32) -> Result<bool> {
    if dir.try_exists()? {
        set_path_mode(dir, mode)?;
        return Ok(false);
    }
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(mode);
    }
    match builder.create(dir) {
        Ok(()) => {
            set_path_mode(dir, mode)?;
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            set_path_mode(dir, mode)?;
            Ok(false)
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

fn set_path_mode(path: &Path, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = (path, mode);
    Ok(())
}

fn set_file_mode(file: &File, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = (file, mode);
    Ok(())
}

fn fsync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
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
    fn day1_demo_dedup_8mib_timings() {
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
            "[day1-cas-demo] 8 MiB put #1 (cold): {:?}, put #2 (dedup): {:?}, hash={}",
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

        for h in handles {
            let out = h.join().unwrap();
            assert!(out.stored);
            assert_eq!(out.hash, expected_hash);
            assert_eq!(out.size, payload.len() as u64);
        }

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
        set_path_mode(&obj_path, 0o600).unwrap();
        let mut raw = fs::read(&obj_path).unwrap();
        raw[0] ^= 0xff;
        fs::write(&obj_path, &raw).unwrap();
        set_path_mode(&obj_path, OBJECT_FILE_MODE).unwrap();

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
}
