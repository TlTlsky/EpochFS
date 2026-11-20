use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::File;
use std::io::ErrorKind;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use epoch_core::types::{now_ms, BlobHash, EpochId, MountGen, OpenFileContext, PrincipalContext};
use fuser::FileType;

const WHOLE_FILE_SNAPSHOT_CHUNK: usize = 64 * 1024;

/// Telemetry payload emitted exclusively at `read()` time with the actual returned bytes (`H-01`).
///
/// Slice digest (`slice_hash`) is strictly separated from the whole-file CAS version
/// (`file_blob_hash` + `hash_verified` + `read_at_epoch`) so partial/chunked reads never
/// masquerade slice digests as verified whole-file versions.
#[derive(Debug, Clone)]
pub struct ReadObservation {
    pub fh: u64,
    pub ino: u64,
    pub rel_path: PathBuf,
    /// True when the inode has multiple hard-link paths and the exact opened path could not be disambiguated.
    pub path_ambiguous: bool,
    /// Sorted candidate workspace-relative paths when the inode has multiple hard links.
    pub candidate_paths: Vec<String>,
    pub offset: u64,
    pub bytes: Vec<u8>,
    /// BLAKE3 digest of the returned byte slice `bytes` (telemetry-only, NOT whole-file CAS version).
    pub slice_hash: BlobHash,
    /// Verified whole-file BLAKE3 digest consistent with `bytes`, or `None` when unverified (`H-01`).
    pub file_blob_hash: Option<BlobHash>,
    /// True iff `file_blob_hash` was verified from a snapshot consistent with the returned `bytes`.
    pub hash_verified: bool,
    /// Committed `EpochId` matching `(rel_path, file_blob_hash)`, or `None` during Dirty-Burst Window.
    pub read_at_epoch: Option<EpochId>,
    pub principal: PrincipalContext,
    pub gid: u32,
    pub observed_at_ms: u64,
}

/// Optional callback invoked when `read()` returns bytes to the FUSE caller (`H-01`).
pub type ReadTelemetryCallback = Arc<dyn Fn(&ReadObservation) + Send + Sync>;

/// Computes the canonical lowercase hex BLAKE3 digest of `bytes`.
pub fn hash_read_bytes(bytes: &[u8]) -> BlobHash {
    BlobHash::new(blake3::hash(bytes).to_hex().to_string())
}

fn read_at_retry(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    loop {
        match file.read_at(buf, offset) {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

/// Verifies and computes the whole-file BLAKE3 digest consistent with a `read()` slice
/// `slice_bytes` served from `[slice_offset .. slice_offset + slice_bytes.len()]` (`H-01`).
///
/// Returns `Some(whole_file_hash)` ONLY if:
/// 1. `fstat` before and after snapshot streaming observes identical `(ino, len, mtime, ctime)`;
/// 2. `slice_bytes.len()` matches the expected read length for `requested_size` at `slice_offset`;
/// 3. Streaming `[0 .. size_before]` matches `slice_bytes` byte-for-byte across the overlapping range
///    and confirms EOF at `size_before`.
///
/// Otherwise returns `None` so callers record `hash_verified = false, blob_hash = None`.
pub fn snapshot_verified_whole_file_hash(
    file: &File,
    slice_offset: u64,
    requested_size: usize,
    slice_bytes: &[u8],
) -> Option<BlobHash> {
    let meta_before = file.metadata().ok()?;
    let size_before = meta_before.len();

    if slice_offset < size_before {
        let remaining = usize::try_from(size_before - slice_offset).unwrap_or(usize::MAX);
        let expected_len = requested_size.min(remaining);
        if slice_bytes.len() != expected_len {
            return None;
        }
    } else if !slice_bytes.is_empty() {
        return None;
    }

    let candidate_hash = if slice_offset == 0 && slice_bytes.len() as u64 == size_before {
        let mut eof_probe = [0u8; 1];
        if read_at_retry(file, &mut eof_probe, size_before).ok()? != 0 {
            return None;
        }
        hash_read_bytes(slice_bytes)
    } else {
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0u8; WHOLE_FILE_SNAPSHOT_CHUNK];
        let mut pos = 0u64;
        let slice_end = slice_offset.saturating_add(slice_bytes.len() as u64);

        while pos < size_before {
            let to_read = usize::try_from(size_before - pos)
                .unwrap_or(WHOLE_FILE_SNAPSHOT_CHUNK)
                .min(WHOLE_FILE_SNAPSHOT_CHUNK);
            let n = read_at_retry(file, &mut buf[..to_read], pos).ok()?;
            if n == 0 {
                return None;
            }
            let chunk = &buf[..n];
            hasher.update(chunk);

            let chunk_end = pos + n as u64;
            let ov_start = pos.max(slice_offset);
            let ov_end = chunk_end.min(slice_end);
            if ov_start < ov_end {
                let c_from = (ov_start - pos) as usize;
                let c_to = (ov_end - pos) as usize;
                let s_from = (ov_start - slice_offset) as usize;
                let s_to = (ov_end - slice_offset) as usize;
                if chunk[c_from..c_to] != slice_bytes[s_from..s_to] {
                    return None;
                }
            }
            pos = chunk_end;
        }

        let mut eof_probe = [0u8; 1];
        if read_at_retry(file, &mut eof_probe, size_before).ok()? != 0 {
            return None;
        }
        BlobHash::new(hasher.finalize().to_hex().to_string())
    };

    let meta_after = file.metadata().ok()?;
    let unchanged = meta_after.ino() == meta_before.ino()
        && meta_after.len() == size_before
        && meta_after.mtime() == meta_before.mtime()
        && meta_after.mtime_nsec() == meta_before.mtime_nsec()
        && meta_after.ctime() == meta_before.ctime()
        && meta_after.ctime_nsec() == meta_before.ctime_nsec();
    if !unchanged {
        return None;
    }

    Some(candidate_hash)
}

/// Open file handle tracked by `EpochFuseFs` (`H-01`: no `blob_hash` cached at `open()`).
#[derive(Debug)]
pub struct OpenHandleEntry {
    pub context: OpenFileContext,
    pub gid: u32,
    pub file: Arc<File>,
    pub dirty_since_open: AtomicBool,
    pub confirmed_rel_path: Mutex<Option<String>>,
}

/// Input context for registering a newly opened or created file handle.
#[derive(Debug, Clone)]
pub struct OpenHandleSpec {
    pub ino: u64,
    pub rel_path: String,
    pub open_flags: i32,
    pub mount_gen: MountGen,
    pub principal: PrincipalContext,
    pub gid: u32,
    pub is_sensitive: bool,
    pub initial_dirty: bool,
}

/// Thread-safe table of active FUSE open file handles (`fh: u64`).
#[derive(Debug)]
pub struct OpenHandleTable {
    next_fh: AtomicU64,
    handles: RwLock<HashMap<u64, Arc<OpenHandleEntry>>>,
}

impl Default for OpenHandleTable {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenHandleTable {
    pub fn new() -> Self {
        Self {
            next_fh: AtomicU64::new(1),
            handles: RwLock::new(HashMap::new()),
        }
    }

    /// Allocates a monotonic `fh` and stores `file` + `OpenFileContext` without reading or hashing bytes (`H-01`).
    pub fn insert(&self, file: File, spec: OpenHandleSpec) -> OpenFileContext {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        let context = OpenFileContext {
            fh,
            ino: spec.ino,
            rel_path: spec.rel_path,
            open_flags: spec.open_flags,
            mount_gen: spec.mount_gen,
            principal: spec.principal,
            opened_at_ms: now_ms(),
            is_sensitive: spec.is_sensitive,
        };
        let entry = Arc::new(OpenHandleEntry {
            context: context.clone(),
            gid: spec.gid,
            file: Arc::new(file),
            dirty_since_open: AtomicBool::new(spec.initial_dirty),
            confirmed_rel_path: Mutex::new(None),
        });
        let mut guard = self.handles.write().expect("open handle write lock");
        guard.insert(fh, entry);
        context
    }

    pub fn get(&self, fh: u64) -> Option<Arc<OpenHandleEntry>> {
        let guard = self.handles.read().expect("open handle read lock");
        guard.get(&fh).cloned()
    }

    pub fn remove(&self, fh: u64) -> Option<Arc<OpenHandleEntry>> {
        let mut guard = self.handles.write().expect("open handle write lock");
        guard.remove(&fh)
    }

    /// Finds any open backing `File` for `ino` (used by `getattr` on unlinked open files under ABI 7.8).
    pub fn find_file_for_ino(&self, ino: u64) -> Option<Arc<File>> {
        let guard = self.handles.read().expect("open handle read lock");
        guard
            .values()
            .find(|entry| entry.context.ino == ino)
            .map(|entry| Arc::clone(&entry.file))
    }

    pub fn len(&self) -> usize {
        self.handles.read().expect("open handle read lock").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Snapshot of a single directory entry for `readdir` pagination.
#[derive(Debug, Clone)]
pub struct DirEntrySnapshot {
    pub ino: u64,
    pub kind: FileType,
    pub name: OsString,
}

/// Thread-safe snapshot slot for an open directory handle.
pub type DirSnapshotSlot = Arc<Mutex<Option<Vec<DirEntrySnapshot>>>>;

/// Thread-safe table of active directory handles (`opendir` / `readdir` / `releasedir`).
#[derive(Debug)]
pub struct DirHandleTable {
    next_fh: AtomicU64,
    handles: RwLock<HashMap<u64, DirSnapshotSlot>>,
}

impl Default for DirHandleTable {
    fn default() -> Self {
        Self::new()
    }
}

impl DirHandleTable {
    pub fn new() -> Self {
        Self {
            next_fh: AtomicU64::new(1),
            handles: RwLock::new(HashMap::new()),
        }
    }

    pub fn allocate(&self) -> u64 {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.handles.write().expect("dir handle write lock");
        guard.insert(fh, Arc::new(Mutex::new(None)));
        fh
    }

    pub fn get(&self, fh: u64) -> Option<DirSnapshotSlot> {
        let guard = self.handles.read().expect("dir handle read lock");
        guard.get(&fh).cloned()
    }

    pub fn remove(&self, fh: u64) {
        let mut guard = self.handles.write().expect("dir handle write lock");
        guard.remove(&fh);
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use tempfile::NamedTempFile;

    use super::*;

    #[test]
    fn snapshot_verified_whole_file_hash_unifies_partial_slices_and_detects_tampering() {
        let mut tmp = NamedTempFile::new().unwrap();
        let payload = b"0123456789abcdef_whole_file_payload";
        tmp.write_all(payload).unwrap();
        tmp.flush().unwrap();

        let expected_whole = hash_read_bytes(payload);
        let reader = File::open(tmp.path()).unwrap();

        // Non-zero offset partial slices produce identical whole-file digest.
        let h_head = snapshot_verified_whole_file_hash(&reader, 0, 6, &payload[0..6]).unwrap();
        let h_mid = snapshot_verified_whole_file_hash(&reader, 6, 10, &payload[6..16]).unwrap();
        let h_tail = snapshot_verified_whole_file_hash(&reader, 16, 4096, &payload[16..]).unwrap();
        let h_eof =
            snapshot_verified_whole_file_hash(&reader, payload.len() as u64, 4096, b"").unwrap();

        assert_eq!(h_head, expected_whole);
        assert_eq!(h_mid, expected_whole);
        assert_eq!(h_tail, expected_whole);
        assert_eq!(h_eof, expected_whole);
        assert_ne!(hash_read_bytes(&payload[6..16]), expected_whole);

        // Simulated mid-read concurrent overwrite (slice bytes disagree with current file bytes) -> None!
        assert!(snapshot_verified_whole_file_hash(&reader, 6, 10, b"stale_data").is_none());
    }

    #[test]
    fn open_handle_table_allocates_monotonic_fh_without_hashing() {
        let tmp = NamedTempFile::new().unwrap();
        let file1 = File::open(tmp.path()).unwrap();
        let file2 = File::open(tmp.path()).unwrap();

        let table = OpenHandleTable::new();
        let ctx1 = table.insert(
            file1,
            OpenHandleSpec {
                ino: 2,
                rel_path: "a.txt".into(),
                open_flags: libc::O_RDONLY,
                mount_gen: 1,
                principal: PrincipalContext::unknown(10, 1, 1000, "cat"),
                gid: 1000,
                is_sensitive: false,
                initial_dirty: false,
            },
        );
        let ctx2 = table.insert(
            file2,
            OpenHandleSpec {
                ino: 2,
                rel_path: "a.txt".into(),
                open_flags: libc::O_RDONLY,
                mount_gen: 1,
                principal: PrincipalContext::unknown(11, 1, 1000, "cat"),
                gid: 1000,
                is_sensitive: false,
                initial_dirty: false,
            },
        );

        assert_eq!(ctx1.fh, 1);
        assert_eq!(ctx2.fh, 2);
        assert_eq!(table.len(), 2);
        assert!(table.remove(ctx1.fh).is_some());
        assert_eq!(table.len(), 1);
    }
}
