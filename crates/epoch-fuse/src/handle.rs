use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use epoch_core::types::{now_ms, BlobHash, MountGen, OpenFileContext, PrincipalContext};
use fuser::FileType;

/// Telemetry payload emitted exclusively at `read()` time with the actual returned bytes (`H-01`).
#[derive(Debug, Clone)]
pub struct ReadObservation {
    pub fh: u64,
    pub ino: u64,
    pub rel_path: PathBuf,
    pub offset: u64,
    pub bytes: Vec<u8>,
    pub blob_hash: BlobHash,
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

/// Open file handle tracked by `EpochFuseFs` (`H-01`: no `blob_hash` cached at `open()`).
#[derive(Debug)]
pub struct OpenHandleEntry {
    pub context: OpenFileContext,
    pub gid: u32,
    pub file: Arc<File>,
    pub dirty_since_open: AtomicBool,
    pub is_append: bool,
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
    pub is_append: bool,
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
            is_append: spec.is_append,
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
    use tempfile::NamedTempFile;

    use super::*;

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
                is_append: false,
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
                is_append: false,
            },
        );

        assert_eq!(ctx1.fh, 1);
        assert_eq!(ctx2.fh, 2);
        assert_eq!(table.len(), 2);
        assert!(table.remove(ctx1.fh).is_some());
        assert_eq!(table.len(), 1);
    }
}
