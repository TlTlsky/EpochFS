//! Proof that work-directory files hold their recorded content, so `fork` need not re-read them.
//!
//! A fork hardlinks files of the source work directory. Before a file is shared, its bytes must be
//! known to match the hash in `meta.db`: the directory can be edited while unmounted or behind the
//! mount. Hashing every file proves that but costs a full read per fork. This module remembers the
//! result of an earlier hash together with the [`FileStamp`] of the inode it was computed from.
//!
//! # When a hash is skipped
//!
//! Only if device, inode, size, `mtime`, `ctime` and the wanted hash all equal the remembered ones.
//! `ctime` is what makes this safe: every write, truncate, chmod, rename or link moves it, and no
//! system call can set it back, so an edit that restores `mtime` is still noticed.
//!
//! That argument has gaps, each closed by not remembering (or not believing) the hash:
//! - Timestamps are only as fine as a kernel tick. A file whose `ctime` is younger than
//!   [`RACY_WINDOW`] when hashing starts is not remembered.
//! - A store through an already dirty shared mapping does not move `ctime`. A file that anybody
//!   has open for writing or mapped writable is not remembered; a momentary read lease tells.
//! - After a power failure an inode can keep its new `ctime` but lose the data. The store is bound
//!   to the kernel's boot id and is worthless after a restart.
//! - Some file systems do not maintain `ctime` this way. Only ext2/3/4, XFS and Btrfs are trusted.
//!
//! Creating a hardlink moves `ctime` itself, so the stamp is taken again right after the link and
//! accepted if only `ctime` changed. What remains is a process that, bypassing the mount, writes a
//! file *and* resets its `mtime` between that check and the end of the link's timer tick.
//!
//! Damage to the storage medium below an unchanged inode is not noticed either; `epochfs fsck`
//! re-reads the files. The store is a cache: it may be deleted, and older programs ignore it.

use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::cas::CasStore;
use crate::fsutil;
use crate::model::{ContentHash, FileKind, RelPath};
use crate::staging::metadata_mode;

use super::TreeEntry;
use super::materialize::ancestor_rel_paths;

const STORE_FILE: &str = "fork_witness.bin";
const MAGIC: &[u8; 8] = b"EFSWIT01";
const RECORD_LEN: usize = 7 * 8 + 32;
/// Longer than any timer tick (at most 10 ms), so that a later change gets a different `ctime`.
const RACY_WINDOW: Duration = Duration::from_millis(50);
const MAX_THREADS: usize = 4;

/// Identity and change markers of an inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

impl FileStamp {
    pub(super) fn of(meta: &fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.size(),
                mtime: (meta.mtime(), meta.mtime_nsec()),
                ctime: (meta.ctime(), meta.ctime_nsec()),
            }
        }
        #[cfg(not(unix))]
        Self {
            dev: 0,
            ino: 0,
            size: meta.len(),
            mtime: (0, 0),
            ctime: (0, 0),
        }
    }

    /// Whether `self` can be the same unmodified file as `before` after a link was added to it.
    pub(super) fn same_but_ctime(&self, before: &Self) -> bool {
        Self {
            ctime: before.ctime,
            ..*self
        } == *before
    }

    /// Whether `ctime` is old enough for any change from now on to give a different one.
    fn is_settled(&self) -> bool {
        let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
            return false;
        };
        let (Ok(sec), Ok(nsec)) = (u64::try_from(self.ctime.0), u32::try_from(self.ctime.1)) else {
            return false;
        };
        now.checked_sub(Duration::new(sec, nsec))
            .is_some_and(|age| age > RACY_WINDOW)
    }

    fn encode(&self, hash: &ContentHash, out: &mut Vec<u8>) {
        for field in [
            self.dev,
            self.ino,
            self.size,
            self.mtime.0 as u64,
            self.mtime.1 as u64,
            self.ctime.0 as u64,
            self.ctime.1 as u64,
        ] {
            out.extend_from_slice(&field.to_le_bytes());
        }
        out.extend_from_slice(hash.as_bytes());
    }

    fn decode(record: &[u8]) -> Option<(Self, ContentHash)> {
        let field = |i: usize| -> Option<u64> {
            Some(u64::from_le_bytes(
                record.get(i * 8..i * 8 + 8)?.try_into().ok()?,
            ))
        };
        let stamp = Self {
            dev: field(0)?,
            ino: field(1)?,
            size: field(2)?,
            mtime: (field(3)? as i64, field(4)? as i64),
            ctime: (field(5)? as i64, field(6)? as i64),
        };
        let hash: [u8; 32] = record.get(56..RECORD_LEN)?.try_into().ok()?;
        Some((stamp, ContentHash::from_bytes(hash)))
    }
}

/// Hashes remembered from earlier forks of a workspace, keyed by inode so that branches which
/// share a file also share its entry.
#[derive(Debug, Default)]
pub(super) struct WitnessStore {
    /// `None` where stamps cannot be trusted; then nothing is believed or remembered.
    location: Option<(PathBuf, String)>,
    known: HashMap<(u64, u64), (FileStamp, ContentHash)>,
}

impl WitnessStore {
    /// Loads the store for files below `work_dir`. An unusable store is treated as empty.
    pub(super) fn load(state_dir: &Path, work_dir: &Path) -> Self {
        let Some(boot_id) = trusted_boot_id(work_dir) else {
            return Self::default();
        };
        let path = state_dir.join(STORE_FILE);
        let known = fsutil::is_regular_file(&path)
            .is_ok_and(|yes| yes)
            .then(|| fs::read(&path).ok())
            .flatten()
            .and_then(|bytes| decode_store(&bytes, &boot_id))
            .unwrap_or_default();
        Self {
            location: Some((path, boot_id)),
            known,
        }
    }

    fn confirms(&self, stamp: &FileStamp, hash: &ContentHash) -> bool {
        self.known.get(&(stamp.dev, stamp.ino)) == Some(&(*stamp, *hash))
    }

    /// Replaces the store by `fresh` plus as many older entries as are worth keeping. Best effort:
    /// a lost store only makes the next fork hash again.
    pub(super) fn save(mut self, fresh: &[(FileStamp, ContentHash)]) {
        let Some((path, boot_id)) = self.location.take() else {
            return;
        };
        if fresh.is_empty() {
            return;
        }
        for (stamp, _) in fresh {
            self.known.remove(&(stamp.dev, stamp.ino));
        }
        // Entries of deleted files are never looked up again, so their number must be bounded.
        let older = self.known.values().take(3 * fresh.len() + 10_000);
        let mut bytes = Vec::with_capacity(128 + 4 * fresh.len() * RECORD_LEN);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(ContentHash::of(boot_id.as_bytes()).as_bytes());
        for (stamp, hash) in fresh.iter().chain(older) {
            stamp.encode(hash, &mut bytes);
        }
        let sum = ContentHash::of(&bytes);
        bytes.extend_from_slice(sum.as_bytes());
        let _ = fsutil::write_private_file_atomic(&path, &bytes, 0o600);
    }
}

fn decode_store(
    bytes: &[u8],
    boot_id: &str,
) -> Option<HashMap<(u64, u64), (FileStamp, ContentHash)>> {
    let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(32)?)?;
    if ContentHash::of(body).as_bytes() != sum {
        return None;
    }
    let rest = body.strip_prefix(MAGIC)?;
    let records = rest.strip_prefix(ContentHash::of(boot_id.as_bytes()).as_bytes().as_slice())?;
    records
        .chunks(RECORD_LEN)
        .map(|r| FileStamp::decode(r).map(|(s, h)| ((s.dev, s.ino), (s, h))))
        .collect()
}

/// The boot id, if `work_dir` is on a file system whose `ctime` can be relied on.
#[cfg(target_os = "linux")]
fn trusted_boot_id(work_dir: &Path) -> Option<String> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(work_dir.as_os_str().as_bytes()).ok()?;
    let mut buf = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `path` is NUL-terminated and `buf` is large enough; it is read only on success.
    let fs_type = unsafe {
        if libc::statfs(path.as_ptr(), buf.as_mut_ptr()) != 0 {
            return None;
        }
        buf.assume_init().f_type
    };
    let trusted = [
        libc::EXT4_SUPER_MAGIC,
        libc::XFS_SUPER_MAGIC,
        libc::BTRFS_SUPER_MAGIC,
    ];
    if !trusted.contains(&fs_type) {
        return None;
    }
    let id = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let id = id.trim();
    (!id.is_empty()).then(|| id.to_owned())
}

#[cfg(not(target_os = "linux"))]
fn trusted_boot_id(_work_dir: &Path) -> Option<String> {
    None
}

/// A source file whose content was found to match its tree entry.
#[derive(Debug, Clone, Copy)]
pub(super) struct Verified {
    pub(super) stamp: FileStamp,
    /// Whether the finding may outlive this fork.
    pub(super) lasting: bool,
    pub(super) reused: bool,
}

/// Checks that the file at `src` has the kind, size, mode and content of `entry`, and is not an
/// object inside CAS. Returns `None` if not, or if it cannot be told.
pub(super) fn verify_source_file(
    store: &WitnessStore,
    cas: &CasStore,
    entry: &TreeEntry,
    src: &Path,
) -> Option<Verified> {
    let hash = entry.content_hash?;
    let meta = fs::symlink_metadata(src).ok()?;
    let mode = entry.mode & 0o7777;
    if !meta.is_file() || meta.len() != entry.size || metadata_mode(&meta) != mode {
        return None;
    }
    let stamp = FileStamp::of(&meta);
    let verified = |lasting, reused| {
        Some(Verified {
            stamp,
            lasting,
            reused,
        })
    };
    // The CAS check below held when this was remembered, and a new link would have moved `ctime`.
    if store.confirms(&stamp, &hash) {
        return verified(true, true);
    }
    if fs::symlink_metadata(cas.object_path(&hash)).is_ok_and(|obj| {
        let obj = FileStamp::of(&obj);
        (obj.dev, obj.ino) == (stamp.dev, stamp.ino)
    }) {
        return None;
    }
    if entry.size == 0 {
        return verified(false, false);
    }
    let settled = store.location.is_some() && stamp.is_settled();
    let file = match open_noatime(src) {
        Ok(file) => file,
        // Its owner cannot read it, so the content was recorded when it was still readable.
        Err(e) if e.kind() == ErrorKind::PermissionDenied && mode & 0o400 == 0 => {
            return if has_any_deferred_snapshots(cas.cas_dir().parent()) {
                None
            } else {
                verified(false, false)
            };
        }
        Err(_) => return None,
    };
    let lasting = settled && has_no_writer(&file);
    let (actual, _) = fsutil::hash_file_blake3(&file).ok()?;
    let unchanged = FileStamp::of(&file.metadata().ok()?) == stamp;
    if actual == hash && unchanged {
        verified(lasting, false)
    } else {
        None
    }
}

/// Which files of `source_dir` a fork can share, established before anything is created.
#[derive(Debug, Default)]
pub(super) struct LinkPlan {
    pub(super) store: WitnessStore,
    pub(super) files: HashMap<RelPath, Verified>,
}

impl LinkPlan {
    /// Checks every target file that the source branch has under the same path, content and mode.
    pub(super) fn prepare(
        store: WitnessStore,
        cas: &CasStore,
        source_dir: &Path,
        source_entries: &[TreeEntry],
        target_entries: &[TreeEntry],
    ) -> Self {
        // Windows cannot report link counts, so branches there never share files.
        if cfg!(not(unix))
            || source_dir.starts_with(cas.cas_dir())
            || !fsutil::is_real_dir(source_dir).unwrap_or(false)
        {
            return Self::default();
        }
        let source: HashMap<&RelPath, &TreeEntry> =
            source_entries.iter().map(|e| (&e.rel_path, e)).collect();
        let mut real_dirs: HashMap<RelPath, bool> = HashMap::new();
        let candidates: Vec<&TreeEntry> = target_entries
            .iter()
            .filter(|e| {
                e.kind == FileKind::File
                    && source.get(&e.rel_path).is_some_and(|s| {
                        s.kind == FileKind::File
                            && s.content_hash == e.content_hash
                            && s.size == e.size
                            && s.mode & 0o7777 == e.mode & 0o7777
                    })
                    && ancestor_rel_paths(&e.rel_path).into_iter().all(|dir| {
                        let abs = source_dir.join(dir.as_str());
                        *real_dirs
                            .entry(dir)
                            .or_insert_with(|| fsutil::is_real_dir(&abs).unwrap_or(false))
                    })
            })
            .collect();
        let checked = parallel_map(&candidates, |e| {
            verify_source_file(&store, cas, e, &source_dir.join(e.rel_path.as_str()))
        });
        let files = candidates
            .iter()
            .zip(checked)
            .filter_map(|(e, v)| Some((e.rel_path.clone(), v?)))
            .collect();
        Self { store, files }
    }
}

/// Maps `f` over `items` on a few threads, keeping the order.
pub(super) fn parallel_map<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> R + Sync) -> Vec<R> {
    const BATCH: usize = 128;
    let threads = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MAX_THREADS)
        .min(items.len().div_ceil(BATCH));
    if threads <= 1 {
        return items.iter().map(f).collect();
    }
    let next = AtomicUsize::new(0);
    let work = || {
        let mut done = Vec::new();
        loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            let Some(batch) = items.chunks(BATCH).nth(i) else {
                return done;
            };
            done.push((i, batch.iter().map(&f).collect::<Vec<R>>()));
        }
    };
    let mut parts = std::thread::scope(|s| {
        let spawned: Vec<_> = (1..threads)
            .map_while(|_| std::thread::Builder::new().spawn_scoped(s, work).ok())
            .collect();
        let mut parts = work();
        for handle in spawned {
            match handle.join() {
                Ok(part) => parts.extend(part),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        parts
    });
    parts.sort_by_key(|(i, _)| *i);
    parts.into_iter().flat_map(|(_, part)| part).collect()
}

fn open_noatime(path: &Path) -> std::io::Result<fs::File> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NOATIME);
        match opts.open(path) {
            Err(e) if e.raw_os_error() == Some(libc::EPERM) => {}
            other => return other,
        }
    }
    fsutil::open_nofollow(&mut opts);
    opts.open(path)
}

/// Whether nobody has the file open for writing or mapped writable at this moment.
///
/// The kernel grants a read lease only then. The lease is given back at once. Only the owner of a
/// file may ask, so files of others count as possibly being written.
#[cfg(target_os = "linux")]
fn has_no_writer(file: &fs::File) -> bool {
    use std::os::fd::AsRawFd;
    const F_SETSIG: libc::c_int = 10;
    let fd = file.as_raw_fd();
    // SAFETY: plain `fcntl` calls on an open descriptor. If somebody opens the file for writing
    // while the lease is held, the kernel signals this process. The default, SIGIO, would kill it;
    // SIGURG is ignored unless a handler is installed.
    unsafe {
        libc::fcntl(fd, F_SETSIG, libc::SIGURG) == 0
            && libc::fcntl(fd, libc::F_SETLEASE, libc::F_RDLCK) == 0
            && libc::fcntl(fd, libc::F_SETLEASE, libc::F_UNLCK) == 0
    }
}

#[cfg(not(target_os = "linux"))]
fn has_no_writer(_file: &fs::File) -> bool {
    false
}

fn has_any_deferred_snapshots(state_dir: Option<&Path>) -> bool {
    let Some(sd) = state_dir else {
        return false;
    };
    let Ok(branches) = fs::read_dir(sd.join("staging/deferred")) else {
        return false;
    };
    branches.flatten().any(|branch| {
        fs::read_dir(branch.path()).is_ok_and(|mut files| files.any(|file| file.is_ok()))
    })
}
