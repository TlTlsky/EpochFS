//! Thin Linux `fuser::Filesystem` protocol adapter delegating VFS handle/staging state and write
//! interception to [`epochfs_core::intercept::ViewSessionCore`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::fs::File;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime};

use epochfs_core::cas::CasStore;
use epochfs_core::intercept::{
    CacheTier, SetattrSpec, VfsAttr, VfsEntryKind, ViewSessionCore, open_flags,
};
pub use epochfs_core::intercept::{InterceptConfig, SharedInterceptRuntime, ViewInterceptContext};
use epochfs_core::model::{ContentHash, Result as CoreResult};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
pub use epochfs_core::runtime::EngineState;
use epochfs_core::staging::PendingFileTime;
use epochfs_core::wal_meta::Journal;
use fuser::{
    FileAttr, FileType, Filesystem, KernelConfig, MountOption, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request,
    TimeOrNow,
};
use nix::sys::statvfs::statvfs;

pub use crate::LinuxBackingIo;
use crate::proc_probe::probe_caller;

use crate::cache::LinuxFuseCacheInvalidator;
const _: () = assert!(open_flags::VFS_FOPEN_DIRECT_IO == fuser::consts::FOPEN_DIRECT_IO);
const _: () = assert!(open_flags::VFS_FOPEN_KEEP_CACHE == fuser::consts::FOPEN_KEEP_CACHE);

/// Kernel attribute/entry TTL policy for intercepted mounts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TtlPolicy {
    /// Every cacheable reply uses the configured `attr_ttl` (`0` disables metadata caching).
    #[default]
    Fixed,
    /// Path-tiered TTLs (volatile Git/lock state `0`, tracked files `attr_ttl` or 1 s, immutable
    /// Git objects and bypassed build outputs 3 s) with contention backoff.
    Adaptive,
}

/// Returns the standard mount options for an EpochFS workspace view.
#[must_use]
pub fn mount_options(ws_id: &str) -> Vec<MountOption> {
    vec![
        MountOption::FSName(format!("epochfs:{ws_id}")),
        MountOption::Subtype("epochfs".to_string()),
        MountOption::DefaultPermissions,
        MountOption::RW,
    ]
}

/// Default [`AttributionProbe`] adapter wrapping [`crate::proc_probe::probe_caller`].
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultProcProbe;

impl AttributionProbe for DefaultProcProbe {
    fn resolve(&self, _view_id: &str, pid: u32, uid: u32) -> CoreResult<AttributedIdentity> {
        let (actor_id, session_id, tool, trust_level, evidence) = probe_caller(pid, uid);
        Ok(AttributedIdentity {
            actor_id,
            session_id,
            tool,
            trust_level,
            evidence,
        })
    }
}

/// Linux `include/uapi/linux/fuse.h` `FOPEN_NOFLUSH` (`1 << 5`, Linux >= 6.0; ignored on older kernels).
const FUSE_FOPEN_NOFLUSH: u32 = 1 << 5;

/// Minimum sequential read size (`256 KiB`) to engage double-buffered large-file readahead.
const READAHEAD_MIN_SIZE: usize = 256 * 1024;
/// Preallocated readahead buffer capacity (`1 MiB`, matching `FUSE_MAX_PAGES`).
const READAHEAD_BUF_SIZE: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PrefetchKey {
    fh: u64,
    ino: u64,
    epoch: u64,
    offset: u64,
    size: usize,
}

#[derive(Debug)]
enum PrefetchSlotState {
    Idle {
        buf: Vec<u8>,
    },
    Pending {
        job_gen: u64,
        key: PrefetchKey,
        file: Arc<File>,
        buf: Vec<u8>,
    },
    InProgress {
        job_gen: u64,
        key: PrefetchKey,
    },
    Ready {
        key: PrefetchKey,
        buf: Vec<u8>,
        len: usize,
        err: Option<libc::c_int>,
    },
    Shutdown,
}

#[derive(Debug)]
struct PrefetchSlotInner {
    generation: u64,
    state: PrefetchSlotState,
}

#[derive(Debug)]
struct SeqReadaheadPipeline {
    shared: Arc<(Mutex<PrefetchSlotInner>, Condvar)>,
    worker: Option<JoinHandle<()>>,
}

impl SeqReadaheadPipeline {
    fn start() -> std::io::Result<Self> {
        let shared = Arc::new((
            Mutex::new(PrefetchSlotInner {
                generation: 0,
                state: PrefetchSlotState::Idle {
                    buf: vec![0u8; READAHEAD_BUF_SIZE],
                },
            }),
            Condvar::new(),
        ));
        let worker_shared = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("epochfs-readahead".into())
            .spawn(move || Self::worker_loop(worker_shared))?;
        Ok(Self {
            shared,
            worker: Some(worker),
        })
    }

    fn worker_loop(shared: Arc<(Mutex<PrefetchSlotInner>, Condvar)>) {
        let (lock, cvar) = &*shared;
        loop {
            let (job_gen, key, file, mut buf) = {
                let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    match &guard.state {
                        PrefetchSlotState::Pending { .. } => {
                            let prev = std::mem::replace(
                                &mut guard.state,
                                PrefetchSlotState::Idle { buf: Vec::new() },
                            );
                            let PrefetchSlotState::Pending {
                                job_gen,
                                key,
                                file,
                                buf,
                            } = prev
                            else {
                                unreachable!();
                            };
                            guard.state = PrefetchSlotState::InProgress { job_gen, key };
                            break (job_gen, key, file, buf);
                        }
                        PrefetchSlotState::Shutdown => return,
                        _ => {
                            guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
                        }
                    }
                }
            };

            if buf.len() < key.size {
                buf.resize(key.size, 0);
            }
            let mut total = 0usize;
            let mut err_out = None;
            while total < key.size {
                match file.read_at(&mut buf[total..key.size], key.offset + total as u64) {
                    Ok(0) => break,
                    Ok(n) => total += n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        err_out = Some(epochfs_core::intercept::io_errno(&e));
                        break;
                    }
                }
            }
            drop(file);

            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(guard.state, PrefetchSlotState::Shutdown) {
                return;
            }
            if guard.generation == job_gen {
                guard.state = PrefetchSlotState::Ready {
                    key,
                    buf,
                    len: total,
                    err: err_out,
                };
            } else {
                guard.state = PrefetchSlotState::Idle { buf };
            }
            cvar.notify_all();
        }
    }

    fn take_ready_or_wait(
        &self,
        want: PrefetchKey,
        reply_buf: &mut Vec<u8>,
    ) -> Option<std::result::Result<usize, libc::c_int>> {
        let (lock, cvar) = &*self.shared;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            match &guard.state {
                PrefetchSlotState::InProgress { job_gen, key }
                    if *job_gen == guard.generation && *key == want =>
                {
                    guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
                }
                PrefetchSlotState::Pending { key, .. } if *key == want => {
                    guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
                }
                PrefetchSlotState::Ready { key, .. } if *key == want => {
                    let prev = std::mem::replace(
                        &mut guard.state,
                        PrefetchSlotState::Idle { buf: Vec::new() },
                    );
                    let PrefetchSlotState::Ready {
                        mut buf, len, err, ..
                    } = prev
                    else {
                        unreachable!();
                    };
                    std::mem::swap(reply_buf, &mut buf);
                    if buf.len() < READAHEAD_BUF_SIZE {
                        buf.resize(READAHEAD_BUF_SIZE, 0);
                    }
                    guard.state = PrefetchSlotState::Idle { buf };
                    return Some(match err {
                        Some(e) => Err(e),
                        None => Ok(len),
                    });
                }
                PrefetchSlotState::Pending { .. } => {
                    let prev = std::mem::replace(
                        &mut guard.state,
                        PrefetchSlotState::Idle { buf: Vec::new() },
                    );
                    if let PrefetchSlotState::Pending { buf, .. } = prev {
                        guard.state = PrefetchSlotState::Idle { buf };
                    }
                    guard.generation = guard.generation.wrapping_add(1);
                    return None;
                }
                PrefetchSlotState::Ready { .. } => {
                    let prev = std::mem::replace(
                        &mut guard.state,
                        PrefetchSlotState::Idle { buf: Vec::new() },
                    );
                    if let PrefetchSlotState::Ready { buf, .. } = prev {
                        guard.state = PrefetchSlotState::Idle { buf };
                    }
                    guard.generation = guard.generation.wrapping_add(1);
                    return None;
                }
                PrefetchSlotState::InProgress { .. } => {
                    guard.generation = guard.generation.wrapping_add(1);
                    return None;
                }
                PrefetchSlotState::Idle { .. } | PrefetchSlotState::Shutdown => return None,
            }
        }
    }

    fn submit_next(&self, key: PrefetchKey, file: Arc<File>) {
        let (lock, cvar) = &*self.shared;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let buf = match &guard.state {
            PrefetchSlotState::Idle { .. }
            | PrefetchSlotState::Pending { .. }
            | PrefetchSlotState::Ready { .. } => {
                let prev = std::mem::replace(
                    &mut guard.state,
                    PrefetchSlotState::Idle { buf: Vec::new() },
                );
                match prev {
                    PrefetchSlotState::Idle { buf }
                    | PrefetchSlotState::Pending { buf, .. }
                    | PrefetchSlotState::Ready { buf, .. } => buf,
                    _ => unreachable!(),
                }
            }
            PrefetchSlotState::InProgress { .. } => {
                guard.generation = guard.generation.wrapping_add(1);
                return;
            }
            PrefetchSlotState::Shutdown => return,
        };
        guard.generation = guard.generation.wrapping_add(1);
        let job_gen = guard.generation;
        guard.state = PrefetchSlotState::Pending {
            job_gen,
            key,
            file,
            buf,
        };
        cvar.notify_one();
    }

    fn invalidate_matching(&self, pred: impl Fn(&PrefetchKey) -> bool) {
        let (lock, cvar) = &*self.shared;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let matches_now = match &guard.state {
            PrefetchSlotState::Pending { key, .. }
            | PrefetchSlotState::InProgress { key, .. }
            | PrefetchSlotState::Ready { key, .. } => pred(key),
            PrefetchSlotState::Idle { .. } | PrefetchSlotState::Shutdown => false,
        };
        if !matches_now {
            return;
        }
        guard.generation = guard.generation.wrapping_add(1);
        if matches!(
            guard.state,
            PrefetchSlotState::Pending { .. } | PrefetchSlotState::Ready { .. }
        ) {
            let prev = std::mem::replace(
                &mut guard.state,
                PrefetchSlotState::Idle { buf: Vec::new() },
            );
            if let PrefetchSlotState::Pending { buf, .. } | PrefetchSlotState::Ready { buf, .. } =
                prev
            {
                guard.state = PrefetchSlotState::Idle { buf };
            }
        }
        cvar.notify_all();
    }

    fn invalidate_fh(&self, fh: u64) {
        self.invalidate_matching(|k| k.fh == fh);
    }

    fn invalidate_ino(&self, ino: u64) {
        self.invalidate_matching(|k| k.ino == ino);
    }

    fn invalidate_all(&self) {
        self.invalidate_matching(|_| true);
    }
}

impl Drop for SeqReadaheadPipeline {
    fn drop(&mut self) {
        {
            let (lock, cvar) = &*self.shared;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            guard.generation = guard.generation.wrapping_add(1);
            guard.state = PrefetchSlotState::Shutdown;
            cvar.notify_all();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[derive(Debug)]
struct ReadaheadHandleState {
    ino: u64,
    prev_end: Option<u64>,
    file: Option<Arc<File>>,
}

/// FUSE filesystem adapter backed by `lower_dir` (pass-through via `new`, write-intercepted via
/// `with_interception` or `with_shared_runtime`).
#[derive(Debug)]
pub struct EpochFuseFs {
    core: ViewSessionCore,
    cache: Option<Arc<LinuxFuseCacheInvalidator>>,
    /// Maps open writable handle `fh` -> `(ino, needs_same_view_page_evict)`.
    writer_fhs: HashMap<u64, (u64, bool)>,
    writing_inodes: HashMap<u64, usize>,
    /// Open handles opened with `FOPEN_DIRECT_IO` (never populate this view's page cache).
    direct_io_fhs: HashSet<u64>,
    /// Eligible large `TrackedReadOnly` `DIRECT_IO` handles without active writers.
    readahead_handles: HashMap<u64, ReadaheadHandleState>,
    /// Lazily started single-slot double-buffered readahead pipeline (`1 MiB x 2`).
    readahead: Option<SeqReadaheadPipeline>,
    #[cfg(test)]
    readahead_hit_count: u64,
    /// Inodes that have had at least one non-`DIRECT_IO` open/read since last eviction.
    page_cached_inodes: HashSet<u64>,
    /// Inodes whose same-view `inval_inode` timed out and must strip `FOPEN_KEEP_CACHE` on next open.
    pending_open_cache_evict: HashSet<u64>,
    /// Last `TrackedReadOnly` content hash observed in this view's page cache per inode.
    cached_content_hash: HashMap<u64, ContentHash>,
    /// Reusable read buffer eliminating per-`FUSE_READ` `mmap`/zero-fill/`munmap` overhead.
    read_buf: Vec<u8>,
}

impl EpochFuseFs {
    /// Creates a new pure pass-through `EpochFuseFs` backed by `lower_dir` (`Control-Passthrough`).
    #[must_use]
    pub fn new(lower_dir: PathBuf) -> Self {
        Self {
            cache: None,
            writer_fhs: HashMap::new(),
            writing_inodes: HashMap::new(),
            direct_io_fhs: HashSet::new(),
            readahead_handles: HashMap::new(),
            readahead: None,
            #[cfg(test)]
            readahead_hit_count: 0,
            page_cached_inodes: HashSet::new(),
            pending_open_cache_evict: HashSet::new(),
            cached_content_hash: HashMap::new(),
            read_buf: Vec::new(),
            core: ViewSessionCore::new(lower_dir),
        }
    }

    /// Creates a write-intercepted `EpochFuseFs` view bound to a shared [`SharedInterceptRuntime`].
    #[must_use]
    pub fn with_shared_runtime(
        shared: Arc<SharedInterceptRuntime>,
        view_id: impl Into<String>,
    ) -> Self {
        Self {
            cache: None,
            writer_fhs: HashMap::new(),
            writing_inodes: HashMap::new(),
            direct_io_fhs: HashSet::new(),
            readahead_handles: HashMap::new(),
            readahead: None,
            #[cfg(test)]
            readahead_hit_count: 0,
            page_cached_inodes: HashSet::new(),
            pending_open_cache_evict: HashSet::new(),
            cached_content_hash: HashMap::new(),
            read_buf: Vec::new(),
            core: ViewSessionCore::with_shared_runtime(shared, view_id),
        }
    }

    /// Creates a single-view write-intercepted `EpochFuseFs` (`view_id = "primary"`) using [`DefaultProcProbe`].
    pub fn with_interception(
        lower_dir: PathBuf,
        journal: Journal,
        cas: CasStore,
        cfg: InterceptConfig,
    ) -> CoreResult<Self> {
        let shared = SharedInterceptRuntime::with_backing(
            lower_dir,
            journal,
            cas,
            cfg,
            Arc::new(DefaultProcProbe),
            Arc::new(LinuxBackingIo::default()),
        )?;
        Ok(Self::with_shared_runtime(shared, "primary"))
    }

    pub(crate) fn with_cache(mut self, cache: Option<Arc<LinuxFuseCacheInvalidator>>) -> Self {
        if let Some(ref c) = cache {
            c.ensure_view(self.core.view_id());
        }
        self.cache = cache;
        self
    }

    fn epoch(&self) -> u64 {
        self.cache
            .as_ref()
            .map_or(0, |c| c.epoch(self.core.view_id()))
    }

    fn metadata_cache_enabled(&self) -> bool {
        self.cache
            .as_ref()
            .is_some_and(|c| c.metadata_cache_enabled())
    }

    fn is_adaptive(&self) -> bool {
        self.cache
            .as_ref()
            .is_some_and(|c| c.policy() == TtlPolicy::Adaptive)
    }

    /// Maps `ENOENT` on a dead cached inode (`!is_live(ino)`) to `ESTALE` when metadata TTL caching
    /// is active, prompting Linux VFS (`do_filp_open` / `vfs_statx` / `retry_estale`) to revalidate
    /// the stale positive dentry via `LOOKUP_REVAL` (`FUSE_LOOKUP`) and proceed cleanly (e.g. into
    /// `FUSE_CREATE` on cross-view `rm` + `touch`).
    fn map_stale_cached_enoent(&self, ino: u64, err: libc::c_int) -> libc::c_int {
        if err == libc::ENOENT
            && self.metadata_cache_enabled()
            && ino != epochfs_core::runtime::ROOT_INODE_ID
            && !self.core.inodes.is_live(ino)
        {
            libc::ESTALE
        } else {
            err
        }
    }

    fn is_writing(&self, ino: u64) -> bool {
        self.writing_inodes.contains_key(&ino)
    }

    fn track_writer(&mut self, fh: u64, ino: u64, dirty: bool) {
        if self.cache.is_some() && self.writer_fhs.insert(fh, (ino, dirty)).is_none() {
            *self.writing_inodes.entry(ino).or_insert(0) += 1;
        }
    }

    fn mark_writer_dirty(&mut self, fh: u64) {
        if let Some((_, dirty)) = self.writer_fhs.get_mut(&fh) {
            *dirty = true;
        }
    }

    fn clear_writer_dirty(&mut self, fh: u64) -> Option<u64> {
        let (ino, dirty) = self.writer_fhs.get_mut(&fh)?;
        if *dirty {
            *dirty = false;
            Some(*ino)
        } else {
            None
        }
    }

    fn untrack_writer(&mut self, fh: u64) -> Option<(u64, bool)> {
        let (ino, was_dirty) = self.writer_fhs.remove(&fh)?;
        if let Some(count) = self.writing_inodes.get_mut(&ino) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.writing_inodes.remove(&ino);
            }
        }
        Some((ino, was_dirty))
    }

    fn evict_self_page_cache(&mut self, ino: u64) {
        self.invalidate_readahead_ino(ino);
        if !self.page_cached_inodes.remove(&ino) {
            return;
        }
        self.cached_content_hash.remove(&ino);
        let Some(cache) = self.cache.as_ref() else {
            return;
        };
        if !cache.invalidate_self_inode(self.core.view_id(), ino) {
            self.pending_open_cache_evict.insert(ino);
        }
    }

    fn invalidate_readahead_fh(&mut self, fh: u64) {
        self.readahead_handles.remove(&fh);
        if let Some(ref ra) = self.readahead {
            ra.invalidate_fh(fh);
        }
    }

    fn invalidate_readahead_ino(&mut self, ino: u64) {
        for handle in self.readahead_handles.values_mut() {
            if handle.ino == ino {
                handle.prev_end = None;
            }
        }
        if let Some(ref ra) = self.readahead {
            ra.invalidate_ino(ino);
        }
    }

    fn invalidate_readahead_all(&mut self) {
        if let Some(ref ra) = self.readahead {
            ra.invalidate_all();
        }
    }

    fn open_with_state(
        &mut self,
        pid: u32,
        uid: u32,
        ino: u64,
        flags: i32,
    ) -> std::result::Result<(u64, u32), libc::c_int> {
        let (fh, mut reply_flags) = self.core.open_existing(pid, uid, ino, flags)?;
        let acc = flags & libc::O_ACCMODE;
        let is_rdonly_trunc = acc == libc::O_RDONLY && (flags & libc::O_TRUNC) != 0;
        if acc != libc::O_RDONLY {
            self.invalidate_readahead_ino(ino);
            self.track_writer(fh, ino, (flags & libc::O_TRUNC) != 0);
        } else if is_rdonly_trunc {
            self.invalidate_readahead_ino(ino);
            self.cached_content_hash.remove(&ino);
            self.page_cached_inodes.remove(&ino);
            self.pending_open_cache_evict.remove(&ino);
            reply_flags &= !open_flags::VFS_FOPEN_KEEP_CACHE;
            if let Some(ref c) = self.cache {
                c.bump_view_epoch(self.core.view_id());
            }
        } else if !self.core.is_linked_worktree_mode() {
            reply_flags |= FUSE_FOPEN_NOFLUSH;
        }
        if self.cache.is_none() {
            self.pending_open_cache_evict.remove(&ino);
            reply_flags &= !open_flags::VFS_FOPEN_KEEP_CACHE;
        } else {
            let force_evict = self.pending_open_cache_evict.remove(&ino);
            if force_evict {
                reply_flags &= !open_flags::VFS_FOPEN_KEEP_CACHE;
            }
            if let Some(live_hash) = self.core.handle_content_hash(fh) {
                if !force_evict
                    && (reply_flags & open_flags::VFS_FOPEN_KEEP_CACHE) != 0
                    && self
                        .cached_content_hash
                        .get(&ino)
                        .is_some_and(|&cached| cached != live_hash)
                {
                    reply_flags &= !open_flags::VFS_FOPEN_KEEP_CACHE;
                }
                if (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) == 0 {
                    self.cached_content_hash.insert(ino, live_hash);
                }
            }
        }
        if (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) != 0 {
            self.direct_io_fhs.insert(fh);
            if acc == libc::O_RDONLY
                && !is_rdonly_trunc
                && !self.is_writing(ino)
                && self.core.is_streaming_readahead_eligible(fh)
            {
                self.readahead_handles.insert(
                    fh,
                    ReadaheadHandleState {
                        ino,
                        prev_end: None,
                        file: None,
                    },
                );
            }
        } else {
            self.page_cached_inodes.insert(ino);
        }
        Ok((fh, reply_flags))
    }

    fn read_into_buf(
        &mut self,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
    ) -> std::result::Result<usize, libc::c_int> {
        let sz = size as usize;
        if offset >= 0 && !self.is_writing(ino) && self.readahead_handles.contains_key(&fh) {
            let off = offset as u64;
            let epoch = self.epoch();
            let prev_end = self.readahead_handles.get(&fh).and_then(|h| h.prev_end);
            let is_seq =
                prev_end == Some(off) && (READAHEAD_MIN_SIZE..=READAHEAD_BUF_SIZE).contains(&sz);

            if is_seq {
                let key = PrefetchKey {
                    fh,
                    ino,
                    epoch,
                    offset: off,
                    size: sz,
                };
                if let Some(ref ra) = self.readahead
                    && let Some(res) = ra.take_ready_or_wait(key, &mut self.read_buf)
                {
                    let n = res?;
                    self.core.sync_tracked_readonly_readset(fh)?;
                    #[cfg(test)]
                    {
                        self.readahead_hit_count += 1;
                    }
                    let next_off = off.saturating_add(n as u64);
                    let next_file = self.readahead_handles.get_mut(&fh).and_then(|h| {
                        h.prev_end = Some(next_off);
                        h.file.clone()
                    });
                    if n == sz
                        && let Some(file) = next_file
                        && let Some(ref ra) = self.readahead
                    {
                        ra.submit_next(
                            PrefetchKey {
                                fh,
                                ino,
                                epoch,
                                offset: next_off,
                                size: sz,
                            },
                            file,
                        );
                    }
                    return Ok(n);
                }

                // Sequential miss (first arming chunk or after epoch invalidation): read now,
                // then immediately arm prefetch for the next chunk before replying to `/dev/fuse`.
                if self.read_buf.len() < READAHEAD_BUF_SIZE {
                    self.read_buf.resize(READAHEAD_BUF_SIZE, 0);
                }
                let n = self
                    .core
                    .read_handle_into(fh, offset, size, &mut self.read_buf)?;
                let next_off = off.saturating_add(n as u64);
                let mut cloned_file = self.readahead_handles.get_mut(&fh).and_then(|h| {
                    h.prev_end = Some(next_off);
                    h.file.clone()
                });
                if n == sz {
                    if cloned_file.is_none()
                        && let Some(f) = self.core.clone_streaming_readahead_file(fh)
                    {
                        let arc_f = Arc::new(f);
                        if let Some(h) = self.readahead_handles.get_mut(&fh) {
                            h.file = Some(Arc::clone(&arc_f));
                        }
                        cloned_file = Some(arc_f);
                    }
                    if let Some(file) = cloned_file {
                        if self.readahead.is_none()
                            && let Ok(pipeline) = SeqReadaheadPipeline::start()
                        {
                            self.readahead = Some(pipeline);
                        }
                        if let Some(ref ra) = self.readahead {
                            ra.submit_next(
                                PrefetchKey {
                                    fh,
                                    ino,
                                    epoch,
                                    offset: next_off,
                                    size: sz,
                                },
                                file,
                            );
                        }
                    }
                }
                return Ok(n);
            }

            // First chunk (offset 0) or non-sequential seek / small read: invalidate any stale
            // prefetch for this handle and record `prev_end` for the next sequential chunk.
            if let Some(ref ra) = self.readahead {
                ra.invalidate_fh(fh);
            }
            let n = self
                .core
                .read_handle_into(fh, offset, size, &mut self.read_buf)?;
            if let Some(h) = self.readahead_handles.get_mut(&fh) {
                h.prev_end = Some(off.saturating_add(n as u64));
            }
            return Ok(n);
        }

        let n = self
            .core
            .read_handle_into(fh, offset, size, &mut self.read_buf)?;
        if !self.direct_io_fhs.contains(&fh) {
            self.page_cached_inodes.insert(ino);
            if let Some(h) = self.core.handle_content_hash(fh) {
                self.cached_content_hash.insert(ino, h);
            }
        }
        Ok(n)
    }

    fn flush_with_state(
        &mut self,
        pid: u32,
        uid: u32,
        fh: u64,
    ) -> std::result::Result<(), libc::c_int> {
        self.core.flush_handle(pid, uid, fh)?;
        if !self.core.is_handle_dirty(fh)
            && let Some(ino) = self.clear_writer_dirty(fh)
        {
            self.evict_self_page_cache(ino);
        }
        Ok(())
    }

    fn release_with_state(
        &mut self,
        pid: u32,
        uid: u32,
        fh: u64,
    ) -> std::result::Result<(), libc::c_int> {
        self.invalidate_readahead_fh(fh);
        self.direct_io_fhs.remove(&fh);
        let dirty_ino = self
            .untrack_writer(fh)
            .and_then(|(ino, was_dirty)| was_dirty.then_some(ino));
        let res = self.core.release_handle(pid, uid, fh);
        if let Some(ino) = dirty_ino {
            self.evict_self_page_cache(ino);
        }
        res
    }

    fn publish_with_parent(
        &self,
        ino: u64,
        parent_ino: Option<u64>,
        is_dir: Option<bool>,
        before: u64,
        reply: impl FnOnce(Duration),
    ) {
        // Keep inodes with an active open writer on this view uncached so a linker renaming an
        // unsealed file never caches pre-seal lower size, without degrading unrelated files.
        if let Some(cache) = &self.cache
            && !self.is_writing(ino)
        {
            let tier = if cache.policy() == TtlPolicy::Adaptive {
                self.core.cache_tier_with_kind(ino, is_dir)
            } else {
                CacheTier::Normal
            };
            cache.publish_with_tier(self.core.view_id(), ino, parent_ino, tier, before, reply);
        } else {
            reply(Duration::ZERO);
        }
    }

    #[cfg(test)]
    fn publish(&self, ino: u64, before: u64, reply: impl FnOnce(Duration)) {
        self.publish_with_parent(ino, None, None, before, reply);
    }

    fn lookup_with_ttl(
        &mut self,
        parent: u64,
        name: &OsStr,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let epoch = self.epoch();
        let attr = self.core.lookup_op(parent, name)?;
        let mut ttl = Duration::ZERO;
        self.publish_with_parent(
            attr.ino,
            Some(parent),
            Some(attr.kind == VfsEntryKind::Directory),
            epoch,
            |d| ttl = d,
        );
        Ok((ttl, attr))
    }

    fn getattr_with_ttl(
        &self,
        pid: u32,
        ino: u64,
        fh: Option<u64>,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let epoch = self.epoch();
        let attr = self.core.getattr_op(pid, ino, fh)?;
        // Per-handle staged metadata must not leak into shared kernel attributes.
        let mut ttl = Duration::ZERO;
        if fh.is_none() {
            self.publish_with_parent(
                ino,
                None,
                Some(attr.kind == VfsEntryKind::Directory),
                epoch,
                |d| ttl = d,
            );
        }
        Ok((ttl, attr))
    }

    fn setattr_with_ttl(
        &mut self,
        pid: u32,
        uid: u32,
        ino: u64,
        spec: SetattrSpec,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let epoch = self.epoch();
        let fh = spec.fh;
        let mutated_size = spec.size.is_some();
        let attr = self.core.setattr_op(pid, uid, ino, spec)?;
        if mutated_size {
            self.invalidate_readahead_ino(ino);
            if let Some(id) = fh {
                self.mark_writer_dirty(id);
            }
        }
        let mut ttl = Duration::ZERO;
        if fh.is_none() && !self.is_writing(ino) && self.core.inodes.is_live(ino) {
            self.publish_with_parent(
                ino,
                None,
                Some(attr.kind == VfsEntryKind::Directory),
                epoch,
                |d| ttl = d,
            );
        }
        Ok((ttl, attr))
    }

    fn mkdir_with_ttl(
        &mut self,
        pid: u32,
        uid: u32,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let epoch = self.epoch();
        let attr = self.core.mkdir_op(pid, uid, parent, name, mode, umask)?;
        let mut ttl = Duration::ZERO;
        self.publish_with_parent(attr.ino, Some(parent), Some(true), epoch, |d| ttl = d);
        Ok((ttl, attr))
    }

    fn symlink_with_ttl(
        &mut self,
        pid: u32,
        uid: u32,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let epoch = self.epoch();
        let attr = self.core.symlink_op(pid, uid, parent, link_name, target)?;
        let mut ttl = Duration::ZERO;
        self.publish_with_parent(attr.ino, Some(parent), Some(false), epoch, |d| ttl = d);
        Ok((ttl, attr))
    }

    /// Returns this view's identifier (`"primary"` by default).
    #[must_use]
    pub fn view_id(&self) -> &str {
        self.core.view_id()
    }

    /// Borrows the underlying OS-neutral [`ViewSessionCore`].
    #[must_use]
    pub fn core(&self) -> &ViewSessionCore {
        &self.core
    }

    /// Mutably borrows the underlying OS-neutral [`ViewSessionCore`].
    pub fn core_mut(&mut self) -> &mut ViewSessionCore {
        &mut self.core
    }

    #[cfg(test)]
    fn open_for_test(
        &mut self,
        pid: u32,
        uid: u32,
        ino: u64,
        flags: i32,
    ) -> std::result::Result<(u64, u32), libc::c_int> {
        self.open_with_state(pid, uid, ino, flags)
    }

    #[cfg(test)]
    fn read_for_test(
        &mut self,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
    ) -> std::result::Result<(usize, usize), libc::c_int> {
        let n = self.read_into_buf(ino, fh, offset, size)?;
        Ok((n, self.read_buf.as_ptr() as usize))
    }

    #[cfg(test)]
    fn release_for_test(
        &mut self,
        pid: u32,
        uid: u32,
        _ino: u64,
        fh: u64,
    ) -> std::result::Result<(), libc::c_int> {
        self.release_with_state(pid, uid, fh)
    }

    #[cfg(test)]
    fn readahead_hits(&self) -> u64 {
        self.readahead_hit_count
    }
}

fn to_fuse_kind(kind: VfsEntryKind) -> FileType {
    match kind {
        VfsEntryKind::RegularFile => FileType::RegularFile,
        VfsEntryKind::Directory => FileType::Directory,
        VfsEntryKind::Symlink => FileType::Symlink,
        VfsEntryKind::BlockDevice => FileType::BlockDevice,
        VfsEntryKind::CharDevice => FileType::CharDevice,
        VfsEntryKind::NamedPipe => FileType::NamedPipe,
        VfsEntryKind::Socket => FileType::Socket,
    }
}

fn to_fuse_attr(attr: VfsAttr) -> FileAttr {
    FileAttr {
        ino: attr.ino,
        size: attr.size,
        blocks: attr.blocks,
        atime: attr.atime,
        mtime: attr.mtime,
        ctime: attr.ctime,
        crtime: attr.crtime,
        kind: to_fuse_kind(attr.kind),
        perm: attr.perm,
        nlink: attr.nlink,
        uid: attr.uid,
        gid: attr.gid,
        rdev: attr.rdev,
        blksize: attr.blksize,
        flags: attr.flags,
    }
}

fn to_pending_time(ts: Option<TimeOrNow>) -> PendingFileTime {
    match ts {
        None => PendingFileTime::Omit,
        Some(TimeOrNow::Now) => PendingFileTime::Now,
        Some(TimeOrNow::SpecificTime(st)) => PendingFileTime::from_system_time(st),
    }
}

impl Filesystem for EpochFuseFs {
    fn init(
        &mut self,
        _req: &Request<'_>,
        config: &mut KernelConfig,
    ) -> std::result::Result<(), libc::c_int> {
        let _ = config.add_capabilities(fuser::consts::FUSE_ATOMIC_O_TRUNC);
        let _ = config.add_capabilities(fuser::consts::FUSE_FILE_OPS);
        let _ = config.add_capabilities(fuser::consts::FUSE_ASYNC_READ);
        let _ = config.add_capabilities(fuser::consts::FUSE_MAX_PAGES);
        let _ = config.add_capabilities(fuser::consts::FUSE_CACHE_SYMLINKS);
        let _ = config.add_capabilities(fuser::consts::FUSE_DO_READDIRPLUS);
        let _ = config.add_capabilities(fuser::consts::FUSE_READDIRPLUS_AUTO);
        if self.metadata_cache_enabled() {
            let _ = config.add_capabilities(fuser::consts::FUSE_PARALLEL_DIROPS);
        }
        if let Err(max_ra) = config.set_max_readahead(u32::MAX) {
            let _ = config.set_max_readahead(max_ra);
        }
        if let Err(max_wr) = config.set_max_write(u32::MAX) {
            let _ = config.set_max_write(max_wr);
        }
        let _ = config.set_max_background(64);
        let _ = config.set_congestion_threshold(48);
        Ok(())
    }

    fn destroy(&mut self) {
        self.readahead_handles.clear();
        drop(self.readahead.take());
        self.core.destroy();
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        match self.lookup_with_ttl(parent, name) {
            Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), 0),
            Err(err) => reply.error(err),
        }
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        self.core.forget_op(ino, nlookup);
        if !self.core.has_nlookup(ino) {
            self.invalidate_readahead_ino(ino);
            self.page_cached_inodes.remove(&ino);
            self.pending_open_cache_evict.remove(&ino);
            self.cached_content_hash.remove(&ino);
        }
    }

    fn getattr(&mut self, req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        match self.getattr_with_ttl(req.pid(), ino, fh) {
            Ok((ttl, attr)) => reply.attr(&ttl, &to_fuse_attr(attr)),
            Err(err) => reply.error(if fh.is_none() {
                self.map_stale_cached_enoent(ino, err)
            } else {
                err
            }),
        }
    }

    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let spec = SetattrSpec {
            mode,
            uid,
            gid,
            size,
            atime: to_pending_time(atime),
            mtime: to_pending_time(mtime),
            fh,
        };
        match self.setattr_with_ttl(req.pid(), req.uid(), ino, spec) {
            Ok((ttl, attr)) => reply.attr(&ttl, &to_fuse_attr(attr)),
            Err(err) => reply.error(if fh.is_none() {
                self.map_stale_cached_enoent(ino, err)
            } else {
                err
            }),
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        match self.core.readlink_op(ino) {
            Ok(target) => reply.data(target.as_os_str().as_bytes()),
            Err(err) => reply.error(self.map_stale_cached_enoent(ino, err)),
        }
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        match self.mkdir_with_ttl(req.pid(), req.uid(), parent, name, mode, umask) {
            Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), 0),
            Err(err) => reply.error(err),
        }
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.invalidate_readahead_all();
        match self
            .core
            .remove_entry_op(req.pid(), req.uid(), parent, name, false)
        {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.invalidate_readahead_all();
        match self
            .core
            .remove_entry_op(req.pid(), req.uid(), parent, name, true)
        {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        match self.symlink_with_ttl(req.pid(), req.uid(), parent, link_name, target) {
            Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), 0),
            Err(err) => reply.error(err),
        }
    }

    fn rename(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        self.invalidate_readahead_all();
        match self.core.rename_op(
            req.pid(),
            req.uid(),
            parent,
            name,
            newparent,
            newname,
            flags,
        ) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn link(&mut self, _: &Request<'_>, _: u64, _: u64, _: &OsStr, reply: ReplyEntry) {
        reply.error(libc::ENOSYS);
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        match self.open_with_state(req.pid(), req.uid(), ino, flags) {
            Ok((fh, reply_flags)) => reply.opened(fh, reply_flags),
            Err(err) => reply.error(self.map_stale_cached_enoent(ino, err)),
        }
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        match self
            .core
            .create_file(req.pid(), req.uid(), parent, name, mode, umask, flags)
        {
            Ok((attr, fh, reply_flags)) => {
                self.invalidate_readahead_ino(attr.ino);
                self.track_writer(fh, attr.ino, true);
                if (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) != 0 {
                    self.direct_io_fhs.insert(fh);
                } else {
                    self.page_cached_inodes.insert(attr.ino);
                }
                reply.created(&Duration::ZERO, &to_fuse_attr(attr), 0, fh, reply_flags);
            }
            Err(err) => reply.error(err),
        }
    }

    fn read(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        match self.read_into_buf(ino, fh, offset, size) {
            Ok(n) => reply.data(&self.read_buf[..n]),
            Err(err) => reply.error(err),
        }
    }

    fn write(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyWrite,
    ) {
        self.invalidate_readahead_ino(ino);
        match self.core.write_handle(req.pid(), fh, offset, data) {
            Ok(written) => {
                self.mark_writer_dirty(fh);
                reply.written(written);
            }
            Err(err) => reply.error(err),
        }
    }

    fn flush(&mut self, req: &Request<'_>, _: u64, fh: u64, _: u64, reply: ReplyEmpty) {
        match self.flush_with_state(req.pid(), req.uid(), fh) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn release(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        match self.release_with_state(req.pid(), req.uid(), fh) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn fsync(&mut self, req: &Request<'_>, _: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        match self.core.fsync_handle(req.pid(), req.uid(), fh, datasync) {
            Ok(()) => {
                if let Some(ino) = self.clear_writer_dirty(fh) {
                    self.evict_self_page_cache(ino);
                }
                reply.ok();
            }
            Err(err) => reply.error(err),
        }
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        match self.core.opendir_op(ino) {
            Ok(fh) => reply.opened(fh, 0),
            Err(err) => reply.error(self.map_stale_cached_enoent(ino, err)),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: fuser::ReplyDirectory,
    ) {
        let res = self
            .core
            .readdir_op(ino, fh, offset, |child_ino, next_off, kind, name| {
                reply.add(child_ino, next_off, to_fuse_kind(kind), name)
            });
        match res {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn readdirplus(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let epoch = self.epoch();
        let compute_tier = self.is_adaptive();
        let cache = self.cache.clone();
        let view_id = self.core.view_id().to_owned();
        let writing_inodes = &self.writing_inodes;
        let res = self.core.readdirplus_with_tier(
            ino,
            fh,
            offset,
            req.pid(),
            compute_tier,
            |next_off, name, attr, tier| {
                let mut ttl = Duration::ZERO;
                if name != OsStr::new(".")
                    && name != OsStr::new("..")
                    && !writing_inodes.contains_key(&attr.ino)
                    && let Some(ref c) = cache
                {
                    c.publish_with_tier(&view_id, attr.ino, Some(ino), tier, epoch, |d| ttl = d);
                }
                reply.add(attr.ino, next_off, name, &ttl, &to_fuse_attr(*attr), 0)
            },
        );
        match res {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn releasedir(&mut self, _: &Request<'_>, _: u64, fh: u64, _: i32, reply: ReplyEmpty) {
        self.core.releasedir_op(fh);
        reply.ok();
    }

    fn fsyncdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        datasync: bool,
        reply: ReplyEmpty,
    ) {
        match self.core.fsyncdir_op(ino, fh, datasync) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match statvfs(self.core.lower_dir()) {
            Ok(st) => reply.statfs(
                st.blocks(),
                st.blocks_free(),
                st.blocks_available(),
                st.files(),
                st.files_free(),
                st.block_size() as u32,
                st.name_max() as u32,
                st.fragment_size() as u32,
            ),
            Err(e) => reply.error(e as libc::c_int),
        }
    }

    fn access(&mut self, _req: &Request<'_>, _ino: u64, _mask: i32, reply: ReplyEmpty) {
        reply.ok();
    }
}

type FuseWorkerJob = Box<dyn FnOnce(&mut Vec<u8>) + Send + 'static>;

struct WorkerQueueInner {
    jobs: VecDeque<FuseWorkerJob>,
    closed: bool,
}

/// Bounded FIFO worker pool offloading FUSE callbacks off `/dev/fuse`'s reader loop when
/// `MountConfig::fuse_workers > 1` is opted in. Each worker owns a persistent reusable `read_buf`.
struct FuseWorkerPool {
    worker_count: usize,
    max_queued: usize,
    shared: Arc<(Mutex<WorkerQueueInner>, Condvar, Condvar)>,
    workers: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for FuseWorkerPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FuseWorkerPool")
            .field("worker_count", &self.worker_count)
            .field("max_queued", &self.max_queued)
            .finish()
    }
}

impl FuseWorkerPool {
    fn new(worker_count: usize, view_id: &str) -> std::io::Result<Self> {
        let count = worker_count.clamp(1, 32);
        let max_queued = count.saturating_mul(8).max(16);
        let shared = Arc::new((
            Mutex::new(WorkerQueueInner {
                jobs: VecDeque::with_capacity(max_queued),
                closed: false,
            }),
            Condvar::new(),
            Condvar::new(),
        ));
        let mut workers = Vec::with_capacity(count);
        for idx in 0..count {
            let q = Arc::clone(&shared);
            let handle = thread::Builder::new()
                .name(format!("epochfs-fuse-{view_id}-{idx}"))
                .spawn(move || {
                    let mut read_buf = Vec::new();
                    let (lock, not_empty, not_full) = &*q;
                    loop {
                        let job = {
                            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                            loop {
                                if let Some(job) = guard.jobs.pop_front() {
                                    not_full.notify_one();
                                    break Some(job);
                                }
                                if guard.closed {
                                    break None;
                                }
                                guard = not_empty.wait(guard).unwrap_or_else(|e| e.into_inner());
                            }
                        };
                        match job {
                            Some(f) => f(&mut read_buf),
                            None => return,
                        }
                    }
                })?;
            workers.push(handle);
        }
        Ok(Self {
            worker_count: count,
            max_queued,
            shared,
            workers,
        })
    }

    fn spawn(&self, job: impl FnOnce(&mut Vec<u8>) + Send + 'static) {
        let (lock, not_empty, not_full) = &*self.shared;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        while guard.jobs.len() >= self.max_queued && !guard.closed {
            guard = not_full.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        if guard.closed {
            drop(guard);
            let mut scratch = Vec::new();
            job(&mut scratch);
            return;
        }
        guard.jobs.push_back(Box::new(job));
        not_empty.notify_one();
    }

    fn shutdown_and_join(&mut self) {
        {
            let (lock, not_empty, not_full) = &*self.shared;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
            not_empty.notify_all();
            not_full.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for FuseWorkerPool {
    fn drop(&mut self) {
        self.shutdown_and_join();
    }
}

type PooledRoFileMap = Mutex<HashMap<u64, (Arc<File>, bool)>>;

/// Opt-in multi-threaded FUSE wrapper around [`EpochFuseFs`] activated when
/// `MountConfig::fuse_workers > 1` (or `EPOCHFS_FUSE_WORKERS > 1`).
///
/// Blocking `write`, `flush`, `fsync`, `release`, and `read` operations on detached/cloned
/// handles run completely outside the per-view mutex so slow I/O never head-of-line blocks
/// `lookup`, `getattr`, `statfs`, or concurrent reads/writes on other inodes.
#[derive(Debug)]
pub struct PooledEpochFuseFs {
    state: Arc<Mutex<EpochFuseFs>>,
    ro_files: Arc<PooledRoFileMap>,
    pool: FuseWorkerPool,
    lower_dir: PathBuf,
    cache: Option<Arc<LinuxFuseCacheInvalidator>>,
    view_id: String,
    metadata_cache_enabled: bool,
}

impl PooledEpochFuseFs {
    /// Wraps `fs` in a bounded `workers`-thread FUSE dispatch pool.
    pub fn new(fs: EpochFuseFs, workers: usize) -> std::io::Result<Self> {
        let lower_dir = fs.core.lower_dir().to_path_buf();
        let cache = fs.cache.clone();
        let view_id = fs.core.view_id().to_owned();
        let metadata_cache_enabled = fs.metadata_cache_enabled();
        let pool = FuseWorkerPool::new(workers, &view_id)?;
        Ok(Self {
            state: Arc::new(Mutex::new(fs)),
            ro_files: Arc::new(Mutex::new(HashMap::new())),
            pool,
            lower_dir,
            cache,
            view_id,
            metadata_cache_enabled,
        })
    }

    fn evict_self_page_cache_unlocked(
        state: &Mutex<EpochFuseFs>,
        cache: Option<&Arc<LinuxFuseCacheInvalidator>>,
        view_id: &str,
        ino: u64,
    ) {
        let needs_evict = {
            let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
            fs.invalidate_readahead_ino(ino);
            let had_pages = fs.page_cached_inodes.remove(&ino);
            if had_pages {
                fs.cached_content_hash.remove(&ino);
            }
            had_pages
        };
        if !needs_evict {
            return;
        }
        let Some(c) = cache else {
            return;
        };
        if !c.invalidate_self_inode(view_id, ino) {
            state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pending_open_cache_evict
                .insert(ino);
        }
    }
}

impl Filesystem for PooledEpochFuseFs {
    fn init(
        &mut self,
        _req: &Request<'_>,
        config: &mut KernelConfig,
    ) -> std::result::Result<(), libc::c_int> {
        let _ = config.add_capabilities(fuser::consts::FUSE_ATOMIC_O_TRUNC);
        let _ = config.add_capabilities(fuser::consts::FUSE_FILE_OPS);
        let _ = config.add_capabilities(fuser::consts::FUSE_ASYNC_READ);
        let _ = config.add_capabilities(fuser::consts::FUSE_MAX_PAGES);
        let _ = config.add_capabilities(fuser::consts::FUSE_CACHE_SYMLINKS);
        let _ = config.add_capabilities(fuser::consts::FUSE_DO_READDIRPLUS);
        let _ = config.add_capabilities(fuser::consts::FUSE_READDIRPLUS_AUTO);
        let _ = config.add_capabilities(fuser::consts::FUSE_PARALLEL_DIROPS);
        let _ = self.metadata_cache_enabled;
        if let Err(max_ra) = config.set_max_readahead(u32::MAX) {
            let _ = config.set_max_readahead(max_ra);
        }
        if let Err(max_wr) = config.set_max_write(u32::MAX) {
            let _ = config.set_max_write(max_wr);
        }
        let _ = config.set_max_background(64);
        let _ = config.set_congestion_threshold(48);
        Ok(())
    }

    fn destroy(&mut self) {
        self.pool.shutdown_and_join();
        self.ro_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let mut fs = self.state.lock().unwrap_or_else(|e| e.into_inner());
        fs.readahead_handles.clear();
        drop(fs.readahead.take());
        fs.core.destroy();
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let state = Arc::clone(&self.state);
        let name = name.to_os_string();
        self.pool.spawn(move |_| {
            let res = state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .lookup_with_ttl(parent, &name);
            match res {
                Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), 0),
                Err(err) => reply.error(err),
            }
        });
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        let mut fs = self.state.lock().unwrap_or_else(|e| e.into_inner());
        fs.core.forget_op(ino, nlookup);
        if !fs.core.has_nlookup(ino) {
            fs.invalidate_readahead_ino(ino);
            fs.page_cached_inodes.remove(&ino);
            fs.pending_open_cache_evict.remove(&ino);
            fs.cached_content_hash.remove(&ino);
        }
    }

    fn getattr(&mut self, req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        let state = Arc::clone(&self.state);
        let pid = req.pid();
        self.pool.spawn(move |_| {
            let res = {
                let fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.getattr_with_ttl(pid, ino, fh).map_err(|err| {
                    if fh.is_none() {
                        fs.map_stale_cached_enoent(ino, err)
                    } else {
                        err
                    }
                })
            };
            match res {
                Ok((ttl, attr)) => reply.attr(&ttl, &to_fuse_attr(attr)),
                Err(err) => reply.error(err),
            }
        });
    }

    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let state = Arc::clone(&self.state);
        let ro_files = Arc::clone(&self.ro_files);
        let pid = req.pid();
        let req_uid = req.uid();
        let spec = SetattrSpec {
            mode,
            uid,
            gid,
            size,
            atime: to_pending_time(atime),
            mtime: to_pending_time(mtime),
            fh,
        };
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                let res = fs.setattr_with_ttl(pid, req_uid, ino, spec).map_err(|err| {
                    if fh.is_none() {
                        fs.map_stale_cached_enoent(ino, err)
                    } else {
                        err
                    }
                });
                if let Some(id) = fh {
                    ro_files
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&id);
                } else {
                    ro_files.lock().unwrap_or_else(|e| e.into_inner()).clear();
                }
                res
            };
            match res {
                Ok((ttl, attr)) => reply.attr(&ttl, &to_fuse_attr(attr)),
                Err(err) => reply.error(err),
            }
        });
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        let state = Arc::clone(&self.state);
        self.pool.spawn(move |_| {
            let res = {
                let fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.core
                    .readlink_op(ino)
                    .map_err(|err| fs.map_stale_cached_enoent(ino, err))
            };
            match res {
                Ok(target) => reply.data(target.as_os_str().as_bytes()),
                Err(err) => reply.error(err),
            }
        });
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        let state = Arc::clone(&self.state);
        let (pid, uid, name) = (req.pid(), req.uid(), name.to_os_string());
        self.pool.spawn(move |_| {
            let res = state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .mkdir_with_ttl(pid, uid, parent, &name, mode, umask);
            match res {
                Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), 0),
                Err(err) => reply.error(err),
            }
        });
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let state = Arc::clone(&self.state);
        let (pid, uid, name) = (req.pid(), req.uid(), name.to_os_string());
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.invalidate_readahead_all();
                fs.core.remove_entry_op(pid, uid, parent, &name, false)
            };
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let state = Arc::clone(&self.state);
        let (pid, uid, name) = (req.pid(), req.uid(), name.to_os_string());
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.invalidate_readahead_all();
                fs.core.remove_entry_op(pid, uid, parent, &name, true)
            };
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        let state = Arc::clone(&self.state);
        let (pid, uid, link_name, target) = (
            req.pid(),
            req.uid(),
            link_name.to_os_string(),
            target.to_path_buf(),
        );
        self.pool.spawn(move |_| {
            let res = state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .symlink_with_ttl(pid, uid, parent, &link_name, &target);
            match res {
                Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), 0),
                Err(err) => reply.error(err),
            }
        });
    }

    fn rename(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        let state = Arc::clone(&self.state);
        let (pid, uid, name, newname) = (
            req.pid(),
            req.uid(),
            name.to_os_string(),
            newname.to_os_string(),
        );
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.invalidate_readahead_all();
                fs.core
                    .rename_op(pid, uid, parent, &name, newparent, &newname, flags)
            };
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn link(&mut self, _: &Request<'_>, _: u64, _: u64, _: &OsStr, reply: ReplyEntry) {
        reply.error(libc::ENOSYS);
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let state = Arc::clone(&self.state);
        let (pid, uid) = (req.pid(), req.uid());
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.open_with_state(pid, uid, ino, flags)
                    .map_err(|err| fs.map_stale_cached_enoent(ino, err))
            };
            match res {
                Ok((fh, reply_flags)) => reply.opened(fh, reply_flags),
                Err(err) => reply.error(err),
            }
        });
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        let state = Arc::clone(&self.state);
        let (pid, uid, name) = (req.pid(), req.uid(), name.to_os_string());
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                match fs
                    .core
                    .create_file(pid, uid, parent, &name, mode, umask, flags)
                {
                    Ok((attr, fh, reply_flags)) => {
                        fs.invalidate_readahead_ino(attr.ino);
                        fs.track_writer(fh, attr.ino, true);
                        if (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) != 0 {
                            fs.direct_io_fhs.insert(fh);
                        } else {
                            fs.page_cached_inodes.insert(attr.ino);
                        }
                        Ok((attr, fh, reply_flags))
                    }
                    Err(err) => Err(err),
                }
            };
            match res {
                Ok((attr, fh, reply_flags)) => {
                    reply.created(&Duration::ZERO, &to_fuse_attr(attr), 0, fh, reply_flags)
                }
                Err(err) => reply.error(err),
            }
        });
    }

    fn read(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        let state = Arc::clone(&self.state);
        let ro_files = Arc::clone(&self.ro_files);
        self.pool.spawn(move |worker_buf| {
            if offset < 0 {
                reply.error(libc::EINVAL);
                return;
            }
            // Fast path 1: detached writable handle read outside per-view lock.
            let (detached_wr, cached_ro, is_direct) = {
                let cached = ro_files
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&fh)
                    .cloned();
                let fs = state.lock().unwrap_or_else(|e| e.into_inner());
                let is_direct = fs.direct_io_fhs.contains(&fh);
                let dwr = fs.core.clone_detached_writable(fh);
                let ro = if dwr.is_none() {
                    if let Some(c) = cached {
                        Some(c)
                    } else if let Some((f, is_ro)) = fs.core.clone_local_read_file(fh) {
                        let pair = (Arc::new(f), is_ro);
                        ro_files
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(fh, pair.clone());
                        Some(pair)
                    } else {
                        None
                    }
                } else {
                    None
                };
                (dwr, ro, is_direct)
            };

            if let Some(dwr) = detached_wr {
                match dwr.read_into(offset, size, worker_buf) {
                    Ok(n) => {
                        if !is_direct {
                            state
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .page_cached_inodes
                                .insert(ino);
                        }
                        reply.data(&worker_buf[..n]);
                    }
                    Err(err) => reply.error(err),
                }
                return;
            }

            if let Some((file, is_tracked_ro)) = cached_ro {
                let target = size as usize;
                if worker_buf.len() < target {
                    worker_buf.resize(target, 0);
                }
                let mut total = 0usize;
                while total < target {
                    match file.read_at(&mut worker_buf[total..target], offset as u64 + total as u64)
                    {
                        Ok(0) => break,
                        Ok(n) => total += n,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            reply.error(epochfs_core::intercept::io_errno(&e));
                            return;
                        }
                    }
                }
                if is_tracked_ro || !is_direct {
                    let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                    if is_tracked_ro && let Err(err) = fs.core.sync_tracked_readonly_readset(fh) {
                        reply.error(err);
                        return;
                    }
                    if !is_direct {
                        fs.page_cached_inodes.insert(ino);
                        if let Some(h) = fs.core.handle_content_hash(fh) {
                            fs.cached_content_hash.insert(ino, h);
                        }
                    }
                }
                reply.data(&worker_buf[..total]);
                return;
            }

            // Fallback (inline small files / virtualized gitfile / sibling-locked handles).
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                let res = fs.core.read_handle_into(fh, offset, size, worker_buf);
                if res.is_ok() && !fs.direct_io_fhs.contains(&fh) {
                    fs.page_cached_inodes.insert(ino);
                    if let Some(h) = fs.core.handle_content_hash(fh) {
                        fs.cached_content_hash.insert(ino, h);
                    }
                }
                res
            };
            match res {
                Ok(n) => reply.data(&worker_buf[..n]),
                Err(err) => reply.error(err),
            }
        });
    }

    fn write(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyWrite,
    ) {
        let state = Arc::clone(&self.state);
        let pid = req.pid();
        let owned = data.to_vec();
        self.pool.spawn(move |_| {
            let detached = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.invalidate_readahead_ino(ino);
                fs.core.clone_detached_writable(fh)
            };
            let res = if let Some(dwr) = detached {
                let r = dwr.write(pid, offset, &owned);
                if r.is_ok() {
                    state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .mark_writer_dirty(fh);
                }
                r
            } else {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                let r = fs.core.write_handle(pid, fh, offset, &owned);
                if r.is_ok() {
                    fs.mark_writer_dirty(fh);
                }
                r
            };
            match res {
                Ok(written) => reply.written(written),
                Err(err) => reply.error(err),
            }
        });
    }

    fn flush(&mut self, req: &Request<'_>, _: u64, fh: u64, _: u64, reply: ReplyEmpty) {
        let state = Arc::clone(&self.state);
        let cache = self.cache.clone();
        let view_id = self.view_id.clone();
        let (pid, uid) = (req.pid(), req.uid());
        self.pool.spawn(move |_| {
            let detached = {
                let fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.core.clone_detached_writable(fh)
            };
            let (res, dirty_ino) = if let Some(dwr) = detached {
                if !dwr.should_flush(pid) {
                    (Ok(()), None)
                } else {
                    let r = dwr.seal(pid, uid, false, false);
                    let ino = if r.is_ok() {
                        let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                        if !fs.core.is_handle_dirty(fh) {
                            fs.clear_writer_dirty(fh)
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    (r, ino)
                }
            } else {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                let r = fs.core.flush_handle(pid, uid, fh);
                let ino = if r.is_ok() && !fs.core.is_handle_dirty(fh) {
                    fs.clear_writer_dirty(fh)
                } else {
                    None
                };
                (r, ino)
            };
            if let Some(ino) = dirty_ino {
                Self::evict_self_page_cache_unlocked(&state, cache.as_ref(), &view_id, ino);
            }
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn release(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let state = Arc::clone(&self.state);
        let ro_files = Arc::clone(&self.ro_files);
        let cache = self.cache.clone();
        let view_id = self.view_id.clone();
        let (pid, uid) = (req.pid(), req.uid());
        self.pool.spawn(move |_| {
            ro_files
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&fh);
            let detached = {
                let fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.core.clone_detached_writable(fh)
            };
            let (res, dirty_ino) = if let Some(dwr) = detached {
                let seal_res = dwr.seal(pid, uid, false, true);
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.invalidate_readahead_fh(fh);
                fs.direct_io_fhs.remove(&fh);
                let dirty_ino = fs
                    .untrack_writer(fh)
                    .and_then(|(ino, was_dirty)| was_dirty.then_some(ino));
                fs.core.remove_handle(fh);
                (seal_res, dirty_ino)
            } else {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.invalidate_readahead_fh(fh);
                fs.direct_io_fhs.remove(&fh);
                let dirty_ino = fs
                    .untrack_writer(fh)
                    .and_then(|(ino, was_dirty)| was_dirty.then_some(ino));
                let r = fs.core.release_handle(pid, uid, fh);
                (r, dirty_ino)
            };
            if let Some(ino) = dirty_ino {
                Self::evict_self_page_cache_unlocked(&state, cache.as_ref(), &view_id, ino);
            }
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn fsync(&mut self, req: &Request<'_>, _: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        let state = Arc::clone(&self.state);
        let cache = self.cache.clone();
        let view_id = self.view_id.clone();
        let (pid, uid) = (req.pid(), req.uid());
        self.pool.spawn(move |_| {
            let detached = {
                let fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.core.clone_detached_writable(fh)
            };
            let (res, dirty_ino) = if let Some(dwr) = detached {
                let r = dwr.seal(pid, uid, true, false);
                let ino = if r.is_ok() {
                    state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clear_writer_dirty(fh)
                } else {
                    None
                };
                (r, ino)
            } else {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                let r = fs.core.fsync_handle(pid, uid, fh, datasync);
                let ino = if r.is_ok() {
                    fs.clear_writer_dirty(fh)
                } else {
                    None
                };
                (r, ino)
            };
            if let Some(ino) = dirty_ino {
                Self::evict_self_page_cache_unlocked(&state, cache.as_ref(), &view_id, ino);
            }
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        let state = Arc::clone(&self.state);
        self.pool.spawn(move |_| {
            let res = {
                let mut fs = state.lock().unwrap_or_else(|e| e.into_inner());
                fs.core
                    .opendir_op(ino)
                    .map_err(|err| fs.map_stale_cached_enoent(ino, err))
            };
            match res {
                Ok(fh) => reply.opened(fh, 0),
                Err(err) => reply.error(err),
            }
        });
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: fuser::ReplyDirectory,
    ) {
        let state = Arc::clone(&self.state);
        self.pool.spawn(move |_| {
            let res = state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .core
                .readdir_op(ino, fh, offset, |child_ino, next_off, kind, name| {
                    reply.add(child_ino, next_off, to_fuse_kind(kind), name)
                });
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn readdirplus(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let state = Arc::clone(&self.state);
        let pid = req.pid();
        self.pool.spawn(move |_| {
            let res = {
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                let fs = &mut *guard;
                let epoch = fs.epoch();
                let compute_tier = fs.is_adaptive();
                let cache = fs.cache.clone();
                let view_id = fs.core.view_id().to_owned();
                let writing_inodes = &fs.writing_inodes;
                fs.core.readdirplus_with_tier(
                    ino,
                    fh,
                    offset,
                    pid,
                    compute_tier,
                    |next_off, name, attr, tier| {
                        let mut ttl = Duration::ZERO;
                        if name != OsStr::new(".")
                            && name != OsStr::new("..")
                            && !writing_inodes.contains_key(&attr.ino)
                            && let Some(ref c) = cache
                        {
                            c.publish_with_tier(&view_id, attr.ino, Some(ino), tier, epoch, |d| {
                                ttl = d
                            });
                        }
                        reply.add(attr.ino, next_off, name, &ttl, &to_fuse_attr(*attr), 0)
                    },
                )
            };
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn releasedir(&mut self, _: &Request<'_>, _: u64, fh: u64, _: i32, reply: ReplyEmpty) {
        let state = Arc::clone(&self.state);
        self.pool.spawn(move |_| {
            state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .core
                .releasedir_op(fh);
            reply.ok();
        });
    }

    fn fsyncdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        datasync: bool,
        reply: ReplyEmpty,
    ) {
        let state = Arc::clone(&self.state);
        self.pool.spawn(move |_| {
            let res = state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .core
                .fsyncdir_op(ino, fh, datasync);
            match res {
                Ok(()) => reply.ok(),
                Err(err) => reply.error(err),
            }
        });
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        let lower_dir = self.lower_dir.clone();
        self.pool.spawn(move |_| match statvfs(&lower_dir) {
            Ok(st) => reply.statfs(
                st.blocks(),
                st.blocks_free(),
                st.blocks_available(),
                st.files(),
                st.files_free(),
                st.block_size() as u32,
                st.name_max() as u32,
                st.fragment_size() as u32,
            ),
            Err(e) => reply.error(e as libc::c_int),
        });
    }

    fn access(&mut self, _req: &Request<'_>, _ino: u64, _mask: i32, reply: ReplyEmpty) {
        reply.ok();
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File, OpenOptions};
    use std::os::unix::fs::MetadataExt;
    use std::thread;

    use epochfs_core::attribution::{fallback_identity, resolve_with_probe_and_handle};
    use epochfs_core::cas::CasConfig;
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::intercept::{
        HandleKind, OpenHandle, TrackedOpenMode, capture_tracked_state, open_with_raw_flags,
    };
    use epochfs_core::model::{
        ActorId, BranchId, EpochError, EvidenceSource, FileKind, OpKind, RelPath, SessionId,
        ToolContext, TrustLevel,
    };
    use epochfs_core::platform::BackingIo;
    use epochfs_core::runtime::ROOT_INODE_ID;
    use epochfs_core::version::HistoryFilter;
    use epochfs_core::wal_meta::MetaDb;

    use super::*;

    #[test]
    fn linux_backing_io_exercises_all_trait_methods() {
        let dir = tempfile::TempDir::new().unwrap();
        let backing = LinuxBackingIo::default();

        let sub = dir.path().join("nested/dir");
        backing.mkdir_all(&sub, 0o750).unwrap();
        let dir_meta = backing.metadata(&sub).unwrap();
        assert!(dir_meta.exists);
        assert_eq!(dir_meta.kind, Some(FileKind::Dir));
        assert_eq!(dir_meta.mode, 0o750);

        let target = sub.join("data.bin");
        backing
            .write_atomic(&target, b"linux-atomic", 0o640)
            .unwrap();
        assert_eq!(backing.read_file(&target).unwrap(), b"linux-atomic");
        assert_eq!(backing.metadata(&target).unwrap().mode, 0o640);

        backing.set_mode(&target, 0o600).unwrap();
        assert_eq!(backing.metadata(&target).unwrap().mode, 0o600);

        let staged = dir.path().join("staged.tmp");
        backing
            .write_atomic(&staged, b"promoted-payload", 0o644)
            .unwrap();
        backing.promote_staged(&staged, &target).unwrap();
        assert_eq!(backing.read_file(&target).unwrap(), b"promoted-payload");
        assert_ne!(
            fs::metadata(&staged).unwrap().ino(),
            fs::metadata(&target).unwrap().ino()
        );

        let moved = sub.join("moved.bin");
        backing.rename(&target, &moved).unwrap();
        assert!(!target.exists());
        assert_eq!(backing.read_file(&moved).unwrap(), b"promoted-payload");

        let link = sub.join("moved.lnk");
        backing.symlink(Path::new("moved.bin"), &link).unwrap();
        assert_eq!(
            backing.read_link(&link).unwrap(),
            PathBuf::from("moved.bin")
        );
        assert_eq!(
            backing.metadata(&link).unwrap().kind,
            Some(FileKind::Symlink)
        );
        assert!(backing.set_mode(&link, 0o777).is_err());

        backing.remove_file(&link).unwrap();
        assert!(!link.exists());
        assert!(backing.remove_file(&sub).is_err());
        backing.remove_file(&moved).unwrap();
        assert!(!backing.metadata(&moved).unwrap().exists);
    }

    struct MockViewProbe;

    impl AttributionProbe for MockViewProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            if view_id == "fail-probe" {
                return Err(EpochError::Platform("simulated probe failure".into()));
            }
            if pid == 0 {
                return Ok(AttributedIdentity {
                    actor_id: ActorId::new("user:local"),
                    session_id: SessionId::new("local"),
                    tool: ToolContext {
                        tool_name: "kernel".into(),
                        pid: 0,
                        ppid: 0,
                        exe_basename: "kernel".into(),
                    },
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::UntrackedUid,
                });
            }
            match view_id {
                "agy-s1" | "agy-s2" => Ok(AttributedIdentity {
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new(view_id),
                    tool: ToolContext {
                        tool_name: "language_server".into(),
                        pid,
                        ppid: 1,
                        exe_basename: "language_server".into(),
                    },
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::MountView,
                }),
                _ => Ok(AttributedIdentity {
                    actor_id: ActorId::new("user:local"),
                    session_id: SessionId::new("local"),
                    tool: ToolContext {
                        tool_name: "bash".into(),
                        pid,
                        ppid: 1,
                        exe_basename: "bash".into(),
                    },
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::UntrackedUid,
                }),
            }
        }
    }

    #[test]
    fn pid_zero_triggers_open_handle_fallback_and_probe_error_falls_back_safely() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(lower_dir.join("target")).unwrap();

        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();

        let err_fallback = shared.resolve_caller("fail-probe", 777, 1000);
        assert_eq!(err_fallback.actor_id.as_str(), "user:local");
        assert_eq!(err_fallback.session_id.as_str(), "local");
        assert_eq!(err_fallback.tool.tool_name, "unknown");
        assert_eq!(err_fallback.trust_level, TrustLevel::L1);
        assert_eq!(err_fallback.evidence, EvidenceSource::UntrackedUid);

        let mut fs_view = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1");

        let tracked_path = lower_dir.join("mmap_doc.rs");
        fs::write(&tracked_path, b"v0\n").unwrap();
        let ino = fs_view
            .core()
            .inodes
            .get_or_alloc(PathBuf::from("mmap_doc.rs"));
        let before = capture_tracked_state(
            &tracked_path,
            &RelPath::new("mmap_doc.rs").unwrap(),
            shared.cas(),
            shared.engine(),
            shared.branch_id(),
        )
        .unwrap();
        let open_id = fs_view
            .core()
            .intercept
            .as_ref()
            .unwrap()
            .resolve_caller(4242, 1000);
        assert_eq!(open_id.trust_level, TrustLevel::L3);
        assert_eq!(open_id.evidence, EvidenceSource::MountView);

        let (fh, _) = fs_view
            .core_mut()
            .open_tracked_writable(
                ino,
                &tracked_path,
                libc::O_RDWR,
                TrackedOpenMode::Existing,
                before,
                4242,
                open_id.clone(),
            )
            .unwrap();
        {
            let h = fs_view.core_mut().handles.get_mut(&fh).unwrap();
            if let HandleKind::TrackedWritable(tw) = &mut h.kind {
                let mut st = shared
                    .staging()
                    .materialize_from_file(fh, tw.lower_file.as_ref().unwrap(), false)
                    .unwrap();
                st.write_at(0, b"mmap-updated\n").unwrap();
                tw.staged = Some(st);
                tw.dirty = true;
                tw.write_ops = 1;
            }
        }
        fs_view
            .core_mut()
            .seal_handle_caller(0, 1000, fh, true)
            .unwrap();

        let bypass_abs = lower_dir.join("target/app.o");
        fs::write(&bypass_abs, b"elf").unwrap();
        let bypass_ino = fs_view
            .core()
            .inodes
            .get_or_alloc(PathBuf::from("target/app.o"));
        let bypass_file = open_with_raw_flags(&bypass_abs, libc::O_RDWR, None, 0).unwrap();
        let bypass_fh = fs_view.core_mut().alloc_fh();
        fs_view.core_mut().insert_handle(
            bypass_fh,
            OpenHandle {
                ino: bypass_ino,
                kind: HandleKind::Bypassed {
                    file: bypass_file,
                    matched_rule: "**/target/**".to_string(),
                    group_prefix: RelPath::new("target").unwrap(),
                    dirty: true,
                    owner_pid: 4242,
                    writer_pids: vec![0],
                    open_identity: Some(open_id),
                },
            },
        );
        fs_view
            .core_mut()
            .seal_handle_caller(0, 1000, bypass_fh, true)
            .unwrap();

        drop(fs_view);
        shared.shutdown();

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert_eq!(events.len(), 2);

        let write_ev = events
            .iter()
            .find(|e| e.op == OpKind::Write)
            .expect("tracked write event");
        assert_eq!(write_ev.actor_id.as_str(), "agent:antigravity");
        assert_eq!(write_ev.session_id.as_str(), "agy-s1");
        assert_eq!(write_ev.tool.pid, 4242);
        assert_eq!(write_ev.trust_level, TrustLevel::L3);
        assert_eq!(write_ev.evidence, EvidenceSource::OpenHandle);

        let bypass_ev = events
            .iter()
            .find(|e| e.op == OpKind::BypassWrite)
            .expect("bypass write event");
        assert_eq!(bypass_ev.actor_id.as_str(), "agent:antigravity");
        assert_eq!(bypass_ev.session_id.as_str(), "agy-s1");
        assert_eq!(bypass_ev.trust_level, TrustLevel::L3);
        assert_eq!(bypass_ev.evidence, EvidenceSource::OpenHandle);
    }

    #[test]
    fn exited_or_live_untracked_kworker_pid_falls_back_to_open_handle_identity() {
        use crate::proc_probe::{
            ControlledSessionRecord, LinuxAttributionProbe as MultiViewAttributionProbe, ViewKind,
            ViewRegistration, generate_token, now_unix_ns,
        };

        let dir = tempfile::TempDir::new().unwrap();
        let fake_proc = dir.path().join("proc");
        let rt_dir = dir.path().join("runtime");
        let lower_dir = dir.path().join("lower");
        let state_dir = dir.path().join("state");
        fs::create_dir_all(&fake_proc).unwrap();
        fs::create_dir_all(&lower_dir).unwrap();

        let probe = Arc::new(MultiViewAttributionProbe::with_roots_and_ttl(
            fake_proc.clone(),
            rt_dir,
            Duration::from_millis(20),
        ));
        probe.register_view(ViewRegistration {
            view_id: "primary".to_string(),
            mount_point: dir.path().join("mnt_primary"),
            kind: ViewKind::PrimaryShared,
            default_actor: ActorId::new("user:local"),
            default_session: SessionId::new("local"),
        });
        probe.register_view(ViewRegistration {
            view_id: "agy-s1".to_string(),
            mount_point: dir.path().join("mnt_agy_s1"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:antigravity"),
            default_session: SessionId::new("agy-s1"),
        });

        let tok = generate_token();
        let scope = format!("epochfs-run-{tok}.scope");
        probe
            .registry()
            .register(&ControlledSessionRecord {
                token: tok,
                actor_id: ActorId::new("agent:codex"),
                session_id: SessionId::new("codex-long-handle"),
                root_pid: 500,
                root_starttime: 1000,
                cgroup_scope: Some(scope.clone()),
                created_ns: now_unix_ns(),
                ended_ns: None,
            })
            .unwrap();

        // 1. Shared ("primary") view: PID 501 alive at open() time (`L3` + `CgroupScope`).
        let pid_dir = fake_proc.join("501");
        fs::create_dir_all(&pid_dir).unwrap();
        fs::write(
            pid_dir.join("stat"),
            "501 (python3) S 500 501 501 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 1010 0 0",
        )
        .unwrap();
        fs::write(pid_dir.join("exe"), "/usr/bin/python3\n").unwrap();
        fs::write(pid_dir.join("cgroup"), format!("0::/user.slice/{scope}\n")).unwrap();

        let open_id = probe.resolve("primary", 501, 1000).unwrap();
        assert_eq!(open_id.evidence, EvidenceSource::CgroupScope);
        assert_eq!(open_id.trust_level, TrustLevel::L3);

        // Live untracked kernel worker PID 88 (`tool_name = "kworker/u16:2"`, `ppid = 2`)
        let kw_dir = fake_proc.join("88");
        fs::create_dir_all(&kw_dir).unwrap();
        fs::write(
            kw_dir.join("stat"),
            "88 (kworker/u16:2) I 2 0 0 0 -1 0 0 0 0 0 0 0 0 20 0 1 0 50 0 0",
        )
        .unwrap();
        fs::write(kw_dir.join("cgroup"), "0::/\n").unwrap();
        let kw_direct = probe.resolve("primary", 88, 0).unwrap();
        assert_eq!(kw_direct.tool.tool_name, "kworker/u16:2");
        assert_eq!(kw_direct.tool.ppid, 2);
        assert_eq!(kw_direct.evidence, EvidenceSource::UntrackedUid);

        // Process 501 exits and TTL expires (> 20ms).
        fs::remove_dir_all(&pid_dir).unwrap();
        thread::sleep(Duration::from_millis(50));

        for release_pid in [501, u32::MAX, 88] {
            let sealed_id = resolve_with_probe_and_handle(
                probe.as_ref(),
                "primary",
                release_pid,
                1000,
                Some(&open_id),
            );
            assert_eq!(sealed_id.actor_id.as_str(), "agent:codex");
            assert_eq!(sealed_id.session_id.as_str(), "codex-long-handle");
            assert_eq!(sealed_id.tool.tool_name, "python3");
            assert_eq!(sealed_id.trust_level, TrustLevel::L3);
            assert_eq!(sealed_id.evidence, EvidenceSource::OpenHandle);
        }

        let untracked_open = fallback_identity(u32::MAX);
        for release_pid in [u32::MAX, 88] {
            let untracked_sealed = resolve_with_probe_and_handle(
                probe.as_ref(),
                "primary",
                release_pid,
                1000,
                Some(&untracked_open),
            );
            assert_eq!(untracked_sealed.evidence, EvidenceSource::UntrackedUid);
        }

        // 2. IsolatedSession ("agy-s1") end-to-end VFS handle-close regression test:
        // Open & write two tracked files as live `"python3"` caller PID 601, then seal/release via:
        // (a) post-TTL exited PID 601 (`tool_name == "unknown"`), and
        // (b) live `kworker/u16:2` PID 88 (`ppid == 2`),
        // verifying both produce `WorkspaceEvent`s with `L3`, `MountView`, `agent:antigravity`, `agy-s1`, and `tool_name == "python3"`.
        let iso_pid_dir = fake_proc.join("601");
        fs::create_dir_all(&iso_pid_dir).unwrap();
        fs::write(
            iso_pid_dir.join("stat"),
            "601 (python3) S 600 601 601 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 2020 0 0",
        )
        .unwrap();
        fs::write(iso_pid_dir.join("exe"), "/usr/bin/python3\n").unwrap();
        fs::write(iso_pid_dir.join("cmdline"), b"python3\0edit_agent.py\0").unwrap();

        fs::write(lower_dir.join("iso_exited.py"), b"v0\n").unwrap();
        fs::write(lower_dir.join("iso_kworker.py"), b"v0\n").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::clone(&probe) as Arc<dyn AttributionProbe>,
        )
        .unwrap();
        let mut iso_fs = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1");

        let attr_exited = iso_fs
            .core_mut()
            .lookup_op(ROOT_INODE_ID, OsStr::new("iso_exited.py"))
            .unwrap();
        let (fh_exited, _) = iso_fs
            .core_mut()
            .open_existing(601, 1000, attr_exited.ino, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap();
        iso_fs
            .core_mut()
            .write_handle(601, fh_exited, 0, b"print('exited')\n")
            .unwrap();

        let attr_kworker = iso_fs
            .core_mut()
            .lookup_op(ROOT_INODE_ID, OsStr::new("iso_kworker.py"))
            .unwrap();
        let (fh_kworker, _) = iso_fs
            .core_mut()
            .open_existing(601, 1000, attr_kworker.ino, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap();
        iso_fs
            .core_mut()
            .write_handle(601, fh_kworker, 0, b"print('kworker')\n")
            .unwrap();

        // PID 601 exits and PID cache TTL (20ms) expires before close/release.
        fs::remove_dir_all(&iso_pid_dir).unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            probe.resolve("agy-s1", 601, 1000).unwrap().tool.tool_name,
            "unknown"
        );

        // (a) Release via post-TTL exited PID 601 (`tool_name == "unknown"`).
        iso_fs
            .core_mut()
            .release_handle(601, 1000, fh_exited)
            .unwrap();
        // (b) Release via live `kworker/u16:2` PID 88 (`ppid == 2`).
        iso_fs.core_mut().release_handle(88, 0, fh_kworker).unwrap();

        drop(iso_fs);
        shared.shutdown();

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 20,
                ..HistoryFilter::default()
            })
            .unwrap();

        for target_rel in ["iso_exited.py", "iso_kworker.py"] {
            let ev = events
                .iter()
                .find(|e| e.rel_path.as_str() == target_rel && e.op == OpKind::Write)
                .unwrap_or_else(|| panic!("missing Write event for {target_rel}: {events:?}"));
            assert_eq!(ev.trust_level, TrustLevel::L3);
            assert_eq!(ev.evidence, EvidenceSource::MountView);
            assert_eq!(ev.actor_id.as_str(), "agent:antigravity");
            assert_eq!(ev.session_id.as_str(), "agy-s1");
            assert_eq!(ev.tool.tool_name, "python3");
            assert_eq!(ev.tool.pid, 601);
        }
    }

    #[test]
    fn shared_runtime_dual_mounts_concurrent_writes_and_shared_router_reload() {
        use std::io::Write as _;
        use std::process::Command;

        let fuse_ok = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_ok()
            && Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            eprintln!("skipping dual-mount test: FUSE unavailable");
            return;
        }

        let root = tempfile::TempDir::new().unwrap();
        let lower = root.path().join("lower");
        let mnt_a = root.path().join("mnt_a");
        let mnt_b = root.path().join("mnt_b");
        let state_dir = root.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt_a).unwrap();
        fs::create_dir_all(&mnt_b).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();

        let shared = SharedInterceptRuntime::new(
            lower.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id,
                coalesce_window: Duration::from_millis(80),
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();

        let sess_a = fuser::spawn_mount2(
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1"),
            &mnt_a,
            &mount_options("dual-ws"),
        )
        .unwrap();
        let sess_b = fuser::spawn_mount2(
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2"),
            &mnt_b,
            &mount_options("dual-ws"),
        )
        .unwrap();

        let mut f_a = File::create(mnt_a.join("from_a.txt")).unwrap();
        let mut f_b = File::create(mnt_b.join("from_b.txt")).unwrap();
        f_a.write_all(b"payload-from-view-a").unwrap();
        f_b.write_all(b"payload-from-view-b").unwrap();
        drop(f_a);
        drop(f_b);

        let mnt_a_bg = mnt_a.clone();
        let mnt_b_bg = mnt_b.clone();
        let ta = thread::spawn(move || {
            for i in 0..5 {
                fs::write(mnt_a_bg.join(format!("a_{i}.txt")), format!("a-{i}")).unwrap();
            }
        });
        let tb = thread::spawn(move || {
            for i in 0..5 {
                fs::write(mnt_b_bg.join(format!("b_{i}.txt")), format!("b-{i}")).unwrap();
            }
        });
        ta.join().unwrap();
        tb.join().unwrap();

        fs::write(mnt_a.join(".epochfsignore"), b"custom_out/**\n").unwrap();
        fs::create_dir_all(mnt_b.join("custom_out")).unwrap();
        fs::write(mnt_b.join("custom_out/artifact.bin"), b"ignored-bytes").unwrap();

        sess_b.join();
        fs::write(mnt_a.join("after_b_unmount.txt"), b"still-alive").unwrap();

        sess_a.join();
        shared.shutdown();

        assert_eq!(
            fs::read(lower.join("from_a.txt")).unwrap(),
            b"payload-from-view-a"
        );
        assert_eq!(
            fs::read(lower.join("from_b.txt")).unwrap(),
            b"payload-from-view-b"
        );
        assert_eq!(
            fs::read(lower.join("after_b_unmount.txt")).unwrap(),
            b"still-alive"
        );

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 100,
                ..HistoryFilter::default()
            })
            .unwrap();

        let ev_a = events
            .iter()
            .find(|e| e.rel_path.as_str() == "from_a.txt")
            .unwrap();
        assert_eq!(ev_a.actor_id.as_str(), "agent:antigravity");
        assert_eq!(ev_a.session_id.as_str(), "agy-s1");
        assert_eq!(ev_a.trust_level, TrustLevel::L3);
        assert_eq!(ev_a.evidence, EvidenceSource::MountView);

        let ev_b = events
            .iter()
            .find(|e| e.rel_path.as_str() == "from_b.txt")
            .unwrap();
        assert_eq!(ev_b.actor_id.as_str(), "agent:antigravity");
        assert_eq!(ev_b.session_id.as_str(), "agy-s2");
        assert_eq!(ev_b.trust_level, TrustLevel::L3);
        assert_eq!(ev_b.evidence, EvidenceSource::MountView);

        assert!(
            !events
                .iter()
                .any(|e| e.rel_path.as_str() == "custom_out/artifact.bin"),
            "custom_out/artifact.bin should be bypassed after .epochfsignore reload"
        );
        assert!(
            events
                .iter()
                .any(|e| e.op == OpKind::BypassWrite && e.session_id.as_str() == "agy-s2"),
            "expected BypassWrite attributed to agy-s2"
        );
    }

    #[test]
    fn mkdir_symlink_and_path_setattr_publish_configured_attr_ttl_while_active_writers_return_zero()
    {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("seed.txt"), b"seed-payload\n").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let ttl = Duration::from_millis(1000);
        let cache = LinuxFuseCacheInvalidator::start(ttl, TtlPolicy::Fixed).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        shared.set_cache_invalidator(
            Arc::clone(&cache) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );

        let mut fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));
        let fs_b = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2")
            .with_cache(Some(Arc::clone(&cache)));

        // 1. `mkdir` on `fs_a` returns `ttl == 1000ms` on `fs_a` and advances `fs_b`'s epoch!
        let b_epoch_before_mkdir = fs_b.epoch();
        let (mkdir_ttl, dir_attr) = fs_a
            .mkdir_with_ttl(101, 1000, ROOT_INODE_ID, OsStr::new("new_dir"), 0o755, 0)
            .unwrap();
        assert_eq!(mkdir_ttl, ttl, "mkdir must publish configured attr_ttl");
        assert_ne!(
            fs_b.epoch(),
            b_epoch_before_mkdir,
            "sibling view epoch must advance on mkdir"
        );
        let mut stale_b_ttl = None;
        fs_b.publish(dir_attr.ino, b_epoch_before_mkdir, |d| {
            stale_b_ttl = Some(d)
        });
        assert_eq!(
            stale_b_ttl,
            Some(Duration::ZERO),
            "in-flight sibling lookup spanning mkdir must publish Duration::ZERO"
        );

        // 2. `symlink` on `fs_a` returns `ttl == 1000ms` on `fs_a` and advances `fs_b`'s epoch!
        let b_epoch_before_symlink = fs_b.epoch();
        let (symlink_ttl, _sym_attr) = fs_a
            .symlink_with_ttl(
                101,
                1000,
                dir_attr.ino,
                OsStr::new("seed_link"),
                Path::new("../seed.txt"),
            )
            .unwrap();
        assert_eq!(symlink_ttl, ttl, "symlink must publish configured attr_ttl");
        assert_ne!(
            fs_b.epoch(),
            b_epoch_before_symlink,
            "sibling view epoch must advance on symlink"
        );

        // 3. Path-based `setattr` (`fh: None`, no active writer) returns `ttl == 1000ms`!
        let (lookup_ttl, seed_attr) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("seed.txt"))
            .unwrap();
        assert_eq!(lookup_ttl, ttl);
        let b_epoch_before_setattr = fs_b.epoch();
        let (setattr_path_ttl, chmod_attr) = fs_a
            .setattr_with_ttl(
                101,
                1000,
                seed_attr.ino,
                SetattrSpec {
                    mode: Some(0o640),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            setattr_path_ttl, ttl,
            "path-based setattr without active writer must publish configured attr_ttl"
        );
        assert_eq!(chmod_attr.perm & 0o777, 0o640);
        assert_ne!(
            fs_b.epoch(),
            b_epoch_before_setattr,
            "sibling view epoch must advance on setattr"
        );

        // 4. Handle-based `setattr` (`fh: Some(fh)`) and path-based `setattr` WHILE an active
        //    writer is open on `ino` MUST both return `Duration::ZERO`!
        let (w_fh, _) = fs_a
            .core_mut()
            .open_existing(101, 1000, seed_attr.ino, libc::O_RDWR)
            .unwrap();
        fs_a.track_writer(w_fh, seed_attr.ino, false);

        let (setattr_fh_ttl, _) = fs_a
            .setattr_with_ttl(
                101,
                1000,
                seed_attr.ino,
                SetattrSpec {
                    mode: Some(0o600),
                    fh: Some(w_fh),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            setattr_fh_ttl,
            Duration::ZERO,
            "fh.is_some() setattr must return Duration::ZERO"
        );

        let (setattr_writing_ttl, _) = fs_a
            .setattr_with_ttl(
                101,
                1000,
                seed_attr.ino,
                SetattrSpec {
                    mode: Some(0o644),
                    fh: None,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            setattr_writing_ttl,
            Duration::ZERO,
            "setattr while inode has active writer must return Duration::ZERO"
        );

        // Release active writer -> subsequent path-based `setattr` publishes `ttl` again!
        fs_a.untrack_writer(w_fh);
        fs_a.core_mut().release_handle(101, 1000, w_fh).unwrap();
        let (setattr_after_close_ttl, _) = fs_a
            .setattr_with_ttl(
                101,
                1000,
                seed_attr.ino,
                SetattrSpec {
                    mode: Some(0o640),
                    fh: None,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(setattr_after_close_ttl, ttl);

        drop(fs_a);
        drop(fs_b);
        shared.shutdown();

        // Linked worktree regular `.git` file MUST stay Duration::ZERO under Adaptive!
        let wt_dir = tempfile::TempDir::new().unwrap();
        let wt_state = wt_dir.path().join("state");
        let wt_lower = wt_dir.path().join("lower");
        fs::create_dir_all(&wt_lower).unwrap();
        fs::write(
            wt_lower.join(".git"),
            b"gitdir: /tmp/main/.git/worktrees/wt-check\n",
        )
        .unwrap();
        let (mut wt_journal, _) = Journal::open(&wt_state).unwrap();
        let wt_cas = CasStore::open(&wt_state, CasConfig::default()).unwrap();
        let wt_router = PathRouter::load(&wt_lower).unwrap();
        wt_journal
            .ensure_baseline_seeded(&wt_lower, &wt_cas, &wt_router, &BranchId::new("main"))
            .unwrap();
        let wt_cache =
            LinuxFuseCacheInvalidator::start(Duration::ZERO, TtlPolicy::Adaptive).unwrap();
        let wt_shared = SharedInterceptRuntime::new(
            wt_lower,
            wt_journal,
            wt_cas,
            InterceptConfig {
                state_dir: wt_state,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        let mut wt_fs = EpochFuseFs::with_shared_runtime(Arc::clone(&wt_shared), "wt-v1")
            .with_cache(Some(Arc::clone(&wt_cache)));
        let (wt_git_ttl, wt_git_attr) = wt_fs
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new(".git"))
            .unwrap();
        assert_eq!(wt_git_attr.kind, VfsEntryKind::RegularFile);
        assert_eq!(
            wt_git_ttl,
            Duration::ZERO,
            "linked-worktree .git regular gitfile must publish Duration::ZERO"
        );
        drop(wt_fs);
        wt_shared.shutdown();
    }

    #[test]
    fn adaptive_lookup_tiers_negative_enoent_and_conflict_dir_drop_to_zero_and_recover() {
        use epochfs_core::model::ConflictKeepStrategy;

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        for rel in [
            "src/app.rs",
            "target/app.o",
            ".git/HEAD",
            ".git/index",
            ".git/COMMIT_EDITMSG",
            ".git/info/exclude",
            ".git/refs/heads/main",
            ".git/refs/tags/v1",
            ".git/refs/remotes/origin/main",
            ".git/objects/ab/cdef",
            ".git/objects/pack/p.pack",
            ".git/objects/pack/tmp_pack_01",
            ".git/objects/info/packs.lock",
            "shared/conf.txt",
        ] {
            let p = lower_dir.join(rel);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(&p, b"seed\n").unwrap();
        }

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let cache = LinuxFuseCacheInvalidator::start(Duration::ZERO, TtlPolicy::Adaptive).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        shared.set_cache_invalidator(
            Arc::clone(&cache) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );

        let mut fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));
        let mut fs_b = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2")
            .with_cache(Some(Arc::clone(&cache)));

        // Path-tiered TTLs under Adaptive (default base_ttl = 1000ms, stable = 3000ms, volatile = 0ms).
        let (src_ttl, src) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("src"))
            .unwrap();
        assert_eq!(src_ttl, Duration::from_millis(1000));
        let (app_ttl, _) = fs_a.lookup_with_ttl(src.ino, OsStr::new("app.rs")).unwrap();
        assert_eq!(app_ttl, Duration::from_millis(1000));

        let (_, target) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("target"))
            .unwrap();
        let (obj_ttl, _) = fs_a
            .lookup_with_ttl(target.ino, OsStr::new("app.o"))
            .unwrap();
        assert_eq!(obj_ttl, Duration::from_millis(3000));

        // Directory `.git` and fixed skeleton dirs promote to Normal (1000ms); volatile leaves stay 0ms.
        let (git_ttl, git) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new(".git"))
            .unwrap();
        assert_eq!(git_ttl, Duration::from_millis(1000));
        assert_eq!(
            fs_a.lookup_with_ttl(git.ino, OsStr::new("HEAD")).unwrap().0,
            Duration::ZERO
        );
        assert_eq!(
            fs_a.lookup_with_ttl(git.ino, OsStr::new("index"))
                .unwrap()
                .0,
            Duration::ZERO
        );
        assert_eq!(
            fs_a.lookup_with_ttl(git.ino, OsStr::new("COMMIT_EDITMSG"))
                .unwrap()
                .0,
            Duration::ZERO
        );
        assert_eq!(
            fs_a.lookup_with_ttl(git.ino, OsStr::new("info")).unwrap().0,
            Duration::from_millis(1000)
        );
        let (refs_ttl, refs) = fs_a.lookup_with_ttl(git.ino, OsStr::new("refs")).unwrap();
        assert_eq!(refs_ttl, Duration::from_millis(1000));
        let (heads_ttl, heads) = fs_a.lookup_with_ttl(refs.ino, OsStr::new("heads")).unwrap();
        assert_eq!(heads_ttl, Duration::from_millis(1000));
        assert_eq!(
            fs_a.lookup_with_ttl(heads.ino, OsStr::new("main"))
                .unwrap()
                .0,
            Duration::ZERO
        );
        let (tags_ttl, tags) = fs_a.lookup_with_ttl(refs.ino, OsStr::new("tags")).unwrap();
        assert_eq!(tags_ttl, Duration::from_millis(1000));
        assert_eq!(
            fs_a.lookup_with_ttl(tags.ino, OsStr::new("v1")).unwrap().0,
            Duration::ZERO
        );
        let (remotes_ttl, _) = fs_a
            .lookup_with_ttl(refs.ino, OsStr::new("remotes"))
            .unwrap();
        assert_eq!(remotes_ttl, Duration::from_millis(1000));

        let (objs_ttl, objs) = fs_a
            .lookup_with_ttl(git.ino, OsStr::new("objects"))
            .unwrap();
        assert_eq!(objs_ttl, Duration::from_millis(3000));
        let (ab_ttl, ab) = fs_a.lookup_with_ttl(objs.ino, OsStr::new("ab")).unwrap();
        assert_eq!(ab_ttl, Duration::from_millis(3000));
        assert_eq!(
            fs_a.lookup_with_ttl(ab.ino, OsStr::new("cdef")).unwrap().0,
            Duration::from_millis(3000)
        );
        let (pack_ttl, pack) = fs_a.lookup_with_ttl(objs.ino, OsStr::new("pack")).unwrap();
        assert_eq!(pack_ttl, Duration::from_millis(3000));
        assert_eq!(
            fs_a.lookup_with_ttl(pack.ino, OsStr::new("p.pack"))
                .unwrap()
                .0,
            Duration::from_millis(3000)
        );
        assert_eq!(
            fs_a.lookup_with_ttl(pack.ino, OsStr::new("tmp_pack_01"))
                .unwrap()
                .0,
            Duration::ZERO
        );
        let (_, info) = fs_a.lookup_with_ttl(objs.ino, OsStr::new("info")).unwrap();
        assert_eq!(
            fs_a.lookup_with_ttl(info.ino, OsStr::new("packs.lock"))
                .unwrap()
                .0,
            Duration::ZERO
        );

        // Negative ENOENT never caches.
        assert_eq!(
            fs_a.lookup_with_ttl(ROOT_INODE_ID, OsStr::new("missing.rs")),
            Err(libc::ENOENT)
        );

        // Open conflict drops the containing directory & its files to 0ms, and resolving recovers 1000ms.
        let (shared_ttl, shared_dir) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("shared"))
            .unwrap();
        assert_eq!(shared_ttl, Duration::from_millis(1000));
        let (_, conf_a) = fs_a
            .lookup_with_ttl(shared_dir.ino, OsStr::new("conf.txt"))
            .unwrap();
        let (_, shared_b) = fs_b
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("shared"))
            .unwrap();
        let (_, conf_b) = fs_b
            .lookup_with_ttl(shared_b.ino, OsStr::new("conf.txt"))
            .unwrap();

        let (fh_a, _) = fs_a
            .core_mut()
            .open_existing(101, 1000, conf_a.ino, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap();
        let (fh_b, _) = fs_b
            .core_mut()
            .open_existing(201, 1000, conf_b.ino, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap();
        fs_a.core_mut()
            .write_handle(101, fh_a, 0, b"from-a\n")
            .unwrap();
        fs_b.core_mut()
            .write_handle(201, fh_b, 0, b"from-b\n")
            .unwrap();
        fs_a.core_mut().release_handle(101, 1000, fh_a).unwrap();
        fs_b.core_mut().release_handle(201, 1000, fh_b).unwrap();

        assert_eq!(
            fs_a.lookup_with_ttl(ROOT_INODE_ID, OsStr::new("shared"))
                .unwrap()
                .0,
            Duration::ZERO,
            "directory containing open conflict must drop to 0ms"
        );
        assert_eq!(
            fs_a.lookup_with_ttl(shared_dir.ino, OsStr::new("conf.txt"))
                .unwrap()
                .0,
            Duration::ZERO
        );

        let conflicts = shared
            .engine()
            .with_journal_mut(false, |j| {
                j.db().list_conflicts(
                    Some(shared.branch_id()),
                    epochfs_core::model::ConflictStatusFilter::Open,
                    None,
                )
            })
            .unwrap();
        assert_eq!(conflicts.len(), 1);
        shared
            .resolve_conflict_live(
                &conflicts[0].conflict_id,
                ConflictKeepStrategy::Curr,
                false,
                None,
            )
            .unwrap();
        assert_eq!(
            fs_a.lookup_with_ttl(ROOT_INODE_ID, OsStr::new("shared"))
                .unwrap()
                .0,
            Duration::from_millis(1000),
            "directory TTL must recover after conflict resolution"
        );

        drop(fs_a);
        drop(fs_b);
        shared.shutdown();

        // Linked worktree regular `.git` file MUST stay Duration::ZERO under Adaptive!
        let wt_dir = tempfile::TempDir::new().unwrap();
        let wt_state = wt_dir.path().join("state");
        let wt_lower = wt_dir.path().join("lower");
        fs::create_dir_all(&wt_lower).unwrap();
        fs::write(
            wt_lower.join(".git"),
            b"gitdir: /tmp/main/.git/worktrees/wt-check\n",
        )
        .unwrap();
        let (mut wt_journal, _) = Journal::open(&wt_state).unwrap();
        let wt_cas = CasStore::open(&wt_state, CasConfig::default()).unwrap();
        let wt_router = PathRouter::load(&wt_lower).unwrap();
        wt_journal
            .ensure_baseline_seeded(&wt_lower, &wt_cas, &wt_router, &BranchId::new("main"))
            .unwrap();
        let wt_cache =
            LinuxFuseCacheInvalidator::start(Duration::ZERO, TtlPolicy::Adaptive).unwrap();
        let wt_shared = SharedInterceptRuntime::new(
            wt_lower,
            wt_journal,
            wt_cas,
            InterceptConfig {
                state_dir: wt_state,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        let mut wt_fs = EpochFuseFs::with_shared_runtime(Arc::clone(&wt_shared), "wt-v1")
            .with_cache(Some(Arc::clone(&wt_cache)));
        let (wt_git_ttl, wt_git_attr) = wt_fs
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new(".git"))
            .unwrap();
        assert_eq!(wt_git_attr.kind, VfsEntryKind::RegularFile);
        assert_eq!(
            wt_git_ttl,
            Duration::ZERO,
            "linked-worktree .git regular gitfile must publish Duration::ZERO"
        );
        drop(wt_fs);
        wt_shared.shutdown();
    }

    #[test]
    fn stale_positive_dentry_after_unnotified_cross_view_unlink_revalidates_via_estale() {
        let fuse_ok = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_ok()
            && std::process::Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            return;
        }

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        let mnt_a = dir.path().join("mnt_a");
        let mnt_b = dir.path().join("mnt_b");
        for d in [&state_dir, &lower_dir, &mnt_a, &mnt_b] {
            fs::create_dir_all(d).unwrap();
        }
        fs::write(lower_dir.join("git_02.txt"), b"v1\n").unwrap();
        fs::write(lower_dir.join("deleted_open.txt"), b"gone\n").unwrap();
        fs::write(lower_dir.join("deleted_chmod.txt"), b"gone2\n").unwrap();
        fs::write(lower_dir.join("replaced.txt"), b"old-body\n").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let cache =
            LinuxFuseCacheInvalidator::start(Duration::from_secs(10), TtlPolicy::Fixed).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        shared.set_cache_invalidator(
            Arc::clone(&cache) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );

        let fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));
        // Intentionally omit `cache.register("agy-s2", ...)` so cross-view `inval_entry` never
        // reaches `mnt_b`'s kernel dcache, deterministically reproducing a delayed invalidation.
        let fs_b = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2")
            .with_cache(Some(Arc::clone(&cache)));

        let sess_a = fuser::spawn_mount2(fs_a, &mnt_a, &mount_options("estale-a")).unwrap();
        let sess_b = fuser::spawn_mount2(fs_b, &mnt_b, &mount_options("estale-b")).unwrap();

        // Populate positive 10s dentries in `mnt_b`'s Linux kernel dcache.
        assert_eq!(fs::metadata(mnt_b.join("git_02.txt")).unwrap().len(), 3);
        assert_eq!(
            fs::metadata(mnt_b.join("deleted_open.txt")).unwrap().len(),
            5
        );
        assert_eq!(
            fs::metadata(mnt_b.join("deleted_chmod.txt")).unwrap().len(),
            6
        );
        assert_eq!(fs::metadata(mnt_b.join("replaced.txt")).unwrap().len(), 9);

        // Mutate through `mnt_a`: unlink `git_02.txt`, `deleted_open.txt`, `deleted_chmod.txt`, and replace `replaced.txt`.
        fs::remove_file(mnt_a.join("git_02.txt")).unwrap();
        fs::remove_file(mnt_a.join("deleted_open.txt")).unwrap();
        fs::remove_file(mnt_a.join("deleted_chmod.txt")).unwrap();
        fs::remove_file(mnt_a.join("replaced.txt")).unwrap();
        fs::write(mnt_a.join("replaced.txt"), b"new-version\n").unwrap();

        // 1. `touch` (`openat(O_WRONLY|O_CREAT)`) on `mnt_b` must trigger kernel `LOOKUP_REVAL`
        //    via `-ESTALE` and succeed via `FUSE_CREATE` instead of failing with `ENOENT`.
        {
            use std::io::Write;
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(mnt_b.join("git_02.txt"))
                .expect("open(O_CREAT) across stale positive dentry must revalidate and create");
            f.write_all(b"recreated\n").unwrap();
        }
        assert_eq!(fs::read(mnt_a.join("git_02.txt")).unwrap(), b"recreated\n");

        // 2. `open(O_RDONLY)` and `chmod` (`setattr`) on `mnt_b` must revalidate via `LOOKUP_REVAL`
        //    -> `FUSE_LOOKUP` -> surface `NotFound` (`ENOENT`, never `ESTALE`) and evict the stale dentry.
        let open_err = File::open(mnt_b.join("deleted_open.txt")).unwrap_err();
        assert_eq!(
            open_err.kind(),
            std::io::ErrorKind::NotFound,
            "{open_err:?}"
        );
        assert_eq!(
            fs::metadata(mnt_b.join("deleted_open.txt"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        let perm = std::os::unix::fs::PermissionsExt::from_mode(0o600);
        let chmod_err = fs::set_permissions(mnt_b.join("deleted_chmod.txt"), perm).unwrap_err();
        assert_eq!(
            chmod_err.kind(),
            std::io::ErrorKind::NotFound,
            "{chmod_err:?}"
        );

        // 3. `open(O_RDONLY)` on a replaced path must revalidate to the new inode seamlessly.
        assert_eq!(
            fs::read(mnt_b.join("replaced.txt")).unwrap(),
            b"new-version\n"
        );

        drop(sess_b);
        drop(sess_a);
        shared.shutdown();
    }

    #[test]
    fn streaming_readahead_multi_chunk_eof_zero_alloc_and_ineligible_handles() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(lower_dir.join("target")).unwrap();

        let len = 3 * 1024 * 1024 + 12_345;
        let payload: Vec<u8> = (0..len).map(|i| ((i * 29 + 7) % 251) as u8).collect();
        fs::write(lower_dir.join("large.bin"), &payload).unwrap();
        fs::write(lower_dir.join("target/bypass_large.bin"), &payload).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::new(512 * 1024)).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let cache = LinuxFuseCacheInvalidator::start(Duration::from_millis(1000), TtlPolicy::Fixed)
            .unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        shared.set_cache_invalidator(
            Arc::clone(&cache) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );

        let mut fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));

        // 1. Eligible TrackedReadOnly + !has_active_writer + DIRECT_IO (> threshold) sequential read.
        let (_, attr) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("large.bin"))
            .unwrap();
        let (fh, rflags) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_RDONLY)
            .unwrap();
        assert_ne!(rflags & open_flags::VFS_FOPEN_DIRECT_IO, 0);

        let chunk = 1024 * 1024u32;
        let mut collected = Vec::with_capacity(len);
        let mut steady_ptrs = HashSet::new();
        let mut off = 0usize;
        let mut chunk_idx = 0usize;
        loop {
            let (n, ptr) = fs_a.read_for_test(attr.ino, fh, off as i64, chunk).unwrap();
            if n == 0 {
                break;
            }
            if chunk_idx >= 1 {
                steady_ptrs.insert(ptr);
            }
            collected.extend_from_slice(&fs_a.read_buf[..n]);
            off += n;
            chunk_idx += 1;
        }
        assert_eq!(collected.len(), payload.len());
        assert_eq!(collected, payload);
        assert!(
            fs_a.readahead_hits() >= 2,
            "expected >= 2 double-buffered readahead hits, got {}",
            fs_a.readahead_hits()
        );
        assert!(
            steady_ptrs.len() <= 2,
            "expected zero per-request reallocation (<= 2 buffer pointers), got {}",
            steady_ptrs.len()
        );
        fs_a.release_for_test(101, 1000, attr.ino, fh).unwrap();

        // 2. Ineligible handles: Bypassed, O_RDWR, active writer, and pure Passthrough must NEVER use readahead!
        let hits_before = fs_a.readahead_hits();

        // (a) Bypassed large file
        let (_, tdir) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("target"))
            .unwrap();
        let (_, battr) = fs_a
            .lookup_with_ttl(tdir.ino, OsStr::new("bypass_large.bin"))
            .unwrap();
        let (bfh, _) = fs_a
            .open_for_test(101, 1000, battr.ino, libc::O_RDONLY)
            .unwrap();
        for c in 0..3 {
            let (n, _) = fs_a
                .read_for_test(battr.ino, bfh, (c * chunk) as i64, chunk)
                .unwrap();
            assert_eq!(n, chunk as usize);
        }
        fs_a.release_for_test(101, 1000, battr.ino, bfh).unwrap();
        assert_eq!(
            fs_a.readahead_hits(),
            hits_before,
            "Bypassed must not use readahead"
        );

        // (b) O_RDWR on large tracked file
        let (rw_fh, _) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_RDWR)
            .unwrap();
        for c in 0..3 {
            let (n, _) = fs_a
                .read_for_test(attr.ino, rw_fh, (c * chunk) as i64, chunk)
                .unwrap();
            assert_eq!(n, chunk as usize);
        }
        // (c) TrackedReadOnly opened while an active writer (`rw_fh`) exists
        let (ro_while_wr_fh, _) = fs_a
            .open_for_test(102, 1000, attr.ino, libc::O_RDONLY)
            .unwrap();
        for c in 0..3 {
            let (n, _) = fs_a
                .read_for_test(attr.ino, ro_while_wr_fh, (c * chunk) as i64, chunk)
                .unwrap();
            assert_eq!(n, chunk as usize);
        }
        fs_a.release_for_test(102, 1000, attr.ino, ro_while_wr_fh)
            .unwrap();
        fs_a.release_for_test(101, 1000, attr.ino, rw_fh).unwrap();
        assert_eq!(
            fs_a.readahead_hits(),
            hits_before,
            "O_RDWR and active-writer reads must not use readahead"
        );

        // (d) Pure Passthrough EpochFuseFs::new
        let mut pt = EpochFuseFs::new(lower_dir);
        let pt_attr = pt
            .core_mut()
            .lookup_op(ROOT_INODE_ID, OsStr::new("large.bin"))
            .unwrap();
        let (pt_fh, _) = pt
            .open_for_test(101, 1000, pt_attr.ino, libc::O_RDONLY)
            .unwrap();
        for c in 0..3 {
            let (n, _) = pt
                .read_for_test(pt_attr.ino, pt_fh, (c * chunk) as i64, chunk)
                .unwrap();
            assert_eq!(n, chunk as usize);
        }
        pt.release_for_test(101, 1000, pt_attr.ino, pt_fh).unwrap();
        assert_eq!(pt.readahead_hits(), 0, "Passthrough must not use readahead");

        drop(fs_a);
        shared.shutdown();
    }

    #[test]
    fn streaming_readahead_a_b_a_retained_fd_snapshot_and_cross_view_invalidation() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let chunk = 1024 * 1024usize;
        let len = 3 * chunk;
        let data_a: Vec<u8> = (0..len)
            .map(|i| (0x41u8).wrapping_add((i % 19) as u8))
            .collect();
        let data_b: Vec<u8> = (0..len)
            .map(|i| (0x61u8).wrapping_add((i % 23) as u8))
            .collect();
        fs::write(lower_dir.join("snap.bin"), &data_a).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::new(512 * 1024)).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let cache = LinuxFuseCacheInvalidator::start(Duration::from_millis(1000), TtlPolicy::Fixed)
            .unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: branch_id.clone(),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        shared.set_cache_invalidator(
            Arc::clone(&cache) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );

        let mut fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));
        let mut fs_b = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2")
            .with_cache(Some(Arc::clone(&cache)));

        let (_, attr_a) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("snap.bin"))
            .unwrap();
        let (_, attr_b) = fs_b
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new("snap.bin"))
            .unwrap();

        // Open fd_a on A, read chunks 0 and 1 (arming prefetch for chunk 2).
        let (fd_a, _) = fs_a
            .open_for_test(101, 1000, attr_a.ino, libc::O_RDONLY)
            .unwrap();
        let (n0, _) = fs_a
            .read_for_test(attr_a.ino, fd_a, 0, chunk as u32)
            .unwrap();
        assert_eq!(&fs_a.read_buf[..n0], &data_a[0..chunk]);
        let (n1, _) = fs_a
            .read_for_test(attr_a.ino, fd_a, chunk as i64, chunk as u32)
            .unwrap();
        assert_eq!(&fs_a.read_buf[..n1], &data_a[chunk..2 * chunk]);

        // Cross-view overwrite A -> B on fs_b!
        let (w_fh, _) = fs_b
            .open_for_test(201, 1000, attr_b.ino, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap();
        for c in 0..3 {
            fs_b.core_mut()
                .write_handle(
                    201,
                    w_fh,
                    (c * chunk) as i64,
                    &data_b[c * chunk..(c + 1) * chunk],
                )
                .unwrap();
        }
        fs_b.release_for_test(201, 1000, attr_b.ino, w_fh).unwrap();

        // Fresh fd_b on fs_a must see 100% B (cross-view invalidation cleared stale prefetch).
        let (fd_b, _) = fs_a
            .open_for_test(101, 1000, attr_a.ino, libc::O_RDONLY)
            .unwrap();
        for c in 0..3 {
            let (n, _) = fs_a
                .read_for_test(attr_a.ino, fd_b, (c * chunk) as i64, chunk as u32)
                .unwrap();
            assert_eq!(
                &fs_a.read_buf[..n],
                &data_b[c * chunk..(c + 1) * chunk],
                "fresh fd_b chunk {c} leaked stale A bytes"
            );
        }
        fs_a.release_for_test(101, 1000, attr_a.ino, fd_b).unwrap();
        assert!(
            fs_a.readahead_hits() >= 1,
            "fresh fd_b sequential read of B must exercise readahead"
        );

        // Retained fd_a MUST STILL read snapshot A for chunk 2 (never polluted by B)!
        let (n2, _) = fs_a
            .read_for_test(attr_a.ino, fd_a, (2 * chunk) as i64, chunk as u32)
            .unwrap();
        assert_eq!(
            &fs_a.read_buf[..n2],
            &data_a[2 * chunk..3 * chunk],
            "retained fd_a snapshot A polluted after A->B"
        );

        // Cross-view B -> A, then re-read retained fd_a -> must rebind ReadSet to Fresh A!
        let (w_fh2, _) = fs_b
            .open_for_test(201, 1000, attr_b.ino, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap();
        for c in 0..3 {
            fs_b.core_mut()
                .write_handle(
                    201,
                    w_fh2,
                    (c * chunk) as i64,
                    &data_a[c * chunk..(c + 1) * chunk],
                )
                .unwrap();
        }
        fs_b.release_for_test(201, 1000, attr_b.ino, w_fh2).unwrap();

        let (n_again, _) = fs_a
            .read_for_test(attr_a.ino, fd_a, 0, chunk as u32)
            .unwrap();
        assert_eq!(&fs_a.read_buf[..n_again], &data_a[0..chunk]);
        fs_a.release_for_test(101, 1000, attr_a.ino, fd_a).unwrap();

        shared.flush_pending_readsets_sync().unwrap();
        drop(fs_a);
        drop(fs_b);
        shared.shutdown();

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let rs = epochfs_core::readset::readset_status(
            &db,
            Some(&SessionId::new("agy-s1")),
            &branch_id,
            false,
        )
        .unwrap();
        let entry = rs
            .iter()
            .find(|e| e.rel_path.as_str() == "snap.bin")
            .expect("ReadSet entry for snap.bin");
        assert_eq!(entry.content_hash, ContentHash::of(&data_a));
        assert_eq!(entry.status, epochfs_core::readset::ClaimStatus::Fresh);
    }

    #[test]
    fn fuse_worker_pool_executes_jobs_concurrently_and_drains_on_shutdown() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut pool = FuseWorkerPool::new(2, "test-pool").unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let b = Arc::clone(&barrier);
            let d = Arc::clone(&done);
            pool.spawn(move |buf| {
                buf.resize(4096, 0xAA);
                b.wait();
                d.fetch_add(1, Ordering::Relaxed);
            });
        }
        for _ in 0..8 {
            let d = Arc::clone(&done);
            pool.spawn(move |_| {
                d.fetch_add(1, Ordering::Relaxed);
            });
        }
        pool.shutdown_and_join();
        assert_eq!(done.load(Ordering::Relaxed), 10);
    }

    #[test]
    fn non_owner_flush_preserves_writer_dirty_tracking_until_owner_seals() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("shared.txt"), b"v0\n").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();
        let cache = LinuxFuseCacheInvalidator::start(Duration::from_millis(1000), TtlPolicy::Fixed)
            .unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        shared.set_cache_invalidator(
            Arc::clone(&cache) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );
        let mut fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));

        let attr = fs_a
            .core_mut()
            .lookup_op(ROOT_INODE_ID, OsStr::new("shared.txt"))
            .unwrap();
        // Warm `page_cached_inodes` via a clean O_RDONLY open.
        let (ro_fh, ro_flags) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_RDONLY)
            .unwrap();
        assert_ne!(ro_flags & open_flags::VFS_FOPEN_KEEP_CACHE, 0);
        fs_a.release_for_test(101, 1000, attr.ino, ro_fh).unwrap();
        assert!(fs_a.page_cached_inodes.contains(&attr.ino));

        // Owner PID 101 opens O_WRONLY and stages dirty bytes.
        let (wr_fh, _) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_WRONLY)
            .unwrap();
        fs_a.core_mut()
            .write_handle(101, wr_fh, 0, b"v1-new\n")
            .unwrap();
        fs_a.mark_writer_dirty(wr_fh);
        assert!(fs_a.core().is_handle_dirty(wr_fh));

        // Non-owner / forked child PID 999 closes duplicated fd -> `flush` does NOT seal yet,
        // so `writer_fhs` dirty tracking and `page_cached_inodes` must stay armed for owner seal!
        fs_a.flush_with_state(999, 1000, wr_fh).unwrap();
        assert!(fs_a.core().is_handle_dirty(wr_fh));
        assert_eq!(fs_a.writer_fhs.get(&wr_fh), Some(&(attr.ino, true)));
        assert!(fs_a.page_cached_inodes.contains(&attr.ino));

        // Owner PID 101 now flushes -> seals to lower and evicts same-view page cache!
        fs_a.flush_with_state(101, 1000, wr_fh).unwrap();
        assert!(!fs_a.core().is_handle_dirty(wr_fh));
        assert_eq!(fs_a.writer_fhs.get(&wr_fh), Some(&(attr.ino, false)));
        assert!(!fs_a.page_cached_inodes.contains(&attr.ino));
        fs_a.release_for_test(101, 1000, attr.ino, wr_fh).unwrap();
        assert_eq!(fs::read(lower_dir.join("shared.txt")).unwrap(), b"v1-new\n");

        drop(fs_a);
        shared.shutdown();
    }

    #[test]
    fn delayed_self_invalidation_forces_next_open_to_strip_keep_cache() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&lower_dir).unwrap();
        fs::write(lower_dir.join("item.bin"), b"A-snapshot").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();
        let cache = LinuxFuseCacheInvalidator::start(Duration::from_millis(1000), TtlPolicy::Fixed)
            .unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir,
            journal,
            cas,
            InterceptConfig {
                state_dir,
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            Arc::new(MockViewProbe),
        )
        .unwrap();
        let mut fs_a = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1")
            .with_cache(Some(Arc::clone(&cache)));

        let attr = fs_a
            .core_mut()
            .lookup_op(ROOT_INODE_ID, OsStr::new("item.bin"))
            .unwrap();
        let (fh1, flags1) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_RDONLY)
            .unwrap();
        assert_ne!(flags1 & open_flags::VFS_FOPEN_KEEP_CACHE, 0);
        fs_a.release_for_test(101, 1000, attr.ino, fh1).unwrap();

        // Simulate a timed-out `invalidate_self_inode` (`pending_open_cache_evict` armed) even
        // when the on-disk hash still equals `A-snapshot` (e.g. `A -> O_RDWR B -> O_WRONLY A`).
        fs_a.cached_content_hash.remove(&attr.ino);
        fs_a.pending_open_cache_evict.insert(attr.ino);

        let (fh2, flags2) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_RDONLY)
            .unwrap();
        assert_eq!(
            flags2 & open_flags::VFS_FOPEN_KEEP_CACHE,
            0,
            "pending_open_cache_evict must strip FOPEN_KEEP_CACHE on next open"
        );
        fs_a.release_for_test(101, 1000, attr.ino, fh2).unwrap();

        // Subsequent clean reopen restores `FOPEN_KEEP_CACHE`.
        let (fh3, flags3) = fs_a
            .open_for_test(101, 1000, attr.ino, libc::O_RDONLY)
            .unwrap();
        assert_ne!(flags3 & open_flags::VFS_FOPEN_KEEP_CACHE, 0);
        fs_a.release_for_test(101, 1000, attr.ino, fh3).unwrap();

        drop(fs_a);
        shared.shutdown();
    }
}
