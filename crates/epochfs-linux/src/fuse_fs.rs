//! Thin Linux `fuser::Filesystem` protocol adapter delegating VFS handle/staging state and write
//! interception to [`epochfs_core::intercept::ViewSessionCore`].

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::io;
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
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
    AccessFlags, BackgroundSession, BsdFileFlags, Config, Errno, FileAttr, FileHandle, FileType,
    Filesystem, FopenFlags, Generation, INodeNo, InitFlags, KernelConfig, LockOwner, MountOption,
    OpenFlags, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request, Session, TimeOrNow,
    WriteFlags,
};
use nix::sys::statvfs::statvfs;

pub use crate::LinuxBackingIo;
use crate::proc_probe::probe_caller;

use crate::cache::LinuxFuseCacheInvalidator;
use crate::release_fence::ReleaseFence;
const _: () = assert!(open_flags::VFS_FOPEN_DIRECT_IO == FopenFlags::FOPEN_DIRECT_IO.bits());
const _: () = assert!(open_flags::VFS_FOPEN_KEEP_CACHE == FopenFlags::FOPEN_KEEP_CACHE.bits());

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

/// Environment variable overriding the number of request threads per view. `1` serves requests
/// strictly one at a time.
pub const FUSE_THREADS_ENV: &str = "EPOCHFS_FUSE_THREADS";
const DEFAULT_FUSE_THREADS: usize = 4;
const MAX_FUSE_THREADS: usize = 64;

/// Returns the number of threads that serve each view.
#[must_use]
pub fn fuse_threads() -> usize {
    configured_threads(
        std::env::var(FUSE_THREADS_ENV).ok().as_deref(),
        std::env::var("EPOCHFS_FUSE_WORKERS").ok().as_deref(),
    )
}

fn configured_threads(current: Option<&str>, legacy: Option<&str>) -> usize {
    // Older launch scripts used 1..=32 workers with 1 as their parsing fallback.
    if current.is_none()
        && let Some(raw) = legacy
    {
        return raw.trim().parse::<usize>().map_or(1, |n| n.clamp(1, 32));
    }
    parse_fuse_threads(current)
}

fn parse_fuse_threads(value: Option<&str>) -> usize {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return DEFAULT_FUSE_THREADS;
    };
    match value.parse::<usize>() {
        Ok(n) if (1..=MAX_FUSE_THREADS).contains(&n) => n,
        _ => {
            eprintln!(
                "epochfs: ignoring {FUSE_THREADS_ENV}='{value}' (expected 1..={MAX_FUSE_THREADS}), \
                 using {DEFAULT_FUSE_THREADS}"
            );
            DEFAULT_FUSE_THREADS
        }
    }
}

/// Returns the standard mount options for an EpochFS workspace view served by `threads` threads.
#[must_use]
pub fn mount_options(ws_id: &str, threads: usize) -> Config {
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName(format!("epochfs:{ws_id}")),
        MountOption::Subtype("epochfs".to_string()),
        MountOption::DefaultPermissions,
        MountOption::RW,
    ];
    config.n_threads = Some(threads);
    config
}

/// Result of a session that has ended. A request that is just being fetched when the mount goes away
/// makes the kernel answer `ECONNABORTED` instead of `ENODEV`; both only say that there is no mount
/// any more.
pub fn session_result(res: io::Result<()>) -> io::Result<()> {
    match res {
        Err(err) if err.raw_os_error() == Some(libc::ECONNABORTED) => Ok(()),
        res => res,
    }
}

/// Mounts `view` at `mnt`. The returned session has yet to be run.
pub(crate) fn open_session(
    view: EpochFuseFs,
    mnt: &Path,
    ws_id: &str,
) -> io::Result<Session<EpochFuseFs>> {
    let fence = view.release_fence();
    let session = Session::new(view, mnt, &mount_options(ws_id, fence.threads()))?;
    fence.turns().watch_device(session.as_fd())?;
    Ok(session)
}

/// Mounts `view` at `mnt` and serves it on background threads.
pub fn spawn_view(view: EpochFuseFs, mnt: &Path, ws_id: &str) -> io::Result<BackgroundSession> {
    open_session(view, mnt, ws_id)?.spawn()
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

/// `FOPEN_NOFLUSH` (Linux >= 6.0; ignored on older kernels).
const FUSE_FOPEN_NOFLUSH: u32 = FopenFlags::FOPEN_NOFLUSH.bits();

/// Number of latest writer changes [`PageCacheState`] remembers by inode.
const RECENT_WRITER_CHANGES: usize = 64;

#[derive(Debug)]
struct CachedWriter {
    ino: u64,
    dirty: bool,
    writes: u64,
}

/// What this view's kernel page cache and metadata cache may hold.
///
/// Its lock is never held across an operation on [`ViewSessionCore`] that can block, nor across a
/// cache notification. Handle-table lookups may be made under it.
#[derive(Debug, Default)]
struct PageCacheState {
    writer_fhs: HashMap<u64, CachedWriter>,
    writing_inodes: HashMap<u64, usize>,
    /// Counts opens and releases of writable handles; `recent_writers` has the latest inodes.
    writer_changes: u64,
    recent_writers: VecDeque<u64>,
    /// Open handles opened with `FOPEN_DIRECT_IO` (never populate this view's page cache).
    direct_io_fhs: HashSet<u64>,
    /// Inodes that have had at least one non-`DIRECT_IO` open/read since last eviction.
    page_cached_inodes: HashSet<u64>,
    /// Last `TrackedReadOnly` content hash observed in this view's page cache per inode.
    cached_content_hash: HashMap<u64, ContentHash>,
    /// Inodes whose cached pages may still be of older content than `cached_content_hash`, with the
    /// open handles that were told to drop them.
    outdated_pages: HashMap<u64, HashSet<u64>>,
    /// An old notification must never disarm a newer invalidation.
    evictions: u64,
}

impl PageCacheState {
    /// Records that `fh` is opened on content `hash` and returns whether it may keep cached pages.
    ///
    /// The kernel drops pages only when the opening process gets to run again. Another open answered
    /// after this one can be faster and must not trust the pages either, so all opens drop them until
    /// [`Self::note_read`] shows that one of them has.
    fn may_keep_pages(&mut self, ino: u64, fh: u64, hash: Option<ContentHash>) -> bool {
        let changed = hash.is_some_and(|hash| {
            self.cached_content_hash
                .insert(ino, hash)
                .is_some_and(|cached| cached != hash)
        });
        if changed {
            self.outdated_pages.insert(ino, HashSet::from([fh]));
        } else if let Some(dropping) = self.outdated_pages.get_mut(&ino) {
            dropping.insert(fh);
        } else {
            return true;
        }
        false
    }

    /// Records that pages of content `hash` are about to be cached for a read through `fh`.
    fn note_read(&mut self, ino: u64, fh: u64, hash: Option<ContentHash>) {
        self.page_cached_inodes.insert(ino);
        if let Some(hash) = hash {
            self.cached_content_hash.insert(ino, hash);
        }
        // A handle reads only after its open has dropped the pages.
        if self
            .outdated_pages
            .get(&ino)
            .is_some_and(|dropping| dropping.contains(&fh))
        {
            self.outdated_pages.remove(&ino);
        }
    }

    /// Block cache reuse before queuing a notification. If it times out or fails, every
    /// subsequent cacheable open must discard pages until one of those handles reads.
    fn begin_eviction(&mut self, ino: u64) -> Option<u64> {
        if !self.page_cached_inodes.remove(&ino) {
            return None;
        }
        self.outdated_pages.entry(ino).or_default().clear();
        self.evictions = self.evictions.wrapping_add(1);
        Some(self.evictions)
    }

    fn finish_eviction(&mut self, ino: u64, generation: u64) {
        // An intervening open/read may have repopulated the cache. If any other eviction
        // started, conservatively keep the guard until the next read.
        if self.evictions == generation && !self.page_cached_inodes.contains(&ino) {
            self.forget_pages(ino);
        }
    }

    fn forget_pages(&mut self, ino: u64) {
        self.cached_content_hash.remove(&ino);
        self.outdated_pages.remove(&ino);
    }

    fn note_writer_change(&mut self, ino: u64) {
        self.writer_changes += 1;
        if self.recent_writers.len() == RECENT_WRITER_CHANGES {
            self.recent_writers.pop_front();
        }
        self.recent_writers.push_back(ino);
    }

    /// Whether `ino` has a writable handle now, or gained or lost one since `before`.
    fn written_since(&self, ino: u64, before: u64) -> bool {
        let changes = usize::try_from(self.writer_changes - before).unwrap_or(usize::MAX);
        self.writing_inodes.contains_key(&ino)
            || changes > RECENT_WRITER_CHANGES
            || self
                .recent_writers
                .iter()
                .rev()
                .take(changes)
                .any(|&i| i == ino)
    }

    fn track_writer(&mut self, fh: u64, ino: u64, dirty: bool) {
        if self
            .writer_fhs
            .insert(
                fh,
                CachedWriter {
                    ino,
                    dirty,
                    writes: 0,
                },
            )
            .is_none()
        {
            *self.writing_inodes.entry(ino).or_insert(0) += 1;
            self.note_writer_change(ino);
        }
    }

    fn mark_writer_dirty(&mut self, fh: u64) {
        if let Some(writer) = self.writer_fhs.get_mut(&fh) {
            writer.dirty = true;
            writer.writes = writer.writes.wrapping_add(1);
            // Buffered writes can repopulate pages on the same fd after an earlier fsync.
            if !self.direct_io_fhs.contains(&fh) {
                self.page_cached_inodes.insert(writer.ino);
            }
        }
    }

    fn writer_stamp(&self, fh: u64) -> u64 {
        self.writer_fhs.get(&fh).map_or(0, |writer| writer.writes)
    }

    fn clear_writer_dirty(&mut self, fh: u64, before: u64) -> Option<u64> {
        let writer = self.writer_fhs.get_mut(&fh)?;
        if !writer.dirty {
            return None;
        }
        // A racing write may have landed after the seal. Evict now but keep that write
        // armed for the next seal as well.
        writer.dirty = writer.writes != before;
        Some(writer.ino)
    }

    fn untrack_writer(&mut self, fh: u64) -> Option<(u64, bool)> {
        let CachedWriter {
            ino,
            dirty: was_dirty,
            ..
        } = self.writer_fhs.remove(&fh)?;
        if let Some(count) = self.writing_inodes.get_mut(&ino) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.writing_inodes.remove(&ino);
            }
        }
        self.note_writer_change(ino);
        Some((ino, was_dirty))
    }
}

/// Cache state sampled before an operation. Its reply may carry a TTL only if nothing that could
/// make the reply stale happened since.
#[derive(Debug, Clone, Copy)]
struct CacheSample {
    epoch: u64,
    writer_changes: u64,
}

thread_local! {
    /// Per-thread read buffer eliminating per-`FUSE_READ` `mmap`/zero-fill/`munmap` overhead.
    static READ_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// FUSE filesystem adapter backed by `lower_dir` (pass-through via `new`, write-intercepted via
/// `with_interception` or `with_shared_runtime`).
///
/// Several `fuser` threads serve one view at once; see [`ViewSessionCore`] for the lock order.
#[derive(Debug)]
pub struct EpochFuseFs {
    core: ViewSessionCore,
    cache: Option<Arc<LinuxFuseCacheInvalidator>>,
    pages: Mutex<PageCacheState>,
    fence: Arc<ReleaseFence>,
}

impl EpochFuseFs {
    /// Creates a new pure pass-through `EpochFuseFs` backed by `lower_dir` (`Control-Passthrough`).
    #[must_use]
    pub fn new(lower_dir: PathBuf) -> Self {
        Self {
            cache: None,
            pages: Mutex::default(),
            fence: Arc::new(ReleaseFence::new(fuse_threads())),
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
            pages: Mutex::default(),
            fence: Arc::new(ReleaseFence::new(fuse_threads())),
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

    /// Maps `ENOENT` on a dead inode (`!is_live(ino)`) to `ESTALE`. The kernel looked the name up
    /// earlier: from its cache, or just before a rename replaced the file. On `ESTALE` the Linux VFS
    /// (`do_filp_open` / `vfs_statx` / `retry_estale`) looks it up once more via `LOOKUP_REVAL`
    /// (`FUSE_LOOKUP`) and goes on with the result (e.g. into `FUSE_CREATE` on cross-view `rm` +
    /// `touch`).
    fn map_stale_cached_enoent(&self, ino: u64, err: libc::c_int) -> libc::c_int {
        if err == libc::ENOENT
            && ino != epochfs_core::runtime::ROOT_INODE_ID
            && !self.core.inodes.is_live(ino)
        {
            libc::ESTALE
        } else {
            err
        }
    }

    fn pages(&self) -> MutexGuard<'_, PageCacheState> {
        self.pages.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn sample_cache(&self) -> CacheSample {
        CacheSample {
            epoch: self.epoch(),
            writer_changes: self.pages().writer_changes,
        }
    }

    fn track_writer(&self, fh: u64, ino: u64, dirty: bool) {
        if self.cache.is_some() {
            self.pages().track_writer(fh, ino, dirty);
        }
    }

    fn evict_self_page_cache(&self, ino: u64) {
        let Some(cache) = &self.cache else {
            return;
        };
        let Some(generation) = self.pages().begin_eviction(ino) else {
            return;
        };
        if cache.invalidate_self_inode(self.core.view_id(), ino) {
            self.pages().finish_eviction(ino, generation);
        }
    }

    fn after_seal(&self, fh: u64, before: u64) {
        let dirty_ino = self.pages().clear_writer_dirty(fh, before);
        if let Some(ino) = dirty_ino {
            self.evict_self_page_cache(ino);
        }
    }

    fn flush_with_cache(
        &self,
        pid: u32,
        uid: u32,
        fh: u64,
    ) -> std::result::Result<(), libc::c_int> {
        let before = self.pages().writer_stamp(fh);
        if self.core.flush_handle_with_status(pid, uid, fh)? {
            self.after_seal(fh, before);
        }
        Ok(())
    }

    fn publish_with_parent(
        &self,
        ino: u64,
        parent_ino: Option<u64>,
        before: CacheSample,
        reply: impl FnOnce(Duration),
    ) {
        // Keep inodes with an active open writer on this view uncached so a linker renaming an
        // unsealed file never caches pre-seal lower size, without degrading unrelated files.
        if let Some(cache) = &self.cache
            && !self.pages().written_since(ino, before.writer_changes)
        {
            let tier = if cache.policy() == TtlPolicy::Adaptive {
                self.core.cache_tier(ino)
            } else {
                CacheTier::Normal
            };
            cache.publish_with_tier(
                self.core.view_id(),
                ino,
                parent_ino,
                tier,
                before.epoch,
                reply,
            );
        } else {
            reply(Duration::ZERO);
        }
    }

    #[cfg(test)]
    fn publish(&self, ino: u64, before: CacheSample, reply: impl FnOnce(Duration)) {
        self.publish_with_parent(ino, None, before, reply);
    }

    fn lookup_with_ttl(
        &self,
        parent: u64,
        name: &OsStr,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let before = self.sample_cache();
        let attr = self.core.lookup_op(parent, name)?;
        let mut ttl = Duration::ZERO;
        self.publish_with_parent(attr.ino, Some(parent), before, |d| ttl = d);
        Ok((ttl, attr))
    }

    fn getattr_with_ttl(
        &self,
        pid: u32,
        ino: u64,
        fh: Option<u64>,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let before = self.sample_cache();
        let attr = self.core.getattr_op(pid, ino, fh)?;
        // Per-handle staged metadata must not leak into shared kernel attributes.
        let mut ttl = Duration::ZERO;
        if fh.is_none() {
            self.publish_with_parent(ino, None, before, |d| ttl = d);
        }
        Ok((ttl, attr))
    }

    fn setattr_with_ttl(
        &self,
        pid: u32,
        uid: u32,
        ino: u64,
        spec: SetattrSpec,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let before = self.sample_cache();
        let fh = spec.fh;
        let mutated_size = spec.size.is_some();
        let attr = self.core.setattr_op(pid, uid, ino, spec)?;
        if mutated_size && let Some(id) = fh {
            self.pages().mark_writer_dirty(id);
        }
        let mut ttl = Duration::ZERO;
        if fh.is_none() && self.core.inodes.is_live(ino) {
            self.publish_with_parent(ino, None, before, |d| ttl = d);
        }
        Ok((ttl, attr))
    }

    fn mkdir_with_ttl(
        &self,
        pid: u32,
        uid: u32,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let before = self.sample_cache();
        let attr = self.core.mkdir_op(pid, uid, parent, name, mode, umask)?;
        let mut ttl = Duration::ZERO;
        self.publish_with_parent(attr.ino, Some(parent), before, |d| ttl = d);
        Ok((ttl, attr))
    }

    fn symlink_with_ttl(
        &self,
        pid: u32,
        uid: u32,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
    ) -> std::result::Result<(Duration, VfsAttr), libc::c_int> {
        let before = self.sample_cache();
        let attr = self.core.symlink_op(pid, uid, parent, link_name, target)?;
        let mut ttl = Duration::ZERO;
        self.publish_with_parent(attr.ino, Some(parent), before, |d| ttl = d);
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

    /// The fence that waits until this view has processed the closes that already returned.
    pub(crate) fn release_fence(&self) -> Arc<ReleaseFence> {
        Arc::clone(&self.fence)
    }

    /// Mutably borrows the underlying OS-neutral [`ViewSessionCore`].
    pub fn core_mut(&mut self) -> &mut ViewSessionCore {
        &mut self.core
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
        ino: INodeNo(attr.ino),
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

/// The core takes signed offsets; one beyond `i64::MAX` turns negative and is refused as `EINVAL`.
fn file_offset(offset: u64) -> i64 {
    offset as i64
}

fn fopen_flags(flags: u32) -> FopenFlags {
    FopenFlags::from_bits_retain(flags)
}

impl Filesystem for EpochFuseFs {
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> io::Result<()> {
        let _ = config.add_capabilities(InitFlags::FUSE_ATOMIC_O_TRUNC);
        let _ = config.add_capabilities(InitFlags::FUSE_FILE_OPS);
        let _ = config.add_capabilities(InitFlags::FUSE_ASYNC_READ);
        let _ = config.add_capabilities(InitFlags::FUSE_MAX_PAGES);
        let _ = config.add_capabilities(InitFlags::FUSE_CACHE_SYMLINKS);
        let _ = config.add_capabilities(InitFlags::FUSE_DO_READDIRPLUS);
        let _ = config.add_capabilities(InitFlags::FUSE_READDIRPLUS_AUTO);
        if self.metadata_cache_enabled() {
            let _ = config.add_capabilities(InitFlags::FUSE_PARALLEL_DIROPS);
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
        self.core.release_remaining_handles();
        self.core.destroy();
    }

    fn lookup(&self, req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        match self.lookup_with_ttl(parent, name) {
            Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), Generation(0)),
            Err(err) => {
                if err == libc::ENOENT {
                    self.core
                        .record_missing_lookup(parent, name, req.pid(), req.uid());
                }
                reply.error(Errno::from_i32(err));
            }
        }
    }

    fn forget(&self, req: &Request, ino: INodeNo, nlookup: u64) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        self.core.forget_op(ino, nlookup);
        let mut pages = self.pages();
        // Checked under the lock: a lookup served meanwhile may have made the inode known again.
        if !self.core.has_nlookup(ino) {
            pages.page_cached_inodes.remove(&ino);
            pages.forget_pages(ino);
        }
    }

    fn getattr(&self, req: &Request, ino: INodeNo, fh: Option<FileHandle>, reply: ReplyAttr) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let fh = fh.map(|fh| fh.0);
        match self.getattr_with_ttl(req.pid(), ino, fh) {
            Ok((ttl, attr)) => reply.attr(&ttl, &to_fuse_attr(attr)),
            Err(err) => reply.error(Errno::from_i32(if fh.is_none() {
                self.map_stale_cached_enoent(ino, err)
            } else {
                err
            })),
        }
    }

    fn setattr(
        &self,
        req: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let fh = fh.map(|fh| fh.0);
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
            Err(err) => reply.error(Errno::from_i32(if fh.is_none() {
                self.map_stale_cached_enoent(ino, err)
            } else {
                err
            })),
        }
    }

    fn readlink(&self, req: &Request, ino: INodeNo, reply: ReplyData) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        match self.core.readlink_op(ino) {
            Ok(target) => reply.data(target.as_os_str().as_bytes()),
            Err(err) => reply.error(Errno::from_i32(self.map_stale_cached_enoent(ino, err))),
        }
    }

    fn mkdir(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        match self.mkdir_with_ttl(req.pid(), req.uid(), parent, name, mode, umask) {
            Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), Generation(0)),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn unlink(&self, req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        match self
            .core
            .remove_entry_op(req.pid(), req.uid(), parent, name, false)
        {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn rmdir(&self, req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        match self
            .core
            .remove_entry_op(req.pid(), req.uid(), parent, name, true)
        {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn symlink(
        &self,
        req: &Request,
        parent: INodeNo,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        match self.symlink_with_ttl(req.pid(), req.uid(), parent, link_name, target) {
            Ok((ttl, attr)) => reply.entry(&ttl, &to_fuse_attr(attr), Generation(0)),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn rename(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        let newparent = newparent.0;
        let flags = flags.bits();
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
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn link(&self, req: &Request, _: INodeNo, _: INodeNo, _: &OsStr, reply: ReplyEntry) {
        let _turn = self.fence.turns().begin(req.pid());
        reply.error(Errno::ENOSYS);
    }

    fn open(&self, req: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let flags = flags.0;
        match self.core.open_existing(req.pid(), req.uid(), ino, flags) {
            Ok((fh, mut reply_flags)) => {
                let read_only =
                    flags & libc::O_ACCMODE == libc::O_RDONLY && flags & libc::O_TRUNC == 0;
                if read_only && !self.core.is_linked_worktree_mode() {
                    // Read-only handles carry zero flush state outside linked-worktree mode;
                    // skip synchronous FUSE_FLUSH on close.
                    reply_flags |= FUSE_FOPEN_NOFLUSH;
                }
                if !read_only {
                    self.track_writer(fh, ino, (flags & libc::O_TRUNC) != 0);
                }
                let mut pages = self.pages();
                if self.cache.is_none() {
                    // Mounts without a cache Notifier cannot push page invalidations; drop
                    // FOPEN_KEEP_CACHE so open() revalidates the inode's page cache.
                    reply_flags &= !open_flags::VFS_FOPEN_KEEP_CACHE;
                } else if (reply_flags & open_flags::VFS_FOPEN_KEEP_CACHE) != 0
                    && !pages.may_keep_pages(ino, fh, self.core.handle_content_hash(fh))
                {
                    reply_flags &= !open_flags::VFS_FOPEN_KEEP_CACHE;
                }
                if (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) != 0 {
                    pages.direct_io_fhs.insert(fh);
                } else {
                    pages.page_cached_inodes.insert(ino);
                }
                // Reply under the lock: the open that drops stale pages must reach the kernel
                // before one that then finds the new hash and keeps them.
                reply.opened(FileHandle(fh), fopen_flags(reply_flags));
            }
            Err(err) => reply.error(Errno::from_i32(self.map_stale_cached_enoent(ino, err))),
        }
    }

    fn create(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let parent = parent.0;
        match self
            .core
            .create_file(req.pid(), req.uid(), parent, name, mode, umask, flags)
        {
            Ok((attr, fh, reply_flags)) => {
                self.track_writer(fh, attr.ino, true);
                {
                    let mut pages = self.pages();
                    if (reply_flags & open_flags::VFS_FOPEN_DIRECT_IO) != 0 {
                        pages.direct_io_fhs.insert(fh);
                    } else {
                        pages.page_cached_inodes.insert(attr.ino);
                    }
                }
                reply.created(
                    &Duration::ZERO,
                    &to_fuse_attr(attr),
                    Generation(0),
                    FileHandle(fh),
                    fopen_flags(reply_flags),
                );
            }
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn read(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let fh = fh.0;
        {
            // Recorded before the data is read: an eviction that runs in between then either sees
            // the inode here or waits in the kernel for this read's pages.
            let mut pages = self.pages();
            if !pages.direct_io_fhs.contains(&fh) {
                pages.note_read(ino, fh, self.core.handle_content_hash(fh));
            }
        }
        READ_BUF.with_borrow_mut(|buf| {
            match self
                .core
                .read_handle_into(fh, file_offset(offset), size, buf)
            {
                Ok(n) => reply.data(&buf[..n]),
                Err(err) => reply.error(Errno::from_i32(err)),
            }
        });
    }

    fn write(
        &self,
        req: &Request,
        _: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _: WriteFlags,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let fh = fh.0;
        match self
            .core
            .write_handle(req.pid(), fh, file_offset(offset), data)
        {
            Ok(written) => {
                self.pages().mark_writer_dirty(fh);
                reply.written(written);
            }
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn flush(&self, req: &Request, _: INodeNo, fh: FileHandle, _: LockOwner, reply: ReplyEmpty) {
        let _turn = self.fence.turns().begin(req.pid());
        let fh = fh.0;
        match self.flush_with_cache(req.pid(), req.uid(), fh) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn release(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let (ino, fh) = (ino.0, fh.0);
        let res = self.core.release_handle(req.pid(), req.uid(), fh);
        // Untracked only after the seal, so no reply in between caches the pre-seal size.
        let dirty_ino = {
            let mut pages = self.pages();
            pages.direct_io_fhs.remove(&fh);
            if let Some(dropping) = pages.outdated_pages.get_mut(&ino) {
                dropping.remove(&fh);
            }
            pages
                .untrack_writer(fh)
                .and_then(|(ino, was_dirty)| was_dirty.then_some(ino))
        };
        if let Some(ino) = dirty_ino {
            self.evict_self_page_cache(ino);
        }
        match res {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn fsync(&self, req: &Request, _: INodeNo, fh: FileHandle, datasync: bool, reply: ReplyEmpty) {
        let _turn = self.fence.turns().begin(req.pid());
        let fh = fh.0;
        let before = self.pages().writer_stamp(fh);
        match self.core.fsync_handle(req.pid(), req.uid(), fh, datasync) {
            Ok(()) => {
                self.after_seal(fh, before);
                reply.ok();
            }
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn opendir(&self, req: &Request, ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let probe = ino == epochfs_core::runtime::ROOT_INODE_ID && self.fence.meet(req.pid());
        match self.core.opendir_op(ino) {
            Ok(fh) => {
                // Our own probe is not somebody reading the directory.
                if !probe {
                    self.core
                        .record_directory_listing(ino, req.pid(), req.uid());
                }
                reply.opened(FileHandle(fh), FopenFlags::empty());
            }
            Err(err) => reply.error(Errno::from_i32(self.map_stale_cached_enoent(ino, err))),
        }
    }

    fn readdir(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let fh = fh.0;
        let res = self.core.readdir_op(
            ino,
            fh,
            file_offset(offset),
            |child_ino, next_off, kind, name| {
                reply.add(
                    INodeNo(child_ino),
                    next_off as u64,
                    to_fuse_kind(kind),
                    name,
                )
            },
        );
        match res {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn readdirplus(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let fh = fh.0;
        let before = self.sample_cache();
        let compute_tier = self.is_adaptive();
        let res = self.core.readdirplus_with_tier(
            ino,
            fh,
            file_offset(offset),
            req.pid(),
            compute_tier,
            |next_off, name, attr, tier| {
                let mut ttl = Duration::ZERO;
                if name != OsStr::new(".")
                    && name != OsStr::new("..")
                    && attr.nlink > 0
                    && let Some(ref c) = self.cache
                    && !self.pages().written_since(attr.ino, before.writer_changes)
                {
                    c.publish_with_tier(
                        self.core.view_id(),
                        attr.ino,
                        Some(ino),
                        tier,
                        before.epoch,
                        |d| ttl = d,
                    );
                }
                reply.add(
                    INodeNo(attr.ino),
                    next_off as u64,
                    name,
                    &ttl,
                    &to_fuse_attr(*attr),
                    Generation(0),
                )
            },
        );
        match res {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn releasedir(
        &self,
        req: &Request,
        _: INodeNo,
        fh: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let fh = fh.0;
        self.core.releasedir_op(fh);
        reply.ok();
    }

    fn fsyncdir(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        datasync: bool,
        reply: ReplyEmpty,
    ) {
        let _turn = self.fence.turns().begin(req.pid());
        let ino = ino.0;
        let fh = fh.0;
        match self.core.fsyncdir_op(ino, fh, datasync) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(Errno::from_i32(err)),
        }
    }

    fn statfs(&self, req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let _turn = self.fence.turns().begin(req.pid());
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
            Err(e) => reply.error(Errno::from_i32(e as libc::c_int)),
        }
    }

    fn access(&self, req: &Request, _ino: INodeNo, _mask: AccessFlags, reply: ReplyEmpty) {
        let _turn = self.fence.turns().begin(req.pid());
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
    fn legacy_worker_count_is_a_fallback_only() {
        assert_eq!(configured_threads(None, None), 4);
        assert_eq!(configured_threads(None, Some("1")), 1);
        assert_eq!(configured_threads(None, Some(" 8 ")), 8);
        assert_eq!(configured_threads(None, Some("100")), 32);
        assert_eq!(configured_threads(None, Some("bad")), 1);
        assert_eq!(configured_threads(Some("6"), Some("1")), 6);
        assert_eq!(configured_threads(Some("0"), Some("8")), 4);
    }

    #[test]
    fn all_opens_drop_changed_pages_until_one_of_them_reads() {
        let (old, new) = (ContentHash::of(b"old"), ContentHash::of(b"new"));
        let mut pages = PageCacheState::default();
        assert!(pages.may_keep_pages(7, 1, Some(old)));
        pages.note_read(7, 1, Some(old));
        assert!(pages.may_keep_pages(7, 2, Some(old)));

        assert!(!pages.may_keep_pages(7, 3, Some(new)));
        assert!(
            !pages.may_keep_pages(7, 4, Some(new)),
            "3 may not have dropped them yet"
        );
        pages.note_read(7, 4, Some(new));
        assert!(pages.may_keep_pages(7, 5, Some(new)));

        // A late read through an old handle brings old pages back.
        pages.note_read(7, 2, Some(old));
        assert!(!pages.may_keep_pages(7, 6, Some(new)));
        // It does not count as proof that they are gone either.
        pages.note_read(7, 5, Some(new));
        assert!(!pages.may_keep_pages(7, 8, Some(new)));
    }

    #[test]
    fn pending_evictions_block_reuse_even_if_the_hash_matches_again() {
        let hash = ContentHash::of(b"a");
        let mut pages = PageCacheState::default();
        pages.note_read(7, 1, Some(hash));
        // A -> B -> A can leave B in the kernel even though our last recorded hash was A.
        let first = pages.begin_eviction(7).unwrap();
        assert!(!pages.may_keep_pages(7, 2, Some(hash)));
        pages.note_read(7, 1, Some(hash));
        assert!(!pages.may_keep_pages(7, 3, Some(hash)));
        let second = pages.begin_eviction(7).unwrap();
        pages.finish_eviction(7, first);
        assert!(!pages.may_keep_pages(7, 4, Some(hash)));
        // An older handle cannot vouch for the second invalidation. If its notification
        // times out, only a read on a newly opened handle re-enables KEEP_CACHE.
        pages.note_read(7, 2, Some(hash));
        assert!(!pages.may_keep_pages(7, 5, Some(hash)));
        pages.note_read(7, 5, Some(hash));
        assert!(pages.may_keep_pages(7, 6, Some(hash)));
        pages.finish_eviction(7, second);
        assert!(!pages.may_keep_pages(7, 7, Some(ContentHash::of(b"b"))));

        // Bypassed files have no content hash to fall back on.
        pages.note_read(8, 8, None);
        let generation = pages.begin_eviction(8).unwrap();
        assert!(!pages.may_keep_pages(8, 9, None));
        pages.finish_eviction(8, generation);
        assert!(pages.may_keep_pages(8, 10, None));
    }

    #[test]
    fn writes_racing_a_seal_still_require_a_later_eviction() {
        let mut pages = PageCacheState::default();
        pages.track_writer(1, 7, true);
        let before = pages.writer_stamp(1);
        pages.mark_writer_dirty(1);
        assert_eq!(pages.clear_writer_dirty(1, before), Some(7));
        assert!(pages.writer_fhs[&1].dirty);
        let current = pages.writer_stamp(1);
        assert_eq!(pages.clear_writer_dirty(1, current), Some(7));
        assert!(!pages.writer_fhs[&1].dirty);
        let generation = pages.begin_eviction(7).unwrap();
        pages.finish_eviction(7, generation);
        // Another buffered write through the same fd repopulates the page cache.
        pages.mark_writer_dirty(1);
        assert!(pages.begin_eviction(7).is_some());
    }

    #[test]
    fn non_owner_flush_keeps_dirty_tracking_until_the_owner_seals() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower = dir.path().join("lower");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("shared.txt"), b"old").unwrap();
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let branch_id = BranchId::new("main");
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();
        let shared = SharedInterceptRuntime::new(
            lower.clone(),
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
        let cache = LinuxFuseCacheInvalidator::start(Duration::ZERO, TtlPolicy::Fixed).unwrap();
        let view =
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1").with_cache(Some(cache));
        let ino = view
            .core
            .lookup_op(ROOT_INODE_ID, OsStr::new("shared.txt"))
            .unwrap()
            .ino;
        view.pages()
            .note_read(ino, 0, Some(ContentHash::of(b"old")));
        let (fh, _) = view
            .core
            .open_existing(101, 1000, ino, libc::O_WRONLY)
            .unwrap();
        view.track_writer(fh, ino, false);
        view.pages().direct_io_fhs.insert(fh);
        view.core.write_handle(101, fh, 0, b"new").unwrap();
        view.pages().mark_writer_dirty(fh);

        view.flush_with_cache(999, 1000, fh).unwrap();
        assert_eq!(fs::read(lower.join("shared.txt")).unwrap(), b"old");
        assert!(view.pages().writer_fhs[&fh].dirty);
        assert!(view.pages().page_cached_inodes.contains(&ino));
        view.flush_with_cache(101, 1000, fh).unwrap();
        assert_eq!(fs::read(lower.join("shared.txt")).unwrap(), b"new");
        assert!(!view.pages().writer_fhs[&fh].dirty);
        assert!(!view.pages().page_cached_inodes.contains(&ino));
        view.core.release_handle(101, 1000, fh).unwrap();
        drop(view);
        shared.shutdown();
    }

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
            fs_view
                .core()
                .handles
                .with_handle_mut(fh, |h| {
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
                })
                .unwrap();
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

        let sess_a = spawn_view(
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s1"),
            &mnt_a,
            "dual-ws",
        )
        .unwrap();
        let sess_b = spawn_view(
            EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "agy-s2"),
            &mnt_b,
            "dual-ws",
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

        sess_b.umount_and_join().unwrap();
        fs::write(mnt_a.join("after_b_unmount.txt"), b"still-alive").unwrap();

        sess_a.umount_and_join().unwrap();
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
        let b_epoch_before_mkdir = fs_b.sample_cache();
        let (mkdir_ttl, dir_attr) = fs_a
            .mkdir_with_ttl(101, 1000, ROOT_INODE_ID, OsStr::new("new_dir"), 0o755, 0)
            .unwrap();
        assert_eq!(mkdir_ttl, ttl, "mkdir must publish configured attr_ttl");
        assert_ne!(
            fs_b.epoch(),
            b_epoch_before_mkdir.epoch,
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
        fs_a.pages().untrack_writer(w_fh);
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
            ".git/objects/ab/cdef",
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

        let (git_ttl, git) = fs_a
            .lookup_with_ttl(ROOT_INODE_ID, OsStr::new(".git"))
            .unwrap();
        assert_eq!(git_ttl, Duration::ZERO);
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
        let (_, objs) = fs_a
            .lookup_with_ttl(git.ino, OsStr::new("objects"))
            .unwrap();
        let (_, ab) = fs_a.lookup_with_ttl(objs.ino, OsStr::new("ab")).unwrap();
        assert_eq!(
            fs_a.lookup_with_ttl(ab.ino, OsStr::new("cdef")).unwrap().0,
            Duration::from_millis(3000)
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

        let sess_a = spawn_view(fs_a, &mnt_a, "estale-a").unwrap();
        let sess_b = spawn_view(fs_b, &mnt_b, "estale-b").unwrap();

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
}
