use std::collections::{BTreeSet, HashMap};
use std::ffi::{CString, OsStr};
use std::fs::{File, Metadata};
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, SystemTime};

use epoch_core::fault_point;
use epoch_core::traits::{BasicPathSensitiveFilter, ReadSetRecorder, SensitiveFilterEngine};
use epoch_core::types::{now_ms, MountGen, ReadSetEntry};
use epoch_core::wal_store::WalStore;
use fuser::{
    FileType, Filesystem, KernelConfig, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request, TimeOrNow, FUSE_ROOT_ID,
};

use crate::attribution::{ProcessAttributionCache, ResolvedAttribution, VfsAuditLogger};
use crate::handle::{
    hash_read_bytes, snapshot_verified_whole_file_hash, DirEntrySnapshot, DirHandleTable,
    OpenHandleEntry, OpenHandleSpec, OpenHandleTable, ReadObservation, ReadTelemetryCallback,
};
use crate::inode::{
    is_hidden_internal_name, is_hidden_rel_path, metadata_to_file_attr, path_to_cstring,
    rel_path_to_string, InodeTable, INTERNAL_EPOCH_DIR,
};

/// Asynchronous `(ino, offset, len)` cache-invalidation command dispatched to `epoch-fuse-inval`.
#[derive(Debug)]
pub struct InvalCommand {
    pub ino: u64,
    pub offset: i64,
    pub len: i64,
    pub wait_for_reply: Option<Arc<AtomicBool>>,
    pub armed_ack: Option<SyncSender<()>>,
    pub done_ack: Option<SyncSender<()>>,
}

struct ArmedInvalGuard {
    reply_sent: Arc<AtomicBool>,
    done_rx: std::sync::mpsc::Receiver<()>,
}

impl ArmedInvalGuard {
    fn complete_after_reply(self) {
        self.reply_sent.store(true, Ordering::Release);
        let _ = self.done_rx.recv_timeout(Duration::from_millis(2));
    }
}

/// Shared channel slot wired by `spawn_loopback_mount` and closed on `Filesystem::destroy`.
pub type InvalSenderSlot = Arc<Mutex<Option<Sender<InvalCommand>>>>;

#[derive(Debug, Clone)]
struct ResolvedRelPath {
    rel_path: String,
    rel_path_buf: PathBuf,
    ambiguous: bool,
    candidate_paths: Vec<String>,
}

fn format_ambiguous_rel_path(ino: u64, candidates: &[String]) -> String {
    format!("ambiguous:ino={ino}[{}]", candidates.join("|"))
}

/// Pure-Rust POSIX loopback FUSE filesystem for EpochFS (`zone_a`).
pub struct EpochFuseFs {
    inodes: Arc<InodeTable>,
    handles: Arc<OpenHandleTable>,
    dir_handles: Arc<DirHandleTable>,
    inode_io_locks: Mutex<HashMap<u64, Arc<RwLock<u64>>>>,
    attribution: Arc<ProcessAttributionCache>,
    audit_logger: Arc<VfsAuditLogger>,
    read_hook: Option<ReadTelemetryCallback>,
    readset_recorder: Option<Arc<dyn ReadSetRecorder>>,
    wal_store: Option<Arc<WalStore>>,
    force_unverified_reads: Option<Arc<AtomicBool>>,
    sensitive_filter: Arc<dyn SensitiveFilterEngine>,
    mount_gen: MountGen,
    attr_ttl: Duration,
    mountpoint: Option<PathBuf>,
    init_signal: Option<Arc<(Mutex<bool>, Condvar)>>,
    inval_tx_slot: InvalSenderSlot,
}

impl std::fmt::Debug for EpochFuseFs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EpochFuseFs")
            .field("backing_root", &self.inodes.backing_root())
            .field("mount_gen", &self.mount_gen)
            .field("attr_ttl", &self.attr_ttl)
            .field("audit_enabled", &self.audit_logger.is_enabled())
            .finish()
    }
}

impl EpochFuseFs {
    /// Creates a new loopback FUSE filesystem backed by `backing_root` using `<backing_root>/.epoch` for audit logs.
    pub fn new(backing_root: impl AsRef<Path>) -> std::io::Result<Self> {
        let inodes = Arc::new(InodeTable::new(backing_root)?);
        let default_store = inodes.backing_root().join(INTERNAL_EPOCH_DIR);
        Ok(Self::from_inodes_and_store(inodes, &default_store))
    }

    /// Creates a new loopback FUSE filesystem backed by `backing_root`, directing VFS audit logs
    /// to an explicit resolved `store_dir` (`--store <dir>` or `<backing_root>/.epoch`).
    pub fn new_with_store_dir(
        backing_root: impl AsRef<Path>,
        store_dir: impl AsRef<Path>,
    ) -> std::io::Result<Self> {
        let inodes = Arc::new(InodeTable::new(backing_root)?);
        Ok(Self::from_inodes_and_store(inodes, store_dir.as_ref()))
    }

    fn from_inodes_and_store(inodes: Arc<InodeTable>, store_dir: &Path) -> Self {
        let audit_logger = Arc::new(VfsAuditLogger::open_in_store_dir(store_dir));
        Self {
            inodes,
            handles: Arc::new(OpenHandleTable::new()),
            dir_handles: Arc::new(DirHandleTable::new()),
            inode_io_locks: Mutex::new(HashMap::new()),
            attribution: Arc::new(ProcessAttributionCache::new()),
            audit_logger,
            read_hook: None,
            readset_recorder: None,
            wal_store: None,
            force_unverified_reads: None,
            sensitive_filter: Arc::new(BasicPathSensitiveFilter),
            mount_gen: 1,
            attr_ttl: Duration::ZERO,
            mountpoint: None,
            init_signal: None,
            inval_tx_slot: Arc::new(Mutex::new(None)),
        }
    }

    /// Registers an optional telemetry callback invoked on `read()` with actual returned bytes (`H-01`).
    pub fn with_read_hook(mut self, hook: ReadTelemetryCallback) -> Self {
        self.read_hook = Some(hook);
        self
    }

    /// Registers an optional `epoch_core::traits::ReadSetRecorder` for `H-01` read tracking.
    pub fn with_readset_recorder(mut self, recorder: Arc<dyn ReadSetRecorder>) -> Self {
        self.readset_recorder = Some(recorder);
        self
    }

    /// Attaches a `WalStore` so verified `read()` versions resolve committed `EpochId`s
    /// (while keeping unsealed Dirty-Burst Window versions at `read_at_epoch = None` per `H-01`).
    pub fn with_wal_store(mut self, wal_store: Arc<WalStore>) -> Self {
        self.wal_store = Some(wal_store);
        self
    }

    /// Attaches a test/fault toggle forcing `read()` to take the `H-01` unverified fallback path
    /// (`hash_verified = false, blob_hash = None, read_at_epoch = None`).
    pub fn with_force_unverified_reads(mut self, flag: Arc<AtomicBool>) -> Self {
        self.force_unverified_reads = Some(flag);
        self
    }

    /// Overrides the attribute/entry kernel cache TTL (defaults to `Duration::ZERO` for `H-01` safety).
    pub fn with_attr_ttl(mut self, ttl: Duration) -> Self {
        self.attr_ttl = ttl;
        self
    }

    /// Sets the workspace mount generation counter.
    pub fn with_mount_gen(mut self, mount_gen: MountGen) -> Self {
        self.mount_gen = mount_gen;
        self
    }

    /// Attaches the canonicalized FUSE mountpoint path (used to disambiguate hard-link access
    /// paths via `/proc/<pid>/fd` when `nlink > 1`).
    pub fn with_mountpoint(mut self, mountpoint: PathBuf) -> Self {
        self.mountpoint = Some(mountpoint);
        self
    }

    /// Attaches a readiness signal fired when `Filesystem::init` completes.
    pub fn with_init_signal(mut self, signal: Arc<(Mutex<bool>, Condvar)>) -> Self {
        self.init_signal = Some(signal);
        self
    }

    /// Returns the shared channel slot used by `spawn_loopback_mount` to attach the dedicated
    /// asynchronous `epoch-fuse-inval` worker pool (`FUSE_NOTIFY_INVAL_INODE`) without blocking
    /// the single-threaded FUSE request loop.
    pub fn inval_tx_slot(&self) -> &InvalSenderSlot {
        &self.inval_tx_slot
    }

    /// Queues an `epoch-fuse-inval` worker onto kernel `fuse_reverse_inval_inode` just ahead of
    /// `reply.written` (without blocking `Session::run()` after `reply.written`), so kernel
    /// `up_write(&inode->i_rwsem)` at the end of `pwrite` hands the lock directly to `inval_inode`
    /// before userspace can issue a subsequent `pread`.
    fn queue_write_inval_headstart(&self, ino: u64, offset: i64, len: i64) {
        let Some(sender) = self
            .inval_tx_slot
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
        else {
            return;
        };
        let (armed_tx, armed_rx) = std::sync::mpsc::sync_channel(1);
        if sender
            .send(InvalCommand {
                ino,
                offset,
                len,
                wait_for_reply: None,
                armed_ack: Some(armed_tx),
                done_ack: None,
            })
            .is_ok()
        {
            let _ = armed_rx.recv_timeout(Duration::from_micros(500));
            std::thread::sleep(Duration::from_micros(50));
        }
    }

    /// Pre-arms a hot `epoch-fuse-inval` worker thread before sending a FUSE flush/fsync reply,
    /// then fires `inval_inode` strictly AFTER `reply.ok` completes so kernel `inode_lock` never
    /// inverts during `fsync`.
    fn arm_post_reply_inval(&self, ino: u64, offset: i64, len: i64) -> Option<ArmedInvalGuard> {
        let sender = self
            .inval_tx_slot
            .lock()
            .ok()
            .and_then(|guard| guard.clone())?;
        let reply_sent = Arc::new(AtomicBool::new(false));
        let (armed_tx, armed_rx) = std::sync::mpsc::sync_channel(1);
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        if sender
            .send(InvalCommand {
                ino,
                offset,
                len,
                wait_for_reply: Some(Arc::clone(&reply_sent)),
                armed_ack: Some(armed_tx),
                done_ack: Some(done_tx),
            })
            .is_ok()
        {
            let _ = armed_rx.recv_timeout(Duration::from_micros(500));
            Some(ArmedInvalGuard {
                reply_sent,
                done_rx,
            })
        } else {
            None
        }
    }

    pub fn inodes(&self) -> &Arc<InodeTable> {
        &self.inodes
    }

    pub fn handles(&self) -> &Arc<OpenHandleTable> {
        &self.handles
    }

    fn inode_io_lock(&self, ino: u64) -> Arc<RwLock<u64>> {
        let mut map = self
            .inode_io_locks
            .lock()
            .expect("inode_io_locks mutex poisoned");
        Arc::clone(map.entry(ino).or_insert_with(|| Arc::new(RwLock::new(0))))
    }

    fn resolve_attr(&self, req: &Request<'_>) -> ResolvedAttribution {
        self.attribution.resolve(req.pid(), req.uid(), req.gid())
    }

    /// Resolves attribution for an operation on an already-open `OpenHandleEntry`.
    ///
    /// When the Linux kernel issues asynchronous readahead or page-cache writeback with
    /// `req.pid() == 0`, falls back to the handle's `open()`-time `PrincipalContext` so
    /// `ReadSet` and VFS audit events are attributed to the handle owner rather than `kernel (pid=0)`.
    fn resolve_attr_for_handle(
        &self,
        req: &Request<'_>,
        entry: &OpenHandleEntry,
    ) -> ResolvedAttribution {
        if req.pid() == 0 {
            return ResolvedAttribution {
                principal: entry.context.principal.clone(),
                gid: entry.gid,
                starttime_ticks: 0,
                ancestry: vec![entry.context.principal.tool_exec.clone()],
            };
        }
        let mut resolved = self.resolve_attr(req);
        if resolved.principal.principal_id == "UNKNOWN_SESSION"
            && entry.context.principal.principal_id != "UNKNOWN_SESSION"
        {
            resolved.principal.principal_id = entry.context.principal.principal_id.clone();
            resolved.principal.session_id = entry.context.principal.session_id.clone();
        }
        resolved
    }

    fn resolve_effective_rel_path(
        &self,
        ino: u64,
        pid: u32,
        handle: Option<&OpenHandleEntry>,
        fallback_rel: &str,
        allow_proc_fd_probe: bool,
    ) -> ResolvedRelPath {
        let Some((aliases, dev_ino, _unlinked)) = self.inodes.get_aliases_and_dev_ino(ino) else {
            return ResolvedRelPath {
                rel_path: fallback_rel.to_owned(),
                rel_path_buf: PathBuf::from(fallback_rel),
                ambiguous: false,
                candidate_paths: Vec::new(),
            };
        };

        let nlink = handle
            .and_then(|h| h.file.metadata().ok())
            .or_else(|| {
                aliases
                    .first()
                    .and_then(|rel| std::fs::symlink_metadata(self.inodes.host_path(rel)).ok())
            })
            .map(|m| m.nlink())
            .unwrap_or(1);

        if aliases.len() <= 1 && nlink <= 1 {
            let single = aliases
                .first()
                .map(|p| rel_path_to_string(p))
                .unwrap_or_else(|| fallback_rel.to_owned());
            return ResolvedRelPath {
                rel_path_buf: PathBuf::from(&single),
                rel_path: single,
                ambiguous: false,
                candidate_paths: Vec::new(),
            };
        }

        let mut proc_matches = BTreeSet::new();
        if allow_proc_fd_probe && pid != 0 {
            if let Some(ref mnt_root) = self.mountpoint {
                if let Ok(fd_dir) = std::fs::read_dir(format!("/proc/{pid}/fd")) {
                    for fd_entry in fd_dir.flatten() {
                        let Ok(target) = std::fs::read_link(fd_entry.path()) else {
                            continue;
                        };
                        let Ok(sub_rel) = target.strip_prefix(mnt_root) else {
                            continue;
                        };
                        if sub_rel.as_os_str().is_empty() || is_hidden_rel_path(sub_rel) {
                            continue;
                        }
                        if let Ok(meta) = std::fs::symlink_metadata(self.inodes.host_path(sub_rel))
                        {
                            if (meta.dev(), meta.ino()) == dev_ino {
                                self.inodes.record_discovered_alias(ino, sub_rel, dev_ino);
                                proc_matches.insert(rel_path_to_string(sub_rel));
                            }
                        }
                    }
                }
            }
        }

        let refreshed_aliases = self
            .inodes
            .get_aliases_and_dev_ino(ino)
            .map(|(a, _, _)| a)
            .unwrap_or(aliases);
        let mut candidate_paths: Vec<String> = refreshed_aliases
            .iter()
            .map(|p| rel_path_to_string(p))
            .collect();
        if (nlink as usize) > candidate_paths.len() {
            candidate_paths.push(format!(
                "+{} unindexed hardlink(s)",
                (nlink as usize) - candidate_paths.len()
            ));
        }

        if proc_matches.len() == 1 {
            let exact = proc_matches.into_iter().next().unwrap();
            if let Some(h) = handle {
                if let Ok(mut guard) = h.confirmed_rel_path.lock() {
                    *guard = Some(exact.clone());
                }
            }
            return ResolvedRelPath {
                rel_path_buf: PathBuf::from(&exact),
                rel_path: exact,
                ambiguous: false,
                candidate_paths,
            };
        }

        if proc_matches.len() > 1 {
            if let Some(h) = handle {
                if let Ok(mut guard) = h.confirmed_rel_path.lock() {
                    *guard = None;
                }
            }
            let ambig = format_ambiguous_rel_path(ino, &candidate_paths);
            return ResolvedRelPath {
                rel_path_buf: PathBuf::from(&ambig),
                rel_path: ambig,
                ambiguous: true,
                candidate_paths,
            };
        }

        if let Some(h) = handle {
            if let Ok(guard) = h.confirmed_rel_path.lock() {
                if let Some(ref cached) = *guard {
                    return ResolvedRelPath {
                        rel_path_buf: PathBuf::from(cached),
                        rel_path: cached.clone(),
                        ambiguous: false,
                        candidate_paths,
                    };
                }
            }
        }

        let ambig = format_ambiguous_rel_path(ino, &candidate_paths);
        ResolvedRelPath {
            rel_path_buf: PathBuf::from(&ambig),
            rel_path: ambig,
            ambiguous: true,
            candidate_paths,
        }
    }

    fn collect_dir_entries(
        &self,
        dir_ino: u64,
        host_path: &Path,
    ) -> Result<Vec<DirEntrySnapshot>, libc::c_int> {
        let dir_rel = self
            .inodes
            .get_path_info(dir_ino)
            .map(|(p, _)| p)
            .ok_or(libc::ENOENT)?;

        let mut entries = vec![
            DirEntrySnapshot {
                ino: dir_ino,
                kind: FileType::Directory,
                name: std::ffi::OsString::from("."),
            },
            DirEntrySnapshot {
                ino: self.inodes.parent_ino(dir_ino),
                kind: FileType::Directory,
                name: std::ffi::OsString::from(".."),
            },
        ];

        let read_dir = std::fs::read_dir(host_path).map_err(|e| io_err_to_errno(&e))?;
        for item in read_dir {
            let entry = item.map_err(|e| io_err_to_errno(&e))?;
            let name = entry.file_name();
            if dir_ino == FUSE_ROOT_ID && name == OsStr::new(INTERNAL_EPOCH_DIR) {
                continue;
            }
            let child_rel = if dir_rel.as_os_str().is_empty() {
                PathBuf::from(&name)
            } else {
                dir_rel.join(&name)
            };

            let meta = match std::fs::symlink_metadata(entry.path()) {
                Ok(m) => m,
                Err(_) => continue,
            };
            let kind = file_type_from_meta(&meta);
            let child_ino = self.inodes.peek_ino_for_readdir(&child_rel, &meta);
            entries.push(DirEntrySnapshot {
                ino: child_ino,
                kind,
                name,
            });
        }

        Ok(entries)
    }

    fn stat_for_setattr(
        &self,
        ino: u64,
        open_entry: Option<&OpenHandleEntry>,
        host_path: Option<&Path>,
    ) -> Result<Metadata, libc::c_int> {
        if let Some(entry) = open_entry {
            return entry.file.metadata().map_err(|e| io_err_to_errno(&e));
        }
        if let Some(path) = host_path {
            return std::fs::symlink_metadata(path).map_err(|e| io_err_to_errno(&e));
        }
        if let Some(file) = self.handles.find_file_for_ino(ino) {
            return file.metadata().map_err(|e| io_err_to_errno(&e));
        }
        Err(libc::ENOENT)
    }
}

impl Filesystem for EpochFuseFs {
    fn init(&mut self, _req: &Request<'_>, _config: &mut KernelConfig) -> Result<(), libc::c_int> {
        if let Some(ref sig) = self.init_signal {
            let (lock, cvar) = &**sig;
            if let Ok(mut ready) = lock.lock() {
                *ready = true;
                cvar.notify_all();
            }
        }
        tracing::debug!(
            backing_root = %self.inodes.backing_root().display(),
            "FUSE filesystem initialized"
        );
        Ok(())
    }

    fn destroy(&mut self) {
        if let Ok(mut guard) = self.inval_tx_slot.lock() {
            guard.take();
        }
        tracing::debug!(
            backing_root = %self.inodes.backing_root().display(),
            "FUSE filesystem destroyed"
        );
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        if is_hidden_internal_name(parent, name) {
            reply.error(libc::ENOENT);
            return;
        }
        let child_rel = match self.inodes.child_rel_path(parent, name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(if errno == libc::EACCES {
                    libc::ENOENT
                } else {
                    errno
                });
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        match std::fs::symlink_metadata(&host_path) {
            Ok(meta) => {
                let ino = self.inodes.register_lookup(&child_rel, &meta);
                let attr = metadata_to_file_attr(ino, &meta);
                reply.entry(&self.attr_ttl, &attr, 0);
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        self.inodes.forget(ino, nlookup);
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        if let Some(fh_val) = fh {
            if let Some(entry) = self.handles.get(fh_val) {
                match entry.file.metadata() {
                    Ok(meta) => {
                        let attr = metadata_to_file_attr(ino, &meta);
                        reply.attr(&self.attr_ttl, &attr);
                    }
                    Err(err) => reply.error(io_err_to_errno(&err)),
                }
                return;
            }
        }

        let Some((rel, unlinked)) = self.inodes.get_path_info(ino) else {
            reply.error(libc::ENOENT);
            return;
        };

        if !unlinked {
            if is_hidden_rel_path(&rel) {
                reply.error(libc::ENOENT);
                return;
            }
            let host_path = self.inodes.host_path(&rel);
            match std::fs::symlink_metadata(&host_path) {
                Ok(meta) => {
                    let attr = metadata_to_file_attr(ino, &meta);
                    reply.attr(&self.attr_ttl, &attr);
                }
                Err(err) => reply.error(io_err_to_errno(&err)),
            }
        } else if let Some(file) = self.handles.find_file_for_ino(ino) {
            match file.metadata() {
                Ok(meta) => {
                    let attr = metadata_to_file_attr(ino, &meta);
                    reply.attr(&self.attr_ttl, &attr);
                }
                Err(err) => reply.error(io_err_to_errno(&err)),
            }
        } else {
            reply.error(libc::ENOENT);
        }
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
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
        let open_entry = fh.and_then(|id| self.handles.get(id));
        let host_path = self.inodes.host_path_for_ino(ino);

        let fallback_file = if open_entry.is_none() && host_path.is_none() {
            self.handles.find_file_for_ino(ino)
        } else {
            None
        };
        let active_entry_ref = open_entry.as_deref();
        let active_fd = active_entry_ref
            .map(|e| e.file.as_raw_fd())
            .or_else(|| fallback_file.as_ref().map(|f| f.as_raw_fd()));

        let c_path = match host_path.as_ref() {
            Some(p) => match path_to_cstring(p) {
                Ok(c) => Some(c),
                Err(errno) => {
                    reply.error(errno);
                    return;
                }
            },
            None => None,
        };

        if active_fd.is_none() && c_path.is_none() {
            reply.error(libc::ENOENT);
            return;
        }

        if let Some(new_mode) = mode {
            let masked = (new_mode & 0o7777) as libc::mode_t;
            let rc = if let Some(fd) = active_fd {
                unsafe { libc::fchmod(fd, masked) }
            } else if let Some(ref p) = c_path {
                unsafe { libc::chmod(p.as_ptr(), masked) }
            } else {
                -1
            };
            if rc != 0 {
                reply.error(last_errno());
                return;
            }
        }

        if uid.is_some() || gid.is_some() {
            let new_uid = uid.unwrap_or(u32::MAX) as libc::uid_t;
            let new_gid = gid.unwrap_or(u32::MAX) as libc::gid_t;
            let rc = if let Some(fd) = active_fd {
                unsafe { libc::fchown(fd, new_uid, new_gid) }
            } else if let Some(ref p) = c_path {
                unsafe { libc::lchown(p.as_ptr(), new_uid, new_gid) }
            } else {
                -1
            };
            if rc != 0 {
                reply.error(last_errno());
                return;
            }
        }

        if let Some(new_size) = size {
            let io_lock = self.inode_io_lock(ino);
            let mut wguard = io_lock.write().expect("inode_io_lock write poisoned");
            let res = if let Some(entry) = active_entry_ref {
                entry.dirty_since_open.store(true, Ordering::Release);
                entry
                    .file
                    .set_len(new_size)
                    .map_err(|e| io_err_to_errno(&e))
            } else if let Some(ref file) = fallback_file {
                file.set_len(new_size).map_err(|e| io_err_to_errno(&e))
            } else if let Some(ref p) = c_path {
                let off = match libc::off_t::try_from(new_size) {
                    Ok(o) => o,
                    Err(_) => {
                        reply.error(libc::EFBIG);
                        return;
                    }
                };
                let rc = unsafe { libc::truncate(p.as_ptr(), off) };
                if rc == 0 {
                    Ok(())
                } else {
                    Err(last_errno())
                }
            } else {
                Err(libc::ENOENT)
            };
            *wguard = wguard.wrapping_add(1);
            drop(wguard);
            if let Err(errno) = res {
                reply.error(errno);
                return;
            }
        }

        if atime.is_some() || mtime.is_some() {
            let times = [
                time_or_now_to_timespec(atime),
                time_or_now_to_timespec(mtime),
            ];
            let rc = if let Some(fd) = active_fd {
                unsafe { libc::futimens(fd, times.as_ptr()) }
            } else if let Some(ref p) = c_path {
                unsafe {
                    libc::utimensat(
                        libc::AT_FDCWD,
                        p.as_ptr(),
                        times.as_ptr(),
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                }
            } else {
                -1
            };
            if rc != 0 {
                reply.error(last_errno());
                return;
            }
        }

        let meta_res = if let Some(ref f) = fallback_file {
            f.metadata().map_err(|e| io_err_to_errno(&e))
        } else {
            self.stat_for_setattr(ino, active_entry_ref, host_path.as_deref())
        };
        match meta_res {
            Ok(meta) => {
                let attr = metadata_to_file_attr(ino, &meta);
                reply.attr(&self.attr_ttl, &attr);
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        let Some(host_path) = self.inodes.host_path_for_ino(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        match std::fs::read_link(&host_path) {
            Ok(target) => reply.data(target.as_os_str().as_bytes()),
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn mknod(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _rdev: u32,
        reply: ReplyEntry,
    ) {
        let child_rel = match self.inodes.child_rel_path(parent, name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        let c_path = match path_to_cstring(&host_path) {
            Ok(c) => c,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let eff_mode = ((mode & 0o7777) & !umask) as libc::mode_t;
        let ftype = mode & libc::S_IFMT;
        if ftype == 0 || ftype == libc::S_IFREG {
            let fd = unsafe {
                libc::open(
                    c_path.as_ptr(),
                    libc::O_CREAT | libc::O_EXCL | libc::O_WRONLY | libc::O_CLOEXEC,
                    eff_mode,
                )
            };
            if fd < 0 {
                reply.error(last_errno());
                return;
            }
            unsafe { libc::close(fd) };
        } else if ftype == libc::S_IFIFO {
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), eff_mode) };
            if rc != 0 {
                reply.error(last_errno());
                return;
            }
        } else {
            reply.error(libc::EPERM);
            return;
        }

        match std::fs::symlink_metadata(&host_path) {
            Ok(meta) => {
                let ino = self.inodes.register_lookup(&child_rel, &meta);
                let attr = metadata_to_file_attr(ino, &meta);
                reply.entry(&self.attr_ttl, &attr, 0);
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn mkdir(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        let child_rel = match self.inodes.child_rel_path(parent, name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        let c_path = match path_to_cstring(&host_path) {
            Ok(c) => c,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let eff_mode = ((mode & 0o7777) & !umask) as libc::mode_t;
        let rc = unsafe { libc::mkdir(c_path.as_ptr(), eff_mode) };
        if rc != 0 {
            reply.error(last_errno());
            return;
        }
        match std::fs::symlink_metadata(&host_path) {
            Ok(meta) => {
                let ino = self.inodes.register_lookup(&child_rel, &meta);
                let attr = metadata_to_file_attr(ino, &meta);
                reply.entry(&self.attr_ttl, &attr, 0);
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let child_rel = match self.inodes.child_rel_path(parent, name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        let ino_before = std::fs::symlink_metadata(&host_path)
            .ok()
            .map(|m| self.inodes.peek_ino_for_readdir(&child_rel, &m))
            .unwrap_or(0);

        match std::fs::remove_file(&host_path) {
            Ok(()) => {
                self.inodes.mark_unlinked(&child_rel);
                if self.audit_logger.is_enabled() {
                    let attr = self.resolve_attr(req);
                    self.audit_logger.log_event(
                        "unlink",
                        ino_before,
                        None,
                        &rel_path_to_string(&child_rel),
                        None,
                        &attr,
                        None,
                        None,
                    );
                }
                reply.ok();
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let child_rel = match self.inodes.child_rel_path(parent, name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        match std::fs::remove_dir(&host_path) {
            Ok(()) => {
                self.inodes.mark_unlinked(&child_rel);
                reply.ok();
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn symlink(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        let child_rel = match self.inodes.child_rel_path(parent, link_name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        if let Err(err) = std::os::unix::fs::symlink(target, &host_path) {
            reply.error(io_err_to_errno(&err));
            return;
        }
        match std::fs::symlink_metadata(&host_path) {
            Ok(meta) => {
                let ino = self.inodes.register_lookup(&child_rel, &meta);
                let attr = metadata_to_file_attr(ino, &meta);
                reply.entry(&self.attr_ttl, &attr, 0);
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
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
        match self
            .inodes
            .rename_with_host(parent, name, newparent, newname, flags)
        {
            Ok((src_rel, dst_rel)) => {
                if self.audit_logger.is_enabled() {
                    let attr = self.resolve_attr(req);
                    let dst_ino = std::fs::symlink_metadata(self.inodes.host_path(&dst_rel))
                        .ok()
                        .map(|m| self.inodes.peek_ino_for_readdir(&dst_rel, &m))
                        .unwrap_or(0);
                    self.audit_logger.log_event(
                        "rename",
                        dst_ino,
                        None,
                        &rel_path_to_string(&src_rel),
                        Some(&rel_path_to_string(&dst_rel)),
                        &attr,
                        None,
                        None,
                    );
                }
                reply.ok();
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn link(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        let dst_rel = match self.inodes.child_rel_path(newparent, newname) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let Some(src_host) = self.inodes.host_path_for_ino(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        let dst_host = self.inodes.host_path(&dst_rel);
        if let Err(err) = std::fs::hard_link(&src_host, &dst_host) {
            reply.error(io_err_to_errno(&err));
            return;
        }
        match std::fs::symlink_metadata(&dst_host) {
            Ok(meta) => {
                let linked_ino = self.inodes.register_link(ino, &dst_rel, &meta);
                let attr = metadata_to_file_attr(linked_ino, &meta);
                reply.entry(&self.attr_ttl, &attr, 0);
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let Some((rel_path, unlinked)) = self.inodes.get_path_info(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        if unlinked || is_hidden_rel_path(&rel_path) {
            reply.error(libc::ENOENT);
            return;
        }

        let host_path = self.inodes.host_path(&rel_path);
        let c_path = match path_to_cstring(&host_path) {
            Ok(c) => c,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };

        let accmode = flags & libc::O_ACCMODE;
        let is_writable = accmode == libc::O_WRONLY || accmode == libc::O_RDWR;

        // Never pass `libc::O_APPEND` to the host backing FD: on Linux, `pwrite64` (`write_at`)
        // ignores its offset argument whenever the underlying FD has `O_APPEND` set, which would
        // misdirect both `MAP_SHARED` dirty-page writebacks (`msync`) and `pwrite` calls after
        // `fcntl(F_SETFL)` clears `O_APPEND` on the FUSE handle. The Linux FUSE kernel driver
        // already resolves `O_APPEND` write offsets under `inode_lock`.
        let mut os_flags = accmode | libc::O_CLOEXEC;
        if is_writable && (flags & libc::O_TRUNC) != 0 {
            os_flags |= libc::O_TRUNC;
        }

        let initial_dirty = is_writable && (flags & libc::O_TRUNC) != 0;
        let fd = if initial_dirty {
            let io_lock = self.inode_io_lock(ino);
            let mut wguard = io_lock.write().expect("inode_io_lock write poisoned");
            let opened_fd = unsafe { libc::open(c_path.as_ptr(), os_flags) };
            if opened_fd >= 0 {
                *wguard = wguard.wrapping_add(1);
            }
            opened_fd
        } else {
            unsafe { libc::open(c_path.as_ptr(), os_flags) }
        };
        if fd < 0 {
            reply.error(last_errno());
            return;
        }
        let file = unsafe { File::from_raw_fd(fd) };

        // H-01 REDLINE: NEVER read or compute blob_hash inside open().
        let resolved = self.resolve_attr(req);
        let fallback_rel = rel_path_to_string(&rel_path);
        let is_sensitive = self
            .sensitive_filter
            .inspect(&rel_path, None)
            .is_sensitive();

        let ctx = self.handles.insert(
            file,
            OpenHandleSpec {
                ino,
                rel_path: fallback_rel.clone(),
                open_flags: flags,
                mount_gen: self.mount_gen,
                principal: resolved.principal.clone(),
                gid: resolved.gid,
                is_sensitive,
                initial_dirty,
            },
        );

        if let Some(ref recorder) = self.readset_recorder {
            let _ = recorder.register_open(&ctx);
        }
        if self.audit_logger.is_enabled() {
            let entry_ref = self.handles.get(ctx.fh);
            let rel_info = self.resolve_effective_rel_path(
                ino,
                req.pid(),
                entry_ref.as_deref(),
                &fallback_rel,
                false,
            );
            self.audit_logger.log_event_with_aliases(
                "open",
                ino,
                Some(ctx.fh),
                &rel_info.rel_path,
                None,
                rel_info.ambiguous,
                rel_info.candidate_paths,
                &resolved,
                None,
                None,
            );
        }

        // Enable `FOPEN_DIRECT_IO` on pure `O_RDONLY` and `O_WRONLY` handles (`MAP_PRIVATE` /
        // `PROT_EXEC` read-only mappings remain supported via `generic_file_readonly_mmap`, while
        // every `O_RDONLY` `read`/`pread` bypasses the shared kernel page cache and records its own
        // per-handle `H-01` audit & `ReadSet` entry). Keep `O_RDWR` on `open_out_flags = 0` so
        // `MAP_SHARED` (`PROT_READ` / `PROT_READ | PROT_WRITE`) mappings succeed (`docs/01` §2.3),
        // paired with post-reply `inval_inode` synchronization on `O_RDWR` writes/flushes/fsyncs.
        let open_out_flags = if accmode == libc::O_RDONLY || accmode == libc::O_WRONLY {
            fuser::consts::FOPEN_DIRECT_IO
        } else {
            0
        };
        reply.opened(ctx.fh, open_out_flags);
    }

    fn read(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let Some(entry) = self.handles.get(fh) else {
            reply.error(libc::EBADF);
            return;
        };

        let io_lock = self.inode_io_lock(ino);
        let rguard = io_lock.read().expect("inode_io_lock read poisoned");
        let write_gen_before = *rguard;

        let mut buf = vec![0u8; size as usize];
        let mut total = 0usize;
        let start_off = offset as u64;
        while total < buf.len() {
            match entry
                .file
                .read_at(&mut buf[total..], start_off + total as u64)
            {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => {
                    drop(rguard);
                    reply.error(io_err_to_errno(&err));
                    return;
                }
            }
        }
        let actual = &buf[..total];

        let need_version_snapshot = self.read_hook.is_some() || self.readset_recorder.is_some();
        let snapshot_version = if need_version_snapshot {
            let unverified_injected = self
                .force_unverified_reads
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
                || fault_point::check("fuse_read_unverified_race").is_err();

            if unverified_injected {
                None
            } else {
                snapshot_verified_whole_file_hash(&entry.file, start_off, buf.len(), actual)
                    .filter(|_| *rguard == write_gen_before)
            }
        } else {
            None
        };
        drop(rguard);

        let need_telemetry = need_version_snapshot || self.audit_logger.is_enabled();
        if need_telemetry {
            let rel_info = self.resolve_effective_rel_path(
                ino,
                req.pid(),
                Some(&entry),
                &entry.context.rel_path,
                true,
            );
            let resolved = self.resolve_attr_for_handle(req, &entry);

            if need_version_snapshot {
                let slice_hash = hash_read_bytes(actual);
                let hash_verified = snapshot_version.is_some();
                let read_at_epoch = match (&snapshot_version, &self.wal_store, rel_info.ambiguous) {
                    (Some(whole_hash), Some(wal), false) => wal
                        .resolve_committed_epoch_for_blob(&rel_info.rel_path, whole_hash)
                        .ok()
                        .flatten(),
                    _ => None,
                };
                let ts = now_ms();

                if let Some(ref hook) = self.read_hook {
                    hook(&ReadObservation {
                        fh,
                        ino,
                        rel_path: rel_info.rel_path_buf.clone(),
                        path_ambiguous: rel_info.ambiguous,
                        candidate_paths: rel_info.candidate_paths.clone(),
                        offset: start_off,
                        bytes: actual.to_vec(),
                        slice_hash,
                        file_blob_hash: snapshot_version.clone(),
                        hash_verified,
                        read_at_epoch,
                        principal: resolved.principal.clone(),
                        gid: resolved.gid,
                        observed_at_ms: ts,
                    });
                }
                if let Some(ref recorder) = self.readset_recorder {
                    let read_entry = ReadSetEntry {
                        entry_id: None,
                        session_id: resolved.principal.session_id.clone(),
                        principal_id: resolved.principal.principal_id.clone(),
                        pid: resolved.principal.pid,
                        rel_path: rel_info.rel_path.clone(),
                        read_at_epoch,
                        blob_hash: snapshot_version,
                        hash_verified,
                        byte_offset: start_off,
                        byte_len: total as u64,
                        recorded_at_ms: ts,
                    };
                    let _ = recorder.record_read(&read_entry);
                }
            }

            if self.audit_logger.is_enabled() {
                self.audit_logger.log_event_with_aliases(
                    "read",
                    ino,
                    Some(fh),
                    &rel_info.rel_path,
                    None,
                    rel_info.ambiguous,
                    rel_info.candidate_paths,
                    &resolved,
                    Some(start_off),
                    Some(total as u64),
                );
            }
        }

        reply.data(actual);
    }

    fn write(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let Some(entry) = self.handles.get(fh) else {
            reply.error(libc::EBADF);
            return;
        };

        let io_lock = self.inode_io_lock(ino);
        let mut wguard = io_lock.write().expect("inode_io_lock write poisoned");

        let start_off = offset as u64;
        let mut written = 0usize;
        while written < data.len() {
            let write_off = start_off + written as u64;
            match entry.file.write_at(&data[written..], write_off) {
                Ok(0) => {
                    *wguard = wguard.wrapping_add(1);
                    drop(wguard);
                    reply.error(libc::EIO);
                    return;
                }
                Ok(n) => written += n,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => {
                    *wguard = wguard.wrapping_add(1);
                    drop(wguard);
                    reply.error(io_err_to_errno(&err));
                    return;
                }
            }
        }

        entry.dirty_since_open.store(true, Ordering::Release);
        *wguard = wguard.wrapping_add(1);
        drop(wguard);

        if self.audit_logger.is_enabled() {
            let rel_info = self.resolve_effective_rel_path(
                ino,
                req.pid(),
                Some(&entry),
                &entry.context.rel_path,
                true,
            );
            let resolved = self.resolve_attr_for_handle(req, &entry);
            self.audit_logger.log_event_with_aliases(
                "write",
                ino,
                Some(fh),
                &rel_info.rel_path,
                None,
                rel_info.ambiguous,
                rel_info.candidate_paths,
                &resolved,
                Some(start_off),
                Some(written as u64),
            );
        }

        let is_rdwr = (entry.context.open_flags & libc::O_ACCMODE) == libc::O_RDWR;
        if is_rdwr && written > 0 {
            let inv_off = i64::try_from(start_off).unwrap_or(0);
            let inv_len = i64::try_from(written).unwrap_or(0);
            self.queue_write_inval_headstart(ino, inv_off, inv_len);
        }

        let written_u32 = u32::try_from(written).unwrap_or(u32::MAX);
        reply.written(written_u32);
    }

    fn flush(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        _lock_owner: u64,
        reply: ReplyEmpty,
    ) {
        if let Some(entry) = self.handles.get(fh) {
            let was_dirty = entry.dirty_since_open.swap(false, Ordering::AcqRel);
            let armed_inval =
                if was_dirty && (entry.context.open_flags & libc::O_ACCMODE) == libc::O_RDWR {
                    self.arm_post_reply_inval(ino, 0, 0)
                } else {
                    None
                };
            reply.ok();
            if let Some(guard) = armed_inval {
                guard.complete_after_reply();
            }
        } else {
            reply.error(libc::EBADF);
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.handles.remove(fh);
        if let Some(ref recorder) = self.readset_recorder {
            let _ = recorder.close_handle(fh);
        }
        reply.ok();
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        let Some(entry) = self.handles.get(fh) else {
            reply.error(libc::EBADF);
            return;
        };
        let res = if datasync {
            entry.file.sync_data()
        } else {
            entry.file.sync_all()
        };
        match res {
            Ok(()) => {
                let armed_inval = if (entry.context.open_flags & libc::O_ACCMODE) != libc::O_RDONLY
                {
                    self.arm_post_reply_inval(ino, 0, 0)
                } else {
                    None
                };
                reply.ok();
                if let Some(guard) = armed_inval {
                    guard.complete_after_reply();
                }
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        let Some(host_path) = self.inodes.host_path_for_ino(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        match std::fs::symlink_metadata(&host_path) {
            Ok(meta) if meta.is_dir() => {
                let fh = self.dir_handles.allocate();
                reply.opened(fh, 0);
            }
            Ok(_) => reply.error(libc::ENOTDIR),
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let Some(host_path) = self.inodes.host_path_for_ino(ino) else {
            reply.error(libc::ENOENT);
            return;
        };

        let entries = if let Some(handle_lock) = self.dir_handles.get(fh) {
            let mut guard = handle_lock.lock().expect("dir handle snapshot lock");
            if offset == 0 || guard.is_none() {
                match self.collect_dir_entries(ino, &host_path) {
                    Ok(fresh) => *guard = Some(fresh),
                    Err(errno) => {
                        reply.error(errno);
                        return;
                    }
                }
            }
            guard.clone().unwrap_or_default()
        } else {
            match self.collect_dir_entries(ino, &host_path) {
                Ok(fresh) => fresh,
                Err(errno) => {
                    reply.error(errno);
                    return;
                }
            }
        };

        for (idx, item) in entries.iter().enumerate().skip(offset as usize) {
            let next_offset = (idx + 1) as i64;
            if reply.add(item.ino, next_offset, item.kind, &item.name) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        reply: ReplyEmpty,
    ) {
        self.dir_handles.remove(fh);
        reply.ok();
    }

    fn fsyncdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        datasync: bool,
        reply: ReplyEmpty,
    ) {
        let Some(host_path) = self.inodes.host_path_for_ino(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        match File::open(&host_path) {
            Ok(dir_file) => {
                let res = if datasync {
                    dir_file.sync_data()
                } else {
                    dir_file.sync_all()
                };
                match res {
                    Ok(()) => reply.ok(),
                    Err(err) => reply.error(io_err_to_errno(&err)),
                }
            }
            Err(err) => reply.error(io_err_to_errno(&err)),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyStatfs) {
        let path = self
            .inodes
            .host_path_for_ino(ino)
            .unwrap_or_else(|| self.inodes.backing_root().to_path_buf());
        let c_path = match path_to_cstring(&path) {
            Ok(c) => c,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };

        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut st) };
        if rc != 0 {
            reply.error(last_errno());
            return;
        }
        reply.statfs(
            st.f_blocks,
            st.f_bfree,
            st.f_bavail,
            st.f_files,
            st.f_ffree,
            st.f_bsize as u32,
            st.f_namemax as u32,
            st.f_frsize as u32,
        );
    }

    fn access(&mut self, _req: &Request<'_>, ino: u64, mask: i32, reply: ReplyEmpty) {
        let Some(host_path) = self.inodes.host_path_for_ino(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        let c_path = match path_to_cstring(&host_path) {
            Ok(c) => c,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let rc = unsafe { libc::access(c_path.as_ptr(), mask) };
        if rc == 0 {
            reply.ok();
        } else {
            reply.error(last_errno());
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
        let child_rel = match self.inodes.child_rel_path(parent, name) {
            Ok(rel) => rel,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };
        let host_path = self.inodes.host_path(&child_rel);
        let c_path = match path_to_cstring(&host_path) {
            Ok(c) => c,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };

        let eff_mode = ((mode & 0o7777) & !umask) as libc::mode_t;
        let accmode = flags & libc::O_ACCMODE;
        let mut os_flags = accmode | libc::O_CREAT | libc::O_CLOEXEC;
        if (flags & libc::O_EXCL) != 0 {
            os_flags |= libc::O_EXCL;
        }
        if (flags & libc::O_TRUNC) != 0 {
            os_flags |= libc::O_TRUNC;
        }

        let fd = unsafe { libc::open(c_path.as_ptr(), os_flags, eff_mode) };
        if fd < 0 {
            reply.error(last_errno());
            return;
        }
        let file = unsafe { File::from_raw_fd(fd) };

        let meta = match file.metadata() {
            Ok(m) => m,
            Err(err) => {
                reply.error(io_err_to_errno(&err));
                return;
            }
        };

        let ino = self.inodes.register_lookup(&child_rel, &meta);
        let attr = metadata_to_file_attr(ino, &meta);

        // H-01 REDLINE: NEVER read or compute blob_hash inside create().
        let resolved = self.resolve_attr(req);
        let rel_str = rel_path_to_string(&child_rel);
        let is_sensitive = self
            .sensitive_filter
            .inspect(&child_rel, None)
            .is_sensitive();

        let ctx = self.handles.insert(
            file,
            OpenHandleSpec {
                ino,
                rel_path: rel_str.clone(),
                open_flags: flags,
                mount_gen: self.mount_gen,
                principal: resolved.principal.clone(),
                gid: resolved.gid,
                is_sensitive,
                initial_dirty: true,
            },
        );

        if let Some(ref recorder) = self.readset_recorder {
            let _ = recorder.register_open(&ctx);
        }
        if self.audit_logger.is_enabled() {
            self.audit_logger.log_event(
                "create",
                ino,
                Some(ctx.fh),
                &rel_str,
                None,
                &resolved,
                None,
                None,
            );
        }

        let open_out_flags = if accmode == libc::O_RDONLY || accmode == libc::O_WRONLY {
            fuser::consts::FOPEN_DIRECT_IO
        } else {
            0
        };
        reply.created(&self.attr_ttl, &attr, 0, ctx.fh, open_out_flags);
    }
}

fn file_type_from_meta(meta: &Metadata) -> FileType {
    let ft = meta.file_type();
    if ft.is_dir() {
        FileType::Directory
    } else if ft.is_symlink() {
        FileType::Symlink
    } else if ft.is_file() {
        FileType::RegularFile
    } else {
        match meta.mode() & libc::S_IFMT {
            libc::S_IFIFO => FileType::NamedPipe,
            libc::S_IFCHR => FileType::CharDevice,
            libc::S_IFBLK => FileType::BlockDevice,
            libc::S_IFSOCK => FileType::Socket,
            _ => FileType::RegularFile,
        }
    }
}

fn time_or_now_to_timespec(t: Option<TimeOrNow>) -> libc::timespec {
    match t {
        None => libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        Some(TimeOrNow::Now) => libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_NOW,
        },
        Some(TimeOrNow::SpecificTime(st)) => match st.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(d) => libc::timespec {
                tv_sec: d.as_secs() as libc::time_t,
                tv_nsec: d.subsec_nanos() as libc::c_long,
            },
            Err(e) => {
                let d = e.duration();
                let secs = d.as_secs() as libc::time_t;
                let nanos = d.subsec_nanos() as libc::c_long;
                if nanos == 0 {
                    libc::timespec {
                        tv_sec: -secs,
                        tv_nsec: 0,
                    }
                } else {
                    libc::timespec {
                        tv_sec: -secs - 1,
                        tv_nsec: 1_000_000_000 - nanos,
                    }
                }
            }
        },
    }
}

fn io_err_to_errno(err: &std::io::Error) -> libc::c_int {
    err.raw_os_error().unwrap_or(libc::EIO)
}

fn last_errno() -> libc::c_int {
    std::io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

// Keep `CString` import used when tests inspect helpers.
#[allow(dead_code)]
fn _assert_cstring_available(_: &CString) {}
