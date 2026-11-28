//! Day 2–3 (§7.1): Pure-Rust `fuser::Filesystem` synchronous VFS callback bridge.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{
    DirBuilderExt, FileExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt,
};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    FUSE_ROOT_ID, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate, ReplyData,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request, TimeOrNow,
};
use nix::fcntl::{RenameFlags, renameat2};
use nix::sys::stat::{UtimensatFlags, futimens, utimensat};
use nix::sys::statvfs::statvfs;
use nix::sys::time::TimeSpec;

const TTL: Duration = Duration::ZERO;

macro_rules! or_err {
    ($expr:expr, $reply:expr) => {
        match $expr {
            Ok(val) => val,
            Err(err) => return $reply.error(err),
        }
    };
}

macro_rules! or_io {
    ($expr:expr, $reply:expr) => {
        match $expr {
            Ok(val) => val,
            Err(err) => return $reply.error(io_errno(&err)),
        }
    };
}

/// Returns the standard Day 2 mount options for an EpochFS workspace view.
#[must_use]
pub fn mount_options(ws_id: &str) -> Vec<MountOption> {
    vec![
        MountOption::FSName(format!("epochfs:{ws_id}")),
        MountOption::Subtype("epochfs".to_string()),
        MountOption::DefaultPermissions,
        MountOption::RW,
    ]
}

#[derive(Debug)]
struct InodeTable {
    ino_to_rel: HashMap<u64, PathBuf>,
    rel_to_ino: HashMap<PathBuf, u64>,
    next_ino: u64,
}

impl InodeTable {
    fn new() -> Self {
        Self {
            ino_to_rel: HashMap::from([(FUSE_ROOT_ID, PathBuf::new())]),
            rel_to_ino: HashMap::from([(PathBuf::new(), FUSE_ROOT_ID)]),
            next_ino: FUSE_ROOT_ID + 1,
        }
    }

    fn get_rel(&self, ino: u64) -> Option<&PathBuf> {
        self.ino_to_rel.get(&ino)
    }

    fn get_or_alloc(&mut self, rel: PathBuf) -> u64 {
        if let Some(&ino) = self.rel_to_ino.get(&rel) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.ino_to_rel.insert(ino, rel.clone());
        self.rel_to_ino.insert(rel, ino);
        ino
    }

    fn peek_or_alloc_ephemeral(&mut self, rel: &Path) -> u64 {
        if let Some(&ino) = self.rel_to_ino.get(rel) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        ino
    }

    fn remove_path(&mut self, rel: &Path) {
        if let Some(ino) = self.rel_to_ino.remove(rel) {
            self.ino_to_rel.remove(&ino);
        }
    }

    fn remove_ino(&mut self, ino: u64) {
        if ino == FUSE_ROOT_ID {
            return;
        }
        if let Some(path) = self.ino_to_rel.remove(&ino)
            && self.rel_to_ino.get(&path) == Some(&ino)
        {
            self.rel_to_ino.remove(&path);
        }
    }

    fn collect_prefix(&self, prefix: &Path) -> Vec<(u64, PathBuf)> {
        self.ino_to_rel
            .iter()
            .filter(|(_, p)| p.starts_with(prefix))
            .map(|(&ino, p)| (ino, p.clone()))
            .collect()
    }

    fn remap_entries(&mut self, entries: Vec<(u64, PathBuf)>, from: &Path, to: &Path) {
        for (ino, p) in entries {
            let updated = match p.strip_prefix(from) {
                Ok(suffix) if !suffix.as_os_str().is_empty() => to.join(suffix),
                _ => to.to_path_buf(),
            };
            self.ino_to_rel.insert(ino, updated.clone());
            self.rel_to_ino.insert(updated, ino);
        }
    }

    fn rename(&mut self, old_rel: &Path, new_rel: &Path, exchange: bool) {
        if old_rel == new_rel {
            return;
        }
        let old_entries = self.collect_prefix(old_rel);
        if !exchange {
            for (ino, p) in self.collect_prefix(new_rel) {
                self.ino_to_rel.remove(&ino);
                if self.rel_to_ino.get(&p) == Some(&ino) {
                    self.rel_to_ino.remove(&p);
                }
            }
            for (_, p) in &old_entries {
                self.rel_to_ino.remove(p);
            }
            self.remap_entries(old_entries, old_rel, new_rel);
            return;
        }
        let new_entries = self.collect_prefix(new_rel);
        for (_, p) in old_entries.iter().chain(new_entries.iter()) {
            self.rel_to_ino.remove(p);
        }
        self.remap_entries(old_entries, old_rel, new_rel);
        self.remap_entries(new_entries, new_rel, old_rel);
    }
}

#[derive(Debug)]
struct OpenHandle {
    ino: u64,
    file: File,
}

#[derive(Debug)]
struct DirEntryInfo {
    ino: u64,
    kind: FileType,
    name: OsString,
}

enum SetattrTarget<'a> {
    Handle(&'a File),
    Path(PathBuf),
}

/// Pure pass-through FUSE filesystem backed by `lower_dir` (Day 3 adds interception).
#[derive(Debug)]
pub struct EpochFuseFs {
    lower_dir: PathBuf,
    inodes: InodeTable,
    nlookup: HashMap<u64, u64>,
    handles: HashMap<u64, OpenHandle>,
    dir_handles: HashMap<u64, Vec<DirEntryInfo>>,
    next_fh: u64,
}

impl EpochFuseFs {
    /// Creates a new pass-through `EpochFuseFs` backed by `lower_dir`.
    #[must_use]
    pub fn new(lower_dir: PathBuf) -> Self {
        Self {
            lower_dir,
            inodes: InodeTable::new(),
            nlookup: HashMap::new(),
            handles: HashMap::new(),
            dir_handles: HashMap::new(),
            next_fh: 1,
        }
    }

    fn alloc_fh(&mut self) -> u64 {
        let fh = self.next_fh;
        self.next_fh += 1;
        fh
    }

    fn bump_nlookup(&mut self, ino: u64) {
        *self.nlookup.entry(ino).or_insert(0) += 1;
    }

    fn has_open_handle(&self, ino: u64) -> bool {
        self.handles.values().any(|h| h.ino == ino)
    }

    fn find_open_handle(&self, ino: u64) -> Option<&OpenHandle> {
        self.handles.values().find(|h| h.ino == ino)
    }

    fn maybe_evict_inode(&mut self, ino: u64) {
        if ino != FUSE_ROOT_ID
            && self.nlookup.get(&ino).copied().unwrap_or(0) == 0
            && !self.has_open_handle(ino)
        {
            self.inodes.remove_ino(ino);
        }
    }

    fn resolve_abs(&self, ino: u64) -> Result<(PathBuf, PathBuf), libc::c_int> {
        let rel = self.inodes.get_rel(ino).ok_or(libc::ENOENT)?.clone();
        Ok((rel.clone(), self.lower_dir.join(&rel)))
    }

    fn resolve_child(&self, parent: u64, name: &OsStr) -> Result<(PathBuf, PathBuf), libc::c_int> {
        let b = name.as_bytes();
        if b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0) {
            return Err(libc::EINVAL);
        }
        let rel = self.inodes.get_rel(parent).ok_or(libc::ENOENT)?.join(name);
        Ok((rel.clone(), self.lower_dir.join(&rel)))
    }

    fn reply_entry_meta(&mut self, rel: PathBuf, meta: &fs::Metadata, reply: ReplyEntry) {
        let ino = self.inodes.get_or_alloc(rel);
        self.bump_nlookup(ino);
        reply.entry(&TTL, &metadata_to_attr(ino, meta), 0);
    }

    fn reply_entry_path(&mut self, rel: PathBuf, abs: &Path, reply: ReplyEntry) {
        let meta = or_io!(fs::symlink_metadata(abs), reply);
        self.reply_entry_meta(rel, &meta, reply);
    }

    fn stat_ino_or_fh(&self, ino: u64, fh: Option<u64>) -> Result<FileAttr, libc::c_int> {
        let meta = if let Some(id) = fh {
            let handle = self.handles.get(&id).ok_or(libc::EBADF)?;
            handle.file.metadata().map_err(|e| io_errno(&e))?
        } else {
            match self.resolve_abs(ino) {
                Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                    Ok(meta) => meta,
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                        let handle = self.find_open_handle(ino).ok_or(libc::ENOENT)?;
                        handle.file.metadata().map_err(|err| io_errno(&err))?
                    }
                    Err(e) => return Err(io_errno(&e)),
                },
                Err(libc::ENOENT) => {
                    let handle = self.find_open_handle(ino).ok_or(libc::ENOENT)?;
                    handle.file.metadata().map_err(|err| io_errno(&err))?
                }
                Err(err) => return Err(err),
            }
        };
        Ok(metadata_to_attr(ino, &meta))
    }

    fn resolve_setattr_target(
        &self,
        ino: u64,
        fh: Option<u64>,
    ) -> Result<SetattrTarget<'_>, libc::c_int> {
        if let Some(id) = fh {
            let handle = self.handles.get(&id).ok_or(libc::EBADF)?;
            return Ok(SetattrTarget::Handle(&handle.file));
        }
        match self.resolve_abs(ino) {
            Ok((_, abs)) => match fs::symlink_metadata(&abs) {
                Ok(_) => Ok(SetattrTarget::Path(abs)),
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => self
                    .find_open_handle(ino)
                    .map(|h| SetattrTarget::Handle(&h.file))
                    .ok_or(libc::ENOENT),
                Err(e) => Err(io_errno(&e)),
            },
            Err(libc::ENOENT) => self
                .find_open_handle(ino)
                .map(|h| SetattrTarget::Handle(&h.file))
                .ok_or(libc::ENOENT),
            Err(err) => Err(err),
        }
    }

    fn remove_entry(&mut self, parent: u64, name: &OsStr, is_dir: bool, reply: ReplyEmpty) {
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        let res = if is_dir {
            fs::remove_dir(&abs)
        } else {
            fs::remove_file(&abs)
        };
        or_io!(res, reply);
        self.inodes.remove_path(&rel);
        reply.ok();
    }

    fn read_dir_entries(&mut self, ino: u64) -> Result<Vec<DirEntryInfo>, libc::c_int> {
        let (rel, abs) = self.resolve_abs(ino)?;
        let parent_ino = rel
            .parent()
            .and_then(|p| self.inodes.rel_to_ino.get(p).copied())
            .unwrap_or(FUSE_ROOT_ID);
        let mut entries = vec![
            DirEntryInfo {
                ino,
                kind: FileType::Directory,
                name: OsString::from("."),
            },
            DirEntryInfo {
                ino: parent_ino,
                kind: FileType::Directory,
                name: OsString::from(".."),
            },
        ];
        for item in fs::read_dir(&abs).map_err(|e| io_errno(&e))? {
            let entry = item.map_err(|e| io_errno(&e))?;
            let name = entry.file_name();
            let ft = entry.file_type().map_err(|e| io_errno(&e))?;
            let child_ino = self.inodes.peek_or_alloc_ephemeral(&rel.join(&name));
            entries.push(DirEntryInfo {
                ino: child_ino,
                kind: map_file_type(ft),
                name,
            });
        }
        Ok(entries)
    }
}

fn io_errno(err: &io::Error) -> libc::c_int {
    if let Some(raw) = err.raw_os_error() {
        return raw;
    }
    match err.kind() {
        io::ErrorKind::InvalidInput => libc::EINVAL,
        io::ErrorKind::AlreadyExists => libc::EEXIST,
        io::ErrorKind::NotFound => libc::ENOENT,
        io::ErrorKind::PermissionDenied => libc::EACCES,
        _ => libc::EIO,
    }
}

fn map_file_type(ft: fs::FileType) -> FileType {
    if ft.is_dir() {
        return FileType::Directory;
    }
    if ft.is_file() {
        return FileType::RegularFile;
    }
    if ft.is_symlink() {
        return FileType::Symlink;
    }
    if ft.is_block_device() {
        return FileType::BlockDevice;
    }
    if ft.is_char_device() {
        return FileType::CharDevice;
    }
    if ft.is_fifo() {
        return FileType::NamedPipe;
    }
    if ft.is_socket() {
        return FileType::Socket;
    }
    FileType::RegularFile
}

fn system_time(secs: i64, nsecs: i64) -> SystemTime {
    let nsec = nsecs.clamp(0, 999_999_999) as u32;
    if secs >= 0 {
        UNIX_EPOCH + Duration::new(secs as u64, nsec)
    } else {
        UNIX_EPOCH - Duration::new(secs.unsigned_abs(), 0) + Duration::new(0, nsec)
    }
}

fn metadata_to_attr(ino: u64, meta: &fs::Metadata) -> FileAttr {
    FileAttr {
        ino,
        size: meta.len(),
        blocks: meta.blocks(),
        atime: system_time(meta.atime(), meta.atime_nsec()),
        mtime: system_time(meta.mtime(), meta.mtime_nsec()),
        ctime: system_time(meta.ctime(), meta.ctime_nsec()),
        crtime: UNIX_EPOCH,
        kind: map_file_type(meta.file_type()),
        perm: (meta.mode() & 0o7777) as u16,
        nlink: u32::try_from(meta.nlink()).unwrap_or(u32::MAX),
        uid: meta.uid(),
        gid: meta.gid(),
        rdev: u32::try_from(meta.rdev()).unwrap_or(u32::MAX),
        blksize: u32::try_from(meta.blksize()).unwrap_or(u32::MAX),
        flags: 0,
    }
}

fn to_timespec(ts: Option<TimeOrNow>) -> TimeSpec {
    match ts {
        None => TimeSpec::UTIME_OMIT,
        Some(TimeOrNow::Now) => TimeSpec::UTIME_NOW,
        Some(TimeOrNow::SpecificTime(st)) => match st.duration_since(UNIX_EPOCH) {
            Ok(d) => TimeSpec::new(
                d.as_secs() as libc::time_t,
                d.subsec_nanos() as libc::c_long,
            ),
            Err(e) => {
                let d = e.duration();
                let (s, ns) = (
                    d.as_secs() as libc::time_t,
                    d.subsec_nanos() as libc::c_long,
                );
                if ns == 0 {
                    TimeSpec::new(-s, 0)
                } else {
                    TimeSpec::new(-s - 1, 1_000_000_000 - ns)
                }
            }
        },
    }
}

fn open_with_raw_flags(path: &Path, flags: i32, mode: Option<u32>, extra: i32) -> io::Result<File> {
    let acc = flags & libc::O_ACCMODE;
    let raw_extra = extra
        | (flags
            & (libc::O_APPEND | libc::O_TRUNC | libc::O_SYNC | libc::O_DSYNC | libc::O_NOATIME));
    let mut opts = OpenOptions::new();
    opts.read(acc == libc::O_RDONLY || acc == libc::O_RDWR)
        .write(acc == libc::O_WRONLY || acc == libc::O_RDWR)
        .custom_flags(libc::O_CLOEXEC | raw_extra);
    if let Some(m) = mode {
        opts.mode(m);
    }
    opts.open(path)
}

impl Filesystem for EpochFuseFs {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        self.reply_entry_path(rel, &abs, reply);
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        if let Some(count) = self.nlookup.get_mut(&ino) {
            *count = count.saturating_sub(nlookup);
            if *count == 0 {
                self.nlookup.remove(&ino);
            }
        }
        self.maybe_evict_inode(ino);
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        let attr = or_err!(self.stat_ino_or_fh(ino, fh), reply);
        reply.attr(&TTL, &attr);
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
        let target = or_err!(self.resolve_setattr_target(ino, fh), reply);
        if uid.is_some() || gid.is_some() {
            let cur = match &target {
                SetattrTarget::Handle(file) => or_io!(file.metadata(), reply),
                SetattrTarget::Path(abs) => or_io!(fs::symlink_metadata(abs), reply),
            };
            if uid.is_some_and(|u| u != cur.uid()) || gid.is_some_and(|g| g != cur.gid()) {
                return reply.error(libc::EPERM);
            }
        }
        if let Some(m) = mode {
            let perms = fs::Permissions::from_mode(m & 0o7777);
            match &target {
                SetattrTarget::Handle(file) => or_io!(file.set_permissions(perms), reply),
                SetattrTarget::Path(abs) => or_io!(fs::set_permissions(abs, perms), reply),
            }
        }
        if let Some(new_size) = size {
            let res = match &target {
                SetattrTarget::Handle(file) => file.set_len(new_size),
                SetattrTarget::Path(abs) => OpenOptions::new()
                    .write(true)
                    .open(abs)
                    .and_then(|f| f.set_len(new_size)),
            };
            or_io!(res, reply);
        }
        if atime.is_some() || mtime.is_some() {
            let res = match &target {
                SetattrTarget::Handle(file) => {
                    futimens(file.as_raw_fd(), &to_timespec(atime), &to_timespec(mtime))
                }
                SetattrTarget::Path(abs) => utimensat(
                    None,
                    abs,
                    &to_timespec(atime),
                    &to_timespec(mtime),
                    UtimensatFlags::NoFollowSymlink,
                ),
            };
            if let Err(e) = res {
                return reply.error(e as libc::c_int);
            }
        }
        let meta = match &target {
            SetattrTarget::Handle(file) => or_io!(file.metadata(), reply),
            SetattrTarget::Path(abs) => or_io!(fs::symlink_metadata(abs), reply),
        };
        reply.attr(&TTL, &metadata_to_attr(ino, &meta));
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        let (_, abs) = or_err!(self.resolve_abs(ino), reply);
        let target = or_io!(fs::read_link(&abs), reply);
        reply.data(target.as_os_str().as_bytes());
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
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        let eff_mode = (mode & !umask) & 0o7777;
        or_io!(DirBuilder::new().mode(eff_mode).create(&abs), reply);
        let mut meta = or_io!(fs::symlink_metadata(&abs), reply);
        let actual = meta.mode() & 0o7777;
        let desired = eff_mode | (actual & libc::S_ISGID);
        if actual != desired {
            or_io!(
                fs::set_permissions(&abs, fs::Permissions::from_mode(desired)),
                reply
            );
            meta = or_io!(fs::symlink_metadata(&abs), reply);
        }
        self.reply_entry_meta(rel, &meta, reply);
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.remove_entry(parent, name, false, reply);
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.remove_entry(parent, name, true, reply);
    }

    fn symlink(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        let (rel, abs) = or_err!(self.resolve_child(parent, link_name), reply);
        or_io!(std::os::unix::fs::symlink(target, &abs), reply);
        self.reply_entry_path(rel, &abs, reply);
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        let (old_rel, old_abs) = or_err!(self.resolve_child(parent, name), reply);
        let (new_rel, new_abs) = or_err!(self.resolve_child(newparent, newname), reply);
        let exchange = if flags == 0 {
            or_io!(fs::rename(&old_abs, &new_abs), reply);
            false
        } else {
            let Some(rf) = RenameFlags::from_bits(flags) else {
                return reply.error(libc::EINVAL);
            };
            if let Err(e) = renameat2(None, &old_abs, None, &new_abs, rf) {
                return reply.error(e as libc::c_int);
            }
            rf.contains(RenameFlags::RENAME_EXCHANGE)
        };
        self.inodes.rename(&old_rel, &new_rel, exchange);
        reply.ok();
    }

    fn link(&mut self, _: &Request<'_>, _: u64, _: u64, _: &OsStr, reply: ReplyEntry) {
        reply.error(libc::ENOSYS);
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let (_, abs) = or_err!(self.resolve_abs(ino), reply);
        let file = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
        let fh = self.alloc_fh();
        self.handles.insert(fh, OpenHandle { ino, file });
        reply.opened(fh, 0);
    }

    fn create(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        let (rel, abs) = or_err!(self.resolve_child(parent, name), reply);
        let eff_mode = (mode & !umask) & 0o7777;
        let create_flags = flags & !libc::O_TRUNC;
        let (file, meta) = match open_with_raw_flags(
            &abs,
            create_flags,
            Some(eff_mode),
            libc::O_CREAT | libc::O_EXCL,
        ) {
            Ok(f) => {
                let mut meta = or_io!(f.metadata(), reply);
                if (meta.mode() & 0o7777) != eff_mode {
                    or_io!(
                        f.set_permissions(fs::Permissions::from_mode(eff_mode)),
                        reply
                    );
                    meta = or_io!(f.metadata(), reply);
                }
                (f, meta)
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && (flags & libc::O_EXCL) == 0 => {
                let f = or_io!(open_with_raw_flags(&abs, flags, None, 0), reply);
                let meta = or_io!(f.metadata(), reply);
                (f, meta)
            }
            Err(e) => return reply.error(io_errno(&e)),
        };
        let ino = self.inodes.get_or_alloc(rel);
        self.bump_nlookup(ino);
        let fh = self.alloc_fh();
        self.handles.insert(fh, OpenHandle { ino, file });
        reply.created(&TTL, &metadata_to_attr(ino, &meta), 0, fh, 0);
    }

    fn read(
        &mut self,
        _: &Request<'_>,
        _: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        let Some(handle) = self.handles.get(&fh) else {
            return reply.error(libc::EBADF);
        };
        let mut buf = vec![0u8; size as usize];
        let mut total = 0usize;
        while total < buf.len() {
            match handle
                .file
                .read_at(&mut buf[total..], offset as u64 + total as u64)
            {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return reply.error(io_errno(&e)),
            }
        }
        reply.data(&buf[..total]);
    }

    fn write(
        &mut self,
        _: &Request<'_>,
        _: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyWrite,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        let Some(handle) = self.handles.get(&fh) else {
            return reply.error(libc::EBADF);
        };
        let mut written = 0usize;
        while written < data.len() {
            match handle
                .file
                .write_at(&data[written..], offset as u64 + written as u64)
            {
                Ok(0) => return reply.error(libc::EIO),
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return reply.error(io_errno(&e)),
            }
        }
        reply.written(written as u32);
    }

    fn flush(&mut self, _: &Request<'_>, _: u64, fh: u64, _: u64, reply: ReplyEmpty) {
        if self.handles.contains_key(&fh) {
            reply.ok()
        } else {
            reply.error(libc::EBADF)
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
        if let Some(handle) = self.handles.remove(&fh) {
            self.maybe_evict_inode(handle.ino);
        }
        reply.ok();
    }

    fn fsync(&mut self, _: &Request<'_>, _: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        let Some(handle) = self.handles.get(&fh) else {
            return reply.error(libc::EBADF);
        };
        or_io!(
            if datasync {
                handle.file.sync_data()
            } else {
                handle.file.sync_all()
            },
            reply
        );
        reply.ok();
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        let entries = or_err!(self.read_dir_entries(ino), reply);
        let fh = self.alloc_fh();
        self.dir_handles.insert(fh, entries);
        reply.opened(fh, 0);
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: fuser::ReplyDirectory,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        let fallback;
        let entries = if let Some(cached) = self.dir_handles.get(&fh) {
            cached
        } else {
            fallback = or_err!(self.read_dir_entries(ino), reply);
            &fallback
        };
        for (idx, entry) in entries.iter().enumerate().skip(offset as usize) {
            if reply.add(entry.ino, (idx + 1) as i64, entry.kind, &entry.name) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(&mut self, _: &Request<'_>, _: u64, fh: u64, _: i32, reply: ReplyEmpty) {
        self.dir_handles.remove(&fh);
        reply.ok();
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match statvfs(&self.lower_dir) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_errno_maps_expected_kinds() {
        assert_eq!(
            io_errno(&io::Error::from_raw_os_error(libc::ENOTEMPTY)),
            libc::ENOTEMPTY
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::InvalidInput, "bad")),
            libc::EINVAL
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::AlreadyExists, "dup")),
            libc::EEXIST
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::NotFound, "miss")),
            libc::ENOENT
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::PermissionDenied, "perm")),
            libc::EACCES
        );
        assert_eq!(io_errno(&io::Error::other("other")), libc::EIO);
    }

    #[test]
    fn readdir_does_not_insert_inodes_and_evict_respects_handles() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.txt"), b"a").unwrap();
        fs::write(dir.path().join("b.txt"), b"b").unwrap();

        let mut fs_impl = EpochFuseFs::new(dir.path().to_path_buf());
        let entries = fs_impl.read_dir_entries(FUSE_ROOT_ID).unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(fs_impl.inodes.ino_to_rel.len(), 1);
        assert_eq!(fs_impl.inodes.rel_to_ino.len(), 1);

        let ino_a = fs_impl.inodes.get_or_alloc(PathBuf::from("a.txt"));
        fs_impl.bump_nlookup(ino_a);
        let fh_a = fs_impl.alloc_fh();
        let file_a =
            open_with_raw_flags(&dir.path().join("a.txt"), libc::O_RDONLY, None, 0).unwrap();
        fs_impl.handles.insert(
            fh_a,
            OpenHandle {
                ino: ino_a,
                file: file_a,
            },
        );

        // Decrement nlookup to 0 while open handle remains -> must stay until handle released.
        fs_impl.nlookup.remove(&ino_a);
        fs_impl.maybe_evict_inode(ino_a);
        assert!(fs_impl.inodes.ino_to_rel.contains_key(&ino_a));

        fs_impl.handles.remove(&fh_a);
        fs_impl.maybe_evict_inode(ino_a);
        assert!(!fs_impl.inodes.ino_to_rel.contains_key(&ino_a));
        assert!(!fs_impl.inodes.rel_to_ino.contains_key(Path::new("a.txt")));
    }

    #[test]
    fn getattr_falls_back_to_open_handle_when_unlinked() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("gone.txt");
        fs::write(&path, b"payload").unwrap();

        let mut fs_impl = EpochFuseFs::new(dir.path().to_path_buf());
        let ino = fs_impl.inodes.get_or_alloc(PathBuf::from("gone.txt"));
        let fh = fs_impl.alloc_fh();
        let file = open_with_raw_flags(&path, libc::O_RDONLY, None, 0).unwrap();
        fs_impl.handles.insert(fh, OpenHandle { ino, file });

        fs::remove_file(&path).unwrap();
        fs_impl.inodes.remove_path(Path::new("gone.txt"));

        let attr = fs_impl.stat_ino_or_fh(ino, None).unwrap();
        assert_eq!(attr.size, 7);
    }
}
