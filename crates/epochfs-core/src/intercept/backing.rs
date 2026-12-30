//! Concrete [`BackingIo`] implementation (`LocalBackingIo`) and OS-symmetric low-level backing
//! filesystem helpers (`lower_dir` file/dir creation, `utimens`, `rename`, errno mapping, and
//! content-addressed `FileState` capture).

use std::collections::HashMap;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::cas::CasStore;
use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, FileKind, FileState, RelPath, Result};
use crate::platform::BackingIo;
use crate::runtime::EngineState;
#[cfg(unix)]
use crate::staging::system_time_from_unix;
use crate::staging::{
    PROMOTE_PREFIX, PendingFileTime, PromoteTmpGuard, STAGE_COPY_BUF, apply_file_times,
    epoch_error_to_io, file_read_at, file_write_at, metadata_mode, open_new_nofollow,
    open_readonly_nofollow, remove_file_clearing_readonly, replace_file_atomic,
    set_file_permissions_io,
};

static BACKING_PROMOTE_SEQ: AtomicU64 = AtomicU64::new(1);

/// POSIX-compatible integer error code returned by [`super::ViewSessionCore`] operations.
pub type VfsErrno = i32;

/// Portable POSIX errno constants shared across VFS protocol adapters.
pub mod errno {
    use super::VfsErrno;

    #[cfg(unix)]
    pub const EPERM: VfsErrno = libc::EPERM;
    #[cfg(not(unix))]
    pub const EPERM: VfsErrno = 1;

    #[cfg(unix)]
    pub const ENOENT: VfsErrno = libc::ENOENT;
    #[cfg(not(unix))]
    pub const ENOENT: VfsErrno = 2;

    #[cfg(unix)]
    pub const EIO: VfsErrno = libc::EIO;
    #[cfg(not(unix))]
    pub const EIO: VfsErrno = 5;

    #[cfg(unix)]
    pub const EBADF: VfsErrno = libc::EBADF;
    #[cfg(not(unix))]
    pub const EBADF: VfsErrno = 9;

    #[cfg(unix)]
    pub const EACCES: VfsErrno = libc::EACCES;
    #[cfg(not(unix))]
    pub const EACCES: VfsErrno = 13;

    #[cfg(unix)]
    pub const EEXIST: VfsErrno = libc::EEXIST;
    #[cfg(not(unix))]
    pub const EEXIST: VfsErrno = 17;

    #[cfg(unix)]
    pub const EXDEV: VfsErrno = libc::EXDEV;
    #[cfg(not(unix))]
    pub const EXDEV: VfsErrno = 18;

    #[cfg(unix)]
    pub const ENOTDIR: VfsErrno = libc::ENOTDIR;
    #[cfg(not(unix))]
    pub const ENOTDIR: VfsErrno = 20;

    #[cfg(unix)]
    pub const EISDIR: VfsErrno = libc::EISDIR;
    #[cfg(not(unix))]
    pub const EISDIR: VfsErrno = 21;

    #[cfg(unix)]
    pub const EINVAL: VfsErrno = libc::EINVAL;
    #[cfg(not(unix))]
    pub const EINVAL: VfsErrno = 22;

    #[cfg(unix)]
    pub const ENOSYS: VfsErrno = libc::ENOSYS;
    #[cfg(not(unix))]
    pub const ENOSYS: VfsErrno = 38;

    #[cfg(unix)]
    pub const ENOTEMPTY: VfsErrno = libc::ENOTEMPTY;
    #[cfg(not(unix))]
    pub const ENOTEMPTY: VfsErrno = 39;

    #[cfg(unix)]
    pub const ELOOP: VfsErrno = libc::ELOOP;
    #[cfg(not(unix))]
    pub const ELOOP: VfsErrno = 40;

    #[cfg(unix)]
    pub const EOPNOTSUPP: VfsErrno = libc::EOPNOTSUPP;
    #[cfg(not(unix))]
    pub const EOPNOTSUPP: VfsErrno = 95;

    #[cfg(unix)]
    pub const ESTALE: VfsErrno = libc::ESTALE;
    #[cfg(not(unix))]
    pub const ESTALE: VfsErrno = 116;
}

/// Portable open-mode flags and reply flag constants for VFS handle state machines.
pub mod open_flags {
    #[cfg(unix)]
    pub const O_RDONLY: i32 = libc::O_RDONLY;
    #[cfg(not(unix))]
    pub const O_RDONLY: i32 = 0;

    #[cfg(unix)]
    pub const O_WRONLY: i32 = libc::O_WRONLY;
    #[cfg(not(unix))]
    pub const O_WRONLY: i32 = 1;

    #[cfg(unix)]
    pub const O_RDWR: i32 = libc::O_RDWR;
    #[cfg(not(unix))]
    pub const O_RDWR: i32 = 2;

    #[cfg(unix)]
    pub const O_ACCMODE: i32 = libc::O_ACCMODE;
    #[cfg(not(unix))]
    pub const O_ACCMODE: i32 = 3;

    #[cfg(unix)]
    pub const O_CREAT: i32 = libc::O_CREAT;
    #[cfg(not(unix))]
    pub const O_CREAT: i32 = 0o100;

    #[cfg(unix)]
    pub const O_EXCL: i32 = libc::O_EXCL;
    #[cfg(not(unix))]
    pub const O_EXCL: i32 = 0o200;

    #[cfg(unix)]
    pub const O_TRUNC: i32 = libc::O_TRUNC;
    #[cfg(not(unix))]
    pub const O_TRUNC: i32 = 0o1000;

    #[cfg(unix)]
    pub const O_APPEND: i32 = libc::O_APPEND;
    #[cfg(not(unix))]
    pub const O_APPEND: i32 = 0o2000;

    #[cfg(unix)]
    pub const O_NOFOLLOW: i32 = libc::O_NOFOLLOW;
    #[cfg(not(unix))]
    pub const O_NOFOLLOW: i32 = 0;

    /// Direct-I/O open reply bit (`FOPEN_DIRECT_IO = 1 << 0`).
    pub const VFS_FOPEN_DIRECT_IO: u32 = 1;
    pub const VFS_FOPEN_KEEP_CACHE: u32 = 1 << 1;
}

/// Path-based metadata caching tier used by adaptive FUSE TTL policies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheTier {
    /// Volatile metadata (Git refs/HEAD/index, lockfiles, `.epochfsignore`, open-conflict dirs): `0 ms`.
    Volatile,
    /// Regular tracked files and directories: configured base TTL (default `1,000 ms`).
    Normal,
    /// Immutable Git objects and non-secret bypassed build outputs: extended TTL (`3,000 ms`).
    Stable,
}

/// OS-neutral VFS directory entry / inode kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VfsEntryKind {
    RegularFile,
    Directory,
    Symlink,
    BlockDevice,
    CharDevice,
    NamedPipe,
    Socket,
}

/// OS-neutral VFS inode attributes projected to OS mount hosts (e.g. `fuser::FileAttr`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VfsAttr {
    pub ino: u64,
    pub size: u64,
    pub blocks: u64,
    pub atime: SystemTime,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    pub crtime: SystemTime,
    pub kind: VfsEntryKind,
    pub perm: u16,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub blksize: u32,
    pub flags: u32,
}

/// Maps [`io::Error`] into a deterministic POSIX-compatible [`VfsErrno`].
#[must_use]
pub fn io_errno(err: &io::Error) -> VfsErrno {
    #[cfg(unix)]
    if let Some(raw) = err.raw_os_error() {
        return raw;
    }
    #[cfg(windows)]
    if let Some(code) = err.raw_os_error() {
        return match code {
            2 | 3 | 15 => errno::ENOENT,
            5 | 19 | 32 | 33 => errno::EACCES,
            6 => errno::EBADF,
            17 => errno::EXDEV,
            50 => errno::EOPNOTSUPP,
            80 | 183 => errno::EEXIST,
            87 | 123 | 161 => errno::EINVAL,
            145 => errno::ENOTEMPTY,
            267 => errno::ENOTDIR,
            1314 => errno::EPERM,
            1921 => errno::ELOOP,
            _ => io_error_kind_errno(err.kind()),
        };
    }
    io_error_kind_errno(err.kind())
}

fn io_error_kind_errno(kind: io::ErrorKind) -> VfsErrno {
    match kind {
        io::ErrorKind::InvalidInput | io::ErrorKind::InvalidFilename => errno::EINVAL,
        io::ErrorKind::AlreadyExists => errno::EEXIST,
        io::ErrorKind::NotFound => errno::ENOENT,
        io::ErrorKind::PermissionDenied => errno::EACCES,
        io::ErrorKind::DirectoryNotEmpty => errno::ENOTEMPTY,
        io::ErrorKind::NotADirectory => errno::ENOTDIR,
        io::ErrorKind::IsADirectory => errno::EISDIR,
        io::ErrorKind::CrossesDevices => errno::EXDEV,
        io::ErrorKind::Unsupported => errno::EOPNOTSUPP,
        _ => errno::EIO,
    }
}

fn is_readonly_sync_permission_denied(err: &io::Error) -> bool {
    #[cfg(windows)]
    {
        err.kind() == io::ErrorKind::PermissionDenied || err.raw_os_error() == Some(5)
    }
    #[cfg(not(windows))]
    {
        err.kind() == io::ErrorKind::PermissionDenied
    }
}

/// Platform-independent retry helper wired to `#[cfg(not(unix))]` [`sync_file_compat`].
///
/// Only attempts writable-reopen fallback when `is_readonly_handle` is `true` AND the initial
/// sync failed with `PermissionDenied` (`ERROR_ACCESS_DENIED = 5` on Windows). Immediately
/// propagates any non-permission initial sync error, any sync error on a writable handle,
/// writable-reopen failures when `sync_required` is `true` (or non-permission reopen errors),
/// and any second-sync failure.
#[allow(dead_code)]
pub(crate) fn sync_with_readonly_fallback<H, FSyncInitial, FReopenWritable, FSyncReopened>(
    is_readonly_handle: bool,
    sync_required: bool,
    has_reopen_path: bool,
    sync_initial: FSyncInitial,
    reopen_writable: FReopenWritable,
    sync_reopened: FSyncReopened,
) -> io::Result<()>
where
    FSyncInitial: FnOnce() -> io::Result<()>,
    FReopenWritable: FnOnce() -> io::Result<H>,
    FSyncReopened: FnOnce(&H) -> io::Result<()>,
{
    match sync_initial() {
        Ok(()) => Ok(()),
        Err(initial_err) => {
            if !is_readonly_handle || !is_readonly_sync_permission_denied(&initial_err) {
                return Err(initial_err);
            }
            if !has_reopen_path {
                return if sync_required {
                    Err(initial_err)
                } else {
                    Ok(())
                };
            }
            match reopen_writable() {
                Ok(rw_handle) => sync_reopened(&rw_handle),
                Err(reopen_err) => {
                    if sync_required || !is_readonly_sync_permission_denied(&reopen_err) {
                        Err(reopen_err)
                    } else {
                        Ok(())
                    }
                }
            }
        }
    }
}

/// Flushes file data/metadata to disk, transparently handling read-only handles on Windows
/// where Win32 `FlushFileBuffers` requires `GENERIC_WRITE` (`ERROR_ACCESS_DENIED`).
pub(crate) fn sync_file_compat(
    file: &File,
    abs: Option<&Path>,
    datasync: bool,
    is_readonly: bool,
    sync_required: bool,
) -> io::Result<()> {
    let sync_fd = |f: &File| {
        if datasync {
            f.sync_data()
        } else {
            f.sync_all()
        }
    };
    #[cfg(unix)]
    {
        let _ = (abs, is_readonly, sync_required);
        sync_fd(file)
    }
    #[cfg(not(unix))]
    {
        sync_with_readonly_fallback(
            is_readonly,
            sync_required,
            abs.is_some(),
            || sync_fd(file),
            || OpenOptions::new().write(true).open(abs.expect("checked")),
            |rw| sync_fd(rw),
        )
    }
}

pub(crate) fn epoch_err_errno(err: &EpochError) -> VfsErrno {
    match err {
        EpochError::Io(io_err) => io_errno(io_err),
        EpochError::InvalidArgument(_) => errno::EINVAL,
        EpochError::NotFound(_) => errno::ENOENT,
        _ => errno::EIO,
    }
}

/// Maps `std::fs::FileType` to [`VfsEntryKind`].
#[must_use]
pub fn map_vfs_entry_kind(ft: fs::FileType) -> VfsEntryKind {
    if ft.is_dir() {
        return VfsEntryKind::Directory;
    }
    if ft.is_file() {
        return VfsEntryKind::RegularFile;
    }
    if ft.is_symlink() {
        return VfsEntryKind::Symlink;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        if ft.is_block_device() {
            return VfsEntryKind::BlockDevice;
        }
        if ft.is_char_device() {
            return VfsEntryKind::CharDevice;
        }
        if ft.is_fifo() {
            return VfsEntryKind::NamedPipe;
        }
        if ft.is_socket() {
            return VfsEntryKind::Socket;
        }
    }
    VfsEntryKind::RegularFile
}

/// Converts [`fs::Metadata`] and logical `ino` into an OS-neutral [`VfsAttr`].
#[must_use]
pub fn metadata_to_vfs_attr(ino: u64, meta: &fs::Metadata) -> VfsAttr {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        VfsAttr {
            ino,
            size: meta.len(),
            blocks: meta.blocks(),
            atime: system_time_from_unix(meta.atime(), meta.atime_nsec()),
            mtime: system_time_from_unix(meta.mtime(), meta.mtime_nsec()),
            ctime: system_time_from_unix(meta.ctime(), meta.ctime_nsec()),
            crtime: UNIX_EPOCH,
            kind: map_vfs_entry_kind(meta.file_type()),
            perm: (meta.mode() & 0o7777) as u16,
            nlink: u32::try_from(meta.nlink()).unwrap_or(u32::MAX),
            uid: meta.uid(),
            gid: meta.gid(),
            rdev: u32::try_from(meta.rdev()).unwrap_or(u32::MAX),
            blksize: u32::try_from(meta.blksize()).unwrap_or(u32::MAX),
            flags: 0,
        }
    }
    #[cfg(not(unix))]
    {
        let size = meta.len();
        let atime = meta.accessed().unwrap_or(UNIX_EPOCH);
        let mtime = meta.modified().unwrap_or(UNIX_EPOCH);
        let crtime = meta.created().unwrap_or(UNIX_EPOCH);
        VfsAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime,
            mtime,
            ctime: mtime,
            crtime,
            kind: map_vfs_entry_kind(meta.file_type()),
            perm: metadata_mode(meta) as u16,
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }
}

pub(crate) fn metadata_uid_gid(meta: &fs::Metadata) -> (u32, u32) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (meta.uid(), meta.gid())
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        (0, 0)
    }
}

/// Default local filesystem [`BackingIo`] implementation against `lower_dir`.
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalBackingIo;

impl BackingIo for LocalBackingIo {
    fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        let mut file = open_readonly_nofollow(path)?;
        let mut out = Vec::new();
        file.read_to_end(&mut out)?;
        Ok(out)
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: u32) -> Result<()> {
        let parent = path.parent().ok_or_else(|| {
            EpochError::InvalidArgument(format!("path '{}' has no parent", path.display()))
        })?;
        let target_mode = mode & 0o7777;
        let seq = BACKING_PROMOTE_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq}", std::process::id()));
        let mut guard = PromoteTmpGuard {
            path: Some(tmp_path.clone()),
        };

        let mut tmp_file = open_new_nofollow(&tmp_path, false, true, target_mode)?;
        #[cfg(unix)]
        if metadata_mode(&tmp_file.metadata()?) != target_mode {
            set_file_permissions_io(&tmp_file, target_mode)?;
        }
        tmp_file.write_all(data)?;
        tmp_file.sync_all()?;
        drop(tmp_file);

        replace_file_atomic(&tmp_path, path)?;
        guard.path = None;
        #[cfg(not(unix))]
        fsutil::set_path_mode(path, target_mode)?;
        fsutil::fsync_dir(parent)?;
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        replace_file_atomic(from, to).map_err(EpochError::Io)
    }

    fn promote_staged(&self, staged: &Path, target: &Path) -> Result<()> {
        let parent = target.parent().ok_or_else(|| {
            EpochError::InvalidArgument(format!("target '{}' has no parent", target.display()))
        })?;
        let src = open_readonly_nofollow(staged)?;
        let target_mode = metadata_mode(&src.metadata()?);
        let seq = BACKING_PROMOTE_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq}", std::process::id()));
        let mut guard = PromoteTmpGuard {
            path: Some(tmp_path.clone()),
        };

        let mut tmp_file = open_new_nofollow(&tmp_path, false, true, target_mode)?;
        #[cfg(unix)]
        if metadata_mode(&tmp_file.metadata()?) != target_mode {
            set_file_permissions_io(&tmp_file, target_mode)?;
        }

        let mut buf = [0u8; STAGE_COPY_BUF];
        let mut offset = 0u64;
        loop {
            match file_read_at(&src, &mut buf, offset) {
                Ok(0) => break,
                Ok(n) => {
                    tmp_file.write_all(&buf[..n])?;
                    offset += n as u64;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(EpochError::Io(err)),
            }
        }
        tmp_file.sync_all()?;
        drop(tmp_file);
        drop(src);

        replace_file_atomic(&tmp_path, target)?;
        guard.path = None;
        #[cfg(not(unix))]
        fsutil::set_path_mode(target, target_mode)?;
        fsutil::fsync_dir(parent)?;
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        let meta = fs::symlink_metadata(path)?;
        if !meta.file_type().is_symlink() && meta.is_dir() {
            #[cfg(unix)]
            return Err(EpochError::Io(io::Error::from_raw_os_error(libc::EISDIR)));
            #[cfg(not(unix))]
            return Err(EpochError::Io(io::Error::from(io::ErrorKind::IsADirectory)));
        }
        remove_file_clearing_readonly(path).map_err(EpochError::Io)
    }

    fn mkdir_all(&self, path: &Path, mode: u32) -> Result<()> {
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                let is_dir = if meta.file_type().is_symlink() {
                    fs::metadata(path).map(|m| m.is_dir()).unwrap_or(false)
                } else {
                    meta.is_dir()
                };
                if !is_dir {
                    #[cfg(unix)]
                    return Err(EpochError::Io(io::Error::from_raw_os_error(errno::EEXIST)));
                    #[cfg(not(unix))]
                    return Err(EpochError::Io(io::Error::from(
                        io::ErrorKind::AlreadyExists,
                    )));
                }
                Ok(())
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    self.mkdir_all(parent, mode)?;
                }
                match create_lower_dir_with_mode(path, mode & 0o7777) {
                    Ok(_) => Ok(()),
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        if fs::metadata(path).map(|m| m.is_dir()).unwrap_or(false) {
                            Ok(())
                        } else {
                            Err(EpochError::Io(e))
                        }
                    }
                    Err(e) => Err(EpochError::Io(e)),
                }
            }
            Err(err) => Err(EpochError::Io(err)),
        }
    }

    fn symlink(&self, target: &Path, link: &Path) -> Result<()> {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(target, link).map_err(EpochError::Io)
        }
        #[cfg(windows)]
        {
            std::os::windows::fs::symlink_file(target, link).map_err(EpochError::Io)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (target, link);
            Err(EpochError::Platform(
                "symlinks are unsupported on this platform".to_string(),
            ))
        }
    }

    fn read_link(&self, path: &Path) -> Result<PathBuf> {
        fs::read_link(path).map_err(EpochError::Io)
    }

    fn set_mode(&self, path: &Path, mode: u32) -> Result<()> {
        set_non_symlink_permissions(path, mode).map_err(EpochError::Io)
    }

    fn metadata(&self, path: &Path) -> Result<FileState> {
        capture_state_from_path(path, None).map_err(EpochError::Io)
    }
}

/// Opens `path` translating POSIX `flags` and optional `mode`/`extra` flags.
pub fn open_with_raw_flags(
    path: &Path,
    flags: i32,
    mode: Option<u32>,
    extra: i32,
) -> io::Result<File> {
    let acc = flags & open_flags::O_ACCMODE;
    let mut opts = OpenOptions::new();
    opts.read(acc == open_flags::O_RDONLY || acc == open_flags::O_RDWR)
        .write(acc == open_flags::O_WRONLY || acc == open_flags::O_RDWR);

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let raw_extra = extra
            | (flags
                & (libc::O_APPEND
                    | libc::O_TRUNC
                    | libc::O_SYNC
                    | libc::O_DSYNC
                    | libc::O_NOATIME));
        opts.custom_flags(libc::O_CLOEXEC | raw_extra);
        if let Some(m) = mode {
            opts.mode(m);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = mode;
        if (flags & open_flags::O_APPEND) != 0 {
            opts.append(true);
        }
        if (flags & open_flags::O_TRUNC) != 0 {
            opts.truncate(true);
        }
        if (extra & open_flags::O_CREAT) != 0 && (extra & open_flags::O_EXCL) != 0 {
            opts.create_new(true);
        } else if (extra & open_flags::O_CREAT) != 0 {
            opts.create(true);
        }
    }

    opts.open(path)
}

pub(crate) fn create_exclusive_with_mode(
    abs: &Path,
    create_flags: i32,
    eff_mode: u32,
    extra_flags: i32,
) -> io::Result<(File, fs::Metadata)> {
    let f = open_with_raw_flags(
        abs,
        create_flags,
        Some(eff_mode),
        open_flags::O_CREAT | open_flags::O_EXCL | extra_flags,
    )?;
    let mut meta = match f.metadata() {
        Ok(m) => m,
        Err(e) => {
            drop(f);
            let _ = remove_file_clearing_readonly(abs);
            return Err(e);
        }
    };
    if metadata_mode(&meta) != eff_mode {
        if let Err(e) = set_file_permissions_io(&f, eff_mode) {
            drop(f);
            let _ = remove_file_clearing_readonly(abs);
            return Err(e);
        }
        meta = match f.metadata() {
            Ok(m) => m,
            Err(e) => {
                drop(f);
                let _ = remove_file_clearing_readonly(abs);
                return Err(e);
            }
        };
    }
    Ok((f, meta))
}

pub(crate) fn open_or_create_untracked(
    abs: &Path,
    flags: i32,
    eff_mode: u32,
) -> io::Result<(File, fs::Metadata, bool)> {
    let create_flags = flags & !open_flags::O_TRUNC;
    match create_exclusive_with_mode(abs, create_flags, eff_mode, 0) {
        Ok((f, meta)) => Ok((f, meta, true)),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && (flags & open_flags::O_EXCL) == 0 => {
            let f = open_with_raw_flags(abs, flags, None, 0)?;
            let meta = f.metadata()?;
            Ok((f, meta, false))
        }
        Err(e) => Err(e),
    }
}

pub(crate) fn create_lower_dir_with_mode(abs: &Path, eff_mode: u32) -> io::Result<fs::Metadata> {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(eff_mode);
    }
    #[cfg(not(unix))]
    let _ = eff_mode;
    builder.create(abs)?;
    let meta = match fs::symlink_metadata(abs) {
        Ok(m) => m,
        Err(e) => {
            let _ = fs::remove_dir(abs);
            return Err(e);
        }
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mut meta = meta;
        let actual = meta.mode() & 0o7777;
        #[allow(clippy::unnecessary_cast)]
        let desired = eff_mode | (actual & (libc::S_ISGID as u32));
        if actual != desired {
            if let Err(e) = fs::set_permissions(abs, fs::Permissions::from_mode(desired)) {
                let _ = fs::remove_dir(abs);
                return Err(e);
            }
            meta = match fs::symlink_metadata(abs) {
                Ok(m) => m,
                Err(e) => {
                    let _ = fs::remove_dir(abs);
                    return Err(e);
                }
            };
        }
        Ok(meta)
    }
    #[cfg(not(unix))]
    {
        Ok(meta)
    }
}

pub(crate) fn remove_lower_entry(
    abs: &Path,
    is_dir: bool,
    backing: Option<&dyn BackingIo>,
) -> std::result::Result<(), VfsErrno> {
    if is_dir {
        fs::remove_dir(abs).map_err(|e| io_errno(&e))
    } else if let Some(b) = backing {
        b.remove_file(abs).map_err(|e| epoch_err_errno(&e))
    } else {
        remove_file_clearing_readonly(abs).map_err(|e| io_errno(&e))
    }
}

/// Updates permissions on a non-symlink path, rejecting symlinks with `EOPNOTSUPP`.
pub fn set_non_symlink_permissions(abs: &Path, mode: u32) -> io::Result<()> {
    let meta = fs::symlink_metadata(abs)?;
    if meta.file_type().is_symlink() {
        #[cfg(unix)]
        return Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
        #[cfg(not(unix))]
        return Err(io::Error::from(io::ErrorKind::Unsupported));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(abs, fs::Permissions::from_mode(mode & 0o7777))
    }
    #[cfg(not(unix))]
    {
        let mut perms = meta.permissions();
        perms.set_readonly((mode & 0o200) == 0);
        fs::set_permissions(abs, perms)
    }
}

pub(crate) fn check_chown_noop(
    cur_uid: u32,
    cur_gid: u32,
    uid: Option<u32>,
    gid: Option<u32>,
) -> std::result::Result<(), VfsErrno> {
    if uid.is_some_and(|u| u != cur_uid) || gid.is_some_and(|g| g != cur_gid) {
        Err(errno::EPERM)
    } else {
        Ok(())
    }
}

pub(crate) fn apply_fd_utimens(
    file: &File,
    atime: PendingFileTime,
    mtime: PendingFileTime,
) -> std::result::Result<(), VfsErrno> {
    apply_file_times(file, atime, mtime).map_err(|e| io_errno(&e))
}

pub(crate) fn apply_path_utimens(
    abs: &Path,
    atime: PendingFileTime,
    mtime: PendingFileTime,
) -> std::result::Result<(), VfsErrno> {
    if atime.is_omit() && mtime.is_omit() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c_path = CString::new(abs.as_os_str().as_bytes()).map_err(|_| errno::EINVAL)?;
        let times = [atime.to_libc_timespec(), mtime.to_libc_timespec()];
        // SAFETY: `c_path` is a valid NUL-terminated C string and `times` has 2 initialized elements.
        let rc = unsafe {
            libc::utimensat(
                libc::AT_FDCWD,
                c_path.as_ptr(),
                times.as_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(errno::EIO));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let meta = fs::symlink_metadata(abs).map_err(|e| io_errno(&e))?;
        if meta.file_type().is_symlink() {
            return Ok(());
        }
        let file = OpenOptions::new()
            .write(true)
            .open(abs)
            .map_err(|e| io_errno(&e))?;
        apply_file_times(&file, atime, mtime).map_err(|e| io_errno(&e))
    }
}

pub(crate) fn apply_handle_setattr(
    file: &File,
    mode: Option<u32>,
    size: Option<u64>,
    atime: PendingFileTime,
    mtime: PendingFileTime,
) -> std::result::Result<(), VfsErrno> {
    if let Some(m) = mode {
        set_file_permissions_io(file, m).map_err(|e| io_errno(&e))?;
    }
    if let Some(new_size) = size {
        file.set_len(new_size).map_err(|e| io_errno(&e))?;
    }
    apply_fd_utimens(file, atime, mtime)
}

pub(crate) fn apply_path_setattr(
    abs: &Path,
    mode: Option<u32>,
    size: Option<u64>,
    atime: PendingFileTime,
    mtime: PendingFileTime,
    backing: Option<&dyn BackingIo>,
) -> std::result::Result<(), VfsErrno> {
    if let Some(m) = mode {
        if let Some(b) = backing {
            b.set_mode(abs, m).map_err(|e| epoch_err_errno(&e))?;
        } else {
            set_non_symlink_permissions(abs, m).map_err(|e| io_errno(&e))?;
        }
    }
    if let Some(new_size) = size {
        OpenOptions::new()
            .write(true)
            .open(abs)
            .and_then(|f| f.set_len(new_size))
            .map_err(|e| io_errno(&e))?;
    }
    apply_path_utimens(abs, atime, mtime)
}

/// Reads up to `size` bytes at `offset` into `buf`, resizing `buf` upward once without
/// truncating or zeroing on subsequent calls, and returns the exact byte count read.
pub(crate) fn read_up_to_at_into(
    file: &File,
    offset: u64,
    size: u32,
    buf: &mut Vec<u8>,
) -> std::result::Result<usize, VfsErrno> {
    let target = size as usize;
    if buf.len() < target {
        buf.resize(target, 0);
    }
    let mut total = 0usize;
    while total < target {
        match file_read_at(file, &mut buf[total..target], offset + total as u64) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_errno(&e)),
        }
    }
    Ok(total)
}

/// Hints sequential readahead on the backing file descriptor for large read-only files.
pub(crate) fn advise_sequential_read(file: &File, size: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        if size >= 1024 * 1024 {
            // SAFETY: valid open file descriptor; advisory hint only.
            let _ =
                unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_SEQUENTIAL) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, size);
    }
}

pub(crate) fn write_all_at(
    file: &File,
    offset: u64,
    data: &[u8],
) -> std::result::Result<u32, VfsErrno> {
    let mut written = 0usize;
    while written < data.len() {
        match file_write_at(file, &data[written..], offset + written as u64) {
            Ok(0) => return Err(errno::EIO),
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_errno(&e)),
        }
    }
    Ok(written as u32)
}

pub(crate) fn validate_rename_flags(
    flags: u32,
    old_tracked: bool,
    new_tracked: bool,
) -> std::result::Result<bool, VfsErrno> {
    if flags == 0 {
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    {
        let valid_mask = libc::RENAME_NOREPLACE | libc::RENAME_EXCHANGE | libc::RENAME_WHITEOUT;
        if (flags & !valid_mask) != 0 {
            return Err(errno::EINVAL);
        }
        let exchange = (flags & libc::RENAME_EXCHANGE) != 0;
        if exchange && old_tracked != new_tracked {
            return Err(errno::EXDEV);
        }
        Ok(exchange)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (old_tracked, new_tracked);
        Err(errno::EINVAL)
    }
}

pub(crate) fn execute_lower_rename(
    old_abs: &Path,
    new_abs: &Path,
    flags: u32,
    backing: Option<&dyn BackingIo>,
) -> std::result::Result<bool, VfsErrno> {
    if flags == 0 {
        if let Some(b) = backing {
            b.rename(old_abs, new_abs)
                .map_err(|e| epoch_err_errno(&e))?;
        } else {
            replace_file_atomic(old_abs, new_abs).map_err(|e| io_errno(&e))?;
        }
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let valid_mask = libc::RENAME_NOREPLACE | libc::RENAME_EXCHANGE | libc::RENAME_WHITEOUT;
        if (flags & !valid_mask) != 0 {
            return Err(errno::EINVAL);
        }
        let old_c = CString::new(old_abs.as_os_str().as_bytes()).map_err(|_| errno::EINVAL)?;
        let new_c = CString::new(new_abs.as_os_str().as_bytes()).map_err(|_| errno::EINVAL)?;
        // SAFETY: `old_c` and `new_c` are valid NUL-terminated C strings.
        let rc = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                old_c.as_ptr(),
                libc::AT_FDCWD,
                new_c.as_ptr(),
                flags,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(errno::EIO));
        }
        Ok((flags & libc::RENAME_EXCHANGE) != 0)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err(errno::EINVAL)
    }
}

const TRACKED_HASH_CACHE_MAX: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileStatStamp {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    size: u64,
    #[cfg(unix)]
    mtime_sec: i64,
    #[cfg(unix)]
    mtime_nsec: i64,
    #[cfg(unix)]
    ctime_sec: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

impl FileStatStamp {
    fn from_metadata(meta: &fs::Metadata) -> Option<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Some(Self {
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.len(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime_sec: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = meta;
            None
        }
    }
}

/// Leaf-locked stat-stamp cache avoiding redundant full-file BLAKE3 re-hashing on unchanged files.
#[derive(Debug, Default)]
pub(crate) struct TrackedHashCache {
    entries: Mutex<HashMap<PathBuf, (FileStatStamp, ContentHash)>>,
    #[cfg(all(test, unix))]
    hits: AtomicU64,
}

impl TrackedHashCache {
    pub(crate) fn get(&self, abs: &Path, meta: &fs::Metadata) -> Option<ContentHash> {
        let stamp = FileStatStamp::from_metadata(meta)?;
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let (cached_stamp, hash) = guard.get(abs)?;
        if *cached_stamp == stamp {
            #[cfg(all(test, unix))]
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(*hash)
        } else {
            None
        }
    }

    pub(crate) fn insert(&self, abs: &Path, meta: &fs::Metadata, hash: ContentHash) {
        let Some(stamp) = FileStatStamp::from_metadata(meta) else {
            return;
        };
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= TRACKED_HASH_CACHE_MAX && !guard.contains_key(abs) {
            guard.clear();
        }
        guard.insert(abs.to_path_buf(), (stamp, hash));
    }

    pub(crate) fn remove(&self, abs: &Path) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(abs);
    }

    pub(crate) fn clear(&self) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    #[cfg(all(test, unix))]
    pub(crate) fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }
}

const INLINE_HEAD_MAX_BYTES: u64 = 64 * 1024;
type HashedFileHead = (ContentHash, u64, Option<Box<[u8]>>);

fn hash_open_file_blake3(file: &File, retain_inline: bool) -> io::Result<HashedFileHead> {
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; STAGE_COPY_BUF];
    let mut offset = 0u64;
    let mut inline = retain_inline.then(Vec::new);
    loop {
        match file_read_at(file, &mut buf, offset) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                offset += n as u64;
                if let Some(ref mut acc) = inline {
                    if offset <= INLINE_HEAD_MAX_BYTES {
                        acc.extend_from_slice(&buf[..n]);
                    } else {
                        inline = None;
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok((
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
        offset,
        inline.map(Vec::into_boxed_slice),
    ))
}

/// Captures tracked [`FileState`] from `abs`, falling back to `engine.lookup_tree_hash` on `EACCES`.
pub fn capture_tracked_state(
    abs: &Path,
    rel_path: &RelPath,
    cas: &CasStore,
    engine: &EngineState,
    branch_id: &BranchId,
) -> io::Result<FileState> {
    Ok(capture_state_inner(
        abs,
        Some(cas),
        Some((engine, branch_id, rel_path)),
        None,
        None,
        false,
    )?
    .0)
}

/// Captures tracked [`FileState`] using `hash_cache` and an optional already-open read descriptor.
pub(crate) fn capture_tracked_state_cached(
    abs: &Path,
    rel_path: &RelPath,
    cas: &CasStore,
    engine: &EngineState,
    branch_id: &BranchId,
    hash_cache: &TrackedHashCache,
    open_file: Option<&File>,
) -> io::Result<FileState> {
    Ok(capture_state_inner(
        abs,
        Some(cas),
        Some((engine, branch_id, rel_path)),
        Some(hash_cache),
        open_file,
        false,
    )?
    .0)
}

/// Captures tracked [`FileState`] and optionally retains inline bytes (`<= 64 KiB`) when hashing `open_file`.
pub(crate) fn capture_tracked_state_with_head(
    abs: &Path,
    rel_path: &RelPath,
    cas: &CasStore,
    engine: &EngineState,
    branch_id: &BranchId,
    hash_cache: &TrackedHashCache,
    open_file: &File,
) -> io::Result<(FileState, Option<Box<[u8]>>)> {
    capture_state_inner(
        abs,
        Some(cas),
        Some((engine, branch_id, rel_path)),
        Some(hash_cache),
        Some(open_file),
        true,
    )
}

/// Captures [`FileState`] from `abs` with optional CAS content hashing.
pub fn capture_state_from_path(abs: &Path, cas: Option<&CasStore>) -> io::Result<FileState> {
    Ok(capture_state_inner(abs, cas, None, None, None, false)?.0)
}

fn capture_state_inner(
    abs: &Path,
    cas: Option<&CasStore>,
    tree_lookup: Option<(&EngineState, &BranchId, &RelPath)>,
    hash_cache: Option<&TrackedHashCache>,
    open_file: Option<&File>,
    retain_inline: bool,
) -> io::Result<(FileState, Option<Box<[u8]>>)> {
    let meta = match open_file {
        Some(file) => file.metadata()?,
        None => match fs::symlink_metadata(abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok((FileState::default(), None));
            }
            Err(e) => return Err(e),
        },
    };
    let mode = metadata_mode(&meta);
    let ft = meta.file_type();
    if ft.is_symlink() {
        let target = fs::read_link(abs)?;
        let bytes = target.as_os_str().as_encoded_bytes();
        let content_hash = if let Some(cas) = cas {
            cas.put_bytes(bytes).map_err(epoch_error_to_io)?.hash
        } else {
            ContentHash::of(bytes)
        };
        Ok((
            FileState {
                exists: true,
                kind: Some(FileKind::Symlink),
                size: bytes.len() as u64,
                mode,
                content_hash: Some(content_hash),
            },
            None,
        ))
    } else if ft.is_dir() {
        Ok((
            FileState {
                exists: true,
                kind: Some(FileKind::Dir),
                size: 0,
                mode,
                content_hash: None,
            },
            None,
        ))
    } else if ft.is_file() {
        let mut inline_head: Option<Box<[u8]>> = None;
        let (size, content_hash) = if let Some(cas) = cas {
            if meta.len() == 0 {
                let outcome = cas.put_bytes(b"").map_err(epoch_error_to_io)?;
                if retain_inline {
                    inline_head = Some(Box::from([]));
                }
                (outcome.size, Some(outcome.hash))
            } else {
                let pending_hash = tree_lookup
                    .filter(|(engine, _, _)| !engine.coalesce_window().is_zero())
                    .and_then(|(engine, branch_id, rel_path)| {
                        engine.peek_pending_write_state(branch_id, rel_path)
                    })
                    .filter(|st| st.kind == Some(FileKind::File) && st.size == meta.len())
                    .and_then(|st| st.content_hash);
                let can_use_hash_cache = open_file.is_some() || (mode & 0o400) != 0;
                // TrackedHashCache only records hashes already verified in `cas/` (or pending /
                // > large_file_threshold), and workspace GC cannot run while `state.lock` is held.
                let cached = can_use_hash_cache
                    .then(|| hash_cache.and_then(|cache| cache.get(abs, &meta)))
                    .flatten();
                if let Some(hash) = cached {
                    (meta.len(), Some(hash))
                } else {
                    let hash_res = match open_file {
                        Some(file) => hash_open_file_blake3(
                            file,
                            retain_inline && meta.len() <= INLINE_HEAD_MAX_BYTES,
                        )
                        .map_err(EpochError::Io),
                        None => fsutil::hash_path_blake3(abs).map(|(h, s)| (h, s, None)),
                    };
                    match hash_res {
                        Ok((hash, size, head)) => {
                            inline_head = head;
                            let final_state = if pending_hash == Some(hash)
                                || size > cas.config().large_file_threshold
                                || cas.contains(&hash)
                            {
                                (size, Some(hash))
                            } else {
                                let outcome = cas.put_file(abs).map_err(epoch_error_to_io)?;
                                (outcome.size, Some(outcome.hash))
                            };
                            if let (Some(cache), Some(final_hash)) = (hash_cache, final_state.1)
                                && final_state.0 == meta.len()
                            {
                                cache.insert(abs, &meta, final_hash);
                            }
                            final_state
                        }
                        Err(EpochError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied => {
                            let hash = tree_lookup.and_then(|(engine, branch_id, rel_path)| {
                                engine.lookup_tree_hash(branch_id, rel_path, meta.len())
                            });
                            (meta.len(), hash)
                        }
                        Err(err) => return Err(epoch_error_to_io(err)),
                    }
                }
            }
        } else {
            (meta.len(), None)
        };
        Ok((
            FileState {
                exists: true,
                kind: Some(FileKind::File),
                size,
                mode,
                content_hash,
            },
            inline_head,
        ))
    } else {
        Ok((
            FileState {
                exists: true,
                kind: None,
                size: meta.len(),
                mode,
                content_hash: None,
            },
            None,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_errno_maps_expected_kinds() {
        #[cfg(unix)]
        assert_eq!(
            io_errno(&io::Error::from_raw_os_error(errno::ENOTEMPTY)),
            errno::ENOTEMPTY
        );
        #[cfg(windows)]
        {
            assert_eq!(io_errno(&io::Error::from_raw_os_error(2)), errno::ENOENT);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(3)), errno::ENOENT);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(5)), errno::EACCES);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(32)), errno::EACCES);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(33)), errno::EACCES);
            assert_eq!(
                io_errno(&io::Error::from_raw_os_error(145)),
                errno::ENOTEMPTY
            );
            assert_eq!(io_errno(&io::Error::from_raw_os_error(183)), errno::EEXIST);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(267)), errno::ENOTDIR);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(1314)), errno::EPERM);
            assert_eq!(io_errno(&io::Error::from_raw_os_error(123)), errno::EINVAL);
        }
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::InvalidInput, "bad")),
            errno::EINVAL
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::AlreadyExists, "dup")),
            errno::EEXIST
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::NotFound, "miss")),
            errno::ENOENT
        );
        assert_eq!(
            io_errno(&io::Error::new(io::ErrorKind::PermissionDenied, "perm")),
            errno::EACCES
        );
        assert_eq!(io_errno(&io::Error::other("other")), errno::EIO);
    }

    #[cfg(unix)]
    #[test]
    fn set_non_symlink_permissions_rejects_symlinks_with_eopnotsupp() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::TempDir::new().unwrap();
        let target = dir.path().join("external.txt");
        fs::write(&target, b"keep").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();

        let link = dir.path().join("link.txt");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let err = set_non_symlink_permissions(&link, 0o777).expect_err("symlink chmod must fail");
        assert_eq!(err.raw_os_error(), Some(libc::EOPNOTSUPP));
        assert_eq!(fs::symlink_metadata(&target).unwrap().mode() & 0o777, 0o600);
    }

    #[test]
    fn local_backing_io_exercises_all_trait_methods() {
        let dir = tempfile::TempDir::new().unwrap();
        let backing = LocalBackingIo;

        // 1. mkdir_all + metadata on directory and missing path
        let missing = dir.path().join("nope.txt");
        assert!(!backing.metadata(&missing).unwrap().exists);

        let nested_dir = dir.path().join("a/b/c");
        backing.mkdir_all(&nested_dir, 0o750).unwrap();
        let dir_state = backing.metadata(&nested_dir).unwrap();
        assert!(dir_state.exists);
        assert_eq!(dir_state.kind, Some(FileKind::Dir));
        #[cfg(unix)]
        assert_eq!(dir_state.mode, 0o750);

        // 2. write_atomic + read_file + set_mode + metadata
        let file_a = nested_dir.join("hello.txt");
        backing.write_atomic(&file_a, b"atomic-v1", 0o640).unwrap();
        assert_eq!(backing.read_file(&file_a).unwrap(), b"atomic-v1");
        backing.set_mode(&file_a, 0o600).unwrap();
        let state_a = backing.metadata(&file_a).unwrap();
        assert!(state_a.exists);
        assert_eq!(state_a.kind, Some(FileKind::File));
        assert_eq!(state_a.size, 9);
        #[cfg(unix)]
        assert_eq!(state_a.mode, 0o600);

        // 3. promote_staged preserves distinct inodes + rename
        let staged = dir.path().join("tmp.stage");
        backing
            .write_atomic(&staged, b"promoted-v2", 0o644)
            .unwrap();
        backing.promote_staged(&staged, &file_a).unwrap();
        assert_eq!(backing.read_file(&file_a).unwrap(), b"promoted-v2");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_ne!(
                fs::metadata(&staged).unwrap().ino(),
                fs::metadata(&file_a).unwrap().ino()
            );
        }
        let file_b = nested_dir.join("renamed.txt");
        backing.rename(&file_a, &file_b).unwrap();
        assert!(!file_a.exists());
        assert_eq!(backing.read_file(&file_b).unwrap(), b"promoted-v2");

        // 4. symlink + read_link + metadata + symlink chmod rejection + remove_file
        #[cfg(unix)]
        {
            let link = nested_dir.join("rel.lnk");
            backing.symlink(Path::new("renamed.txt"), &link).unwrap();
            assert_eq!(
                backing.read_link(&link).unwrap(),
                PathBuf::from("renamed.txt")
            );
            let link_state = backing.metadata(&link).unwrap();
            assert_eq!(link_state.kind, Some(FileKind::Symlink));
            assert!(backing.set_mode(&link, 0o777).is_err());
            backing.remove_file(&link).unwrap();
            assert!(!link.exists());
        }

        // remove_file rejects directories and removes regular files cleanly
        assert!(backing.remove_file(&nested_dir).is_err());
        backing.remove_file(&file_b).unwrap();
        assert!(!backing.metadata(&file_b).unwrap().exists);
    }

    #[test]
    fn sync_with_readonly_fallback_propagates_writable_reopen_and_second_sync_errors() {
        use std::sync::atomic::AtomicUsize;

        // 1. Initial sync succeeds: never reopens or runs second sync.
        let reopen_calls = AtomicUsize::new(0);
        let second_calls = AtomicUsize::new(0);
        sync_with_readonly_fallback(
            true,
            true,
            true,
            || Ok(()),
            || -> io::Result<()> {
                reopen_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
            |()| {
                second_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(reopen_calls.load(Ordering::Relaxed), 0);
        assert_eq!(second_calls.load(Ordering::Relaxed), 0);

        // 2. Writable handle failing with PermissionDenied (or Win32 ERROR_ACCESS_DENIED=5)
        // must propagate immediately without attempting readonly fallback.
        let reopen_calls = AtomicUsize::new(0);
        let err = sync_with_readonly_fallback(
            false,
            true,
            true,
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied")),
            || -> io::Result<()> {
                reopen_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
            |()| Ok(()),
        )
        .expect_err("writable handle sync failure must propagate");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(reopen_calls.load(Ordering::Relaxed), 0);

        // 3. Read-only handle failing with non-permission I/O error must propagate immediately.
        let reopen_calls = AtomicUsize::new(0);
        let err = sync_with_readonly_fallback(
            true,
            true,
            true,
            || Err(io::Error::other("disk i/o error")),
            || -> io::Result<()> {
                reopen_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
            |()| Ok(()),
        )
        .expect_err("non-permission sync failure must propagate");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(reopen_calls.load(Ordering::Relaxed), 0);

        // 4. Read-only handle failing with PermissionDenied or raw Win32 ERROR_ACCESS_DENIED (5):
        // succeeds when writable reopen + second sync both succeed.
        let reopen_calls = AtomicUsize::new(0);
        let second_calls = AtomicUsize::new(0);
        sync_with_readonly_fallback(
            true,
            true,
            true,
            || {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "access denied",
                ))
            },
            || -> io::Result<u32> {
                reopen_calls.fetch_add(1, Ordering::Relaxed);
                Ok(42)
            },
            |h| {
                assert_eq!(*h, 42);
                second_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(reopen_calls.load(Ordering::Relaxed), 1);
        assert_eq!(second_calls.load(Ordering::Relaxed), 1);

        // Also match explicit Win32 ERROR_ACCESS_DENIED raw code (5) on non-Unix.
        let second_calls = AtomicUsize::new(0);
        sync_with_readonly_fallback(
            true,
            true,
            true,
            || {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "win32 code 5",
                ))
            },
            || -> io::Result<()> { Ok(()) },
            |()| {
                second_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(second_calls.load(Ordering::Relaxed), 1);

        // Also verify Unix raw errno 5 (`EIO`) is NOT misclassified as permission denied.
        #[cfg(unix)]
        {
            let err = sync_with_readonly_fallback(
                true,
                true,
                true,
                || Err(io::Error::from_raw_os_error(libc::EIO)),
                || -> io::Result<()> { unreachable!("Unix EIO must not trigger reopen fallback") },
                |()| Ok(()),
            )
            .expect_err("Unix EIO must propagate immediately");
            assert_eq!(err.raw_os_error(), Some(libc::EIO));
        }

        // 5. Read-only handle with sync_required=true: writable reopen failure MUST propagate!
        let err = sync_with_readonly_fallback(
            true,
            true,
            true,
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "ro handle")),
            || -> io::Result<()> {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "reopen denied",
                ))
            },
            |()| Ok(()),
        )
        .expect_err("reopen failure when sync_required=true must not be swallowed");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(err.to_string().contains("reopen denied"));

        // 6. Read-only handle with sync_required=true and no reopen path MUST propagate!
        let err = sync_with_readonly_fallback(
            true,
            true,
            false,
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "no path")),
            || -> io::Result<()> { unreachable!("reopen must not run when has_reopen_path=false") },
            |()| Ok(()),
        )
        .expect_err("missing reopen path when sync_required=true must propagate");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        // 7. Read-only handle where reopen succeeds, second sync fails MUST ALWAYS propagate
        // (both when sync_required=true and sync_required=false)!
        for sync_required in [true, false] {
            let err = sync_with_readonly_fallback(
                true,
                sync_required,
                true,
                || Err(io::Error::new(io::ErrorKind::PermissionDenied, "ro handle")),
                || -> io::Result<()> { Ok(()) },
                |()| Err(io::Error::other("second sync disk full")),
            )
            .expect_err("second sync failure must never be swallowed");
            assert!(err.to_string().contains("second sync disk full"));
        }

        // 8. Best-effort sync (sync_required=false): ignores PermissionDenied on reopen (or no path)
        // for read-only handle, but still propagates non-permission reopen errors (e.g. EIO/NotFound).
        sync_with_readonly_fallback(
            true,
            false,
            true,
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "ro handle")),
            || -> io::Result<()> { Err(io::Error::new(io::ErrorKind::PermissionDenied, "0444")) },
            |()| Ok(()),
        )
        .unwrap();
        sync_with_readonly_fallback(
            true,
            false,
            false,
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "ro handle")),
            || -> io::Result<()> { unreachable!() },
            |()| Ok(()),
        )
        .unwrap();
        let err = sync_with_readonly_fallback(
            true,
            false,
            true,
            || Err(io::Error::new(io::ErrorKind::PermissionDenied, "ro handle")),
            || -> io::Result<()> { Err(io::Error::other("hardware error on reopen")) },
            |()| Ok(()),
        )
        .expect_err("non-permission reopen error must propagate even when sync_required=false");
        assert!(err.to_string().contains("hardware error on reopen"));
    }
}
