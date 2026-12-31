//! Internal filesystem helpers for private directory creation, `fsync`, and symlink-safe opens.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::model::{ContentHash, EpochError, Result};

static ATOMIC_TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Returns the current Unix wall-clock timestamp in nanoseconds (clamped to `[0, i64::MAX]`).
#[must_use]
pub fn now_unix_ns() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX)
}

/// Returns the current Unix wall-clock timestamp in milliseconds (clamped to `[0, i64::MAX]`).
#[must_use]
pub fn now_unix_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}

/// Computes the BLAKE3 digest and byte length of `file` from offset `0` without mutating its cursor.
pub fn hash_file_blake3(file: &File) -> io::Result<(ContentHash, u64)> {
    // Most staged text files fit in one small buffer. A short read alone is
    // not EOF, so keep filling it until the descriptor actually returns zero.
    let mut first = [0u8; 16 * 1024];
    let mut len = 0;
    while len < first.len() {
        match crate::staging::file_read_at(file, &mut first[len..], len as u64) {
            Ok(0) => return Ok((ContentHash::of(&first[..len]), len as u64)),
            Ok(n) => len += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(&first);
    let mut buf = [0u8; 64 * 1024];
    let mut offset = len as u64;
    loop {
        match crate::staging::file_read_at(file, &mut buf, offset) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                offset = offset.saturating_add(n as u64);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok((
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
        offset,
    ))
}

/// Opens a regular non-symlink file at `path` (`O_NOFOLLOW | O_CLOEXEC`) and hashes its contents.
pub(crate) fn hash_path_blake3(path: &Path) -> Result<(ContentHash, u64)> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    open_nofollow(&mut opts);
    let file = opts.open(path)?;
    Ok(hash_file_blake3(&file)?)
}

/// Atomically writes `bytes` to `path` via an exclusive `0o600` (`O_NOFOLLOW | O_CLOEXEC`) temp file,
/// converging permissions to `mode`, `fsync`ing both file and parent directory, and cleaning up on error.
pub fn write_private_file_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_symlink() || m.is_dir() => {
            return Err(EpochError::Storage(format!(
                "refusing symlink or directory at private file path: {}",
                path.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(EpochError::Io(e)),
    }

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let seq = ATOMIC_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path.file_name().and_then(|s| s.to_str()).unwrap_or("file");
    let tmp = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    open_nofollow(&mut opts);
    let mut f = opts.open(&tmp)?;
    let eff_mode = mode & 0o7777;
    let res = (|| -> Result<()> {
        f.write_all(bytes)?;
        set_file_mode(&f, eff_mode)?;
        f.sync_all()?;
        drop(f);
        crate::staging::replace_file_atomic(&tmp, path)?;
        fsync_dir(parent)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = remove_if_exists(&tmp);
    }
    res
}

/// Ensures `path` exists as a non-symlink directory with permissions converged to `mode`,
/// returning `true` if the target directory was newly created.
///
/// Pre-existing ancestor symlinks (e.g. a symlinked `$HOME` or `/var/run`) are permitted; only the
/// final target and directories created by this call must be non-symlink directories. An existing
/// target directory is `chmod`ed only when `mode & 0o7777` differs.
pub fn ensure_private_dir(path: &Path, mode: u32) -> Result<bool> {
    if path.as_os_str().is_empty() {
        return Ok(false);
    }

    match fs::symlink_metadata(path) {
        Ok(meta) => {
            reject_non_dir_or_symlink(path, &meta)?;
            ensure_mode_if_differ(path, &meta, mode)?;
            Ok(false)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                ensure_ancestor_dir(parent, mode)?;
            }
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            create_private_child_dir(path, parent, mode, true)
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Ensures a single child directory `dir` under an already-validated `parent` exists as a
/// non-symlink directory with `mode`, `fsync`ing `parent` if `dir` was created.
pub(crate) fn ensure_child_dir(dir: &Path, parent: &Path, mode: u32) -> Result<bool> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            reject_non_dir_or_symlink(dir, &meta)?;
            ensure_mode_if_differ(dir, &meta, mode)?;
            Ok(false)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            create_private_child_dir(dir, parent, mode, false)
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

fn ensure_ancestor_dir(dir: &Path, mode: u32) -> Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            let resolved = if meta.file_type().is_symlink() {
                fs::metadata(dir).map_err(|err| {
                    if err.kind() == io::ErrorKind::NotFound {
                        EpochError::Storage(format!(
                            "broken symlink in directory path: {}",
                            dir.display()
                        ))
                    } else {
                        EpochError::Io(err)
                    }
                })?
            } else {
                meta
            };
            if !resolved.is_dir() {
                return Err(EpochError::Storage(format!(
                    "expected directory, found non-directory: {}",
                    dir.display()
                )));
            }
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
                ensure_ancestor_dir(parent, mode)?;
            }
            let parent = dir
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            create_private_child_dir(dir, parent, mode, true)?;
            Ok(())
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

fn create_private_child_dir(
    dir: &Path,
    parent: &Path,
    mode: u32,
    allow_symlink_parent: bool,
) -> Result<bool> {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(mode);
    }
    match builder.create(dir) {
        Ok(()) => {
            let meta = fs::symlink_metadata(dir)?;
            ensure_mode_if_differ(dir, &meta, mode)?;
            if allow_symlink_parent {
                fsync_existing_dir(parent)?;
            } else {
                fsync_dir(parent)?;
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            let meta = fs::symlink_metadata(dir)?;
            reject_non_dir_or_symlink(dir, &meta)?;
            ensure_mode_if_differ(dir, &meta, mode)?;
            Ok(false)
        }
        Err(err) => Err(EpochError::Io(err)),
    }
}

fn ensure_mode_if_differ(path: &Path, meta: &fs::Metadata, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if (meta.permissions().mode() & 0o7777) != (mode & 0o7777) {
            set_path_mode(path, mode)?;
        }
    }
    #[cfg(not(unix))]
    let _ = (path, meta, mode);
    Ok(())
}

fn reject_non_dir_or_symlink(path: &Path, meta: &fs::Metadata) -> Result<()> {
    if meta.file_type().is_symlink() {
        return Err(EpochError::Storage(format!(
            "refusing symlink in directory path: {}",
            path.display()
        )));
    }
    if !meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "expected directory, found non-directory: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    pub(crate) static FAIL_DIR_SYNC: std::cell::RefCell<Option<std::path::PathBuf>> = const { std::cell::RefCell::new(None) };
}

/// Flushes directory metadata to disk (`fsync`) on Unix, refusing symlinks; no-op on non-Unix.
pub(crate) fn fsync_dir(dir: &Path) -> Result<()> {
    #[cfg(test)]
    if FAIL_DIR_SYNC.with_borrow(|target| target.as_deref() == Some(dir)) {
        return Err(io::Error::other("injected directory sync failure").into());
    }
    #[cfg(unix)]
    {
        let mut opts = OpenOptions::new();
        opts.read(true);
        open_nofollow(&mut opts);
        opts.open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Flushes an existing private copy without creating or truncating it. On Windows
/// FlushFileBuffers requires write access even after fs::copy has finished.
pub(crate) fn sync_existing_file(path: &Path) -> io::Result<()> {
    OpenOptions::new()
        .read(true)
        .write(cfg!(windows))
        .open(path)?
        .sync_all()
}

/// Writes everything below `dir`, and the rest of its filesystem, to disk.
///
/// Files get their final names by rename and, unless the application asked for it, without `fsync`.
/// ext4 may keep the name and lose the content if the power fails. That is repaired from the stored
/// content as long as a marker says that `dir` may lag behind, so call this before removing one.
/// Does nothing where the system has no such call.
pub(crate) fn sync_filesystem(dir: &Path) -> Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use std::os::fd::AsRawFd;
        let file = File::open(dir)?;
        // SAFETY: `file` keeps the descriptor open during the call.
        if unsafe { libc::syncfs(file.as_raw_fd()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let _ = dir;
    Ok(())
}

fn fsync_existing_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut opts = OpenOptions::new();
        opts.read(true).custom_flags(libc::O_CLOEXEC);
        let file = opts.open(dir)?;
        if !file.metadata()?.is_dir() {
            return Err(EpochError::Storage(format!(
                "expected directory, found non-directory: {}",
                dir.display()
            )));
        }
        file.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Returns whether a Unix permission mode represents a read-only file on non-Unix platforms
/// (no write bits set for owner, group, or others).
#[cfg(any(not(unix), test))]
#[must_use]
pub(crate) const fn non_unix_readonly_from_mode(mode: u32) -> bool {
    (mode & 0o222) == 0
}

#[cfg(any(not(unix), test))]
pub(crate) fn apply_non_unix_readonly_file(file: &File, mode: u32) -> Result<()> {
    let mut perms = file.metadata()?.permissions();
    let target_ro = non_unix_readonly_from_mode(mode);
    if perms.readonly() != target_ro {
        perms.set_readonly(target_ro);
        file.set_permissions(perms)?;
    }
    Ok(())
}

#[cfg(any(not(unix), test))]
pub(crate) fn apply_non_unix_readonly_path(path: &Path, mode: u32) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Ok(());
    }
    let mut perms = meta.permissions();
    let target_ro = non_unix_readonly_from_mode(mode);
    if perms.readonly() != target_ro {
        perms.set_readonly(target_ro);
        fs::set_permissions(path, perms)?;
    }
    Ok(())
}

#[cfg(any(not(unix), test))]
#[allow(clippy::permissions_set_readonly_false)]
pub(crate) fn clear_non_unix_readonly_path(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.file_type().is_symlink() && meta.permissions().readonly() => {
            let mut perms = meta.permissions();
            perms.set_readonly(false);
            fs::set_permissions(path, perms)?;
        }
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(EpochError::Io(err)),
    }
    Ok(())
}

/// Sets permissions on an open [`File`] (`chmod` on Unix; `readonly` bit on non-Unix).
pub(crate) fn set_file_mode(file: &File, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    apply_non_unix_readonly_file(file, mode)?;
    Ok(())
}

/// Sets the Unix permissions or non-Unix read-only attribute without following symlinks on non-Unix.
pub(crate) fn set_path_mode(path: &Path, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if OPENED_DIR_COUNT.load(Ordering::Acquire) > 0
            && with_opened_dir(&fs::symlink_metadata(path)?, |opened| {
                opened.mode = mode & 0o7777;
            })
            .is_some()
        {
            return Ok(());
        }
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    apply_non_unix_readonly_path(path, mode)?;
    Ok(())
}

/// Returns `true` iff `path` exists as a regular non-symlink file (without following symlinks).
pub(crate) fn is_regular_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(!meta.file_type().is_symlink() && meta.is_file()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Returns `true` iff `path` exists as a non-symlink directory (without following symlinks).
pub(crate) fn is_real_dir(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(!meta.file_type().is_symlink() && meta.is_dir()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Removes a regular non-symlink file at `path` if it exists, refusing symlinks or directories.
pub(crate) fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() || meta.is_dir() => {
            return Err(EpochError::Storage(format!(
                "refusing to remove non-regular file: {}",
                path.display()
            )));
        }
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(EpochError::Io(err)),
    }
    match crate::staging::remove_file_clearing_readonly(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Best-effort grants owner `rwx` (`0o700`) recursively across non-symlink directories under `dir`.
/// For cleanup on non-Unix the files must also be writable for remove_dir_all.
pub(crate) fn make_dir_writable_recursive(dir: &Path) -> Result<()> {
    make_dir_writable_recursive_impl(dir, cfg!(not(unix)))
}

fn make_dir_writable_recursive_impl(dir: &Path, clear_file_readonly: bool) -> Result<()> {
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(());
    }
    let cur = crate::staging::metadata_mode(&meta);
    if (cur & 0o700) != 0o700 {
        let _ = set_path_mode(dir, cur | 0o700);
    }
    for entry in fs::read_dir(dir)? {
        let p = entry?.path();
        let child = fs::symlink_metadata(&p)?;
        if child.file_type().is_symlink() {
            continue;
        }
        if child.is_dir() {
            let _ = make_dir_writable_recursive_impl(&p, clear_file_readonly);
        } else if clear_file_readonly && child.is_file() {
            #[cfg(any(not(unix), test))]
            if child.permissions().readonly() {
                // Clearing an attribute on a linked file would also clear it outside this tree.
                break_hardlink_if_shared(&p)?;
                clear_non_unix_readonly_path(&p)?;
            }
        }
    }
    Ok(())
}

/// Returns the parent PID (`getppid()`) on Unix, or `0` on non-Unix.
pub(crate) fn parent_pid() -> u32 {
    #[cfg(unix)]
    {
        // SAFETY: `getppid` is always thread-safe and cannot fail.
        unsafe { libc::getppid() as u32 }
    }
    #[cfg(not(unix))]
    {
        0
    }
}

/// Configures `opts` to refuse symlinks (`O_NOFOLLOW | O_CLOEXEC`) on Unix; no-op on non-Unix.
pub(crate) fn open_nofollow(opts: &mut OpenOptions) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
    }
    #[cfg(not(unix))]
    let _ = opts;
}

/// Returns the hardlink count (`st_nlink`) of `meta` on Unix, or `1` on non-Unix
/// (where branch forks materialize physical CAS copies instead of shared hardlinks).
#[must_use]
pub(crate) fn metadata_nlink(meta: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.nlink()
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        1
    }
}

/// Only permit in-place changes when we can establish exclusive ownership of the file.
pub(crate) fn has_single_link(path: &Path, meta: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        let _ = path;
        metadata_nlink(meta) == 1
    }
    #[cfg(windows)]
    {
        use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
        #[repr(C)]
        #[derive(Default)]
        struct FileStandardInfo {
            allocation_size: i64,
            end_of_file: i64,
            number_of_links: u32,
            delete_pending: u8,
            directory: u8,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetFileInformationByHandleEx(
                file: *mut std::ffi::c_void,
                class: i32,
                info: *mut FileStandardInfo,
                size: u32,
            ) -> i32;
        }
        if !meta.is_file() {
            return false;
        }
        let Ok(file) = OpenOptions::new()
            .read(true)
            .access_mode(0x80) // FILE_READ_ATTRIBUTES
            .custom_flags(0x0020_0000) // FILE_FLAG_OPEN_REPARSE_POINT
            .open(path)
        else {
            return false;
        };
        let mut info = FileStandardInfo::default();
        // SAFETY: the live handle and writable FILE_STANDARD_INFO buffer remain valid
        // for this synchronous FileStandardInfo (class 1) query.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                file.as_raw_handle(),
                1,
                &mut info,
                std::mem::size_of::<FileStandardInfo>() as u32,
            )
        };
        ok != 0 && info.number_of_links == 1
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, meta);
        false
    }
}

/// Breaks a shared hardlink (`nlink > 1`) on a regular non-symlink file at `path` by copying
/// its payload, mode, and timestamps into a private sibling temporary file and atomically
/// renaming it over `path`.
///
/// Returns `Ok(true)` when `path` was a shared regular-file hardlink (`nlink > 1`) and has been
/// replaced with a private (`nlink == 1`) inode, or `Ok(false)` when `path` is not a regular file
/// or already has `nlink <= 1`.
pub fn break_hardlink_if_shared(path: &Path) -> io::Result<bool> {
    break_hardlink_if_shared_with_fallback(path, None)
}

/// Like [`break_hardlink_if_shared`], with an optional `fallback_reader` invoked when `path` is a
/// non-empty shared regular file whose current permissions deny `O_RDONLY` (e.g. `0o200` / `0o000`).
pub(crate) fn break_hardlink_if_shared_with_fallback(
    path: &Path,
    fallback_reader: Option<&dyn Fn() -> io::Result<File>>,
) -> io::Result<bool> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Ok(false);
    }
    if has_single_link(path, &meta) {
        return Ok(false);
    }

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let cur_mode = crate::staging::metadata_mode(&meta) & 0o7777;

    #[cfg(unix)]
    let (orig_atime, orig_mtime) = {
        use std::os::unix::fs::MetadataExt;
        (
            crate::staging::PendingFileTime::Exact {
                secs: meta.atime(),
                nsecs: meta.atime_nsec(),
            },
            crate::staging::PendingFileTime::Exact {
                secs: meta.mtime(),
                nsecs: meta.mtime_nsec(),
            },
        )
    };
    #[cfg(not(unix))]
    let (orig_atime, orig_mtime) = (
        meta.accessed()
            .map(crate::staging::PendingFileTime::from_system_time)
            .unwrap_or(crate::staging::PendingFileTime::Omit),
        meta.modified()
            .map(crate::staging::PendingFileTime::from_system_time)
            .unwrap_or(crate::staging::PendingFileTime::Omit),
    );

    let src_file = if meta.len() > 0 {
        let open_src = |noatime: bool| -> io::Result<File> {
            let mut read_opts = OpenOptions::new();
            read_opts.read(true);
            open_nofollow(&mut read_opts);
            #[cfg(target_os = "linux")]
            if noatime {
                use std::os::unix::fs::OpenOptionsExt;
                read_opts.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NOATIME);
            }
            #[cfg(not(target_os = "linux"))]
            let _ = noatime;
            read_opts.open(path)
        };
        let opened = match open_src(true) {
            #[cfg(target_os = "linux")]
            Err(err) if err.raw_os_error() == Some(libc::EPERM) => open_src(false),
            other => other,
        };
        match opened {
            Ok(f) => Some(f),
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                if let Some(open_fb) = fallback_reader {
                    Some(open_fb()?)
                } else {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    } else {
        None
    };

    let seq = ATOMIC_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(
        "{}cow.{}.{seq}",
        crate::staging::PROMOTE_PREFIX,
        std::process::id()
    ));

    let _dir_guard = TempWritableDirGuard::acquire(parent)?;

    let mut write_opts = OpenOptions::new();
    write_opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        write_opts.mode(0o600);
    }
    open_nofollow(&mut write_opts);
    let mut tmp_file = write_opts.open(&tmp_path)?;

    let res = (|| -> io::Result<()> {
        if let Some(mut reader) = src_file {
            io::copy(&mut reader, &mut tmp_file)?;
        }
        crate::staging::apply_file_times(&tmp_file, orig_atime, orig_mtime)?;
        set_file_mode(&tmp_file, cur_mode).map_err(crate::staging::epoch_error_to_io)?;
        // Windows also uses this path when repairing an existing linked CAS object.
        #[cfg(not(unix))]
        tmp_file.sync_all()?;
        drop(tmp_file);
        crate::staging::replace_file_atomic(&tmp_path, path)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = remove_if_exists(&tmp_path);
    }
    res.map(|()| true)
}

/// RAII guard that temporarily enables owner `rwx` (`0o700`) on a directory that EpochFS has to
/// read or change although its mode does not allow it, restoring mode and timestamps when the last
/// guard on that directory drops.
///
/// In the meantime [`crate::staging::metadata_mode`] keeps reporting the real mode to this process,
/// and [`set_path_mode`] changes what is put back at the end. Guards are counted, so that a second
/// one neither takes the temporary mode for the real one nor loses access when the first is done.
pub(crate) struct TempWritableDirGuard {
    #[cfg(unix)]
    key: Option<DirKey>,
}

/// Device and inode, so that a directory that is renamed meanwhile is still found.
#[cfg(unix)]
type DirKey = (u64, u64);

#[cfg(unix)]
struct OpenedDir {
    guards: usize,
    mode: u32,
    times: Option<(
        crate::staging::PendingFileTime,
        crate::staging::PendingFileTime,
    )>,
    dir: File,
}

/// Directories that are accessible for the moment. Leaf lock.
#[cfg(unix)]
static OPENED_DIRS: std::sync::Mutex<std::collections::BTreeMap<DirKey, OpenedDir>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
/// Size of [`OPENED_DIRS`], so that the usual case needs no lock.
#[cfg(unix)]
static OPENED_DIR_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(unix)]
fn with_opened_dir<R>(meta: &fs::Metadata, f: impl FnOnce(&mut OpenedDir) -> R) -> Option<R> {
    use std::os::unix::fs::MetadataExt;
    if OPENED_DIR_COUNT.load(Ordering::Acquire) == 0 || !meta.is_dir() {
        return None;
    }
    let mut opened = OPENED_DIRS.lock().unwrap_or_else(|e| e.into_inner());
    opened.get_mut(&(meta.dev(), meta.ino())).map(f)
}

/// The real mode of a directory that a [`TempWritableDirGuard`] holds open.
#[cfg(unix)]
pub(crate) fn real_mode_of_opened_dir(meta: &fs::Metadata) -> Option<u32> {
    with_opened_dir(meta, |opened| opened.mode)
}

#[cfg(unix)]
impl TempWritableDirGuard {
    pub(crate) fn acquire(dir: &Path) -> io::Result<Self> {
        Self::acquire_for(dir, 0o700)
    }

    /// Like [`Self::acquire`], but does nothing if the owner has the `needed` permissions already.
    fn acquire_for(dir: &Path, needed: u32) -> io::Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        Self::acquire_with(dir, needed, |dir| {
            OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(dir)
        })
    }

    fn acquire_with(
        dir: &Path,
        needed: u32,
        open_dir: impl FnOnce(&Path) -> io::Result<File>,
    ) -> io::Result<Self> {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let none = Self { key: None };
        let meta = fs::symlink_metadata(dir)?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Ok(none);
        }
        let key = (meta.dev(), meta.ino());
        let mut opened = OPENED_DIRS.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = opened.get_mut(&key) {
            entry.guards += 1;
            return Ok(Self { key: Some(key) });
        }
        // Again, because the last guard may have dropped before the lock was taken.
        let meta = fs::symlink_metadata(dir)?;
        let mode = meta.mode() & 0o7777;
        if (meta.dev(), meta.ino()) != key || !meta.is_dir() || mode & needed == needed {
            return Ok(none);
        }
        OPENED_DIR_COUNT.fetch_add(1, Ordering::AcqRel);
        let widened =
            fs::set_permissions(dir, fs::Permissions::from_mode(mode | 0o700)).and_then(|()| {
                open_dir(dir).or_else(|err| {
                    // The guard never got a descriptor, so Drop cannot undo the chmod.
                    let now = fs::symlink_metadata(dir)?;
                    if now.is_dir() && (now.dev(), now.ino()) == key {
                        fs::set_permissions(dir, fs::Permissions::from_mode(mode))?;
                    }
                    Err(err)
                })
            });
        let handle = match widened {
            Ok(handle) => handle,
            Err(err) => {
                OPENED_DIR_COUNT.fetch_sub(1, Ordering::AcqRel);
                return Err(err);
            }
        };
        let exact = |secs, nsecs| crate::staging::PendingFileTime::Exact { secs, nsecs };
        opened.insert(
            key,
            OpenedDir {
                guards: 1,
                mode,
                times: (needed == 0o700).then(|| {
                    (
                        exact(meta.atime(), meta.atime_nsec()),
                        exact(meta.mtime(), meta.mtime_nsec()),
                    )
                }),
                dir: handle,
            },
        );
        Ok(Self { key: Some(key) })
    }
}

#[cfg(unix)]
impl Drop for TempWritableDirGuard {
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        let mut opened = OPENED_DIRS.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = opened.get_mut(&key) else {
            return;
        };
        entry.guards -= 1;
        if entry.guards > 0 {
            return;
        }
        if let Some((atime, mtime)) = entry.times {
            let _ = crate::staging::apply_file_times(&entry.dir, atime, mtime);
        }
        if let Err(err) = set_file_mode(&entry.dir, entry.mode) {
            eprintln!(
                "epochfs: cannot put back mode {:o} of a directory: {err}",
                entry.mode
            );
        }
        opened.remove(&key);
        OPENED_DIR_COUNT.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(not(unix))]
impl TempWritableDirGuard {
    #[allow(clippy::unnecessary_wraps)]
    pub(crate) fn acquire(_dir: &Path) -> io::Result<Self> {
        Ok(Self {})
    }
}

/// Runs `op` on `work_dir`. If it fails because the user has made a directory unreadable or
/// unsearchable, runs it again while all such directories are accessible to EpochFS. `op` must be
/// safe to repeat after that error.
pub(crate) fn with_readable_dirs<T>(
    work_dir: &Path,
    mut op: impl FnMut() -> Result<T>,
) -> Result<T> {
    match op() {
        #[cfg(unix)]
        Err(EpochError::Io(err)) if err.kind() == io::ErrorKind::PermissionDenied => {
            let mut guards = Vec::new();
            open_unreadable_dirs(work_dir, &mut guards);
            if guards.is_empty() {
                return Err(EpochError::Io(err));
            }
            op()
        }
        res => {
            #[cfg(not(unix))]
            let _ = work_dir;
            res
        }
    }
}

/// Best effort: what stays inaccessible is reported by the operation that needs it.
#[cfg(unix)]
fn open_unreadable_dirs(dir: &Path, guards: &mut Vec<TempWritableDirGuard>) {
    if let Ok(guard) = TempWritableDirGuard::acquire_for(dir, 0o500)
        && guard.key.is_some()
    {
        guards.push(guard);
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            open_unreadable_dirs(&entry.path(), guards);
        }
    }
}

/// Makes every directory in the tree at `dir` accessible to EpochFS, as far as the user lets it.
pub(crate) fn open_unreadable_dirs_below(dir: &Path) -> Vec<TempWritableDirGuard> {
    #[cfg(unix)]
    {
        let mut guards = Vec::new();
        if fs::symlink_metadata(dir).is_ok_and(|meta| meta.is_dir()) {
            open_unreadable_dirs(dir, &mut guards);
        }
        guards
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Vec::new()
    }
}

/// Makes the directories between `work_dir` and `work_dir/rel` accessible to EpochFS if `rel` cannot
/// be reached otherwise. A file that was opened before its directory became unsearchable has to stay
/// usable through the handle.
pub(crate) fn open_unsearchable_parents(work_dir: &Path, rel: &Path) -> Vec<TempWritableDirGuard> {
    #[cfg(unix)]
    {
        let blocked = fs::symlink_metadata(work_dir.join(rel))
            .is_err_and(|err| err.kind() == io::ErrorKind::PermissionDenied);
        if !blocked {
            return Vec::new();
        }
        let mut parents: Vec<_> = rel.ancestors().skip(1).collect();
        parents.reverse();
        parents
            .into_iter()
            .filter_map(|dir| TempWritableDirGuard::acquire_for(&work_dir.join(dir), 0o500).ok())
            .collect()
    }
    #[cfg(not(unix))]
    {
        let _ = (work_dir, rel);
        Vec::new()
    }
}

/// Makes those directories of `branch_id` accessible that are recorded as unreadable or
/// unsearchable. For operations that cannot simply be repeated.
pub(crate) fn open_recorded_unreadable_dirs(
    db: &crate::wal_meta::MetaDb,
    branch_id: &crate::model::BranchId,
    work_dir: &Path,
) -> Result<Vec<TempWritableDirGuard>> {
    #[cfg(unix)]
    {
        // Parents come first.
        let dirs = db.list_unreadable_dirs(branch_id)?;
        Ok(dirs
            .iter()
            .filter_map(|rel| {
                TempWritableDirGuard::acquire_for(&work_dir.join(rel.as_str()), 0o500).ok()
            })
            .collect())
    }
    #[cfg(not(unix))]
    {
        let _ = (db, branch_id, work_dir);
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn opening_widened_dir_at_fd_limit_restores_mode() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o555)).unwrap();
        let result = TempWritableDirGuard::acquire_with(dir, 0o700, |path| {
            assert_eq!(fs::metadata(path)?.mode() & 0o777, 0o755);
            Err(io::Error::from_raw_os_error(libc::EMFILE))
        });
        assert_eq!(result.err().unwrap().raw_os_error(), Some(libc::EMFILE));
        assert_eq!(fs::metadata(dir).unwrap().mode() & 0o777, 0o555);
    }

    #[cfg(unix)]
    #[test]
    fn hash_file_reads_whole_contents_across_buffer_boundaries_without_seeking() {
        use std::io::{Seek, SeekFrom};

        let data: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&data).unwrap();
        file.seek(SeekFrom::Start(17)).unwrap();
        for len in [100_000, 16385, 16384, 16383, 8193, 8192, 8191, 1, 0] {
            file.set_len(len).unwrap();
            assert_eq!(
                hash_file_blake3(&file).unwrap(),
                (ContentHash::of(&data[..len as usize]), len)
            );
            assert_eq!(file.stream_position().unwrap(), 17);
        }
    }

    #[cfg(unix)]
    #[test]
    fn break_hardlink_if_shared_detaches_inode_preserving_bytes_mode_and_times() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

        let dir = tempfile::TempDir::new().unwrap();
        let a = dir.path().join("a.txt");
        let b = dir.path().join("b.txt");
        let sym = dir.path().join("sym");

        fs::write(&a, b"shared-payload\n").unwrap();
        fs::set_permissions(&a, fs::Permissions::from_mode(0o750)).unwrap();
        let f = OpenOptions::new().write(true).open(&a).unwrap();
        crate::staging::apply_file_times(
            &f,
            crate::staging::PendingFileTime::Exact {
                secs: 1_700_123_456,
                nsecs: 789_012_345,
            },
            crate::staging::PendingFileTime::Exact {
                secs: 1_700_234_567,
                nsecs: 123_456_789,
            },
        )
        .unwrap();
        drop(f);

        // Single-link file returns Ok(false) without changing inode.
        let ino_before = fs::symlink_metadata(&a).unwrap().ino();
        assert!(!break_hardlink_if_shared(&a).unwrap());
        assert_eq!(fs::symlink_metadata(&a).unwrap().ino(), ino_before);

        // Symlink and directory return Ok(false).
        symlink(&a, &sym).unwrap();
        assert!(!break_hardlink_if_shared(&sym).unwrap());
        assert!(!break_hardlink_if_shared(dir.path()).unwrap());

        // Hardlink b -> a (`nlink == 2`), then break link on b.
        fs::hard_link(&a, &b).unwrap();
        assert_eq!(fs::symlink_metadata(&a).unwrap().nlink(), 2);
        assert_eq!(fs::symlink_metadata(&b).unwrap().ino(), ino_before);

        assert!(break_hardlink_if_shared(&b).unwrap());

        let meta_a = fs::symlink_metadata(&a).unwrap();
        let meta_b = fs::symlink_metadata(&b).unwrap();
        assert_ne!(meta_a.ino(), meta_b.ino());
        assert_eq!(meta_a.nlink(), 1);
        assert_eq!(meta_b.nlink(), 1);
        assert_eq!(meta_b.permissions().mode() & 0o7777, 0o750);
        assert_eq!(meta_b.atime(), 1_700_123_456);
        assert_eq!(meta_b.atime_nsec(), 789_012_345);
        assert_eq!(meta_b.mtime(), 1_700_234_567);
        assert_eq!(meta_b.mtime_nsec(), 123_456_789);
        assert_eq!(fs::read(&b).unwrap(), b"shared-payload\n");
    }

    #[test]
    fn w1_sync_existing_file_preserves_bytes_and_does_not_create_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("backup");
        assert_eq!(
            sync_existing_file(&file).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!file.exists());
        fs::write(&file, b"payload").unwrap();
        sync_existing_file(&file).unwrap();
        assert_eq!(fs::read(file).unwrap(), b"payload");
    }

    #[test]
    fn w1_non_unix_readonly_from_mode_and_permission_roundtrip() {
        for mode in [0o444, 0o400, 0o555, 0] {
            assert!(non_unix_readonly_from_mode(mode));
        }
        for mode in [0o644, 0o600, 0o755, 0o020, 0o002] {
            assert!(!non_unix_readonly_from_mode(mode));
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("roundtrip");
        let file = File::create(&path).unwrap();
        // The original write handle retains permission to update attributes on Windows.
        for (mode, readonly) in [(0o444, true), (0o644, false)] {
            apply_non_unix_readonly_file(&file, mode).unwrap();
            assert_eq!(file.metadata().unwrap().permissions().readonly(), readonly);
        }
        drop(file);
        apply_non_unix_readonly_path(&path, 0o444).unwrap();
        assert!(fs::metadata(&path).unwrap().permissions().readonly());
        clear_non_unix_readonly_path(&path).unwrap();
        assert!(!fs::metadata(&path).unwrap().permissions().readonly());
    }

    #[test]
    fn cleanup_preserves_readonly_on_an_external_hardlink() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("cleanup");
        fs::create_dir(&dir).unwrap();
        let outside = tmp.path().join("outside");
        fs::write(&outside, b"outside").unwrap();
        fs::hard_link(&outside, dir.join("link")).unwrap();
        set_path_mode(&outside, 0o444).unwrap();
        make_dir_writable_recursive(&dir).unwrap();
        fs::remove_dir_all(&dir).unwrap();
        assert_eq!(fs::read(&outside).unwrap(), b"outside");
        assert!(fs::metadata(&outside).unwrap().permissions().readonly());
    }

    #[test]
    fn w1_make_dir_writable_and_atomic_write_cleanup_clear_readonly() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("nested");
        fs::create_dir(&dir).unwrap();
        let file = dir.join("file");
        write_private_file_atomic(&file, b"old", 0o444).unwrap();
        assert!(fs::metadata(&file).unwrap().permissions().readonly());
        write_private_file_atomic(&file, b"new", 0o444).unwrap();
        assert_eq!(fs::read(&file).unwrap(), b"new");
        #[cfg(unix)]
        {
            let outside = tmp.path().join("outside");
            fs::write(&outside, b"unchanged").unwrap();
            set_path_mode(&outside, 0o444).unwrap();
            std::os::unix::fs::symlink(&outside, dir.join("symlink")).unwrap();
            set_path_mode(&dir, 0o555).unwrap();
            make_dir_writable_recursive(&dir).unwrap();
            assert!(fs::metadata(&file).unwrap().permissions().readonly());
            make_dir_writable_recursive_impl(&dir, true).unwrap();
            assert!(fs::metadata(&outside).unwrap().permissions().readonly());
        }
        #[cfg(not(unix))]
        make_dir_writable_recursive(&dir).unwrap();
        assert!(!fs::metadata(&file).unwrap().permissions().readonly());
        assert!(fs::read_dir(&dir).unwrap().all(|e| {
            !e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".file.tmp.")
        }));
    }
}
