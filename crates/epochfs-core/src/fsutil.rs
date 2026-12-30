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
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 64 * 1024];
    let mut offset = 0u64;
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
        #[cfg(not(unix))]
        clear_non_unix_readonly_path(path)?;
        fs::rename(&tmp, path)?;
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

/// Flushes directory metadata to disk (`fsync`) on Unix, refusing symlinks; no-op on non-Unix.
pub(crate) fn fsync_dir(dir: &Path) -> Result<()> {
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
#[cfg_attr(unix, allow(dead_code))]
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
    {
        apply_non_unix_readonly_file(file, mode)?;
    }
    Ok(())
}

/// Sets permissions on a path (`chmod` on Unix; `readonly` bit on non-Unix).
pub(crate) fn set_path_mode(path: &Path, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    {
        apply_non_unix_readonly_path(path, mode)?;
    }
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
    #[cfg(not(unix))]
    clear_non_unix_readonly_path(path)?;
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Best-effort grants owner `rwx` (`0o700`) recursively across non-symlink directories under `dir`.
/// On non-Unix targets, also clears `readonly` on regular files so cleanup `remove_dir_all` succeeds.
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
        let child_meta = fs::symlink_metadata(&p)?;
        if child_meta.file_type().is_symlink() {
            continue;
        }
        if child_meta.is_dir() {
            let _ = make_dir_writable_recursive_impl(&p, clear_file_readonly);
        } else if clear_file_readonly {
            #[cfg(any(not(unix), test))]
            let _ = clear_non_unix_readonly_path(&p);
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
    if metadata_nlink(&meta) <= 1 {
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
        drop(tmp_file);
        #[cfg(not(unix))]
        clear_non_unix_readonly_path(path).map_err(crate::staging::epoch_error_to_io)?;
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = remove_if_exists(&tmp_path);
    }
    res.map(|()| true)
}

/// RAII guard that temporarily enables owner `rwx` (`0o700`) on a read-only parent directory
/// during internal copy-on-write temp-file creation + atomic rename, restoring original directory
/// timestamps and mode on drop.
pub(crate) struct TempWritableDirGuard {
    restore: Option<(
        std::path::PathBuf,
        u32,
        crate::staging::PendingFileTime,
        crate::staging::PendingFileTime,
    )>,
}

impl TempWritableDirGuard {
    pub(crate) fn acquire(dir: &Path) -> io::Result<Self> {
        let meta = fs::symlink_metadata(dir)?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Ok(Self { restore: None });
        }
        let mode = crate::staging::metadata_mode(&meta) & 0o7777;
        if (mode & 0o700) == 0o700 {
            return Ok(Self { restore: None });
        }
        #[cfg(unix)]
        let (atime, mtime) = {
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
        let (atime, mtime) = (
            crate::staging::PendingFileTime::Omit,
            crate::staging::PendingFileTime::Omit,
        );
        set_path_mode(dir, mode | 0o700).map_err(crate::staging::epoch_error_to_io)?;
        Ok(Self {
            restore: Some((dir.to_path_buf(), mode, atime, mtime)),
        })
    }
}

impl Drop for TempWritableDirGuard {
    fn drop(&mut self) {
        if let Some((dir, orig_mode, _atime, _mtime)) = self.restore.take() {
            #[cfg(unix)]
            if let Ok(dir_fd) = {
                use std::os::unix::fs::OpenOptionsExt;
                OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
                    .open(&dir)
            } {
                let _ = crate::staging::apply_file_times(&dir_fd, _atime, _mtime);
            }
            let _ = set_path_mode(&dir, orig_mode);
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use super::*;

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
    fn w1_non_unix_readonly_from_mode_and_permission_roundtrip() {
        assert!(non_unix_readonly_from_mode(0o444));
        assert!(non_unix_readonly_from_mode(0o400));
        assert!(non_unix_readonly_from_mode(0o555));
        assert!(non_unix_readonly_from_mode(0o000));
        assert!(!non_unix_readonly_from_mode(0o644));
        assert!(!non_unix_readonly_from_mode(0o600));
        assert!(!non_unix_readonly_from_mode(0o755));
        assert!(!non_unix_readonly_from_mode(0o200));

        let dir = tempfile::TempDir::new().unwrap();
        let file_path = dir.path().join("ro.txt");
        fs::write(&file_path, b"payload").unwrap();

        // Set readonly via open File handle (`0o444`), then clear (`0o644`).
        {
            let f = OpenOptions::new().read(true).open(&file_path).unwrap();
            apply_non_unix_readonly_file(&f, 0o444).unwrap();
        }
        assert!(
            fs::symlink_metadata(&file_path)
                .unwrap()
                .permissions()
                .readonly()
        );

        {
            let f = OpenOptions::new().read(true).open(&file_path).unwrap();
            apply_non_unix_readonly_file(&f, 0o644).unwrap();
        }
        assert!(
            !fs::symlink_metadata(&file_path)
                .unwrap()
                .permissions()
                .readonly()
        );

        // Set readonly via path (`0o444`), clear via helper, and overwrite/remove.
        apply_non_unix_readonly_path(&file_path, 0o444).unwrap();
        assert!(
            fs::symlink_metadata(&file_path)
                .unwrap()
                .permissions()
                .readonly()
        );
        clear_non_unix_readonly_path(&file_path).unwrap();
        assert!(
            !fs::symlink_metadata(&file_path)
                .unwrap()
                .permissions()
                .readonly()
        );
    }

    #[test]
    fn w1_make_dir_writable_and_atomic_write_cleanup_clear_readonly() {
        let tmp = tempfile::TempDir::new().unwrap();
        let nested_dir = tmp.path().join("ro_dir/sub");
        fs::create_dir_all(&nested_dir).unwrap();
        let nested_file = nested_dir.join("readonly.txt");
        fs::write(&nested_file, b"keep").unwrap();
        apply_non_unix_readonly_path(&nested_file, 0o444).unwrap();
        assert!(
            fs::symlink_metadata(&nested_file)
                .unwrap()
                .permissions()
                .readonly()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            symlink("readonly.txt", nested_dir.join("link")).unwrap();
            set_path_mode(&nested_dir, 0o555).unwrap();
            set_path_mode(&tmp.path().join("ro_dir"), 0o555).unwrap();

            // Unix path keeps existing file permission bits untouched (protects CoW hardlinks).
            make_dir_writable_recursive(tmp.path()).unwrap();
            assert!(
                fs::symlink_metadata(&nested_file)
                    .unwrap()
                    .permissions()
                    .readonly()
            );
        }

        // Non-Unix mode clears readonly on files recursively (skipping symlinks) so cleanup succeeds.
        make_dir_writable_recursive_impl(tmp.path(), true).unwrap();
        assert!(
            !fs::symlink_metadata(&nested_file)
                .unwrap()
                .permissions()
                .readonly()
        );

        // Error cleanup in write_private_file_atomic removes temporary file cleanly when rename fails.
        let target_dir = tmp.path().join("existing_dir");
        fs::create_dir(&target_dir).unwrap();
        assert!(write_private_file_atomic(&target_dir, b"payload", 0o444).is_err());
        let leftovers: Vec<_> = fs::read_dir(tmp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(".existing_dir.tmp.")
            })
            .collect();
        assert!(leftovers.is_empty(), "leftover tmp files: {leftovers:?}");
    }
}
