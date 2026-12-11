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
        fs::rename(&tmp, path)?;
        fsync_dir(parent)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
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

/// Sets permissions on an open [`File`] on Unix; no-op on non-Unix.
pub(crate) fn set_file_mode(file: &File, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = (file, mode);
    Ok(())
}

/// Sets permissions on a path on Unix; no-op on non-Unix.
pub(crate) fn set_path_mode(path: &Path, mode: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = (path, mode);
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
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(EpochError::Io(err)),
    }
}

/// Best-effort grants owner `rwx` (`0o700`) recursively across non-symlink directories under `dir`.
pub(crate) fn make_dir_writable_recursive(dir: &Path) -> Result<()> {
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
        if fs::symlink_metadata(&p)?.is_dir() {
            let _ = make_dir_writable_recursive(&p);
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
