//! Internal filesystem helpers for private directory creation, `fsync`, and symlink-safe opens.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::path::Path;

use crate::model::{EpochError, Result};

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
