//! Internal filesystem helpers for private directory creation, `fsync`, and symlink-safe opens.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};

use crate::model::{EpochError, Result};

/// Ensures `path` exists as a non-symlink directory with permissions converged to `mode`.
///
/// Walks path components, rejecting any existing symlink or non-directory component with
/// [`EpochError::Storage`], creates missing directories one level at a time with `mode`, and
/// `fsync`s each newly created directory's parent. Returns `true` iff the target directory itself
/// was created by this call.
pub(crate) fn ensure_private_dir(path: &Path, mode: u32) -> Result<bool> {
    if path.as_os_str().is_empty() {
        return Ok(false);
    }

    let mut cur = PathBuf::new();
    let mut created_last = false;

    for comp in path.components() {
        match comp {
            Component::Prefix(p) => cur.push(p.as_os_str()),
            Component::RootDir => cur.push(comp.as_os_str()),
            Component::CurDir => {
                if cur.as_os_str().is_empty() {
                    cur.push(".");
                }
            }
            Component::ParentDir => cur.push(".."),
            Component::Normal(name) => {
                let parent = cur.clone();
                cur.push(name);
                created_last = ensure_single_dir(&cur, &parent, mode)?;
            }
        }
    }

    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "expected directory, found non-directory or symlink: {}",
            path.display()
        )));
    }
    if !created_last {
        set_path_mode(path, mode)?;
    }

    Ok(created_last)
}

fn ensure_single_dir(dir: &Path, parent: &Path, mode: u32) -> Result<bool> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            reject_non_dir_or_symlink(dir, &meta)?;
            Ok(false)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let mut builder = DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(mode);
            }
            match builder.create(dir) {
                Ok(()) => {
                    set_path_mode(dir, mode)?;
                    let sync_parent = if parent.as_os_str().is_empty() {
                        Path::new(".")
                    } else {
                        parent
                    };
                    fsync_dir(sync_parent)?;
                    Ok(true)
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    let meta = fs::symlink_metadata(dir)?;
                    reject_non_dir_or_symlink(dir, &meta)?;
                    Ok(false)
                }
                Err(err) => Err(EpochError::Io(err)),
            }
        }
        Err(err) => Err(EpochError::Io(err)),
    }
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

/// Flushes directory metadata to disk (`fsync`) on Unix; no-op on non-Unix.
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
