//! Mount path validation, stale-mount cleanup, and foreground FUSE session lifecycle.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use epochfs_core::model::{EpochError, Result};
use fuser::Session;
use nix::sys::signal::{SigSet, SigmaskHow, Signal, pthread_sigmask};
use nix::sys::statfs::{EXT4_SUPER_MAGIC, statfs};

use crate::fuse_fs::{EpochFuseFs, mount_options};

/// Validates that `lower` is an existing directory on native Linux `ext4` (not under `/mnt/<letter>/`).
pub fn validate_lower_dir(lower: &Path) -> Result<PathBuf> {
    let canon = fs::canonicalize(lower).map_err(|e| {
        EpochError::InvalidArgument(format!("invalid lower dir '{}': {e}", lower.display()))
    })?;
    if !canon.is_dir() {
        return Err(EpochError::InvalidArgument(format!(
            "not a directory: {}",
            canon.display()
        )));
    }
    if is_wsl_drvfs_path(&canon) {
        return Err(EpochError::InvalidArgument(format!(
            "lower dir '{}' must not be under /mnt/<letter>/ (must use native ext4)",
            canon.display()
        )));
    }
    let st = statfs(&canon)
        .map_err(|e| EpochError::Platform(format!("statfs '{}': {e}", canon.display())))?;
    if st.filesystem_type() != EXT4_SUPER_MAGIC {
        return Err(EpochError::InvalidArgument(format!(
            "lower dir '{}' must reside on native ext4",
            canon.display()
        )));
    }
    Ok(canon)
}

/// Validates `lower` and `mnt` for mounting, cleaning up a stale `ENOTCONN` mount once if found.
pub fn validate_mount_paths(lower: &Path, mnt: &Path) -> Result<(PathBuf, PathBuf)> {
    let canon_lower = validate_lower_dir(lower)?;
    let canon_mnt = with_stale_recovery(mnt, || fs::canonicalize(mnt))?;
    if !canon_mnt.is_dir() {
        return Err(EpochError::InvalidArgument(format!(
            "mountpoint is not a directory: {}",
            canon_mnt.display()
        )));
    }
    if canon_lower.starts_with(&canon_mnt) || canon_mnt.starts_with(&canon_lower) {
        return Err(EpochError::InvalidArgument(format!(
            "lower '{}' and mountpoint '{}' must not be nested",
            canon_lower.display(),
            canon_mnt.display()
        )));
    }
    if with_stale_recovery(&canon_mnt, || fs::read_dir(&canon_mnt))?
        .next()
        .is_some()
    {
        return Err(EpochError::InvalidArgument(format!(
            "mountpoint '{}' must be an empty directory",
            canon_mnt.display()
        )));
    }
    Ok((canon_lower, canon_mnt))
}

/// Mounts `EpochFuseFs` at `mnt`, handles `SIGINT`/`SIGTERM`, writes `ready_file`, and runs until unmounted.
pub fn run_mount(lower: &Path, mnt: &Path, ws_id: &str, ready_file: Option<&Path>) -> Result<()> {
    let mut sigset = SigSet::empty();
    sigset.add(Signal::SIGINT);
    sigset.add(Signal::SIGTERM);
    let mut old_mask = SigSet::empty();
    pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&sigset), Some(&mut old_mask))
        .map_err(|e| EpochError::Platform(format!("failed to block signals: {e}")))?;

    let mut session = Session::new(
        EpochFuseFs::new(lower.to_path_buf()),
        mnt,
        &mount_options(ws_id),
    )
    .map_err(|e| EpochError::Platform(format!("failed to mount '{}': {e}", mnt.display())))?;

    let mut unmounter = session.unmount_callable();
    std::thread::spawn(move || {
        if sigset.wait().is_ok() {
            let _ = unmounter.unmount();
        }
    });

    if let Some(rf) = ready_file
        && let Err(err) = write_ready_file(rf, mnt)
    {
        session.unmount();
        let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
        return Err(err);
    }

    let run_res = session.run();
    if let Some(rf) = ready_file {
        let _ = fs::remove_file(rf);
    }
    let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
    run_res.map_err(|e| EpochError::Platform(format!("FUSE session error: {e}")))
}

/// Unmounts the FUSE mountpoint at `mnt` via `fusermount3 -u`.
pub fn unmount(mnt: &Path) -> Result<()> {
    run_fusermount("-u", mnt)
}

fn run_fusermount(flag: &str, mnt: &Path) -> Result<()> {
    let output = Command::new("fusermount3")
        .arg(flag)
        .arg(mnt)
        .output()
        .map_err(|e| EpochError::Platform(format!("failed to invoke fusermount3 {flag}: {e}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(EpochError::Platform(format!(
            "fusermount3 {flag} '{}' failed: {stderr}",
            mnt.display()
        )));
    }
    Ok(())
}

fn with_stale_recovery<T>(mnt: &Path, mut op: impl FnMut() -> io::Result<T>) -> Result<T> {
    match op() {
        Ok(val) => Ok(val),
        Err(e) if e.raw_os_error() == Some(libc::ENOTCONN) => {
            run_fusermount("-uz", mnt)?;
            op().map_err(|err| {
                EpochError::InvalidArgument(format!(
                    "mountpoint '{}' inaccessible after stale cleanup: {err}",
                    mnt.display()
                ))
            })
        }
        Err(e) => Err(EpochError::InvalidArgument(format!(
            "invalid mountpoint '{}': {e}",
            mnt.display()
        ))),
    }
}

fn is_wsl_drvfs_path(path: &Path) -> bool {
    let mut comps = path.components();
    matches!(
        (comps.next(), comps.next(), comps.next()),
        (
            Some(Component::RootDir),
            Some(Component::Normal(mnt_seg)),
            Some(Component::Normal(drive_seg)),
        ) if mnt_seg == "mnt"
            && drive_seg.len() == 1
            && drive_seg.as_encoded_bytes()[0].is_ascii_alphabetic()
    )
}

fn write_ready_file(ready_file: &Path, mnt: &Path) -> Result<()> {
    let parent = ready_file
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(
        ".{}.tmp.{}",
        ready_file
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("ready"),
        std::process::id()
    ));
    let body = format!("{}\n{}\n", std::process::id(), mnt.display());
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, ready_file)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_wsl_drvfs_path_matches_drive_mounts() {
        assert!(is_wsl_drvfs_path(Path::new("/mnt/c")));
        assert!(is_wsl_drvfs_path(Path::new("/mnt/D/repo")));
        assert!(!is_wsl_drvfs_path(Path::new("/mnt/wsl/dir")));
        assert!(!is_wsl_drvfs_path(Path::new("/home/titi/ws")));
    }

    #[test]
    fn validate_mount_paths_rejects_nesting_and_nonempty_mountpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        let lower = dir.path().join("lower");
        let nested_mnt = lower.join("mnt");
        let non_empty_mnt = dir.path().join("non_empty");
        let empty_mnt = dir.path().join("empty");
        fs::create_dir_all(&nested_mnt).unwrap();
        fs::create_dir_all(&non_empty_mnt).unwrap();
        fs::create_dir_all(&empty_mnt).unwrap();
        fs::write(non_empty_mnt.join("file.txt"), b"x").unwrap();

        assert!(validate_mount_paths(&lower, &nested_mnt).is_err());
        assert!(validate_mount_paths(&lower, &lower).is_err());
        assert!(validate_mount_paths(&lower, &non_empty_mnt).is_err());
        assert!(validate_mount_paths(&lower, &empty_mnt).is_ok());
    }
}
