//! Mount path validation, stale-mount cleanup, and foreground FUSE session lifecycle.

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use epochfs_core::cas::CasStore;
use epochfs_core::model::{EpochError, Result};
use epochfs_core::wal_meta::Journal;
use fuser::Session;
use nix::sys::signal::{SigSet, SigmaskHow, Signal, pthread_sigmask};
use nix::sys::statfs::{EXT4_SUPER_MAGIC, statfs};

use crate::fuse_fs::{EpochFuseFs, InterceptConfig, mount_options};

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

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

fn canonicalize_maybe_missing(path: &Path) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(EpochError::InvalidArgument(
            "state dir path must not be empty".to_string(),
        ));
    }
    let abs = if path.is_relative() {
        std::env::current_dir()
            .map_err(|e| EpochError::InvalidArgument(format!("cannot read current dir: {e}")))?
            .join(path)
    } else {
        path.to_path_buf()
    };

    let mut cur = abs.as_path();
    let mut suffix: Vec<OsString> = Vec::new();
    let canon_ancestor = loop {
        match fs::symlink_metadata(cur) {
            Ok(_) => {
                break fs::canonicalize(cur).map_err(|e| {
                    EpochError::InvalidArgument(format!(
                        "invalid state dir '{}': {e}",
                        path.display()
                    ))
                })?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match cur.components().next_back() {
                    Some(Component::Normal(seg)) => suffix.push(seg.to_os_string()),
                    Some(Component::ParentDir) => suffix.push(OsString::from("..")),
                    Some(Component::CurDir) => {}
                    _ => {
                        return Err(EpochError::InvalidArgument(format!(
                            "invalid state dir '{}': no existing ancestor",
                            path.display()
                        )));
                    }
                }
                cur = cur.parent().ok_or_else(|| {
                    EpochError::InvalidArgument(format!(
                        "invalid state dir '{}': no existing ancestor",
                        path.display()
                    ))
                })?;
            }
            Err(e) => {
                return Err(EpochError::InvalidArgument(format!(
                    "invalid state dir '{}': {e}",
                    path.display()
                )));
            }
        }
    };

    let mut out = canon_ancestor;
    for comp in suffix.iter().rev() {
        if comp == ".." {
            out.pop();
        } else if comp != "." {
            out.push(comp);
        }
    }
    Ok(out)
}

/// Canonicalizes `state_dir` (even if missing) and rejects overlap with `lower` or `mnt`.
pub fn validate_state_dir_placement(
    state_dir: &Path,
    lower: &Path,
    mnt: Option<&Path>,
) -> Result<PathBuf> {
    let canon_state = canonicalize_maybe_missing(state_dir)?;
    let canon_lower = fs::canonicalize(lower).map_err(|e| {
        EpochError::InvalidArgument(format!("invalid lower dir '{}': {e}", lower.display()))
    })?;
    if paths_overlap(&canon_state, &canon_lower) {
        return Err(EpochError::InvalidArgument(format!(
            "state dir '{}' must not equal, be inside, or contain lower dir '{}'",
            canon_state.display(),
            canon_lower.display()
        )));
    }
    if let Some(m) = mnt {
        let canon_mnt = with_stale_recovery(m, || fs::canonicalize(m))?;
        if paths_overlap(&canon_state, &canon_mnt) {
            return Err(EpochError::InvalidArgument(format!(
                "state dir '{}' must not equal, be inside, or contain mountpoint '{}'",
                canon_state.display(),
                canon_mnt.display()
            )));
        }
    }
    Ok(canon_state)
}

/// Mounts pass-through `EpochFuseFs` at `mnt`, handles `SIGINT`/`SIGTERM`, writes `ready_file`, and runs until unmounted.
pub fn run_mount(lower: &Path, mnt: &Path, ws_id: &str, ready_file: Option<&Path>) -> Result<()> {
    run_session(
        || Ok(EpochFuseFs::new(lower.to_path_buf())),
        mnt,
        ws_id,
        ready_file,
    )
}

/// Mounts write-intercepted `EpochFuseFs` at `mnt`, handles `SIGINT`/`SIGTERM`, writes `ready_file`, and runs until unmounted.
pub fn run_mount_intercepted(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    cfg: InterceptConfig,
) -> Result<()> {
    run_session(
        || EpochFuseFs::with_interception(lower.to_path_buf(), journal, cas, cfg),
        mnt,
        ws_id,
        ready_file,
    )
}

fn run_session<F>(build_fs: F, mnt: &Path, ws_id: &str, ready_file: Option<&Path>) -> Result<()>
where
    F: FnOnce() -> Result<EpochFuseFs>,
{
    let mut sigset = SigSet::empty();
    sigset.add(Signal::SIGINT);
    sigset.add(Signal::SIGTERM);
    let mut old_mask = SigSet::empty();
    pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&sigset), Some(&mut old_mask))
        .map_err(|e| EpochError::Platform(format!("failed to block signals: {e}")))?;

    let fs_impl = match build_fs() {
        Ok(fs) => fs,
        Err(err) => {
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(err);
        }
    };

    let mut session = match Session::new(fs_impl, mnt, &mount_options(ws_id)) {
        Ok(s) => s,
        Err(e) => {
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(EpochError::Platform(format!(
                "failed to mount '{}': {e}",
                mnt.display()
            )));
        }
    };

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

    #[test]
    fn validate_state_dir_placement_checks_overlap_and_nonexistent_paths() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let lower = root.join("ws/lower");
        let mnt = root.join("ws/mnt");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt).unwrap();

        assert!(validate_state_dir_placement(&lower, &lower, None).is_err());
        assert!(validate_state_dir_placement(&lower.join("new/nested"), &lower, None).is_err());
        assert!(validate_state_dir_placement(&root.join("ws"), &lower, None).is_err());
        assert!(validate_state_dir_placement(&mnt, &lower, Some(&mnt)).is_err());
        assert!(validate_state_dir_placement(&mnt.join("sub"), &lower, Some(&mnt)).is_err());
        assert!(validate_state_dir_placement(&root.join("ws"), &lower, Some(&mnt)).is_err());
        assert!(
            validate_state_dir_placement(&root.join("state/missing/../inside"), &lower, Some(&mnt))
                .is_ok()
        );
        let sibling =
            validate_state_dir_placement(&root.join("state/new_ws/sub"), &lower, Some(&mnt))
                .unwrap();
        assert_eq!(sibling, root.join("state/new_ws/sub"));
    }
}
