//! Pure-Rust loopback FUSE filesystem engine (`zone_a`).

pub mod attribution;
pub mod fs;
pub mod handle;
pub mod inode;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use anyhow::Context;
use epoch_core::types::{EpochError, EpochResult};
pub use fuser::{BackgroundSession, MountOption, Notifier};

pub use attribution::{ProcessAttributionCache, VfsAuditLogger, VfsAuditRecord};
pub use fs::{EpochFuseFs, InvalCommand};
pub use handle::{OpenHandleTable, ReadObservation, ReadTelemetryCallback};
pub use inode::InodeTable;

const INVAL_WORKER_THREADS: usize = 8;

/// Configuration for mounting an EpochFS workspace over `/dev/fuse`.
#[derive(Debug, Clone)]
pub struct LoopbackMountConfig {
    pub workspace: PathBuf,
    pub mountpoint: PathBuf,
    pub allow_non_empty: bool,
    pub ready_file: Option<PathBuf>,
}

/// Verifies host `/dev/fuse` availability for pure-Rust FUSE mounting.
pub fn ensure_fuse_available() -> anyhow::Result<()> {
    if !Path::new("/dev/fuse").exists() {
        anyhow::bail!("/dev/fuse device node is not available on this host");
    }
    Ok(())
}

/// Returns unprivileged mount options (`FSName`, `RW`, `DefaultPermissions`).
///
/// Never passes `AllowOther` or `AutoUnmount` because `/etc/fuse.conf` may not
/// enable `user_allow_other` for unprivileged users.
pub fn default_mount_options() -> Vec<MountOption> {
    vec![
        MountOption::FSName("epochfs".to_string()),
        MountOption::RW,
        MountOption::DefaultPermissions,
    ]
}

/// Validates workspace & mountpoint directories before mounting.
pub fn validate_mount_config(cfg: &LoopbackMountConfig) -> EpochResult<()> {
    if !cfg.workspace.exists() {
        return Err(EpochError::InvalidArgument(format!(
            "workspace path does not exist: {}",
            cfg.workspace.display()
        )));
    }
    if !cfg.workspace.is_dir() {
        return Err(EpochError::InvalidArgument(format!(
            "workspace path is not a directory: {}",
            cfg.workspace.display()
        )));
    }
    if !cfg.mountpoint.exists() {
        return Err(EpochError::InvalidArgument(format!(
            "mountpoint path does not exist: {}",
            cfg.mountpoint.display()
        )));
    }
    if !cfg.mountpoint.is_dir() {
        return Err(EpochError::InvalidArgument(format!(
            "mountpoint path is not a directory: {}",
            cfg.mountpoint.display()
        )));
    }

    let canon_ws = cfg.workspace.canonicalize()?;
    let canon_mnt = cfg.mountpoint.canonicalize()?;
    if canon_ws == canon_mnt || canon_mnt.starts_with(&canon_ws) || canon_ws.starts_with(&canon_mnt)
    {
        return Err(EpochError::InvalidArgument(format!(
            "workspace '{}' and mountpoint '{}' must be disjoint directories",
            canon_ws.display(),
            canon_mnt.display()
        )));
    }

    if !cfg.allow_non_empty {
        let mut entries = std::fs::read_dir(&canon_mnt)?;
        if entries.next().is_some() {
            return Err(EpochError::InvalidArgument(format!(
                "mountpoint '{}' is not empty (pass --allow-non-empty to mount anyway)",
                canon_mnt.display()
            )));
        }
    }

    tracing::debug!(
        workspace = %canon_ws.display(),
        mountpoint = %canon_mnt.display(),
        "validated loopback mount config"
    );
    Ok(())
}

/// Mounts `fs` onto `cfg.mountpoint` using `fuser::Session` (spawning a 4-thread background
/// `epoch-fuse-inval` notification pool so `inval_inode` orders cleanly ahead of replies without
/// ever blocking the single-threaded FUSE loop) and writes `cfg.ready_file` if set.
pub fn spawn_loopback_mount(
    cfg: &LoopbackMountConfig,
    fs: EpochFuseFs,
) -> anyhow::Result<BackgroundSession> {
    ensure_fuse_available()?;
    validate_mount_config(cfg)?;

    let canon_mnt = cfg.mountpoint.canonicalize().with_context(|| {
        format!(
            "failed to canonicalize mountpoint '{}'",
            cfg.mountpoint.display()
        )
    })?;

    let init_signal = Arc::new((Mutex::new(false), Condvar::new()));
    let inval_tx_slot = Arc::clone(fs.inval_tx_slot());
    let fs = fs
        .with_mountpoint(canon_mnt)
        .with_init_signal(Arc::clone(&init_signal));

    let options = default_mount_options();
    let session_obj = fuser::Session::new(fs, &cfg.mountpoint, &options).with_context(|| {
        format!(
            "failed to mount EpochFS loopback FUSE on '{}'",
            cfg.mountpoint.display()
        )
    })?;

    let notifier = session_obj.notifier();
    let (inval_tx, inval_rx) = std::sync::mpsc::channel::<InvalCommand>();
    if let Ok(mut guard) = inval_tx_slot.lock() {
        *guard = Some(inval_tx);
    }
    let shared_rx = Arc::new(Mutex::new(inval_rx));
    for idx in 0..INVAL_WORKER_THREADS {
        let rx_clone = Arc::clone(&shared_rx);
        let notifier_clone = notifier.clone();
        std::thread::Builder::new()
            .name(format!("epoch-fuse-inval-{idx}"))
            .spawn(move || loop {
                let cmd = {
                    let Ok(guard) = rx_clone.lock() else {
                        break;
                    };
                    match guard.recv() {
                        Ok(c) => c,
                        Err(_) => break,
                    }
                };
                if let Some(armed_ack) = cmd.armed_ack {
                    let _ = armed_ack.send(());
                }
                if let Some(ref gate) = cmd.wait_for_reply {
                    let start = std::time::Instant::now();
                    while !gate.load(std::sync::atomic::Ordering::Acquire) {
                        if start.elapsed() > Duration::from_millis(10) {
                            break;
                        }
                        std::hint::spin_loop();
                    }
                }
                let _ = notifier_clone.inval_inode(cmd.ino, cmd.offset, cmd.len);
                if let Some(done_ack) = cmd.done_ack {
                    let _ = done_ack.send(());
                }
            })
            .context("failed to spawn epoch-fuse-inval background worker")?;
    }

    let session = session_obj.spawn().with_context(|| {
        format!(
            "failed to spawn EpochFS loopback FUSE session on '{}'",
            cfg.mountpoint.display()
        )
    })?;

    // Wait briefly for kernel FUSE_INIT handshake so ready_file reflects live readiness.
    let (lock, cvar) = &*init_signal;
    if let Ok(guard) = lock.lock() {
        if !*guard {
            let _ = cvar.wait_timeout_while(guard, Duration::from_secs(2), |ready| !*ready);
        }
    }

    if let Some(ref ready_path) = cfg.ready_file {
        write_ready_marker(ready_path)?;
    }

    Ok(session)
}

/// Writes `"ready\n"` atomically to `ready_path`.
pub fn write_ready_marker(ready_path: &Path) -> anyhow::Result<()> {
    if let Some(parent) = ready_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create parent directory for ready file '{}'",
                    ready_path.display()
                )
            })?;
        }
    }
    let tmp_name = format!(
        ".epoch_ready_{}_{}.tmp",
        std::process::id(),
        epoch_core::types::now_ms()
    );
    let tmp_path = ready_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.join(&tmp_name))
        .unwrap_or_else(|| PathBuf::from(&tmp_name));

    std::fs::write(&tmp_path, b"ready\n")?;
    std::fs::rename(&tmp_path, ready_path).with_context(|| {
        format!(
            "failed to publish readiness marker '{}'",
            ready_path.display()
        )
    })?;
    Ok(())
}

/// Helper converting standard `EpochError` values into negative errno for FUSE replies.
pub fn epoch_error_to_errno(err: &EpochError) -> libc::c_int {
    match err {
        EpochError::StaleMountGeneration => libc::ESTALE,
        EpochError::SensitiveFileBlocked => libc::EACCES,
        EpochError::NotFound(_) => libc::ENOENT,
        EpochError::InvalidArgument(_) => libc::EINVAL,
        _ => libc::EIO,
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn validate_mount_config_accepts_existing_dirs_and_rejects_non_empty_or_nested() -> Result<()> {
        let dir = tempdir()?;
        let ws = dir.path().join("ws");
        let mnt = dir.path().join("mnt");
        std::fs::create_dir_all(&ws)?;
        std::fs::create_dir_all(&mnt)?;
        let cfg = LoopbackMountConfig {
            workspace: ws.clone(),
            mountpoint: mnt.clone(),
            allow_non_empty: false,
            ready_file: None,
        };
        validate_mount_config(&cfg)?;

        // Non-empty mountpoint fails without allow_non_empty.
        std::fs::write(mnt.join("stale"), b"1")?;
        assert!(validate_mount_config(&cfg).is_err());

        let mut allowed_cfg = cfg.clone();
        allowed_cfg.allow_non_empty = true;
        validate_mount_config(&allowed_cfg)?;

        // Nested mountpoint inside workspace is rejected.
        let nested_mnt = ws.join("sub_mnt");
        std::fs::create_dir_all(&nested_mnt)?;
        let nested_cfg = LoopbackMountConfig {
            workspace: ws,
            mountpoint: nested_mnt,
            allow_non_empty: false,
            ready_file: None,
        };
        assert!(validate_mount_config(&nested_cfg).is_err());

        assert_eq!(
            epoch_error_to_errno(&EpochError::StaleMountGeneration),
            libc::ESTALE
        );
        Ok(())
    }
}
