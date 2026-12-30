//! Keeps `gc` and `purge` apart from everything that starts to refer to stored objects.
//!
//! What may be deleted is worked out from the history. An event committed after that could refer to an
//! object that is about to go: a restore, a write whose content is already stored, or a fork from an
//! old revision. The first two need the lock of their branch, so holding all of them is enough. A fork
//! needs none, since it also runs while its source is mounted; it takes [`ObjectUse`] instead.
//!
//! Order: `gc.lock`, branch locks, `snapshot.lock`, `commit.lock`. A caller that already has the lock
//! of a branch gets an error instead of waiting for another branch.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::fsutil;
use crate::model::{BranchId, EpochError, Result};
use crate::wal_meta::lock_branches_except;

const DIR_MODE: u32 = 0o700;
const WAIT: Duration = Duration::from_secs(60);

/// While held, no stored object is deleted. Can be held several times.
#[derive(Debug)]
pub(crate) struct ObjectUse {
    _gc: File,
}

impl ObjectUse {
    pub(crate) fn acquire(state_dir: &Path) -> Result<Self> {
        Ok(Self {
            _gc: lock(state_dir, WAIT, File::try_lock_shared)?,
        })
    }
}

/// While held, nothing new can refer to a stored object.
#[derive(Debug)]
pub(crate) struct ObjectDeletion {
    _gc: File,
    _branches: Vec<File>,
}

impl ObjectDeletion {
    /// `own` is the branch whose lock the caller holds. Fails with [`EpochError::Conflict`] if any
    /// other one is in use.
    pub(crate) fn acquire(state_dir: &Path, own: &BranchId) -> Result<Self> {
        Self::acquire_within(state_dir, own, WAIT)
    }

    /// Like [`Self::acquire`], but does not wait for a fork.
    pub(crate) fn try_acquire(state_dir: &Path, own: &BranchId) -> Result<Self> {
        Self::acquire_within(state_dir, own, Duration::ZERO)
    }

    fn acquire_within(state_dir: &Path, own: &BranchId, wait: Duration) -> Result<Self> {
        Ok(Self {
            _gc: lock(state_dir, wait, File::try_lock)?,
            _branches: lock_branches_except(state_dir, Some(own))?,
        })
    }
}

fn lock(
    state_dir: &Path,
    wait: Duration,
    try_lock: fn(&File) -> std::result::Result<(), TryLockError>,
) -> Result<File> {
    let dir = state_dir.join("wal");
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
        fsutil::open_nofollow(&mut opts);
    }
    let file = opts.open(dir.join("gc.lock"))?;
    let deadline = Instant::now() + wait;
    loop {
        match try_lock(&file) {
            Ok(()) => return Ok(file),
            Err(TryLockError::Error(err)) => return Err(EpochError::Io(err)),
            Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(TryLockError::WouldBlock) => {
                return Err(EpochError::Conflict(
                    "another process is forking from or cleaning up this workspace; try again later"
                        .into(),
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forks_exclude_deletion_and_not_each_other() {
        let dir = tempfile::TempDir::new().unwrap();
        let main = BranchId::new("main");
        let forks = [
            ObjectUse::acquire(dir.path()).unwrap(),
            ObjectUse::acquire(dir.path()).unwrap(),
        ];
        let busy = ObjectDeletion::try_acquire(dir.path(), &main).unwrap_err();
        assert!(matches!(busy, EpochError::Conflict(_)), "{busy}");
        drop(forks);
        ObjectDeletion::try_acquire(dir.path(), &main).unwrap();
    }
}
