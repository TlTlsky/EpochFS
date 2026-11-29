//! Day 3 (§7.1, §5.3.2): Per-handle staging manager under `<state_dir>/staging/`.
//!
//! Ensures staged writes stay isolated in `<fh>.stage` until `flush`/`fsync`/`release`,
//! then promotes bytes atomically to `lower_dir` via `<lower_parent>/.epochfs-promote.<pid>.<seq>`
//! so `<fh>.stage`, `lower_path`, and CAS remain three distinct inodes.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use epochfs_core::cas::{CasStore, PutOutcome};
use epochfs_core::ensure_private_dir;
use epochfs_core::model::{ContentHash, EpochError, Result};
use nix::sys::stat::futimens;
use nix::sys::time::TimeSpec;

const STAGE_COPY_BUF: usize = 64 * 1024;
const PROMOTE_PREFIX: &str = ".epochfs-promote.";

/// Returns `true` if `name` is an internal EpochFS promotion temporary file name.
#[must_use]
pub fn is_internal_promote_name(name: &str) -> bool {
    name.starts_with(PROMOTE_PREFIX)
}

/// Manages `<state_dir>/staging/` and generates unique file-handle and promotion IDs.
#[derive(Debug)]
pub struct StagingManager {
    staging_dir: PathBuf,
    promote_seq: AtomicU64,
    next_fh: AtomicU64,
}

impl StagingManager {
    /// Opens or creates `<state_dir>/staging` (`0700`) and removes leftover `*.stage` files.
    pub fn open(state_dir: &Path) -> Result<Self> {
        let staging_dir = state_dir.join("staging");
        ensure_private_dir(&staging_dir, 0o700)?;
        clean_leftover_stage_files(&staging_dir)?;
        Ok(Self {
            staging_dir,
            promote_seq: AtomicU64::new(1),
            next_fh: AtomicU64::new(1),
        })
    }

    /// Allocates a globally unique file-handle ID across all views sharing this `StagingManager`.
    #[must_use]
    pub fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the `<state_dir>/staging` directory path.
    #[must_use]
    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    fn stage_path(&self, fh: u64) -> PathBuf {
        self.staging_dir.join(format!("{fh}.stage"))
    }

    fn next_promote_seq(&self) -> u64 {
        self.promote_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Creates an empty `<fh>.stage` file (`0600`, `O_NOFOLLOW | O_CLOEXEC`).
    pub fn create_empty(&self, fh: u64, append_mode: bool, mode: u32) -> io::Result<StagedFile> {
        let path = self.stage_path(fh);
        let _ = remove_if_exists(&path);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)?;
        Ok(StagedFile {
            path,
            file,
            staged_len: 0,
            append_mode,
            mode: mode & 0o7777,
        })
    }

    /// Lazily materializes `<fh>.stage` as a copy-on-write snapshot of `lower_file`.
    pub fn materialize_from_file(
        &self,
        fh: u64,
        lower_file: &File,
        append_mode: bool,
    ) -> io::Result<StagedFile> {
        let meta = lower_file.metadata()?;
        let mode = meta.mode() & 0o7777;
        let path = self.stage_path(fh);
        let _ = remove_if_exists(&path);
        let mut stage_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)?;

        let mut buf = [0u8; STAGE_COPY_BUF];
        let mut offset = 0u64;
        loop {
            match lower_file.read_at(&mut buf, offset) {
                Ok(0) => break,
                Ok(n) => {
                    if let Err(err) = stage_file.write_all(&buf[..n]) {
                        drop(stage_file);
                        let _ = fs::remove_file(&path);
                        return Err(err);
                    }
                    offset += n as u64;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    drop(stage_file);
                    let _ = fs::remove_file(&path);
                    return Err(err);
                }
            }
        }

        Ok(StagedFile {
            path,
            file: stage_file,
            staged_len: offset,
            append_mode,
            mode,
        })
    }

    /// Atomically truncates or extends `target_path` to `new_len` via `.epochfs-promote.<pid>.<seq>`.
    pub fn atomic_truncate_file(
        &self,
        target_path: &Path,
        new_len: u64,
        mode: u32,
        fsync: bool,
    ) -> io::Result<()> {
        self.atomic_truncate_file_inner(target_path, new_len, mode, fsync, None, None)?;
        Ok(())
    }

    /// Atomically truncates or extends `target_path` to `new_len` while persisting the resulting
    /// payload in `cas`, falling back to `before_hash` when `target_path` is unreadable.
    pub fn atomic_truncate_with_cas(
        &self,
        target_path: &Path,
        new_len: u64,
        mode: u32,
        fsync: bool,
        cas: &CasStore,
        before_hash: Option<&ContentHash>,
    ) -> io::Result<PutOutcome> {
        let outcome = self.atomic_truncate_file_inner(
            target_path,
            new_len,
            mode,
            fsync,
            Some(cas),
            before_hash,
        )?;
        Ok(outcome.expect("CAS put outcome present when cas is Some"))
    }

    fn atomic_truncate_file_inner(
        &self,
        target_path: &Path,
        new_len: u64,
        mode: u32,
        fsync: bool,
        cas: Option<&CasStore>,
        before_hash: Option<&ContentHash>,
    ) -> io::Result<Option<PutOutcome>> {
        let parent = target_path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "target_path must have a parent directory",
            )
        })?;
        let src_meta = fs::symlink_metadata(target_path)?;
        if src_meta.file_type().is_symlink() {
            return Err(io::Error::from_raw_os_error(libc::ELOOP));
        }
        let src_len = src_meta.len();
        let copy_len = src_len.min(new_len);
        let src = if copy_len > 0 {
            match OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(target_path)
            {
                Ok(file) => Some(file),
                Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                    if let (Some(cas_ref), Some(hash)) = (cas, before_hash) {
                        Some(cas_ref.open_object(hash).map_err(epoch_error_to_io)?)
                    } else {
                        return Err(err);
                    }
                }
                Err(err) => return Err(err),
            }
        } else {
            None
        };
        let target_mode = mode & 0o7777;
        let initial_mode = if cas.is_some() {
            target_mode | 0o400
        } else {
            target_mode
        };
        let seq = self.next_promote_seq();
        let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq}", std::process::id()));
        let mut tmp_guard = PromoteTmpGuard {
            path: Some(tmp_path.clone()),
        };

        let mut tmp_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(initial_mode)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&tmp_path)?;
        if (tmp_file.metadata()?.mode() & 0o7777) != initial_mode {
            tmp_file.set_permissions(fs::Permissions::from_mode(initial_mode))?;
        }

        let mut offset = 0u64;
        if let Some(ref src_file) = src {
            let mut buf = [0u8; STAGE_COPY_BUF];
            while offset < copy_len {
                let want = ((copy_len - offset) as usize).min(STAGE_COPY_BUF);
                match src_file.read_at(&mut buf[..want], offset) {
                    Ok(0) => break,
                    Ok(n) => {
                        tmp_file.write_all(&buf[..n])?;
                        offset += n as u64;
                    }
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => return Err(err),
                }
            }
        }
        if new_len > offset {
            tmp_file.set_len(new_len)?;
        }
        if fsync {
            tmp_file.sync_all()?;
        }
        let outcome = if let Some(cas_ref) = cas {
            Some(cas_ref.put_file(&tmp_path).map_err(epoch_error_to_io)?)
        } else {
            None
        };
        if (tmp_file.metadata()?.mode() & 0o7777) != target_mode {
            tmp_file.set_permissions(fs::Permissions::from_mode(target_mode))?;
            if cas.is_some() && fsync {
                tmp_file.sync_all()?;
            }
        }
        drop(tmp_file);
        drop(src);

        fs::rename(&tmp_path, target_path)?;
        tmp_guard.path = None;

        if fsync {
            let dir_file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(parent)?;
            dir_file.sync_all()?;
        }
        Ok(outcome)
    }
}

/// Per-handle isolated staging file backed by `<state_dir>/staging/<fh>.stage`.
#[derive(Debug)]
pub struct StagedFile {
    path: PathBuf,
    file: File,
    staged_len: u64,
    append_mode: bool,
    mode: u32,
}

impl StagedFile {
    /// Returns the underlying stage file descriptor.
    #[must_use]
    pub fn file(&self) -> &File {
        &self.file
    }

    /// Returns the `<fh>.stage` file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the tracked byte length of the staged file.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.staged_len
    }

    /// Returns `true` when the staged file is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.staged_len == 0
    }

    /// Returns the POSIX permission mode bits (`0o7777` masked).
    #[must_use]
    pub const fn mode(&self) -> u32 {
        self.mode
    }

    /// Updates the tracked POSIX permission mode bits for promotion.
    pub fn set_mode(&mut self, mode: u32) {
        self.mode = mode & 0o7777;
    }

    /// Returns `true` if `O_APPEND` semantics are active for this handle.
    #[must_use]
    pub const fn append_mode(&self) -> bool {
        self.append_mode
    }

    /// Reads up to `size` bytes starting at `offset` from `<fh>.stage`.
    pub fn read_at(&self, offset: u64, size: u32) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; size as usize];
        let mut total = 0usize;
        while total < buf.len() {
            match self.file.read_at(&mut buf[total..], offset + total as u64) {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        buf.truncate(total);
        Ok(buf)
    }

    /// Writes `data` at `offset` (or at `staged_len` when `append_mode` is `true`).
    pub fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<usize> {
        let write_offset = if self.append_mode {
            self.staged_len
        } else {
            offset
        };
        let mut written = 0usize;
        while written < data.len() {
            match self
                .file
                .write_at(&data[written..], write_offset + written as u64)
            {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "short write to staging file",
                    ));
                }
                Ok(n) => written += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        let end = write_offset + written as u64;
        if end > self.staged_len {
            self.staged_len = end;
        }
        Ok(written)
    }

    /// Truncates or extends `<fh>.stage` to `new_len` bytes.
    pub fn set_len(&mut self, new_len: u64) -> io::Result<()> {
        self.file.set_len(new_len)?;
        self.staged_len = new_len;
        Ok(())
    }

    /// Flushes `<fh>.stage` file data/metadata to disk.
    pub fn sync(&self, datasync: bool) -> io::Result<()> {
        if datasync {
            self.file.sync_data()
        } else {
            self.file.sync_all()
        }
    }

    /// Stores the staged payload into `cas` via `put_file`, returning the [`PutOutcome`].
    pub fn store_in_cas(&self, cas: &CasStore) -> Result<PutOutcome> {
        cas.put_file(&self.path)
    }

    /// Atomically promotes `<fh>.stage` over `lower_path` via
    /// `<lower_parent>/.epochfs-promote.<pid>.<seq>`, keeping `<fh>.stage` intact as a
    /// distinct inode so post-flush writes on shared fds never mutate `lower_path`.
    pub fn promote_to_lower(
        &self,
        mgr: &StagingManager,
        lower_path: &Path,
        eff_mode: Option<u32>,
        fsync: bool,
        atime: Option<TimeSpec>,
        mtime: Option<TimeSpec>,
    ) -> io::Result<()> {
        let lower_parent = lower_path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "lower_path must have a parent directory",
            )
        })?;
        let target_mode = eff_mode.unwrap_or(self.mode) & 0o7777;
        let seq = mgr.next_promote_seq();
        let tmp_path = lower_parent.join(format!("{PROMOTE_PREFIX}{}.{seq}", std::process::id()));

        let mut tmp_guard = PromoteTmpGuard {
            path: Some(tmp_path.clone()),
        };

        let mut tmp_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(target_mode)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&tmp_path)?;

        let actual_mode = tmp_file.metadata()?.mode() & 0o7777;
        if actual_mode != target_mode {
            tmp_file.set_permissions(fs::Permissions::from_mode(target_mode))?;
        }

        let mut buf = [0u8; STAGE_COPY_BUF];
        let mut offset = 0u64;
        loop {
            match self.file.read_at(&mut buf, offset) {
                Ok(0) => break,
                Ok(n) => {
                    tmp_file.write_all(&buf[..n])?;
                    offset += n as u64;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }

        if atime.is_some() || mtime.is_some() {
            let at = atime.unwrap_or(TimeSpec::UTIME_OMIT);
            let mt = mtime.unwrap_or(TimeSpec::UTIME_OMIT);
            futimens(tmp_file.as_raw_fd(), &at, &mt)
                .map_err(|e| io::Error::from_raw_os_error(e as i32))?;
        }

        if fsync {
            tmp_file.sync_all()?;
        }
        drop(tmp_file);

        fs::rename(&tmp_path, lower_path)?;
        tmp_guard.path = None;

        if fsync {
            let dir_file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(lower_parent)?;
            dir_file.sync_all()?;
        }
        Ok(())
    }

    /// Removes `<fh>.stage` from disk.
    pub fn discard(mut self) -> io::Result<()> {
        let path = std::mem::take(&mut self.path);
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        remove_if_exists(&path)
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.path.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct PromoteTmpGuard {
    path: Option<PathBuf>,
}

impl Drop for PromoteTmpGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

pub(crate) fn epoch_error_to_io(err: EpochError) -> io::Error {
    match err {
        EpochError::Io(e) => e,
        other => io::Error::other(other.to_string()),
    }
}

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn clean_leftover_stage_files(staging_dir: &Path) -> Result<()> {
    for entry in fs::read_dir(staging_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("stage")
            && entry.file_type()?.is_file()
        {
            remove_if_exists(&path).map_err(EpochError::Io)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use epochfs_core::cas::CasConfig;
    use epochfs_core::model::ContentHash;
    use std::os::unix::fs::symlink;

    #[test]
    fn open_cleans_leftover_stage_files_and_enforces_0700() {
        let dir = tempfile::TempDir::new().unwrap();
        let stage_dir = dir.path().join("staging");
        fs::create_dir_all(&stage_dir).unwrap();
        fs::write(stage_dir.join("11.stage"), b"stale").unwrap();
        fs::write(stage_dir.join("keep.txt"), b"unrelated").unwrap();

        let mgr = StagingManager::open(dir.path()).unwrap();
        assert_eq!(
            fs::metadata(mgr.staging_dir())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert!(!stage_dir.join("11.stage").exists());
        assert!(stage_dir.join("keep.txt").exists());
    }

    #[test]
    fn open_rejects_symlinked_staging_dir() {
        let dir = tempfile::TempDir::new().unwrap();
        let target = dir.path().join("real_target");
        fs::create_dir(&target).unwrap();
        symlink(&target, dir.path().join("staging")).unwrap();

        assert!(StagingManager::open(dir.path()).is_err());
    }

    #[test]
    fn append_mode_ignores_stale_kernel_offset_and_promotes_separate_inodes() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let lower_path = lower_dir.join("notes.txt");
        fs::write(&lower_path, b"v1\n").unwrap();

        let mgr = StagingManager::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        let lower_file = File::open(&lower_path).unwrap();
        let mut staged = mgr.materialize_from_file(7, &lower_file, true).unwrap();
        assert_eq!(staged.len(), 3);
        assert_eq!(
            fs::metadata(staged.path()).unwrap().permissions().mode() & 0o777,
            0o600
        );

        // Even with offset=0 (typical under FOPEN_DIRECT_IO + O_APPEND), append_mode appends at staged_len.
        staged.write_at(0, b"line2\n").unwrap();
        staged.write_at(1, b"line3\n").unwrap();
        assert_eq!(staged.len(), 15);
        assert_eq!(staged.read_at(0, 64).unwrap(), b"v1\nline2\nline3\n");

        // Lower file remains untouched before promotion.
        assert_eq!(fs::read(&lower_path).unwrap(), b"v1\n");

        // Promote to lower and store in CAS: verify 3 distinct inodes!
        let cas_out = staged.store_in_cas(&cas).unwrap();
        assert_eq!(cas_out.hash, ContentHash::of(b"v1\nline2\nline3\n"));
        staged
            .promote_to_lower(
                &mgr,
                &lower_path,
                Some(0o640),
                true,
                Some(TimeSpec::new(1_700_000_111, 0)),
                Some(TimeSpec::new(1_700_000_222, 0)),
            )
            .unwrap();

        let lower_meta = fs::metadata(&lower_path).unwrap();
        assert_eq!(lower_meta.permissions().mode() & 0o777, 0o640);
        assert_eq!(lower_meta.atime(), 1_700_000_111);
        assert_eq!(lower_meta.mtime(), 1_700_000_222);
        assert_eq!(fs::read(&lower_path).unwrap(), b"v1\nline2\nline3\n");

        let stage_ino = fs::metadata(staged.path()).unwrap().ino();
        let lower_ino = fs::metadata(&lower_path).unwrap().ino();
        let cas_ino = fs::metadata(cas.object_path(&cas_out.hash)).unwrap().ino();
        assert_ne!(stage_ino, lower_ino);
        assert_ne!(stage_ino, cas_ino);
        assert_ne!(lower_ino, cas_ino);

        // Post-flush write on the same staged handle must NOT mutate the already promoted lower_path or CAS!
        staged.write_at(0, b"post-flush\n").unwrap();
        assert_eq!(fs::read(&lower_path).unwrap(), b"v1\nline2\nline3\n");
        assert_eq!(cas.get(&cas_out.hash).unwrap(), b"v1\nline2\nline3\n");

        let stage_path = staged.path().to_path_buf();
        staged.discard().unwrap();
        assert!(!stage_path.exists());
    }

    #[test]
    fn create_empty_and_set_len_work() {
        let dir = tempfile::TempDir::new().unwrap();
        let mgr = StagingManager::open(dir.path()).unwrap();

        let mut staged = mgr.create_empty(99, false, 0o644).unwrap();
        staged.write_at(0, b"abcdef").unwrap();
        assert_eq!(staged.len(), 6);
        staged.set_len(3).unwrap();
        assert_eq!(staged.len(), 3);
        assert_eq!(staged.read_at(0, 16).unwrap(), b"abc");
        staged.set_len(5).unwrap();
        assert_eq!(staged.len(), 5);
        assert_eq!(staged.read_at(0, 16).unwrap(), b"abc\0\0");
    }

    #[test]
    fn atomic_truncate_with_cas_supports_unreadable_modes() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();

        let mgr = StagingManager::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        let p200 = lower_dir.join("mode200.bin");
        fs::write(&p200, b"0123456789").unwrap();
        let seed_out = cas.put_file(&p200).unwrap();
        fs::set_permissions(&p200, fs::Permissions::from_mode(0o200)).unwrap();

        let shrink_out = mgr
            .atomic_truncate_with_cas(&p200, 4, 0o200, true, &cas, Some(&seed_out.hash))
            .unwrap();
        assert_eq!(shrink_out.size, 4);
        assert_eq!(shrink_out.hash, ContentHash::of(b"0123"));
        assert_eq!(
            fs::metadata(&p200).unwrap().permissions().mode() & 0o7777,
            0o200
        );
        assert_eq!(cas.get(&shrink_out.hash).unwrap(), b"0123");
        fs::set_permissions(&p200, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(fs::read(&p200).unwrap(), b"0123");

        let p000 = lower_dir.join("mode000.bin");
        fs::write(&p000, b"").unwrap();
        fs::set_permissions(&p000, fs::Permissions::from_mode(0o000)).unwrap();
        let ext_out = mgr
            .atomic_truncate_with_cas(&p000, 5, 0o000, true, &cas, None)
            .unwrap();
        assert_eq!(ext_out.size, 5);
        assert_eq!(ext_out.hash, ContentHash::of(b"\0\0\0\0\0"));
        assert_eq!(
            fs::metadata(&p000).unwrap().permissions().mode() & 0o7777,
            0o000
        );
        assert_eq!(cas.get(&ext_out.hash).unwrap(), b"\0\0\0\0\0");
    }

    #[test]
    fn alloc_fh_is_globally_unique_and_starts_at_one() {
        use std::collections::HashSet;
        use std::sync::Arc;
        use std::thread;

        let dir = tempfile::TempDir::new().unwrap();
        let mgr = Arc::new(StagingManager::open(dir.path()).unwrap());
        assert_eq!(mgr.alloc_fh(), 1);
        assert_eq!(mgr.alloc_fh(), 2);

        let threads: Vec<_> = (0..8)
            .map(|_| {
                let m = Arc::clone(&mgr);
                thread::spawn(move || {
                    let mut ids = Vec::with_capacity(64);
                    for _ in 0..64 {
                        let fh = m.alloc_fh();
                        let mut st = m.create_empty(fh, false, 0o600).unwrap();
                        st.write_at(0, format!("fh={fh}").as_bytes()).unwrap();
                        assert_eq!(st.read_at(0, 32).unwrap(), format!("fh={fh}").as_bytes());
                        st.discard().unwrap();
                        ids.push(fh);
                    }
                    ids
                })
            })
            .collect();

        let mut seen = HashSet::from([1u64, 2u64]);
        for t in threads {
            for fh in t.join().unwrap() {
                assert!(seen.insert(fh), "duplicate fh allocated: {fh}");
            }
        }
        assert_eq!(seen.len(), 2 + 8 * 64);
    }
}
