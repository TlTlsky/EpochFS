//! Work-directory mutations that can be undone.
//!
//! `materialize` changes the work directory only through [`MutationLog`]. In reversible mode every
//! replaced or removed file is first kept under an internal `.epochfs-promote.undo.*` name, so
//! [`MutationLog::rollback`] can put the original inode back without depending on CAS or free space.
//! If the process dies half way, recovery treats these names like any other promotion residue.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use crate::fsutil;
use crate::model::{EpochError, Result};
use crate::staging::{
    PROMOTE_PREFIX, metadata_mode, remove_file_clearing_readonly, replace_file_atomic,
};

use super::materialize::MATERIALIZE_TMP_COUNTER;

#[derive(Debug)]
enum Undo {
    /// `path` did not exist before and holds a new file now.
    RemoveFile(PathBuf),
    /// The original of `path` is kept at `backup`.
    PutBack { backup: PathBuf, path: PathBuf },
    /// `path` did not exist before and is a new directory now.
    RemoveDir(PathBuf),
    /// An empty directory was removed.
    CreateDir { path: PathBuf, mode: u32 },
    /// The mode of `path` was changed in place.
    SetMode { path: PathBuf, mode: u32 },
}

/// Executes and, in reversible mode, records mutations of one work directory.
#[derive(Debug, Default)]
pub(super) struct MutationLog {
    reversible: bool,
    undo: Vec<Undo>,
    /// Original path -> where its previous content is kept now.
    kept: HashMap<PathBuf, PathBuf>,
}

impl MutationLog {
    /// A log that can undo everything. The caller must end it with `finish` or `rollback`.
    pub(super) fn reversible() -> Self {
        Self {
            reversible: true,
            ..Self::default()
        }
    }

    /// A log for callers that discard or re-converge the work directory themselves after an error.
    pub(super) fn irreversible() -> Self {
        Self::default()
    }

    /// Where the content that `path` had at the start can be read now.
    pub(super) fn original_location<'a>(&'a self, path: &'a Path) -> &'a Path {
        self.kept.get(path).map_or(path, PathBuf::as_path)
    }

    /// Whether removing a file keeps it under `backup_dir`, which must then be writable.
    pub(super) const fn needs_backup_dir(&self) -> bool {
        self.reversible
    }

    /// Removes a file or symlink. `backup_dir` must outlive all removals of this log.
    pub(super) fn remove_file(&mut self, path: &Path, backup_dir: &Path) -> Result<()> {
        fault::hit()?;
        if !self.reversible {
            return Ok(remove_file_clearing_readonly(path)?);
        }
        let backup = undo_path(backup_dir);
        fs::rename(path, &backup)?;
        self.record_kept(path, backup);
        Ok(())
    }

    /// Atomically renames `tmp` over `dst`, which may or may not exist.
    pub(super) fn replace_file(&mut self, tmp: &Path, dst: &Path) -> Result<()> {
        fault::hit()?;
        if self.reversible {
            match fs::symlink_metadata(dst) {
                Ok(_) => {
                    let backup = undo_path(dst.parent().unwrap_or_else(|| Path::new(".")));
                    // A link keeps `dst` present throughout. Where links are refused, a rename does.
                    if fs::hard_link(dst, &backup).is_err() {
                        fs::rename(dst, &backup)?;
                    }
                    self.record_kept(dst, backup);
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    self.undo.push(Undo::RemoveFile(dst.to_path_buf()));
                }
                Err(e) => return Err(EpochError::Io(e)),
            }
            fault::hit()?;
        }
        Ok(replace_file_atomic(tmp, dst)?)
    }

    pub(super) fn create_dir(&mut self, path: &Path) -> Result<()> {
        fault::hit()?;
        fs::create_dir(path)?;
        if self.reversible {
            self.undo.push(Undo::RemoveDir(path.to_path_buf()));
        }
        Ok(())
    }

    /// Removes an empty directory; returns `false` when it is not empty.
    pub(super) fn remove_empty_dir(&mut self, path: &Path) -> Result<bool> {
        fault::hit()?;
        let mode = metadata_mode(&fs::symlink_metadata(path)?);
        match fs::remove_dir(path) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::DirectoryNotEmpty => return Ok(false),
            Err(e) => return Err(EpochError::Io(e)),
        }
        if self.reversible {
            self.undo.push(Undo::CreateDir {
                path: path.to_path_buf(),
                mode,
            });
        }
        Ok(true)
    }

    /// Changes the mode of `path` in place. For files the caller must have ruled out shared links.
    pub(super) fn set_mode(&mut self, path: &Path, mode: u32) -> Result<()> {
        fault::hit()?;
        let old = metadata_mode(&fs::symlink_metadata(path)?);
        if self.reversible && old != mode & 0o7777 {
            self.undo.push(Undo::SetMode {
                path: path.to_path_buf(),
                mode: old,
            });
        }
        fsutil::set_path_mode(path, mode)
    }

    /// Deletes the kept originals once the change is committed. A leftover is harmless: it is
    /// hidden from every view and the next recovery cleans it up.
    pub(super) fn finish(self) {
        for entry in self.undo {
            if let Undo::PutBack { backup, .. } = entry
                && let Some(parent) = backup.parent()
            {
                let _ = fault::hit_ending();
                let _guard = fsutil::TempWritableDirGuard::acquire(parent);
                let _ = remove_file_clearing_readonly(&backup);
            }
        }
    }

    /// Undoes everything in reverse order. Keeps going after a failure so that as much as possible
    /// is put back, and then reports the first failure.
    pub(super) fn rollback(self) -> Result<()> {
        let mut first_err = None;
        let mut touched = BTreeSet::new();
        for entry in self.undo.into_iter().rev() {
            if let Undo::RemoveFile(path)
            | Undo::PutBack { path, .. }
            | Undo::RemoveDir(path)
            | Undo::CreateDir { path, .. } = &entry
                && let Some(parent) = path.parent()
            {
                touched.insert(parent.to_path_buf());
            }
            if let Err(e) = undo_one(entry) {
                first_err.get_or_insert(e);
            }
        }
        for dir in touched {
            match fsutil::fsync_dir(&dir) {
                Err(EpochError::Io(e)) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    first_err.get_or_insert(e);
                }
                Ok(()) => {}
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    fn record_kept(&mut self, path: &Path, backup: PathBuf) {
        self.kept
            .entry(path.to_path_buf())
            .or_insert_with(|| backup.clone());
        self.undo.push(Undo::PutBack {
            backup,
            path: path.to_path_buf(),
        });
    }
}

fn undo_one(entry: Undo) -> Result<()> {
    fault::hit_ending()?;
    match entry {
        Undo::RemoveFile(path) => match remove_file_clearing_readonly(&path) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(EpochError::Io(e)),
            _ => Ok(()),
        },
        Undo::PutBack { backup, path } => {
            replace_file_atomic(&backup, &path)?;
            // Renaming one link of an inode over another is a no-op that leaves both names.
            match remove_file_clearing_readonly(&backup) {
                Err(e) if e.kind() != ErrorKind::NotFound => Err(EpochError::Io(e)),
                _ => Ok(()),
            }
        }
        Undo::RemoveDir(path) => Ok(fs::remove_dir(&path)?),
        Undo::CreateDir { path, mode } => {
            fs::create_dir(&path)?;
            fsutil::set_path_mode(&path, mode)
        }
        Undo::SetMode { path, mode } => fsutil::set_path_mode(&path, mode),
    }
}

fn undo_path(dir: &Path) -> PathBuf {
    let seq = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    dir.join(format!("{PROMOTE_PREFIX}undo.{}.{seq}", std::process::id()))
}

#[test]
fn w1_rollback_restores_readonly_original_and_keeps_hardlink_protected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file");
    let alias = dir.path().join("alias");
    let tmp = dir.path().join("new");
    fs::write(&path, b"original").unwrap();
    fs::hard_link(&path, &alias).unwrap();
    fsutil::set_path_mode(&path, 0o444).unwrap();
    for restore in [true, false] {
        let mut log = MutationLog::reversible();
        fs::write(&tmp, b"replacement").unwrap();
        fsutil::set_path_mode(&tmp, 0o444).unwrap();
        log.replace_file(&tmp, &path).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"replacement");
        assert!(fs::metadata(&alias).unwrap().permissions().readonly());
        if restore {
            log.rollback().unwrap();
            assert_eq!(fs::read(&path).unwrap(), b"original");
        } else {
            log.finish();
            assert_eq!(fs::read(&path).unwrap(), b"replacement");
        }
        assert_eq!(fs::read(&alias).unwrap(), b"original");
        for name in [&path, &alias] {
            assert!(fs::metadata(name).unwrap().permissions().readonly());
        }
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}

/// Fault injection for unit tests: fail, or die, at the n-th mutation on this thread.
#[cfg(not(all(test, unix)))]
mod fault {
    use crate::model::Result;

    pub(super) const fn hit() -> Result<()> {
        Ok(())
    }

    pub(super) const fn hit_ending() -> Result<()> {
        Ok(())
    }
}

#[cfg(all(test, unix))]
pub(super) mod fault {
    use std::cell::Cell;

    use crate::model::{EpochError, Result};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(in crate::version) enum Fault {
        /// The mutation returns an I/O error (ENOSPC).
        Error,
        /// The thread unwinds without any cleanup, which leaves the same state as SIGKILL.
        Crash,
    }

    #[derive(Clone, Copy, Default)]
    struct Plan {
        apply: Option<(usize, Fault)>,
        ending: Option<(usize, Fault)>,
    }

    thread_local! {
        static PLAN: Cell<Plan> = const { Cell::new(Plan { apply: None, ending: None }) };
    }

    /// Arms faults at the given 1-based mutation counts, and at the given steps of
    /// `rollback` or `finish`.
    pub(in crate::version) fn arm(apply: Option<(usize, Fault)>, ending: Option<(usize, Fault)>) {
        PLAN.set(Plan { apply, ending });
    }

    /// Disarms and returns whether the two faults had fired.
    pub(in crate::version) fn disarm() -> (bool, bool) {
        let plan = PLAN.take();
        let fired = |slot: Option<(usize, Fault)>| slot.is_some_and(|(left, _)| left == 0);
        (fired(plan.apply), fired(plan.ending))
    }

    fn count_down(slot: &mut Option<(usize, Fault)>) -> Option<Fault> {
        let (left, fault) = slot.as_mut()?;
        if *left == 0 {
            return None;
        }
        *left -= 1;
        (*left == 0).then_some(*fault)
    }

    fn fire(pick: fn(&mut Plan) -> &mut Option<(usize, Fault)>) -> Result<()> {
        let mut plan = PLAN.get();
        let fault = count_down(pick(&mut plan));
        PLAN.set(plan);
        match fault {
            None => Ok(()),
            Some(Fault::Error) => Err(EpochError::Io(std::io::Error::from(
                std::io::ErrorKind::StorageFull,
            ))),
            Some(Fault::Crash) => std::panic::panic_any("injected crash"),
        }
    }

    pub(super) fn hit() -> Result<()> {
        fire(|p| &mut p.apply)
    }

    pub(super) fn hit_ending() -> Result<()> {
        fire(|p| &mut p.ending)
    }
}
