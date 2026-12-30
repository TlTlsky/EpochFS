//! Running the user's test command on a private copy of the merge result.
//!
//! The copy shares no inode with the work directories or the object store: a test may write to any
//! file it finds. It is not a sandbox, though. The command runs with the rights of the user and
//! executes code from the source branch.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crate::cas::CasStore;
use crate::model::{EpochError, FileKind, RelPath, Result, TreeDeltaEntry, TreeItemSnapshot};
use crate::version::deltas::find_mismatches;
use crate::{failpoint, fsutil};

use super::tree::Tree;

const DIR_MODE: u32 = 0o700;
const POLL: Duration = Duration::from_millis(20);

/// The test to run before a merge is committed.
#[derive(Debug, Clone)]
pub struct TestSpec {
    /// Passed to the shell. Comes from the user, never from a file of the workspace: otherwise the
    /// branch being merged could decide what runs.
    pub command: String,
    pub timeout: Duration,
    /// Ignored paths of the target, such as `node_modules`, that the test needs.
    pub copy_paths: Vec<RelPath>,
}

/// Private files of one merge in `<state_dir>/merge/`, locked for as long as this exists.
pub(super) struct Scratch {
    dir: PathBuf,
    id: String,
    _lock: File,
    keep_copy: bool,
}

impl Scratch {
    /// Also removes what earlier merges left behind, unless they are still running.
    pub(super) fn create(state_dir: &Path, id: &str) -> Result<Self> {
        // Absolute, because the user is told where the copy is.
        let dir = std::path::absolute(state_dir)?.join("merge");
        fsutil::ensure_private_dir(&dir, DIR_MODE)?;
        remove_left_overs(&dir)?;
        let lock = open_lock(&dir.join(format!("{id}.lock")))?;
        lock.try_lock()
            .map_err(|e| EpochError::Io(io::Error::from(e)))?;
        Ok(Self {
            dir,
            id: id.to_owned(),
            _lock: lock,
            keep_copy: false,
        })
    }

    fn copy_dir(&self) -> PathBuf {
        self.dir.join(&self.id)
    }

    /// Leaves the copy for the user to look at. The next merge removes it.
    pub(super) fn keep_copy(&mut self) -> PathBuf {
        self.keep_copy = true;
        self.copy_dir()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fsutil::remove_if_exists(&self.dir.join(format!("{}.json", self.id)));
        if !self.keep_copy {
            let _ = remove_tree(&self.copy_dir());
            let _ = fsutil::remove_if_exists(&self.dir.join(format!("{}.lock", self.id)));
        }
    }
}

fn open_lock(path: &Path) -> Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    fsutil::open_nofollow(&mut opts);
    Ok(opts.open(path)?)
}

fn remove_left_overs(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_none_or(|ext| ext != "lock") {
            continue;
        }
        let Ok(lock) = open_lock(&path) else { continue };
        if lock.try_lock().is_ok() {
            // The lock file goes last, so that an interrupted cleanup is finished next time.
            remove_tree(&path.with_extension(""))?;
            fsutil::remove_if_exists(&path.with_extension("json"))?;
            fsutil::remove_if_exists(&path)?;
        }
    }
    Ok(())
}

fn remove_tree(dir: &Path) -> Result<()> {
    if fs::symlink_metadata(dir).is_err() {
        return Ok(());
    }
    fsutil::make_dir_writable_recursive(dir)?;
    Ok(fs::remove_dir_all(dir)?)
}

/// How a test ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Ended {
    Exited(i32),
    /// Killed by a signal, so there is no exit code.
    Signal,
    TimedOut,
}

/// Runs `spec` on a copy of `result`. The output of the command goes to stderr.
///
/// `work_dir` is the target; it provides `spec.copy_paths` and contents that are too large for CAS.
pub(super) fn run_test(
    scratch: &Scratch,
    spec: &TestSpec,
    result: &Tree,
    cas: &CasStore,
    work_dir: &Path,
) -> Result<Ended> {
    let copy = scratch.copy_dir();
    remove_tree(&copy)?;
    fsutil::ensure_private_dir(&copy, DIR_MODE)?;
    build_copy(&copy, result, cas, work_dir)?;
    fsutil::with_readable_dirs(&copy, || verify_copy(&copy, result))?;
    for path in &spec.copy_paths {
        let to = copy.join(path.as_str());
        if fs::symlink_metadata(&to).is_ok() {
            return Err(EpochError::InvalidArgument(format!(
                "'{path}' is part of the merge result and cannot be copied over it"
            )));
        }
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent)?;
        }
        copy_recursively(&work_dir.join(path.as_str()), &to).map_err(|e| {
            EpochError::Io(io::Error::new(
                e.kind(),
                format!("copying '{path}' for the test failed: {e}"),
            ))
        })?;
    }
    failpoint::hit(failpoint::MERGE_BEFORE_TEST);
    run_command(&copy, spec)
}

fn build_copy(copy: &Path, result: &Tree, cas: &CasStore, work_dir: &Path) -> Result<()> {
    for (path, item) in result {
        let to = copy.join(path.as_str());
        let hash = || {
            item.content_hash
                .ok_or_else(|| EpochError::Storage(format!("no content recorded for '{path}'")))
        };
        match item.kind {
            FileKind::Dir => fs::create_dir(&to)?,
            FileKind::File => {
                let stored = cas.object_path(&hash()?);
                // Files above the size limit are only in the work directory. Whether that is the
                // right version is checked together with everything else afterwards.
                let from = if cas.contains(&hash()?) {
                    stored
                } else {
                    work_dir.join(path.as_str())
                };
                copy_file(&from, &to).map_err(|e| {
                    EpochError::Io(io::Error::new(
                        e.kind(),
                        format!("copying '{path}' for the test failed: {e}"),
                    ))
                })?;
                fsutil::set_path_mode(&to, item.mode & 0o7777)?;
            }
            FileKind::Symlink => make_symlink(&cas.get(&hash()?)?, &to)?,
        }
    }
    // Last, because a directory may not be writable for its owner.
    for (path, item) in result.iter().rev() {
        if item.kind == FileKind::Dir {
            fsutil::set_path_mode(&copy.join(path.as_str()), item.mode & 0o7777)?;
        }
    }
    Ok(())
}

/// Copies contents only. `std::fs::copy` shares the blocks where the file system can (reflink), but
/// never the inode.
fn copy_file(from: &Path, to: &Path) -> io::Result<()> {
    fs::copy(from, to).map(|_| ())
}

#[cfg(unix)]
fn make_symlink(target: &[u8], at: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    Ok(std::os::unix::fs::symlink(
        std::ffi::OsStr::from_bytes(target),
        at,
    )?)
}

#[cfg(not(unix))]
fn make_symlink(_target: &[u8], at: &Path) -> Result<()> {
    Err(EpochError::Platform(format!(
        "cannot create the symlink '{}' on this system",
        at.display()
    )))
}

fn verify_copy(copy: &Path, result: &Tree) -> Result<()> {
    let expected: Vec<TreeDeltaEntry> = result
        .iter()
        .map(|(path, item)| TreeDeltaEntry {
            rel_path: path.clone(),
            before: Some(item.clone()),
            after: Some(TreeItemSnapshot::clone(item)),
        })
        .collect();
    match find_mismatches(copy, &expected).first() {
        None => Ok(()),
        Some(m) => Err(EpochError::Storage(format!(
            "the copy for the test differs from the merge result: '{}' {}",
            m.path, m.reason
        ))),
    }
}

fn copy_recursively(from: &Path, to: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(from)?;
    if meta.file_type().is_symlink() {
        #[cfg(unix)]
        return std::os::unix::fs::symlink(fs::read_link(from)?, to);
        #[cfg(not(unix))]
        return copy_file(from, to);
    }
    if meta.is_dir() {
        fs::create_dir(to)?;
        for entry in fs::read_dir(from)? {
            let entry = entry?;
            copy_recursively(&entry.path(), &to.join(entry.file_name()))?;
        }
        return fs::set_permissions(to, meta.permissions());
    }
    if meta.is_file() {
        return copy_file(from, to);
    }
    // Sockets and the like mean nothing in a copy.
    Ok(())
}

fn run_command(copy: &Path, spec: &TestSpec) -> Result<Ended> {
    #[cfg(unix)]
    let mut command = {
        let mut c = Command::new("sh");
        c.arg("-c");
        c
    };
    #[cfg(not(unix))]
    let mut command = {
        let mut c = Command::new("cmd");
        c.arg("/C");
        c
    };
    command
        .arg(&spec.command)
        .current_dir(copy)
        .env_remove("EPOCHFS_FAILPOINT")
        .stdin(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        use std::os::unix::process::CommandExt;
        // stdout belongs to the result of the merge command.
        command.stdout(Stdio::from(io::stderr().as_fd().try_clone_to_owned()?));
        // So that a timeout also stops what the shell has started.
        command.process_group(0);
    }
    let mut child = command.spawn()?;
    let deadline = Instant::now().checked_add(spec.timeout);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break Some(status);
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break None;
        }
        std::thread::sleep(POLL);
    };
    // Processes that the test left running would go on writing to a copy that is being removed.
    stop(&mut child);
    Ok(status.map_or(Ended::TimedOut, ended))
}

fn ended(status: ExitStatus) -> Ended {
    status.code().map_or(Ended::Signal, Ended::Exited)
}

fn stop(child: &mut Child) {
    #[cfg(unix)]
    if let Ok(group) = i32::try_from(child.id()) {
        // SAFETY: plain system call. The group was created for this child.
        unsafe {
            libc::kill(-group, libc::SIGKILL);
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}
