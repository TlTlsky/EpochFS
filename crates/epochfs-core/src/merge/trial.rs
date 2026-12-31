//! Running the user's test command on a private copy of the merge result.
//!
//! The copy shares no inode with the work directories or the object store: a test may write to any
//! file it finds. It is not a sandbox, though. The command runs with the rights of the user and
//! executes code from the source branch.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::time::{Duration, Instant};

use crate::cas::CasStore;
use crate::model::{EpochError, FileKind, RelPath, Result, TreeDeltaEntry, TreeItemSnapshot};
use crate::security_gc::redact::redact_str;
use crate::version::deltas::find_mismatches;
use crate::{failpoint, fsutil};

use super::tree::Tree;

const DIR_MODE: u32 = 0o700;
const POLL: Duration = Duration::from_millis(20);
/// How much of the end of a test's output [`TestOutput`] keeps.
const MAX_OUTPUT_BYTES: usize = 64 * 1024;
/// How long to wait for the end of the output after the test has been stopped. Only a process that
/// left the process group of the test can keep the output open for longer.
const OUTPUT_GRACE: Duration = Duration::from_secs(1);

/// The test to run before a merge is committed.
#[derive(Debug, Clone)]
pub struct TestSpec {
    /// Passed to the shell. Comes from the user, never from a file of the workspace: otherwise the
    /// branch being merged could decide what runs.
    pub command: String,
    pub timeout: Duration,
    /// Ignored paths of the target, such as `node_modules`, that the test needs.
    pub copy_paths: Vec<RelPath>,
    /// Also keeps what the test prints, for front ends without a terminal.
    pub output: Option<TestOutput>,
}

/// The end of what a test has printed so far, stdout and stderr in the order they were written.
/// Clones share the same text, so it can be read while the test runs.
#[derive(Debug, Clone, Default)]
pub struct TestOutput(Arc<Mutex<Tail>>);

#[derive(Debug, Default)]
struct Tail {
    bytes: VecDeque<u8>,
    total: u64,
}

/// A readable copy of a [`TestOutput`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct OutputText {
    /// Without terminal control sequences. Secrets are masked.
    pub text: String,
    /// Whether the beginning is missing.
    pub truncated: bool,
    /// Bytes printed altogether.
    pub total_bytes: u64,
}

impl TestOutput {
    fn tail(&self) -> MutexGuard<'_, Tail> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn clear(&self) {
        *self.tail() = Tail::default();
    }

    fn push(&self, data: &[u8]) {
        let mut tail = self.tail();
        tail.total += data.len() as u64;
        tail.bytes.extend(data);
        let excess = tail.bytes.len().saturating_sub(MAX_OUTPUT_BYTES);
        tail.bytes.drain(..excess);
    }

    /// `None` as long as nothing was printed.
    #[must_use]
    pub fn read(&self) -> Option<OutputText> {
        let (bytes, total_bytes) = {
            let tail = self.tail();
            (Vec::from_iter(tail.bytes.iter().copied()), tail.total)
        };
        if total_bytes == 0 {
            return None;
        }
        let truncated = total_bytes > bytes.len() as u64;
        let text = without_control_sequences(&String::from_utf8_lossy(&bytes));
        let mut shown = text.as_str();
        if truncated {
            // What the cut has left of a secret would not be recognized any more: drop the partial
            // first line, and the rest of a key block that began before the cut.
            shown = shown.split_once('\n').map_or("", |(_, rest)| rest);
            if let Some(end) = shown.find("-----END ")
                && !shown[..end].contains("-----BEGIN ")
            {
                shown = shown[end..].split_once('\n').map_or("", |(_, rest)| rest);
            }
        }
        Some(OutputText {
            text: redact_str(shown),
            truncated,
            total_bytes,
        })
    }
}

/// Removes ANSI escape sequences and other control characters. Of a line that was overwritten with
/// carriage returns, such as a progress bar, the last state is kept.
fn without_control_sequences(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut line_start = 0;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\u{1b}' => match chars.next() {
                // CSI: parameters, then one final byte.
                Some('[') => while chars.next().is_some_and(|c| !('@'..='~').contains(&c)) {},
                // OSC, such as a window title or a link: up to BEL or ESC \.
                Some(']') => {
                    while let Some(c) = chars.next() {
                        if c == '\u{7}' {
                            break;
                        }
                        if c == '\u{1b}' {
                            chars.next();
                            break;
                        }
                    }
                }
                _ => {}
            },
            '\r' if chars
                .peek()
                .is_some_and(|next| !matches!(next, '\n' | '\r')) =>
            {
                out.truncate(line_start);
            }
            '\n' => {
                out.push('\n');
                line_start = out.len();
            }
            '\t' => out.push('\t'),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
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

/// Runs `spec` on a copy of `result`. The output of the command goes to stderr, and to
/// `spec.output`.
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
    let copied = match &spec.output {
        Some(output) => {
            output.clear();
            let (reader, writer) = io::pipe()?;
            // One pipe for both keeps their order.
            command.stdout(writer.try_clone()?).stderr(writer);
            Some(copy_output(reader, output.clone())?)
        }
        None => None,
    };
    let mut child = command.spawn()?;
    // It holds the writing end of the pipe, whose reader waits for the last one to be closed.
    drop(command);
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
    if let Some(copied) = copied {
        let _ = copied.recv_timeout(OUTPUT_GRACE);
    }
    Ok(status.map_or(Ended::TimedOut, ended))
}

/// Passes what arrives on to stderr and `output`. The receiver hears when there is no more.
fn copy_output(mut from: io::PipeReader, output: TestOutput) -> Result<mpsc::Receiver<()>> {
    let (done, copied) = mpsc::channel::<()>();
    std::thread::Builder::new()
        .name("epochfs-test-output".into())
        .spawn(move || {
            let _done = done;
            let mut buf = [0u8; 8192];
            loop {
                match from.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        output.push(&buf[..n]);
                        // Nobody may be looking at the terminal any more.
                        let _ = io::stderr().write_all(&buf[..n]);
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        })?;
    Ok(copied)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_is_readable_text_and_keeps_only_the_end() {
        let output = TestOutput::default();
        assert_eq!(output.read(), None);
        output.push(b"\x1b[31mred\x1b[0m\r\n\x1b]0;title\x07 10%\r 100%\nsk-abcdefghijklmnopqrstuvwxyz0123456789ABCD\n");
        let read = output.read().unwrap();
        assert!(!read.truncated);
        assert!(
            read.text.starts_with("red\n 100%\n[REDACTED:openai]"),
            "{read:?}"
        );

        // The cut goes through a secret and through a key block.
        output.clear();
        output.push(b"Bearer abcdefghijklmnopqrstuvwxyz\n-----BEGIN PRIVATE KEY-----\nKEYDATA\n");
        output.push(b"KEYDATA\n-----END PRIVATE KEY-----\n");
        output.push(&b"0123456\n".repeat(MAX_OUTPUT_BYTES / 8 - 5));
        output.push(b"last\n");
        let read = output.read().unwrap();
        assert!(read.truncated && read.total_bytes > MAX_OUTPUT_BYTES as u64);
        assert!(!read.text.contains("KEYDATA"), "{}", &read.text[..80]);
        assert!(read.text.ends_with("0123456\nlast\n"));

        output.clear();
        output.push(&vec![b'x'; MAX_OUTPUT_BYTES + 1]);
        assert_eq!(output.read().unwrap().text, "");
    }

    #[cfg(unix)]
    #[test]
    fn output_is_captured_in_order_and_does_not_wait_for_escaped_processes() {
        let dir = tempfile::tempdir().unwrap();
        let output = TestOutput::default();
        let spec = |command: &str, secs| TestSpec {
            command: command.into(),
            timeout: Duration::from_secs(secs),
            copy_paths: Vec::new(),
            output: Some(output.clone()),
        };
        let text = || output.read().unwrap().text;
        let run = |spec| run_command(dir.path(), &spec).unwrap();

        let failing = spec("echo one; echo two >&2; echo three; exit 3", 60);
        assert_eq!(run(failing), Ended::Exited(3));
        assert_eq!(text(), "one\ntwo\nthree\n");
        // Only the latest run counts, and a timeout keeps what was printed before it.
        assert_eq!(run(spec("echo started; sleep 60", 1)), Ended::TimedOut);
        assert_eq!(text(), "started\n");

        let start = Instant::now();
        let escaped = spec("setsid sleep 20 & echo done", 60);
        assert_eq!(run(escaped), Ended::Exited(0));
        assert_eq!(text(), "done\n");
        assert!(start.elapsed() < Duration::from_secs(15));
    }
}
