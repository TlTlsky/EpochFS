//! Model-based random operation test: every sequence runs against a plain directory on the host
//! filesystem (ext4, the oracle) and against a real EpochFS FUSE mount, and must be
//! indistinguishable in errno, returned data and resulting tree.
//!
//! Sequences are generated from a seed, so a failure is reproducible, and a failing sequence is
//! shrunk to a minimal one and written as a replayable text file.
//!
//! ```text
//! EPOCHFS_MODEL_CASES=1000  number of sequences                  (default 40)
//! EPOCHFS_MODEL_OPS=40      operations per sequence              (default 40)
//! EPOCHFS_MODEL_SEED=1      first seed; case i uses seed + i     (default 1)
//! EPOCHFS_MODEL_JOBS=4      parallel mounts                      (default min(cpus, 4))
//! EPOCHFS_MODEL_REPLAY=f    replay one saved sequence (`model_ops_replay`)
//! ```
//!
//! Documented EpochFS behaviour that differs from ext4 is kept out of the comparison instead of
//! being reported: unsealed writes are visible only through the writing handle, a read-only handle
//! keeps the snapshot it opened, and hard links are unsupported (never generated).

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::CString;
use std::fmt::{self, Write as _};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};
use std::os::unix::io::{FromRawFd, IntoRawFd};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::BranchId;
use epochfs_core::wal_meta::{
    FsckMode, Journal, RecoveryOptions, check_offline_read_only_with_options, clear_mounted,
    mark_mounted, migrate_to_v3, open_and_recover_branch_for_mount, record_clean_unmount,
};
use epochfs_linux::fuse_fs::{EpochFuseFs, InterceptConfig, session_result, spawn_view};

const SLOTS: usize = 3;
/// Upper bound for shrinking one failure.
const SHRINK_LIMIT: Duration = Duration::from_secs(20);
/// A single sequence stuck for this long is a hang; the process aborts after printing it.
const HANG_LIMIT: Duration = Duration::from_secs(120);

// ---------------------------------------------------------------------------------------------
// Deterministic random numbers (splitmix64)
// ---------------------------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize].clone()
    }
}

// ---------------------------------------------------------------------------------------------
// Operations and their replayable text form
// ---------------------------------------------------------------------------------------------

/// File content described by `(tag, len)` so sequences stay readable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Data {
    tag: u8,
    len: usize,
}

impl Data {
    fn bytes(self) -> Vec<u8> {
        (0..self.len)
            .map(|i| b'a' + ((usize::from(self.tag) * 7 + i + i / 251) % 26) as u8)
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteHow {
    /// `O_CREAT | O_TRUNC`, the usual "save file".
    Save,
    /// `O_CREAT | O_TRUNC` followed by `fsync`.
    SaveSync,
    /// `O_CREAT | O_APPEND`.
    Append,
    /// `O_CREAT | O_EXCL`.
    Excl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenHow {
    Read,
    ReadWrite,
    CreateRw,
    CreateTrunc,
    Append,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RenameHow {
    Plain,
    NoReplace,
    Exchange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    Write(WriteHow, String, Data),
    /// `O_WRONLY` + `pwrite` at an offset + close.
    Patch(String, u64, Data),
    Truncate(String, u64),
    /// `open(O_RDONLY | O_TRUNC)`, then read back through that handle.
    ReadTrunc(String),
    Mkdir(String, u32),
    Rmdir(String),
    Unlink(String),
    Rename(RenameHow, String, String),
    Symlink(String, String),
    Chmod(String, u32),
    Utimens(String, i64),
    Read(String),
    Open(usize, OpenHow, String),
    HWrite(usize, u64, Data),
    HRead(usize, u64, usize),
    HTruncate(usize, u64),
    HSync(usize),
    HClose(usize),
    SyncDir(String),
    /// Sleep past the coalescing window.
    Settle,
    /// Close handles, unmount cleanly, check lower tree and fsck, mount again.
    Remount,
    /// Compare both trees completely.
    Check,
}

macro_rules! words {
    ($ty:ty, $($variant:path => $word:literal),+ $(,)?) => {
        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self { $($variant => $word),+ })
            }
        }
        impl FromStr for $ty {
            type Err = String;
            fn from_str(s: &str) -> Result<Self, String> {
                match s { $($word => Ok($variant),)+ _ => Err(format!("unknown word '{s}'")) }
            }
        }
    };
}
words!(WriteHow, WriteHow::Save => "save", WriteHow::SaveSync => "save-fsync",
    WriteHow::Append => "append", WriteHow::Excl => "create-excl");
words!(OpenHow, OpenHow::Read => "r", OpenHow::ReadWrite => "rw", OpenHow::CreateRw => "rw+creat",
    OpenHow::CreateTrunc => "rw+creat+trunc", OpenHow::Append => "append");
words!(RenameHow, RenameHow::Plain => "rename", RenameHow::NoReplace => "rename-noreplace",
    RenameHow::Exchange => "rename-exchange");

impl fmt::Display for Data {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.tag, self.len)
    }
}

impl FromStr for Data {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let (tag, len) = s.split_once(':').ok_or("data must be tag:len")?;
        Ok(Self {
            tag: parse(tag)?,
            len: parse(len)?,
        })
    }
}

fn parse<T: FromStr>(s: &str) -> Result<T, String> {
    s.parse().map_err(|_| format!("bad value '{s}'"))
}

/// The root directory prints as `.`; every other path is relative to it.
impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Write(how, p, d) => write!(f, "{how} {p} {d}"),
            Self::Patch(p, off, d) => write!(f, "patch {p} {off} {d}"),
            Self::Truncate(p, n) => write!(f, "truncate {p} {n}"),
            Self::ReadTrunc(p) => write!(f, "read-trunc {p}"),
            Self::Mkdir(p, m) => write!(f, "mkdir {p} {m:o}"),
            Self::Rmdir(p) => write!(f, "rmdir {p}"),
            Self::Unlink(p) => write!(f, "unlink {p}"),
            Self::Rename(how, a, b) => write!(f, "{how} {a} {b}"),
            Self::Symlink(t, p) => write!(f, "symlink {t} {p}"),
            Self::Chmod(p, m) => write!(f, "chmod {p} {m:o}"),
            Self::Utimens(p, t) => write!(f, "utimens {p} {t}"),
            Self::Read(p) => write!(f, "read {p}"),
            Self::Open(s, how, p) => write!(f, "open {s} {how} {p}"),
            Self::HWrite(s, off, d) => write!(f, "hwrite {s} {off} {d}"),
            Self::HRead(s, off, n) => write!(f, "hread {s} {off} {n}"),
            Self::HTruncate(s, n) => write!(f, "htruncate {s} {n}"),
            Self::HSync(s) => write!(f, "hfsync {s}"),
            Self::HClose(s) => write!(f, "hclose {s}"),
            Self::SyncDir(p) => write!(f, "fsyncdir {p}"),
            Self::Settle => f.write_str("settle"),
            Self::Remount => f.write_str("remount"),
            Self::Check => f.write_str("check"),
        }
    }
}

impl FromStr for Op {
    type Err = String;
    fn from_str(line: &str) -> Result<Self, String> {
        let w: Vec<&str> = line.split_whitespace().collect();
        let path = |i: usize| w.get(i).map(|s| (*s).to_owned()).ok_or("missing argument");
        let arg = |i: usize| w.get(i).copied().ok_or("missing argument");
        let mode = |i: usize| -> Result<u32, String> {
            u32::from_str_radix(arg(i)?, 8).map_err(|e| e.to_string())
        };
        let slot = |i: usize| -> Result<usize, String> {
            let s: usize = parse(arg(i)?)?;
            if s < SLOTS {
                Ok(s)
            } else {
                Err(format!("slot {s} out of range"))
            }
        };
        Ok(match arg(0)? {
            "patch" => Self::Patch(path(1)?, parse(arg(2)?)?, arg(3)?.parse()?),
            "truncate" => Self::Truncate(path(1)?, parse(arg(2)?)?),
            "read-trunc" => Self::ReadTrunc(path(1)?),
            "mkdir" => Self::Mkdir(path(1)?, mode(2)?),
            "rmdir" => Self::Rmdir(path(1)?),
            "unlink" => Self::Unlink(path(1)?),
            "symlink" => Self::Symlink(path(1)?, path(2)?),
            "chmod" => Self::Chmod(path(1)?, mode(2)?),
            "utimens" => Self::Utimens(path(1)?, parse(arg(2)?)?),
            "read" => Self::Read(path(1)?),
            "open" => Self::Open(slot(1)?, arg(2)?.parse()?, path(3)?),
            "hwrite" => Self::HWrite(slot(1)?, parse(arg(2)?)?, arg(3)?.parse()?),
            "hread" => Self::HRead(slot(1)?, parse(arg(2)?)?, parse(arg(3)?)?),
            "htruncate" => Self::HTruncate(slot(1)?, parse(arg(2)?)?),
            "hfsync" => Self::HSync(slot(1)?),
            "hclose" => Self::HClose(slot(1)?),
            "fsyncdir" => Self::SyncDir(path(1)?),
            "settle" => Self::Settle,
            "remount" => Self::Remount,
            "check" => Self::Check,
            word if word.starts_with("rename") => Self::Rename(word.parse()?, path(1)?, path(2)?),
            word => Self::Write(word.parse()?, path(1)?, arg(2)?.parse()?),
        })
    }
}

/// Operation classes that used to diverge and are rare in a random sequence. Each has its own test
/// that generates them more often.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Focus {
    /// Saving an existing writable file in a directory that is not writable.
    ReadOnlyDir,
    /// Listing a directory that is readable but not searchable, and mounting with one.
    UnsearchableDir,
    /// Writing through a handle whose file was renamed from a bypassed name to a tracked one.
    RenameAcrossBypassWhileOpen,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Case {
    window_ms: u64,
    /// Run in a format 3 workspace.
    v3: bool,
    ops: Vec<Op>,
}

impl fmt::Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "window-ms {}", self.window_ms)?;
        writeln!(f, "format {}", if self.v3 { 3 } else { 2 })?;
        self.ops.iter().try_for_each(|op| writeln!(f, "{op}"))
    }
}

impl FromStr for Case {
    type Err = String;
    fn from_str(text: &str) -> Result<Self, String> {
        let mut case = Self {
            window_ms: 20,
            v3: false,
            ops: Vec::new(),
        };
        for (n, raw) in text.lines().enumerate() {
            let line = raw.split('#').next().unwrap_or("").trim();
            if let Some(ms) = line.strip_prefix("window-ms ") {
                case.window_ms = parse(ms.trim())?;
            } else if let Some(format) = line.strip_prefix("format ") {
                case.v3 = parse::<u32>(format.trim())? == 3;
            } else if !line.is_empty() {
                let op = line.parse().map_err(|e| format!("line {}: {e}", n + 1))?;
                case.ops.push(op);
            }
        }
        Ok(case)
    }
}

// ---------------------------------------------------------------------------------------------
// Execution of one operation against one root
// ---------------------------------------------------------------------------------------------

/// Deliberate defects for proving that the harness detects and shrinks divergences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlantedBug {
    /// `O_APPEND` overwrites the file.
    AppendTruncates,
    /// Closing a handle whose file was unlinked brings the file back.
    CloseResurrects,
    /// `rename` onto an existing file reports success without replacing it.
    RenameKeepsTarget,
}

type Outcome = Result<String, i32>;

struct Handle {
    file: File,
    path: String,
    writable: bool,
    append: bool,
}

struct Side {
    root: PathBuf,
    slots: [Option<Handle>; SLOTS],
    bug: Option<PlantedBug>,
}

fn raw_open(path: &Path, flags: libc::c_int, mode: u32) -> io::Result<File> {
    let c = cstr(path)?;
    // SAFETY: `c` is a valid NUL-terminated path and `mode` is supplied for O_CREAT.
    let fd = unsafe { libc::open(c.as_ptr(), flags | libc::O_CLOEXEC, mode) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` was just opened and is owned by nobody else.
    Ok(unsafe { File::from_raw_fd(fd) })
}

fn cstr(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))
}

fn check_rc(rc: libc::c_int) -> io::Result<()> {
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn describe(bytes: &[u8]) -> String {
    let head = String::from_utf8_lossy(&bytes[..bytes.len().min(24)]).replace('\0', "\\0");
    let sum = bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3)
    });
    format!("{} bytes, hash {sum:016x}, starts '{head}'", bytes.len())
}

fn read_from(file: &File) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        match file.read_at(&mut buf, out.len() as u64)? {
            0 => return Ok(out),
            n => out.extend_from_slice(&buf[..n]),
        }
    }
}

impl Side {
    fn new(root: PathBuf, bug: Option<PlantedBug>) -> Self {
        Self {
            root,
            slots: [const { None }; SLOTS],
            bug,
        }
    }

    fn abs(&self, rel: &str) -> PathBuf {
        if rel == "." {
            self.root.clone()
        } else {
            self.root.join(rel)
        }
    }

    fn exec(&mut self, op: &Op) -> Outcome {
        self.exec_io(op).map_err(|e| e.raw_os_error().unwrap_or(-1))
    }

    fn exec_io(&mut self, op: &Op) -> io::Result<String> {
        let ok = || Ok(String::new());
        match op {
            Op::Write(how, p, data) => {
                let flags = match how {
                    WriteHow::Save | WriteHow::SaveSync => libc::O_CREAT | libc::O_TRUNC,
                    WriteHow::Append if self.bug == Some(PlantedBug::AppendTruncates) => {
                        libc::O_CREAT | libc::O_TRUNC
                    }
                    WriteHow::Append => libc::O_CREAT | libc::O_APPEND,
                    WriteHow::Excl => libc::O_CREAT | libc::O_EXCL,
                };
                let mut f = raw_open(&self.abs(p), libc::O_WRONLY | flags, 0o644)?;
                io::Write::write_all(&mut f, &data.bytes())?;
                if *how == WriteHow::SaveSync {
                    f.sync_all()?;
                }
                close_file(f)?;
                ok()
            }
            Op::Patch(p, off, data) => {
                let f = raw_open(&self.abs(p), libc::O_WRONLY, 0)?;
                f.write_all_at(&data.bytes(), *off)?;
                close_file(f)?;
                ok()
            }
            Op::Truncate(p, len) => {
                let c = cstr(&self.abs(p))?;
                // SAFETY: `c` is a valid NUL-terminated path.
                check_rc(unsafe { libc::truncate(c.as_ptr(), *len as libc::off_t) })?;
                ok()
            }
            Op::ReadTrunc(p) => {
                let f = raw_open(&self.abs(p), libc::O_RDONLY | libc::O_TRUNC, 0)?;
                Ok(describe(&read_from(&f)?))
            }
            Op::Mkdir(p, mode) => {
                let c = cstr(&self.abs(p))?;
                // SAFETY: `c` is a valid NUL-terminated path.
                check_rc(unsafe { libc::mkdir(c.as_ptr(), *mode) })?;
                ok()
            }
            Op::Rmdir(p) => fs::remove_dir(self.abs(p)).and_then(|()| ok()),
            Op::Unlink(p) => fs::remove_file(self.abs(p)).and_then(|()| ok()),
            Op::Rename(how, from, to) => {
                let (a, b) = (self.abs(from), self.abs(to));
                if self.bug == Some(PlantedBug::RenameKeepsTarget) && a.is_file() && b.is_file() {
                    return ok();
                }
                let flags = match how {
                    RenameHow::Plain => 0,
                    RenameHow::NoReplace => libc::RENAME_NOREPLACE,
                    RenameHow::Exchange => libc::RENAME_EXCHANGE,
                };
                let (a, b) = (cstr(&a)?, cstr(&b)?);
                // SAFETY: both paths are valid NUL-terminated strings.
                check_rc(unsafe {
                    libc::renameat2(
                        libc::AT_FDCWD,
                        a.as_ptr(),
                        libc::AT_FDCWD,
                        b.as_ptr(),
                        flags,
                    )
                })?;
                ok()
            }
            Op::Symlink(target, p) => {
                std::os::unix::fs::symlink(target, self.abs(p)).and_then(|()| ok())
            }
            Op::Chmod(p, mode) => {
                fs::set_permissions(self.abs(p), fs::Permissions::from_mode(*mode))?;
                ok()
            }
            Op::Utimens(p, secs) => {
                let c = cstr(&self.abs(p))?;
                let ts = libc::timespec {
                    tv_sec: *secs,
                    tv_nsec: 0,
                };
                let times = [ts, ts];
                // SAFETY: `c` is NUL-terminated and `times` holds two initialised timespecs.
                check_rc(unsafe {
                    libc::utimensat(libc::AT_FDCWD, c.as_ptr(), times.as_ptr(), 0)
                })?;
                Ok(format!("mtime {}", fs::metadata(self.abs(p))?.mtime()))
            }
            Op::Read(p) => {
                let abs = self.abs(p);
                let meta = fs::symlink_metadata(&abs)?;
                if meta.is_dir() {
                    return Ok(list(&abs)?.join(" "));
                }
                let f = raw_open(&abs, libc::O_RDONLY, 0)?;
                let len = f.metadata()?.len();
                Ok(format!("size {len}, {}", describe(&read_from(&f)?)))
            }
            Op::Open(slot, how, p) => {
                self.close(*slot)?;
                let flags = match how {
                    OpenHow::Read => libc::O_RDONLY,
                    OpenHow::ReadWrite => libc::O_RDWR,
                    OpenHow::CreateRw => libc::O_RDWR | libc::O_CREAT,
                    OpenHow::CreateTrunc => libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
                    OpenHow::Append => libc::O_RDWR | libc::O_APPEND,
                };
                self.slots[*slot] = Some(Handle {
                    file: raw_open(&self.abs(p), flags, 0o644)?,
                    path: p.clone(),
                    writable: *how != OpenHow::Read,
                    append: *how == OpenHow::Append,
                });
                ok()
            }
            Op::HWrite(slot, off, data) => {
                let h = self.handle(*slot)?;
                if h.append {
                    io::Write::write_all(&mut &h.file, &data.bytes())?;
                } else {
                    h.file.write_all_at(&data.bytes(), *off)?;
                }
                ok()
            }
            Op::HRead(slot, off, len) => {
                let mut buf = vec![0u8; *len];
                let n = self.handle(*slot)?.file.read_at(&mut buf, *off)?;
                Ok(describe(&buf[..n]))
            }
            Op::HTruncate(slot, len) => self.handle(*slot)?.file.set_len(*len).and_then(|()| ok()),
            Op::HSync(slot) => self.handle(*slot)?.file.sync_all().and_then(|()| ok()),
            Op::HClose(slot) => self.close(*slot).and_then(|()| ok()),
            Op::SyncDir(p) => {
                raw_open(&self.abs(p), libc::O_RDONLY | libc::O_DIRECTORY, 0)?.sync_all()?;
                ok()
            }
            Op::Settle | Op::Remount | Op::Check => ok(),
        }
    }

    fn handle(&self, slot: usize) -> io::Result<&Handle> {
        self.slots[slot]
            .as_ref()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBADF))
    }

    fn close(&mut self, slot: usize) -> io::Result<()> {
        let Some(h) = self.slots[slot].take() else {
            return Ok(());
        };
        if self.bug == Some(PlantedBug::CloseResurrects) && h.writable {
            let path = self.abs(&h.path);
            if !path.exists() {
                let _ = fs::write(path, b"");
            }
        }
        close_file(h.file)
    }

    fn close_all(&mut self) {
        for slot in 0..SLOTS {
            let _ = self.close(slot);
        }
    }
}

/// Closes `file` and reports the result: EpochFS seals a write at close, so an ignored close error
/// would hide lost data.
fn close_file(file: File) -> io::Result<()> {
    // SAFETY: `into_raw_fd` transfers ownership of the descriptor, closed exactly once here.
    check_rc(unsafe { libc::close(file.into_raw_fd()) })
}

/// Sorted directory listing.
fn list(dir: &Path) -> io::Result<Vec<String>> {
    let mut names = fs::read_dir(dir)?
        .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
}

/// Full tree as `path -> description`; `unsealed` lists inodes whose content is not comparable.
fn snapshot(root: &Path, unsealed: &BTreeSet<u64>) -> BTreeMap<String, (String, bool)> {
    fn walk(
        dir: &Path,
        prefix: &str,
        unsealed: &BTreeSet<u64>,
        out: &mut BTreeMap<String, (String, bool)>,
    ) {
        let names = match list(dir) {
            Ok(names) => names,
            Err(e) => {
                let err = format!("unlistable, errno {:?}", e.raw_os_error());
                out.insert(format!("{prefix}*"), (err, true));
                return;
            }
        };
        for name in names {
            let (abs, rel) = (dir.join(&name), format!("{prefix}{name}"));
            let meta = match fs::symlink_metadata(&abs) {
                Ok(meta) => meta,
                Err(e) => {
                    let err = format!("listed but lstat gives errno {:?}", e.raw_os_error());
                    out.insert(rel, (err, true));
                    continue;
                }
            };
            let mode = meta.mode() & 0o7777;
            if meta.is_dir() {
                out.insert(rel.clone(), (format!("dir {mode:o}"), true));
                walk(&abs, &format!("{rel}/"), unsealed, out);
            } else if meta.file_type().is_symlink() {
                let target = fs::read_link(&abs).map(|t| t.display().to_string());
                out.insert(
                    rel,
                    (format!("symlink {target:?} size {}", meta.len()), true),
                );
            } else {
                let body = match File::open(&abs).and_then(|f| read_from(&f)) {
                    Ok(bytes) => describe(&bytes),
                    Err(e) => format!("unreadable, errno {:?}", e.raw_os_error()),
                };
                let text = format!("file {mode:o} size {} content {body}", meta.len());
                out.insert(rel, (text, !unsealed.contains(&meta.ino())));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, "", unsealed, &mut out);
    out
}

struct TreeDiff {
    /// Kinds of difference, for grouping: `content`, `mode`, `type`, `missing`, `extra`.
    class: String,
    text: String,
}

/// Describes the differences between the oracle tree and `actual`, or `None` when they agree.
fn tree_diff(oracle: &Path, actual: &Path, unsealed: &BTreeSet<u64>) -> Option<TreeDiff> {
    let want = snapshot(oracle, unsealed);
    let got = snapshot(actual, &BTreeSet::new());
    let mut out = String::new();
    let mut kinds = BTreeSet::new();
    for path in want.keys().chain(got.keys()).collect::<BTreeSet<_>>() {
        match (want.get(path), got.get(path)) {
            (Some((w, true)), Some((g, _))) if w != g => {
                // "file 644 size 3 ..." against "file 600 size 3 ...": same kind, other mode.
                let part = |s: &str, i| s.split(' ').nth(i).unwrap_or("").to_owned();
                let kind = if part(w, 0) != part(g, 0) {
                    "type"
                } else if part(w, 1) != part(g, 1) {
                    "mode"
                } else {
                    "content"
                };
                kinds.insert(kind);
                let _ = writeln!(out, "  {path}\n    ext4:    {w}\n    epochfs: {g}");
            }
            (Some((w, _)), None) => {
                kinds.insert("missing");
                let _ = writeln!(out, "  {path}\n    ext4:    {w}\n    epochfs: missing");
            }
            (None, Some((g, _))) => {
                kinds.insert("extra");
                let _ = writeln!(out, "  {path}\n    ext4:    missing\n    epochfs: {g}");
            }
            _ => {}
        }
    }
    let class = kinds.into_iter().collect::<Vec<_>>().join("+");
    (!out.is_empty()).then_some(TreeDiff { class, text: out })
}

// ---------------------------------------------------------------------------------------------
// Which comparisons are meaningful: tracked on the oracle only
// ---------------------------------------------------------------------------------------------

/// Tracks, by oracle inode, open handles whose isolation is documented EpochFS behaviour.
#[derive(Default)]
struct Isolation {
    /// Slot -> (oracle inode, writable, has unsealed changes, snapshot outdated).
    slots: BTreeMap<usize, (u64, bool, bool, bool)>,
}

impl Isolation {
    fn unsealed(&self) -> BTreeSet<u64> {
        self.slots
            .values()
            .filter(|s| s.1 && s.2)
            .map(|s| s.0)
            .collect()
    }

    fn writer_open(&self, ino: u64) -> bool {
        self.slots.values().any(|s| s.0 == ino && s.1)
    }

    /// `true` when `op` would mix two writers of one file, whose outcome is last-writer-wins on
    /// whole files by design. Such operations are skipped on both sides.
    fn must_skip(&self, op: &Op, oracle: &Side) -> bool {
        let path = match op {
            // Answered with EXDEV by design when only one side is tracked.
            Op::Rename(RenameHow::Exchange, a, b) => return bypassed(a) != bypassed(b),
            Op::Write(_, p, _) | Op::Patch(p, ..) | Op::Truncate(p, _) | Op::ReadTrunc(p) => p,
            Op::Utimens(p, _) => p,
            Op::Open(slot, how, p) if *how != OpenHow::Read => {
                let ino = ino_of(&oracle.abs(p));
                return self
                    .slots
                    .iter()
                    .any(|(s, v)| s != slot && Some(v.0) == ino && v.1);
            }
            _ => return false,
        };
        ino_of(&oracle.abs(path)).is_some_and(|ino| self.writer_open(ino))
    }

    /// `true` when the value returned by `op` depends on handle isolation.
    fn value_incomparable(&self, op: &Op, oracle: &Side) -> bool {
        match op {
            Op::Read(p) => ino_of(&oracle.abs(p)).is_some_and(|ino| self.unsealed().contains(&ino)),
            Op::HRead(slot, ..) => self.slots.get(slot).is_some_and(|s| s.3),
            _ => false,
        }
    }

    /// Updates tracking after `op` succeeded or failed on the oracle. `target` is the inode the
    /// operation's path resolved to before it ran.
    fn after(&mut self, op: &Op, ok: bool, target: Option<u64>, oracle: &Side) {
        match op {
            Op::Open(slot, how, _) => {
                self.slots.remove(slot);
                if let Some(h) = &oracle.slots[*slot]
                    && let Ok(meta) = h.file.metadata()
                {
                    let truncates = *how == OpenHow::CreateTrunc && target.is_some();
                    if truncates {
                        self.outdate(meta.ino());
                    }
                    // A reader opened next to an unsealed writer gets the last sealed content.
                    let outdated = !h.writable && self.unsealed().contains(&meta.ino());
                    let entry = (meta.ino(), h.writable, truncates, outdated);
                    self.slots.insert(*slot, entry);
                }
            }
            Op::HWrite(slot, ..) | Op::HTruncate(slot, _) if ok => {
                if let Some(s) = self.slots.get_mut(slot) {
                    s.2 = true;
                    let ino = s.0;
                    self.outdate(ino);
                }
            }
            Op::HSync(slot) => {
                if let Some(s) = self.slots.get_mut(slot) {
                    s.2 = false;
                }
            }
            Op::HClose(slot) => {
                self.slots.remove(slot);
            }
            Op::Write(..) | Op::Patch(..) | Op::Truncate(..) | Op::ReadTrunc(_) => {
                if let Some(ino) = target {
                    self.outdate(ino);
                }
            }
            _ => {}
        }
    }

    fn outdate(&mut self, ino: u64) {
        for s in self.slots.values_mut().filter(|s| s.0 == ino && !s.1) {
            s.3 = true;
        }
    }
}

/// Matches the default bypass rules for [`NAMES`].
fn bypassed(path: &str) -> bool {
    path.split('/')
        .any(|seg| seg == "target" || seg.ends_with(".o"))
}

fn ino_of(path: &Path) -> Option<u64> {
    fs::metadata(path).ok().map(|m| m.ino())
}

fn op_path(op: &Op) -> Option<&str> {
    match op {
        Op::Write(_, p, _)
        | Op::Patch(p, ..)
        | Op::Truncate(p, _)
        | Op::ReadTrunc(p)
        | Op::Open(_, _, p) => Some(p),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------
// System under test
// ---------------------------------------------------------------------------------------------

struct EpochMount {
    base: PathBuf,
    window: Duration,
    session: Option<fuser::BackgroundSession>,
}

impl EpochMount {
    fn lower(&self) -> PathBuf {
        self.base.join("lower")
    }

    fn mnt(&self) -> PathBuf {
        self.base.join("mnt")
    }

    fn state(&self) -> PathBuf {
        self.base.join("state")
    }

    fn new(base: &Path, window_ms: u64, v3: bool) -> Result<Self, String> {
        let mut this = Self {
            base: base.to_path_buf(),
            window: Duration::from_millis(window_ms),
            session: None,
        };
        for dir in [this.lower(), this.mnt()] {
            fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
        this.mount()?;
        if v3 {
            this.unmount(&this.lower())?;
            migrate_to_v3(&this.state()).map_err(|e| format!("migrate: {e}"))?;
            // Another case may just have forked a child, which holds copies of the locks for a moment.
            let deadline = Instant::now() + Duration::from_secs(5);
            while Journal::is_branch_locked(&this.state(), &BranchId::new("main"))
                .map_err(|e| e.to_string())?
                && Instant::now() < deadline
            {
                thread::sleep(Duration::from_millis(5));
            }
            this.mount()?;
        }
        Ok(this)
    }

    /// Same order of steps as `epochfs mount`.
    fn mount(&mut self) -> Result<(), String> {
        let (lower, state) = (self.lower(), self.state());
        let branch = BranchId::new("main");
        let cas = CasStore::open(&state, CasConfig::default()).map_err(|e| e.to_string())?;
        let router = PathRouter::load(&lower).map_err(|e| e.to_string())?;
        let (mut journal, _, report) =
            open_and_recover_branch_for_mount(&state, &lower, &branch, &cas, &router)
                .map_err(|e| format!("mount recovery: {e}"))?;
        if !report.ok {
            return Err(format!("mount recovery not ok: {:?}", report.errors));
        }
        mark_mounted(&state, &branch).map_err(|e| e.to_string())?;
        if !report.incremental_used {
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &branch)
                .map_err(|e| format!("baseline: {e}"))?;
        }
        let cfg = InterceptConfig {
            state_dir: state,
            branch_id: branch,
            coalesce_window: self.window,
        };
        let fs_impl = EpochFuseFs::with_interception(lower, journal, cas, cfg)
            .map_err(|e| format!("intercept: {e}"))?;
        let session =
            spawn_view(fs_impl, &self.mnt(), "model").map_err(|e| format!("fuse mount: {e}"))?;
        self.session = Some(session);
        Ok(())
    }

    /// Unmounts and verifies the backing directory and metadata.
    fn unmount(&mut self, oracle: &Path) -> Result<(), String> {
        if let Some(session) = self.session.take() {
            session_result(session.umount_and_join()).map_err(|e| format!("unmount: {e}"))?;
        }
        let (lower, state, branch) = (self.lower(), self.state(), BranchId::new("main"));
        clear_mounted(&state, &lower, &branch).map_err(|e| e.to_string())?;
        // The branch lock is released by a background thread shortly after the session ends.
        let deadline = Instant::now() + Duration::from_secs(5);
        while let Err(e) = record_clean_unmount(&state, &lower, &branch) {
            if Instant::now() > deadline {
                return Err(format!("seal: {e}"));
            }
            thread::sleep(Duration::from_millis(5));
        }
        if let Some(diff) = tree_diff(oracle, &lower, &BTreeSet::new()) {
            return Err(format!(
                "lower tree {}: differs after unmount:\n{}",
                diff.class, diff.text
            ));
        }
        let opts = RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: false,
        };
        let r = check_offline_read_only_with_options(&state, &lower, &branch, &opts)
            .map_err(|e| format!("fsck failed: {e}"))?;
        if !r.ok || r.dangling_refs != 0 || r.lower_sync.drifted_paths != 0 {
            return Err(format!(
                "fsck inconsistent: ok={} dangling={} drifted={} errors={:?} warnings={:?}",
                r.ok, r.dangling_refs, r.lower_sync.drifted_paths, r.errors, r.warnings
            ));
        }
        Ok(())
    }
}

impl Drop for EpochMount {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            let _ = session.umount_and_join();
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Running and shrinking a sequence
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Divergence {
    /// Stable class used to keep shrinking on the same problem and to group failures.
    class: String,
    step: usize,
    detail: String,
}

fn scratch(prefix: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .expect("scratch directory")
}

/// Restores permissions so the scratch directory can always be deleted.
fn make_removable(dir: &Path) {
    let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o755));
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            make_removable(&entry.path());
        }
    }
}

fn op_word(op: &Op) -> String {
    let text = op.to_string();
    let mut words = text.split(' ');
    let first = words.next().unwrap_or("").to_owned();
    match op {
        Op::Open(..) => format!("{first} {}", text.split(' ').nth(2).unwrap_or("")),
        _ => first,
    }
}

fn run_case(case: &Case, bug: Option<PlantedBug>) -> Option<Divergence> {
    let dir = scratch("model-");
    let result = run_case_in(dir.path(), case, bug);
    make_removable(dir.path());
    result
}

fn run_case_in(base: &Path, case: &Case, bug: Option<PlantedBug>) -> Option<Divergence> {
    let fail = |step: usize, class: String, detail: String| {
        Some(Divergence {
            class,
            step,
            detail,
        })
    };
    // Separate parents, so a `../x` symlink at the top level never reaches a shared file.
    let oracle_root = base.join("ext4/root");
    let base = &base.join("epochfs");
    fs::create_dir_all(&oracle_root).expect("oracle directory");
    // With a planted bug the subject is a second plain directory, so no FUSE is needed.
    let mut mount = None;
    let subject_root = if bug.is_some() {
        let root = base.join("mnt");
        fs::create_dir_all(&root).expect("mirror directory");
        root
    } else {
        match EpochMount::new(base, case.window_ms, case.v3) {
            Ok(m) => {
                let root = m.mnt();
                mount = Some(m);
                root
            }
            Err(e) => return fail(0, "first mount".into(), e),
        }
    };
    let mut oracle = Side::new(oracle_root.clone(), None);
    let mut subject = Side::new(subject_root.clone(), bug);
    let mut isolation = Isolation::default();

    let last = case.ops.len();
    for (step, op) in case
        .ops
        .iter()
        .chain([&Op::Check, &Op::Remount])
        .enumerate()
    {
        if step == last || *op == Op::Remount {
            oracle.close_all();
            subject.close_all();
            isolation = Isolation::default();
        }
        match op {
            Op::Settle => thread::sleep(Duration::from_millis(case.window_ms + 15)),
            Op::Check => {
                if let Some(d) = tree_diff(&oracle_root, &subject_root, &isolation.unsealed()) {
                    return fail(
                        step,
                        format!("tree {}", d.class),
                        format!("trees differ:\n{}", d.text),
                    );
                }
            }
            Op::Remount => {
                let Some(m) = mount.as_mut() else { continue };
                if let Err(e) = m.unmount(&oracle_root) {
                    let class = e.split(':').next().unwrap_or("").to_owned();
                    return fail(step, class, e);
                }
                if let Err(e) = m.mount() {
                    return fail(step, "mount again".into(), e);
                }
                if let Some(d) = tree_diff(&oracle_root, &subject_root, &BTreeSet::new()) {
                    let detail = format!("trees differ after mounting again:\n{}", d.text);
                    return fail(step, format!("tree after mount {}", d.class), detail);
                }
            }
            _ => {
                if isolation.must_skip(op, &oracle) {
                    continue;
                }
                let skip_value = isolation.value_incomparable(op, &oracle);
                let target = op_path(op).and_then(|p| ino_of(&oracle.abs(p)));
                let want = oracle.exec(op);
                let got = subject.exec(op);
                isolation.after(op, want.is_ok(), target, &oracle);
                let same = match (&want, &got) {
                    (Ok(_), Ok(_)) if skip_value => true,
                    _ => want == got,
                };
                if !same {
                    let name = |o: &Outcome| match o {
                        Ok(_) => "ok".to_owned(),
                        Err(e) => format!("errno {e}"),
                    };
                    let class = format!("{}: {} vs {}", op_word(op), name(&want), name(&got));
                    let show = |o: &Outcome| match o {
                        Ok(v) => format!("ok {v}"),
                        Err(e) => io::Error::from_raw_os_error(*e).to_string(),
                    };
                    let detail = format!("ext4:    {}\n  epochfs: {}", show(&want), show(&got));
                    return fail(step, class, detail);
                }
            }
        }
    }
    None
}

/// Shrinks `case` while it keeps failing with the same class (ddmin, then smaller data).
/// Returns `original` unchanged when the failure does not come back.
fn shrink(case: &Case, original: &Divergence, bug: Option<PlantedBug>) -> (Case, Divergence) {
    let class = &original.class;
    let deadline = Instant::now() + SHRINK_LIMIT;
    let run = |ops: &[Op]| {
        let candidate = Case {
            window_ms: case.window_ms,
            v3: case.v3,
            ops: ops.to_vec(),
        };
        run_case(&candidate, bug).filter(|d| d.class == *class)
    };
    let hits = (0..4).filter(|_| run(&case.ops).is_some()).count();
    if hits == 0 {
        let mut d = original.clone();
        d.detail
            .push_str("\n  (did not fail again in 4 re-runs: timing-dependent)");
        return (case.clone(), d);
    }
    // Timing-dependent failures get more chances before a candidate is rejected.
    let tries = if hits == 4 { 1 } else { 5 };
    let fails = |ops: &[Op]| {
        if Instant::now() > deadline {
            return None;
        }
        (0..tries).find_map(|_| run(ops))
    };
    let mut best = original.clone();
    let mut ops = case.ops.clone();
    let mut chunk = ops.len().div_ceil(2);
    while chunk > 0 {
        let mut start = 0;
        let mut removed = false;
        while start < ops.len() {
            let mut candidate = ops.clone();
            candidate.drain(start..(start + chunk).min(ops.len()));
            if let Some(d) = fails(&candidate) {
                (ops, best) = (candidate, d);
                removed = true;
            } else {
                start += chunk;
            }
        }
        if chunk > 1 {
            chunk = chunk.div_ceil(2);
        } else if !removed {
            chunk = 0;
        }
    }
    for i in 0..ops.len() {
        for small in [0, 1, 3] {
            let mut candidate = ops.clone();
            match &mut candidate[i] {
                Op::Write(_, _, d) | Op::Patch(_, _, d) | Op::HWrite(_, _, d) if d.len > small => {
                    d.len = small;
                }
                _ => break,
            }
            if let Some(d) = fails(&candidate) {
                (ops, best) = (candidate, d);
                break;
            }
        }
    }
    let (window_ms, v3) = (case.window_ms, case.v3);
    let small = Case { window_ms, v3, ops };
    (small, best)
}

// ---------------------------------------------------------------------------------------------
// Generation: steered by the oracle's state so most operations hit something real
// ---------------------------------------------------------------------------------------------

/// `*.o` and `target` are bypassed (untracked) by default; the rest are tracked.
const NAMES: [&str; 6] = ["a", "b", "c", "long-name.txt", "x.o", "target"];
const MODES: [u32; 5] = [0o644, 0o600, 0o755, 0o444, 0o640];

fn existing(root: &Path) -> (Vec<String>, Vec<String>) {
    let snap = snapshot(root, &BTreeSet::new());
    let dirs = snap
        .iter()
        .filter(|(_, (d, _))| d.starts_with("dir"))
        .map(|(p, _)| p.clone());
    let files = snap
        .iter()
        .filter(|(p, (d, _))| !d.starts_with("dir") && !p.ends_with('*'))
        .map(|(p, _)| p.clone());
    (dirs.collect(), files.collect())
}

fn random_path(rng: &mut Rng, dirs: &[String]) -> String {
    let name = if rng.chance(12) {
        rng.pick(&NAMES[4..])
    } else {
        rng.pick(&NAMES[..4])
    };
    if dirs.is_empty() || rng.chance(45) {
        name.to_owned()
    } else {
        format!("{}/{name}", rng.pick(dirs))
    }
}

fn random_data(rng: &mut Rng) -> Data {
    let len = match rng.below(20) {
        0..=2 => 0,
        3..=13 => 1 + rng.below(40),
        14..=17 => rng.pick(&[4095, 4096, 4097, 9000]),
        18 => 131_072 + rng.below(3),
        _ => 300_000,
    };
    Data {
        tag: rng.below(26) as u8,
        len: len as usize,
    }
}

fn random_offset(rng: &mut Rng) -> u64 {
    match rng.below(4) {
        0 => 0,
        1 => rng.below(30),
        2 => rng.pick(&[4095, 4096, 5000]),
        _ => 131_071,
    }
}

fn generate(seed: u64, len: usize, focus: Option<Focus>) -> Case {
    let mut rng = Rng(seed);
    let window_ms = rng.pick(&[0, 10, 25, 200]);
    let v3 = seed.is_multiple_of(2);
    let dir = scratch("gen-");
    let mut oracle = Side::new(dir.path().join("t"), None);
    fs::create_dir_all(&oracle.root).expect("generator directory");
    let mut ops = Vec::with_capacity(len);
    while ops.len() < len {
        let (dirs, files) = existing(&oracle.root);
        let fresh = random_path(&mut rng, &dirs);
        let file = if files.is_empty() || rng.chance(20) {
            random_path(&mut rng, &dirs)
        } else {
            rng.pick(&files)
        };
        let any = if !dirs.is_empty() && rng.chance(35) {
            rng.pick(&dirs)
        } else {
            file.clone()
        };
        let slot = rng.below(SLOTS as u64) as usize;
        let data = random_data(&mut rng);
        let off = random_offset(&mut rng);
        let roll = if focus.is_some() && rng.chance(10) {
            100
        } else {
            rng.below(100)
        };
        let op = match roll {
            100 => {
                let dir = dirs.first().cloned().unwrap_or_else(|| "a".to_owned());
                match focus {
                    Some(Focus::ReadOnlyDir) => Op::Chmod(dir, 0o555),
                    Some(Focus::UnsearchableDir) => Op::Chmod(dir, 0o644),
                    Some(Focus::RenameAcrossBypassWhileOpen) => {
                        let mut open = oracle.slots.iter().flatten();
                        match open.rfind(|h| h.writable && bypassed(&h.path)) {
                            Some(h) => Op::Rename(RenameHow::Plain, h.path.clone(), "c".to_owned()),
                            None => Op::Open(slot, OpenHow::CreateRw, "x.o".to_owned()),
                        }
                    }
                    None => Op::Check,
                }
            }
            0..=11 => Op::Write(WriteHow::Save, rng.pick(&[fresh, file]), data),
            12..=15 => Op::Write(WriteHow::SaveSync, rng.pick(&[fresh, file]), data),
            16..=19 => Op::Write(WriteHow::Append, file, data),
            20..=22 => Op::Write(WriteHow::Excl, fresh, data),
            23..=25 => Op::Patch(file, off, data),
            26..=28 => Op::Truncate(file, off),
            29..=35 => Op::Mkdir(fresh, rng.pick(&[0o755, 0o700, 0o775])),
            36..=38 => Op::Rmdir(if dirs.is_empty() {
                any
            } else {
                rng.pick(&dirs)
            }),
            39..=44 => Op::Unlink(if rng.chance(90) { file } else { any }),
            45..=56 => {
                let how = rng.pick(&[
                    RenameHow::Plain,
                    RenameHow::Plain,
                    RenameHow::Plain,
                    RenameHow::NoReplace,
                    RenameHow::Exchange,
                ]);
                let to = if rng.chance(50) {
                    fresh
                } else {
                    rng.pick(&[file, any.clone()])
                };
                Op::Rename(how, any, to)
            }
            57..=59 => Op::Symlink(rng.pick(&["a", "b", "missing", "../a"]).to_owned(), fresh),
            60..=63 => {
                let is_dir = fs::metadata(oracle.abs(&file)).is_ok_and(|m| m.is_dir());
                let modes: &[u32] = if is_dir {
                    &[0o755, 0o700, 0o775]
                } else {
                    &MODES
                };
                Op::Chmod(file, rng.pick(modes))
            }
            64 => Op::Utimens(any, 1_000_000_000 + rng.below(1000) as i64),
            65..=69 => Op::Read(any),
            70..=76 => {
                let how = rng.pick(&[
                    OpenHow::Read,
                    OpenHow::ReadWrite,
                    OpenHow::CreateRw,
                    OpenHow::CreateTrunc,
                    OpenHow::Append,
                ]);
                Op::Open(slot, how, rng.pick(&[fresh, file.clone(), file]))
            }
            77..=81 => Op::HWrite(slot, off, data),
            82..=84 => Op::HRead(slot, off, 1 + data.len),
            85 => Op::HTruncate(slot, off),
            86..=87 => Op::HSync(slot),
            88..=91 => Op::HClose(slot),
            92 => Op::SyncDir(if dirs.is_empty() {
                ".".to_owned()
            } else {
                rng.pick(&dirs)
            }),
            93..=94 => Op::Settle,
            95 => Op::Remount,
            96 => Op::ReadTrunc(file),

            _ => Op::Check,
        };
        // Operations on empty slots are noise.
        if matches!(op, Op::HWrite(s, ..) | Op::HRead(s, ..) | Op::HTruncate(s, _) | Op::HSync(s)
            | Op::HClose(s) if oracle.slots[s].is_none())
        {
            continue;
        }
        let _ = oracle.exec(&op);
        if op == Op::Remount {
            oracle.close_all();
        }
        ops.push(op);
    }
    make_removable(dir.path());
    Case { window_ms, v3, ops }
}

// ---------------------------------------------------------------------------------------------
// Drivers
// ---------------------------------------------------------------------------------------------

fn env_u64(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(v) => v
            .parse()
            .unwrap_or_else(|_| panic!("{name}='{v}' is not a number")),
        Err(_) => default,
    }
}

/// FUSE is a precondition of the test, not an optional extra: a silent skip would read as a pass.
fn require_fuse() {
    let dev = OpenOptions::new().read(true).write(true).open("/dev/fuse");
    assert!(dev.is_ok(), "SETUP: /dev/fuse is unavailable: {dev:?}");
    let helper = Command::new("fusermount3").arg("--version").output();
    assert!(helper.is_ok(), "SETUP: fusermount3 is unavailable");
}

fn with_watchdog<T>(what: &str, f: impl FnOnce() -> T) -> T {
    let (done, wait) = mpsc::channel::<()>();
    let what = what.to_owned();
    thread::spawn(move || {
        if wait.recv_timeout(HANG_LIMIT) == Err(mpsc::RecvTimeoutError::Timeout) {
            eprintln!("HANG: no progress for {HANG_LIMIT:?}, aborting\n{what}");
            std::process::abort();
        }
    });
    let out = f();
    let _ = done.send(());
    out
}

fn report(seed: Option<u64>, case: &Case, d: &Divergence) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "[{}] at step {}", d.class, d.step + 1);
    let _ = writeln!(out, "  {}", d.detail.trim_end());
    if let Some(seed) = seed {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("model_ops_failures");
        let file = dir.join(format!("seed-{seed}.ops"));
        let saved = fs::create_dir_all(&dir)
            .and_then(|()| fs::write(&file, format!("# seed {seed}: {}\n{case}", d.class)));
        if saved.is_ok() {
            let _ = writeln!(out, "  replay: EPOCHFS_MODEL_REPLAY={}", file.display());
        }
    }
    let _ = write!(out, "  sequence:");
    for line in case.to_string().lines() {
        let _ = write!(out, "\n    {line}");
    }
    out
}

fn run_many(focus: Option<Focus>) {
    require_fuse();
    let cases = env_u64("EPOCHFS_MODEL_CASES", 40);
    let len = env_u64("EPOCHFS_MODEL_OPS", 40) as usize;
    let first = env_u64("EPOCHFS_MODEL_SEED", 1);
    let cpus = thread::available_parallelism().map_or(1, usize::from) as u64;
    let jobs = env_u64("EPOCHFS_MODEL_JOBS", cpus.min(4)).max(1);
    let started = Instant::now();
    let next = AtomicU64::new(0);
    let failures = Mutex::new(BTreeMap::<String, Failure>::new());
    thread::scope(|scope| {
        for _ in 0..jobs {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= cases {
                        return;
                    }
                    let seed = first + i;
                    let case = generate(seed, len, focus);
                    let what = format!("seed {seed}\n{case}");
                    if let Some(d) = with_watchdog(&what, || run_case(&case, None)) {
                        let mut map = failures.lock().unwrap();
                        let entry = map.entry(d.class.clone()).or_insert_with(|| Failure {
                            seeds: Vec::new(),
                            case,
                            first: d,
                        });
                        entry.seeds.push(seed);
                    }
                }
            });
        }
    });
    let ran = started.elapsed();
    let failures = failures.into_inner().unwrap();
    println!("model_ops: {cases} sequences x {len} operations, {jobs} jobs, {ran:.1?}");
    if failures.is_empty() {
        return;
    }
    let texts: Vec<String> = thread::scope(|scope| {
        let workers: Vec<_> = failures
            .values()
            .map(|f| {
                scope.spawn(move || {
                    let (small, d) = shrink(&f.case, &f.first, None);
                    let body = report(Some(f.seeds[0]), &small, &d);
                    let n = f.seeds.len();
                    format!("\n{n} of {cases} sequences, seeds {:?}\n{body}\n", f.seeds)
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    panic!(
        "EpochFS diverges from ext4 in {} way(s):\n{}",
        texts.len(),
        texts.concat()
    );
}

/// One class of divergence; `case` and `first` belong to `seeds[0]`.
struct Failure {
    seeds: Vec<u64>,
    case: Case,
    first: Divergence,
}

#[test]
fn model_ops_match_ext4() {
    run_many(None);
}

#[test]
fn model_ops_m1_save_in_read_only_directory() {
    run_many(Some(Focus::ReadOnlyDir));
}

#[test]
fn model_ops_m2_list_unsearchable_directory() {
    run_many(Some(Focus::UnsearchableDir));
}

#[test]
fn model_ops_m3_rename_open_file_out_of_bypass() {
    run_many(Some(Focus::RenameAcrossBypassWhileOpen));
}

/// Replays `EPOCHFS_MODEL_REPLAY`; does nothing when it is unset.
#[test]
fn model_ops_replay() {
    let Ok(file) = std::env::var("EPOCHFS_MODEL_REPLAY") else {
        return;
    };
    require_fuse();
    let text = fs::read_to_string(&file).unwrap_or_else(|e| panic!("{file}: {e}"));
    let case: Case = text.parse().unwrap_or_else(|e| panic!("{file}: {e}"));
    if let Some(d) = with_watchdog(&text, || run_case(&case, None)) {
        panic!("{}", report(None, &case, &d));
    }
}

/// Sequences that once diverged from ext4.
const REGRESSIONS: &[&str] = &[
    "# close a file whose directory became unsearchable\n\
     window-ms 200\n\
     format 2\n\
     chmod a 644\n\
     mkdir c 755\n\
     rename long-name.txt long-name.txt\n\
     save-fsync c/b 11:14\n\
     open 0 rw+creat+trunc c/b\n\
     patch c/b 18 8:29\n\
     chmod c 644\n\
     hclose 0\n\
     truncate c/b 16\n\
     ",
    "# write through a handle of a bypassed file in a directory that got a tracked name\n\
     window-ms 200\n\
     format 3\n\
     chmod a 644\n\
     settle\n\
     save a 22:0\n\
     save c 13:4097\n\
     mkdir x.o 700\n\
     open 1 rw+creat+trunc x.o/long-name.txt\n\
     chmod c 600\n\
     check\n\
     patch x.o/long-name.txt 0 8:39\n\
     chmod x.o 644\n\
     hread 1 26 131075\n\
     rename-noreplace x.o long-name.txt\n\
     save a 22:4096\n\
     mkdir long-name.txt/b 700\n\
     read-trunc c\n\
     rename long-name.txt long-name.txt/long-name.txt\n\
     save b 19:9\n\
     hwrite 1 131071 7:38\n\
     chmod long-name.txt 644\n\
     unlink b\n\
     ",
    "# write after the file got a bypassed name and a new mode\n\
     window-ms 200\n\
     format 3\n\
     save c 20:0\n\
     chmod c 640\n\
     open 0 append c\n\
     rename c x.o\n\
     chmod x.o 644\n\
     hwrite 0 0 23:1\n\
     ",
    "# fsync a directory that was removed\n\
     window-ms 10\n\
     format 3\n\
     mkdir c 775\n\
     open 2 r c\n\
     rmdir c\n\
     hfsync 2\n\
     ",
    "# rename an unsearchable bypassed directory to a tracked name\n\
     window-ms 200\n\
     format 3\n\
     open 1 rw+creat+trunc b\n\
     rename-exchange a a\n\
     patch b 0 3:22\n\
     chmod b 644\n\
     mkdir target 700\n\
     mkdir target/long-name.txt 700\n\
     rename target/long-name.txt target/long-name.txt\n\
     chmod target 644\n\
     append b 17:17\n\
     remount\n\
     save target/x.o 25:0\n\
     save a 23:31\n\
     patch target/long-name.txt 0 6:9\n\
     rename target b\n\
     read target\n\
     chmod target 644\n\
     rename target long-name.txt\n\
     save long-name.txt/a 18:0\n\
     open 0 append long-name.txt/long-name.txt\n\
     settle\n\
     mkdir long-name.txt/b 700\n\
     mkdir b 775\n\
     save long-name.txt/b 2:17\n\
     chmod a 600\n\
     rename-noreplace long-name.txt long-name.txt\n\
     chmod long-name.txt 644\n\
     settle\n\
     unlink a\n\
     open 1 r long-name.txt/long-name.txt\n\
     save-fsync long-name.txt/b 15:0\n\
     ",
];

#[test]
fn model_ops_fixed_divergences_stay_fixed() {
    require_fuse();
    for text in REGRESSIONS {
        let case: Case = text.parse().unwrap();
        if let Some(d) = with_watchdog(text, || run_case(&case, None)) {
            panic!("{}", report(None, &case, &d));
        }
    }
}

/// The text form must round-trip, otherwise a saved failure would replay as something else.
#[test]
fn model_ops_text_form_round_trips_and_generation_is_deterministic() {
    for seed in 0..30 {
        let case = generate(seed, 60, None);
        assert_eq!(
            case.to_string().parse::<Case>().unwrap(),
            case,
            "seed {seed}"
        );
        assert_eq!(generate(seed, 60, None), case, "seed {seed}");
    }
}

/// Detection power: defects planted in a plain directory must be found and shrunk to a handful
/// of operations. This needs no FUSE and stays valid after the real defects are fixed.
#[test]
fn model_ops_detects_and_shrinks_planted_bugs() {
    for (bug, max_ops) in [
        (PlantedBug::AppendTruncates, 5),
        (PlantedBug::RenameKeepsTarget, 5),
        (PlantedBug::CloseResurrects, 5),
    ] {
        let found = AtomicBool::new(false);
        for seed in 0..200 {
            let mut case = generate(seed, 40, None);
            case.window_ms = 0;
            let Some(d) = run_case(&case, Some(bug)) else {
                continue;
            };
            let (small, d) = shrink(&case, &d, Some(bug));
            println!("{bug:?}, seed {seed}\n{}", report(None, &small, &d));
            assert!(
                small.ops.len() <= max_ops,
                "{bug:?} shrank only to {} operations:\n{small}",
                small.ops.len()
            );
            found.store(true, Ordering::Relaxed);
            break;
        }
        assert!(
            found.into_inner(),
            "{bug:?} was not detected in 200 sequences"
        );
    }
}
