//! S1-5: after a failed commit, unmounting and mounting again brings the lower directory back in
//! line with committed history (assessment A1), driven through the real daemon and kernel.

#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(20);

const EIO: i32 = 5;
const EACCES: i32 = 13;
const EROFS: i32 = 30;
/// `O_TRUNC` on every Linux target Rust supports except the MIPS/SPARC families.
const O_TRUNC: i32 = 0o1000;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Ws {
    root: PathBuf,
    daemon: Option<Child>,
}

type Tree = BTreeMap<String, String>;

impl Ws {
    fn new() -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/s1-5-tmp")
            .join(format!("{}-{id}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        for sub in ["lower", "mnt", "xdg", "run", "lower/empty-dir"] {
            fs::create_dir(root.join(sub)).unwrap();
        }
        let ws = Self { root, daemon: None };
        for (name, content) in [("a.txt", "alpha"), ("b.txt", "beta")] {
            fs::write(ws.path("lower").join(name), content).unwrap();
        }
        let out = ws.cli(&["init", "--lower", "lower", "--state-dir", "state"]);
        assert!(out.status.success(), "{out:?}");
        ws
    }

    fn path(&self, sub: &str) -> PathBuf {
        self.root.join(sub)
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.args(args)
            .current_dir(&self.root)
            .env("XDG_STATE_HOME", self.path("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.path("run"))
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_FAILPOINT")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn cli(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    fn mount(&mut self, coalesce_ms: &str) {
        let _ = fs::remove_file(self.path("ready"));
        let log = File::create(self.path("mount.log")).unwrap();
        let mut child = self
            .cmd(&["mount", "--lower", "lower", "--state-dir", "state"])
            .args(["--mountpoint", "mnt", "--ready-file", "ready"])
            .args(["--coalesce-ms", coalesce_ms])
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !fs::metadata(self.path("ready")).is_ok_and(|m| m.len() > 0) {
            assert!(
                child.try_wait().unwrap().is_none() && start.elapsed() < TIMEOUT,
                "mount failed: {}",
                self.log()
            );
            sleep(Duration::from_millis(5));
        }
        self.daemon = Some(child);
    }

    /// Unmounts normally; returns whether the daemon exited successfully.
    fn unmount(&mut self) -> bool {
        let start = Instant::now();
        loop {
            let out = self.cli(&["unmount", "--mountpoint", "mnt"]);
            if out.status.success() {
                break;
            }
            // The kernel reports the last close of a file asynchronously.
            assert!(start.elapsed() < TIMEOUT, "unmount failed: {out:?}");
            sleep(Duration::from_millis(20));
        }
        self.daemon.take().unwrap().wait().unwrap().success()
    }

    fn log(&self) -> String {
        fs::read_to_string(self.path("mount.log")).unwrap_or_default()
    }

    /// Makes every commit fail before it reaches the WAL.
    fn break_commits(&self) {
        let lock = self.path("state/wal/commit.lock");
        let _ = fs::remove_file(&lock);
        fs::create_dir(lock).unwrap();
    }

    fn repair_commits(&self) {
        fs::remove_dir(self.path("state/wal/commit.lock")).unwrap();
    }

    fn lower_tree(&self) -> Tree {
        let mut out = Tree::new();
        for entry in fs::read_dir(self.path("lower")).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::metadata(&path).unwrap();
            let content = if meta.is_dir() {
                "<dir>".to_string()
            } else {
                fs::read_to_string(&path).unwrap()
            };
            let mode = meta.permissions().mode() & 0o7777;
            let name = path.file_name().unwrap().to_str().unwrap().to_string();
            out.insert(name, format!("{mode:o} {content}"));
        }
        out
    }
}

impl Drop for Ws {
    fn drop(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = child.kill();
            let _ = child.wait();
            let _ = Command::new("fusermount3")
                .arg("-uz")
                .arg(self.path("mnt"))
                .stderr(Stdio::null())
                .status();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn write_synced(path: &Path, content: &str) -> io::Result<()> {
    let mut f = File::create(path)?;
    f.write_all(content.as_bytes())?;
    f.sync_all()
}

fn open_read_only_truncating(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(O_TRUNC)
        .open(path)
}

type Op = fn(&Path) -> io::Result<()>;

const OPS: [(&str, Op); 8] = [
    ("unlink", |m| fs::remove_file(m.join("a.txt"))),
    ("rename", |m| fs::rename(m.join("a.txt"), m.join("b.txt"))),
    ("truncate", |m| {
        let f = OpenOptions::new().write(true).open(m.join("a.txt"))?;
        f.set_len(2)?;
        f.sync_all()
    }),
    ("setattr", |m| {
        fs::set_permissions(m.join("a.txt"), Permissions::from_mode(0o600))
    }),
    ("create", |m| write_synced(&m.join("new.txt"), "new")),
    ("mkdir", |m| fs::create_dir(m.join("new-dir"))),
    ("rmdir", |m| fs::remove_dir(m.join("empty-dir"))),
    ("open(O_RDONLY|O_TRUNC)", |m| {
        open_read_only_truncating(&m.join("a.txt")).map(drop)
    }),
];

#[test]
fn next_mount_undoes_each_operation_whose_commit_failed() {
    let mut problems = Vec::new();
    for (name, op) in OPS {
        let mut ws = Ws::new();
        let committed = ws.lower_tree();
        ws.mount("0");
        ws.break_commits();
        let first = op(&ws.path("mnt")).map_err(|e| e.raw_os_error());
        let after_first = ws.lower_tree();
        // Stopped now: whatever comes next must not reach the lower directory.
        let second = fs::remove_file(ws.path("mnt/b.txt")).map_err(|e| e.raw_os_error());
        let after_second = ws.lower_tree();
        ws.repair_commits();
        let clean_exit = ws.unmount();
        ws.mount("0");
        ws.unmount();
        if first != Err(Some(EIO))
            || second != Err(Some(EROFS))
            || after_second != after_first
            || clean_exit
            || ws.lower_tree() != committed
        {
            problems.push(format!(
                "{name}: returned {first:?}, then unlink {second:?}; lower {after_first:?} -> \
                 {after_second:?}; daemon reported success: {clean_exit}; after remount {:?}",
                ws.lower_tree()
            ));
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn next_mount_undoes_a_change_whose_commit_failed_during_the_final_flush() {
    let mut ws = Ws::new();
    let committed = ws.lower_tree();
    ws.mount("60000");
    fs::write(ws.path("mnt/a.txt"), "never committed").unwrap();
    ws.break_commits();
    assert!(!ws.unmount(), "lost changes must be reported");
    assert!(ws.log().contains("never committed"), "{}", ws.log());
    ws.repair_commits();
    ws.mount("0");
    assert!(ws.unmount());
    assert_eq!(ws.lower_tree(), committed);
}

#[test]
fn read_only_open_with_truncate_needs_write_permission_like_native() {
    let mut ws = Ws::new();
    if fs::metadata(&ws.root).unwrap().uid() == 0 {
        eprintln!("unavailable: root bypasses permission checks");
        return;
    }
    let native = ws.path("native");
    fs::write(&native, "alpha").unwrap();
    ws.mount("0");
    let mounted = ws.path("mnt/a.txt");
    for path in [&native, &mounted] {
        fs::set_permissions(path, Permissions::from_mode(0o444)).unwrap();
        let err = open_read_only_truncating(path).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(EACCES), "{}", path.display());
        assert_eq!(fs::read_to_string(path).unwrap(), "alpha");
        fs::set_permissions(path, Permissions::from_mode(0o644)).unwrap();
        let file = open_read_only_truncating(path).unwrap();
        assert_eq!(file.metadata().unwrap().len(), 0);
        assert_eq!(fs::read_to_string(path).unwrap(), "");
    }
}
