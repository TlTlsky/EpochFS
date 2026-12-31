//! Regression tests for the defects listed in issue #22 (`E..`) and in the 2026-12-30 assessment
//! (`N..`, `A..`, `BIG`). Each test was written against the unfixed code, where it failed.
//!
//! ```text
//! cargo test -p epochfs-cli --test known_defects        # all
//! cargo test -p epochfs-cli --test known_defects n1_    # one defect
//! ```
//!
//! Reading a failure: `[E01] ...` is the defect itself. `SETUP: ...` means the scenario could not
//! be built (no FUSE, no `node`, a control case broke), which says nothing about the defect.
//!
//! The tests only use the CLI, real FUSE mounts, the UI's HTTP API and the on-disk workspace.
//! Crash cases use a 10-minute coalesce window, so the kill lands inside it on any machine.
#![cfg(target_os = "linux")]

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const MIB: u64 = 1024 * 1024;
/// One MiB above the default CAS threshold: hashed only, content never stored.
const BIG_LEN: u64 = 65 * MIB;
/// Commit every write immediately.
const NO_COALESCE: u64 = 0;
/// Nothing unsynced is committed before the test kills the daemon.
const HOLD_COALESCE: u64 = 600_000;
const DAEMON_TIMEOUT: Duration = Duration::from_secs(60);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

struct Daemon {
    child: Child,
    mnt: PathBuf,
    log: PathBuf,
}

struct Workspace {
    root: PathBuf,
    lower: PathBuf,
    state: PathBuf,
    daemons: Vec<Daemon>,
}

impl Workspace {
    /// Creates an uninitialised workspace; seed `lower`, then call [`Self::init`].
    fn new(tag: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/known-defects-tmp")
            .join(format!("{tag}-{}-{id}", std::process::id()));
        for dir in ["lower", "xdg", "run"] {
            fs::create_dir_all(root.join(dir)).expect("SETUP: create test directories");
        }
        let root = fs::canonicalize(root).expect("SETUP: canonicalize test root");
        Self {
            lower: root.join("lower"),
            state: root.join("state"),
            root,
            daemons: Vec::new(),
        }
    }

    fn init(&self) {
        let (lower, state) = (path_str(&self.lower), path_str(&self.state));
        self.ok(&[
            "init",
            "--lower",
            lower,
            "--state-dir",
            state,
            "--name",
            "ws",
        ]);
    }

    fn cmd(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.current_dir(&self.root)
            .env("XDG_STATE_HOME", self.root.join("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.root.join("run"))
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_FAILPOINT")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn cli(&self, args: &[&str]) -> Output {
        self.cmd().args(args).output().expect("SETUP: run epochfs")
    }

    /// Runs a command that has to succeed for the scenario to exist.
    fn ok(&self, args: &[&str]) -> String {
        let out = self.cli(args);
        assert!(
            out.status.success(),
            "SETUP: epochfs {args:?} failed: {}",
            describe(&out)
        );
        String::from_utf8(out.stdout).expect("SETUP: utf-8 stdout")
    }

    fn mount(&mut self, coalesce_ms: u64) -> PathBuf {
        self.mount_as("main", coalesce_ms, &[])
    }

    fn mount_as(&mut self, branch: &str, coalesce_ms: u64, extra: &[&str]) -> PathBuf {
        self.try_mount(branch, coalesce_ms, extra)
            .unwrap_or_else(|e| panic!("SETUP: mount of branch '{branch}' failed: {e}"))
    }

    /// Mounts `branch` and returns the mountpoint, or the daemon's output if it exits instead.
    fn try_mount(
        &mut self,
        branch: &str,
        coalesce_ms: u64,
        extra: &[&str],
    ) -> Result<PathBuf, String> {
        assert!(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open("/dev/fuse")
                .is_ok(),
            "SETUP: /dev/fuse is not accessible to this user"
        );
        let n = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let mnt = self.root.join(format!("mnt-{branch}-{n}"));
        let ready = self.root.join(format!("ready-{n}"));
        let log = self.root.join(format!("mount-{n}.log"));
        fs::create_dir(&mnt).expect("SETUP: create mountpoint");
        let out = File::create(&log).expect("SETUP: create mount log");
        let child = self
            .cmd()
            .args(["mount", "--lower", path_str(&self.lower)])
            .args(["--state-dir", path_str(&self.state)])
            .args(["--mountpoint", path_str(&mnt)])
            .args(["--ready-file", path_str(&ready)])
            .args(["--branch", branch])
            .args(["--coalesce-ms", &coalesce_ms.to_string()])
            .args(extra)
            .stdout(out.try_clone().expect("SETUP: clone log handle"))
            .stderr(out)
            .spawn()
            .expect("SETUP: spawn epochfs mount");
        self.daemons.push(Daemon {
            child,
            mnt: mnt.clone(),
            log,
        });
        let daemon = self.daemons.last_mut().expect("daemon just pushed");
        let start = Instant::now();
        while start.elapsed() < DAEMON_TIMEOUT {
            if fs::metadata(&ready).is_ok_and(|m| m.len() > 0) {
                return Ok(mnt);
            }
            if let Some(status) = daemon.child.try_wait().expect("SETUP: poll daemon") {
                let log = fs::read_to_string(&daemon.log).unwrap_or_default();
                self.daemons.pop();
                return Err(format!("{status}: {}", log.trim()));
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("SETUP: daemon neither became ready nor exited within {DAEMON_TIMEOUT:?}");
    }

    /// Output of the most recently started, still running daemon.
    fn mount_log(&self) -> String {
        let daemon = self.daemons.last().expect("SETUP: no running daemon");
        fs::read_to_string(&daemon.log).expect("SETUP: read mount log")
    }

    /// Unmounts every view cleanly and waits for the daemons to exit.
    fn unmount(&mut self) {
        while let Some(mnt) = self.daemons.first().map(|d| d.mnt.clone()) {
            let start = Instant::now();
            // EBUSY is retried: a child being spawned by a parallel test holds a copy of this
            // process's open files until it execs.
            loop {
                let out = self.cli(&["unmount", "--mountpoint", path_str(&mnt)]);
                if out.status.success() {
                    break;
                }
                assert!(
                    describe(&out).contains("busy") && start.elapsed() < DAEMON_TIMEOUT,
                    "SETUP: unmount failed: {}",
                    describe(&out)
                );
                thread::sleep(Duration::from_millis(20));
            }
            // Stays in `daemons` until it is gone, so a panic here still cleans it up on drop.
            let child = &mut self.daemons[0].child;
            while child.try_wait().expect("SETUP: poll daemon").is_none() {
                assert!(
                    start.elapsed() < DAEMON_TIMEOUT,
                    "SETUP: daemon did not exit after unmount"
                );
                thread::sleep(Duration::from_millis(10));
            }
            self.daemons.remove(0);
        }
    }

    /// SIGKILLs every daemon but leaves the dead mounts in place.
    fn kill_daemons(&mut self) {
        for daemon in &mut self.daemons {
            let _ = daemon.child.kill();
            let _ = daemon.child.wait();
        }
    }

    /// SIGKILLs every daemon and detaches the dead mounts.
    fn crash(&mut self) {
        for mut daemon in std::mem::take(&mut self.daemons) {
            let _ = daemon.child.kill();
            let _ = daemon.child.wait();
            let _ = Command::new("fusermount3")
                .arg("-uz")
                .arg(&daemon.mnt)
                .stderr(Stdio::null())
                .status();
        }
    }

    /// Number of paths whose content on disk disagrees with the metadata (offline check).
    fn drifted_paths(&self, branch: &str) -> u64 {
        // The exit code is ignored on purpose: reporting drift as a failure is also correct.
        let out = self.cli(&[
            "fsck",
            "--state-dir",
            path_str(&self.state),
            "--branch",
            branch,
            "--check-only",
            "--verify-content",
            "--json",
        ]);
        serde_json::from_slice::<Value>(&out.stdout)
            .ok()
            .and_then(|v| v["lower_sync"]["drifted_paths"].as_u64())
            .unwrap_or_else(|| panic!("SETUP: no drift count from fsck: {}", describe(&out)))
    }

    /// `(seq, op)` of all events on `path`, oldest first.
    fn events(&self, path: &str) -> Vec<(u64, String)> {
        let state = path_str(&self.state);
        let raw = self.ok(&["history", "--state-dir", state, "--path", path, "--json"]);
        let events: Vec<Value> = serde_json::from_str(&raw).expect("SETUP: history JSON");
        let mut out: Vec<_> = events
            .iter()
            .map(|e| {
                let seq = e["seq"].as_u64().expect("SETUP: event seq");
                (seq, e["op"].as_str().unwrap_or_default().to_string())
            })
            .collect();
        out.sort();
        out
    }

    fn wal(&self) -> PathBuf {
        self.state.join("wal/wal.log")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        self.crash();
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn path_str(p: &Path) -> &str {
    p.to_str().expect("SETUP: utf-8 path")
}

fn describe(out: &Output) -> String {
    format!(
        "exit {:?}, stdout: {}, stderr: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).trim(),
        String::from_utf8_lossy(&out.stderr).trim()
    )
}

fn put(path: &Path, content: &str) {
    fs::write(path, content).unwrap_or_else(|e| panic!("SETUP: write {}: {e}", path.display()));
}

fn try_put_synced(path: &Path, content: &str) -> std::io::Result<()> {
    let mut f = File::create(path)?;
    f.write_all(content.as_bytes())?;
    f.sync_all()
}

fn put_synced(path: &Path, content: &str) {
    try_put_synced(path, content)
        .unwrap_or_else(|e| panic!("SETUP: synced write {}: {e}", path.display()));
}

/// Content of a small file, or the error kind, for comparisons and messages.
fn show(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| format!("<{:?}>", e.kind()))
}

fn mode(path: &Path) -> u32 {
    let meta = fs::metadata(path).unwrap_or_else(|e| panic!("SETUP: stat {}: {e}", path.display()));
    meta.permissions().mode() & 0o777
}

/// Writes a file above the CAS threshold that starts with `tag` (sparse, so it is cheap).
fn put_big(path: &Path, tag: &str) {
    let mut f = File::create(path).expect("SETUP: create big file");
    f.write_all(tag.as_bytes()).expect("SETUP: write big file");
    f.set_len(BIG_LEN).expect("SETUP: extend big file");
    f.sync_all().expect("SETUP: sync big file");
}

/// Length and leading tag of a big file.
fn show_big(path: &Path) -> String {
    let mut head = [0u8; 4];
    match File::open(path).and_then(|mut f| {
        f.read_exact(&mut head)?;
        f.metadata()
    }) {
        Ok(meta) => format!("{}:{}", String::from_utf8_lossy(&head), meta.len()),
        Err(e) => format!("<{:?}>", e.kind()),
    }
}

/// Inverts one byte of `needle` inside the WAL, i.e. inside a checksummed payload.
/// Returns the offset so that [`flip_byte`] can undo it.
fn corrupt_wal(wal: &Path, needle: &str) -> u64 {
    let bytes = fs::read(wal).expect("SETUP: read WAL");
    let at = bytes
        .windows(needle.len())
        .position(|w| w == needle.as_bytes())
        .unwrap_or_else(|| panic!("SETUP: '{needle}' not found in WAL")) as u64;
    assert!(
        at + 512 < bytes.len() as u64,
        "SETUP: corruption must hit the middle of the WAL, not its tail"
    );
    flip_byte(wal, at);
    at
}

fn flip_byte(path: &Path, at: u64) {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("SETUP: open WAL");
    let mut byte = [0u8];
    f.seek(SeekFrom::Start(at)).expect("SETUP: seek WAL");
    f.read_exact(&mut byte).expect("SETUP: read WAL byte");
    f.seek(SeekFrom::Start(at)).expect("SETUP: seek WAL");
    f.write_all(&[!byte[0]]).expect("SETUP: write WAL byte");
    f.sync_all().expect("SETUP: sync WAL");
}

// ---------------------------------------------------------------------------------------------
// Restore: E01, N3, A1
// ---------------------------------------------------------------------------------------------

/// Checkpoint `clean` holds `d/f`; now `d` is a plain file and `x.txt` is new, so restoring
/// `d/f` cannot work. Returns the mountpoint of the still running view.
fn dir_replaced_by_file(ws: &mut Workspace) -> PathBuf {
    fs::create_dir(ws.lower.join("d")).expect("SETUP: mkdir d");
    put(&ws.lower.join("d/f"), "keep");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    ws.ok(&["checkpoint", "create", "clean", "--mount", path_str(&mnt)]);
    fs::remove_file(mnt.join("d/f")).expect("SETUP: rm d/f");
    fs::remove_dir(mnt.join("d")).expect("SETUP: rmdir d");
    put_synced(&mnt.join("d"), "plain");
    put_synced(&mnt.join("x.txt"), "new file");
    remount(ws)
}

/// The kernel reports the last close of a file asynchronously, and restore refuses files that
/// still look open. A fresh daemon has no such leftovers, so it only sees the scenario itself.
fn remount(ws: &mut Workspace) -> PathBuf {
    ws.unmount();
    ws.mount(NO_COALESCE)
}

fn check_failed_restore_changes_nothing(online: bool) {
    let mut problems = Vec::new();
    for force in [false, true] {
        let mut ws = Workspace::new("e01");
        let mnt = dir_replaced_by_file(&mut ws);
        if !online {
            ws.unmount();
        }
        let state = ws.state.clone();
        let mut args = vec!["restore", "clean", "--paths", "d/f,x.txt"];
        if online {
            args.extend(["--mount", path_str(&mnt)]);
        } else {
            args.extend(["--state-dir", path_str(&state)]);
        }
        if force {
            args.push("--force");
        }
        let out = ws.cli(&args);
        assert!(
            !out.status.success(),
            "SETUP: restore below a plain file was expected to be refused: {}",
            describe(&out)
        );
        if online {
            ws.unmount();
        }
        let (x, d) = (show(&ws.lower.join("x.txt")), show(&ws.lower.join("d")));
        let drift = ws.drifted_paths("main");
        if (x.as_str(), d.as_str(), drift) != ("new file", "plain", 0) {
            problems.push(format!(
                "force={force}: x.txt={x:?} d={d:?} drifted_paths={drift}"
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "[E01] a refused restore (online={online}) must leave files and metadata unchanged \
         (x.txt=\"new file\" d=\"plain\" drifted_paths=0), got: {problems:#?}"
    );
}

#[test]
fn e01_refused_online_restore_changes_nothing() {
    check_failed_restore_changes_nothing(true);
}

#[test]
fn e01_refused_offline_restore_changes_nothing() {
    check_failed_restore_changes_nothing(false);
}

#[test]
fn n3_mount_stays_writable_after_refused_restore() {
    let mut ws = Workspace::new("n3");
    let mnt = dir_replaced_by_file(&mut ws);
    let args = ["restore", "clean", "--paths", "d/f", "--mount"];
    let out = ws.cli(&[&args[..], &[path_str(&mnt)]].concat());
    assert!(
        !out.status.success(),
        "SETUP: restore below a plain file was expected to be refused: {}",
        describe(&out)
    );

    let write = try_put_synced(&mnt.join("unrelated"), "q");
    let checkpoint = ws.cli(&["checkpoint", "create", "after", "--mount", path_str(&mnt)]);
    assert!(
        write.is_ok() && checkpoint.status.success(),
        "[N3] a refused restore must not stop the mount from accepting writes: \
         write to an unrelated file: {write:?}; checkpoint: {}",
        describe(&checkpoint)
    );
}

/// Makes the running engine hit a real storage error, independent of any restore: another process
/// appends a damaged frame to the shared WAL, so the next commit finds it when catching up and stops
/// the engine. The WAL is put back afterwards; only the daemon's in-memory state stays failed.
fn stop_engine(ws: &Workspace, mnt: &Path) {
    let wal = ws.wal();
    let len = fs::metadata(&wal).expect("SETUP: stat WAL").len();
    let mut f = OpenOptions::new()
        .append(true)
        .open(&wal)
        .expect("SETUP: open WAL");
    f.write_all(&[0xff; 64])
        .expect("SETUP: append a damaged frame");

    let trip = try_put_synced(&mnt.join("trip"), "after");

    f.set_len(len).expect("SETUP: shrink WAL");
    assert!(
        trip.is_err(),
        "SETUP: a commit onto a damaged WAL was expected to fail"
    );
    assert!(
        try_put_synced(&mnt.join("probe"), "x").is_err(),
        "SETUP: the engine was expected to stay stopped"
    );
}

fn workspace_with_stopped_engine(tag: &str) -> (Workspace, PathBuf) {
    let mut ws = Workspace::new(tag);
    put(&ws.lower.join("t.txt"), "tracked");
    put(&ws.lower.join("trip"), "before");
    put(&ws.lower.join("sized"), "12345");
    put(&ws.lower.join("moded"), "x");
    fs::set_permissions(ws.lower.join("moded"), fs::Permissions::from_mode(0o644))
        .expect("SETUP: chmod");
    fs::create_dir(ws.lower.join("old-dir")).expect("SETUP: mkdir");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    put_synced(&mnt.join("wal-needle"), "1");
    put_synced(&mnt.join("later"), "2");
    put_synced(&mnt.join("last"), "3");
    stop_engine(&ws, &mnt);
    (ws, mnt)
}

#[test]
fn a1_stopped_engine_rejects_changes_before_touching_files() {
    let (ws, mnt) = workspace_with_stopped_engine("a1-reject");
    let snapshot = || {
        let names = [
            "t.txt", "moved", "new-dir", "new-file", "old-dir", "sized", "moded",
        ];
        names.map(|n| match fs::metadata(ws.lower.join(n)) {
            Ok(m) => format!("{n}: {} bytes, mode {:o}", m.len(), m.permissions().mode()),
            Err(e) => format!("{n}: <{:?}>", e.kind()),
        })
    };
    type Op<'a> = (&'a str, Box<dyn Fn() -> std::io::Result<()> + 'a>);
    let ops: [Op; 7] = [
        (
            "rename",
            Box::new(|| fs::rename(mnt.join("later"), mnt.join("moved"))),
        ),
        ("mkdir", Box::new(|| fs::create_dir(mnt.join("new-dir")))),
        (
            "create",
            Box::new(|| try_put_synced(&mnt.join("new-file"), "x")),
        ),
        ("rmdir", Box::new(|| fs::remove_dir(mnt.join("old-dir")))),
        (
            "truncate",
            Box::new(|| {
                let f = OpenOptions::new().write(true).open(mnt.join("sized"))?;
                f.set_len(1)?;
                f.sync_all()
            }),
        ),
        (
            "chmod",
            Box::new(|| fs::set_permissions(mnt.join("moded"), fs::Permissions::from_mode(0o600))),
        ),
        ("unlink", Box::new(|| fs::remove_file(mnt.join("t.txt")))),
    ];
    let mut problems = Vec::new();
    for (name, op) in ops {
        let before = snapshot();
        let result = op();
        let after = snapshot();
        if result.is_ok() || before != after {
            let changed: Vec<_> = before.iter().zip(&after).filter(|(b, a)| b != a).collect();
            problems.push(format!("{name}: returned {result:?}, changed {changed:?}"));
        }
    }
    assert!(
        problems.is_empty(),
        "[A1] a stopped engine must refuse every change before touching the lower directory: \
         {problems:#?}"
    );
}

#[test]
fn a1_remount_realigns_files_after_failed_commits() {
    let (mut ws, mnt) = workspace_with_stopped_engine("a1-remount");
    let _ = fs::remove_file(mnt.join("t.txt"));
    ws.unmount();
    ws.mount(NO_COALESCE);
    ws.unmount();
    let drift = ws.drifted_paths("main");
    assert_eq!(
        drift,
        0,
        "[A1] operations failed with EIO, so the next mount must bring files and metadata back in \
         line; lower now has t.txt={:?} trip={:?}",
        show(&ws.lower.join("t.txt")),
        show(&ws.lower.join("trip"))
    );
}

// ---------------------------------------------------------------------------------------------
// Branches and history: E03, E04, E05
// ---------------------------------------------------------------------------------------------

#[test]
fn e03_restoring_mode_on_child_branch_keeps_parent_mode() {
    let mut ws = Workspace::new("e03");
    let parent_file = ws.lower.join("run.sh");
    put(&parent_file, "echo hi");
    fs::set_permissions(&parent_file, fs::Permissions::from_mode(0o644)).expect("SETUP: chmod");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    ws.ok(&["checkpoint", "create", "c1", "--mount", path_str(&mnt)]);
    fs::set_permissions(mnt.join("run.sh"), fs::Permissions::from_mode(0o755))
        .expect("SETUP: chmod through the mount");
    ws.unmount();
    let state = ws.state.clone();
    let state = path_str(&state);
    ws.ok(&["fork", "main@head", "--name", "kid", "--state-dir", state]);
    assert_eq!(
        mode(&parent_file),
        0o755,
        "SETUP: parent mode before restore"
    );

    ws.ok(&["restore", "c1", "--state-dir", state, "--branch", "kid"]);

    let kid = ws.mount_as("kid", NO_COALESCE, &[]);
    assert_eq!(mode(&kid.join("run.sh")), 0o644, "SETUP: child mode");
    let parent = mode(&parent_file);
    assert_eq!(
        parent, 0o755,
        "[E03] restoring 0644 on branch 'kid' changed the parent's file to {parent:o}"
    );
}

/// Writes AAAA, BBBB, CCCC to `f` on main, optionally with commits on `side` before the last one,
/// runs `gc --keep-events 2` on main and reads the first version back through a fork.
fn first_version_after_gc(interleave: bool) -> String {
    let mut ws = Workspace::new("e04");
    put(&ws.lower.join("f"), "0");
    put(&ws.lower.join("g"), "0");
    ws.init();
    let main = ws.mount(NO_COALESCE);
    ws.ok(&[
        "fork",
        "main@head",
        "--name",
        "side",
        "--mount",
        path_str(&main),
    ]);
    let side = ws.mount_as("side", NO_COALESCE, &[]);
    put_synced(&main.join("f"), "AAAA");
    let first = ws.events("f").last().expect("SETUP: event for AAAA").0;
    put_synced(&main.join("f"), "BBBB");
    if interleave {
        for i in 0..3 {
            put_synced(&side.join("g"), &format!("side{i}"));
        }
    }
    put_synced(&main.join("f"), "CCCC");
    ws.unmount();
    let state = ws.state.clone();
    let state = path_str(&state);
    ws.ok(&[
        "gc",
        "--state-dir",
        state,
        "--branch",
        "main",
        "--keep-events",
        "2",
        "--grace-secs",
        "0",
    ]);

    let rev = format!("@seq:{first}");
    let fork = ws.cli(&["fork", &rev, "--name", "old", "--state-dir", state]);
    if !fork.status.success() {
        return format!("fork refused: {}", describe(&fork));
    }
    let old = ws.mount_as("old", NO_COALESCE, &[]);
    show(&old.join("f"))
}

#[test]
fn e04_writes_on_other_branches_do_not_shrink_gc_retention() {
    assert_eq!(
        first_version_after_gc(false),
        "AAAA",
        "SETUP: control without writes on the other branch"
    );
    assert_eq!(
        first_version_after_gc(true),
        "AAAA",
        "[E04] writes on branch 'side' made gc on 'main' drop content that --keep-events 2 keeps"
    );
}

#[test]
fn e05_fork_from_collected_history_is_refused() {
    let mut ws = Workspace::new("e05");
    put(&ws.lower.join("z"), "z");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    put_synced(&mnt.join("data.txt"), "AAAA");
    let first = ws.events("data.txt").last().expect("SETUP: events").0;
    put_synced(&mnt.join("data.txt"), "BBBB");
    put_synced(&mnt.join("data.txt"), "CCCC");
    ws.unmount();
    let state = path_str(&ws.state);
    let raw = ws.ok(&[
        "gc",
        "--state-dir",
        state,
        "--keep-events",
        "1",
        "--grace-secs",
        "0",
        "--json",
    ]);
    let report: Value = serde_json::from_str(&raw).expect("SETUP: gc JSON");
    assert!(
        report["tombstoned"].as_u64() >= Some(1),
        "SETUP: gc should have collected the first version: {report}"
    );

    let rev = format!("@seq:{first}");
    let fork = ws.cli(&["fork", &rev, "--name", "old", "--state-dir", state]);
    let branches = ws.ok(&["branches", "--state-dir", state, "--json"]);
    let registered = branches.contains("\"old\"");
    let names_file = String::from_utf8_lossy(&fork.stderr).contains("data.txt");
    let drift = if registered {
        ws.drifted_paths("old")
    } else {
        0
    };
    assert!(
        !fork.status.success() && !registered && names_file,
        "[E05] the content of data.txt at {rev} is gone, so the fork must fail, name the file and \
         create no branch; branch created: {registered} (drifted_paths={drift}), {}",
        describe(&fork)
    );
}

// ---------------------------------------------------------------------------------------------
// Handoff verification: E06, E08, E09
// ---------------------------------------------------------------------------------------------

/// Session `s1` on main reads `foo` = "A", registers a claim and exports `bundle.json`.
/// Returns the mountpoint of main.
fn exported_claim(ws: &mut Workspace) -> PathBuf {
    put(&ws.lower.join("foo"), "A");
    ws.init();
    let identity = ["--actor", "agent:a", "--session", "s1"];
    let main = ws.mount_as("main", NO_COALESCE, &identity);
    assert_eq!(show(&main.join("foo")), "A", "SETUP: read foo");
    let m = path_str(&main);
    ws.ok(&[
        "claim",
        "add",
        "--mount",
        m,
        "--session",
        "s1",
        "--actor",
        "agent:a",
        "--kind",
        "TestResult",
        "--summary",
        "ok",
    ]);
    ws.ok(&[
        "handoff",
        "export",
        "--mount",
        m,
        "--session",
        "s1",
        "--out",
        "bundle.json",
    ]);
    let bundle: Value =
        serde_json::from_slice(&fs::read(ws.root.join("bundle.json")).expect("SETUP: read bundle"))
            .expect("SETUP: bundle JSON");
    assert_eq!(
        (
            bundle["claims"].as_array().map(Vec::len),
            bundle["readset"].as_array().map(Vec::len)
        ),
        (Some(1), Some(1)),
        "SETUP: the bundle must carry the claim and its read: {bundle}"
    );
    main
}

fn verify_bundle(ws: &Workspace, mnt: &Path, extra: &[&str]) -> Output {
    let args = [
        "handoff",
        "verify",
        "bundle.json",
        "--strict-tree",
        "--json",
    ];
    ws.cli(&[&args[..], &["--mount", path_str(mnt)], extra].concat())
}

#[test]
fn e06_old_bundle_stays_rejected_after_content_is_changed_back() {
    let mut ws = Workspace::new("e06");
    let main = exported_claim(&mut ws);
    let code = |out: &Output| out.status.code();
    assert_eq!(
        code(&verify_bundle(&ws, &main, &[])),
        Some(0),
        "SETUP: fresh bundle"
    );
    put_synced(&main.join("foo"), "B");
    assert_eq!(
        code(&verify_bundle(&ws, &main, &[])),
        Some(3),
        "SETUP: bundle after foo changed"
    );
    put_synced(&main.join("foo"), "A");
    let claim = ws.cli(&[
        "claim",
        "verify",
        "--mount",
        path_str(&main),
        "--session",
        "s1",
    ]);
    assert_eq!(code(&claim), Some(3), "SETUP: the claim itself is stale");

    let out = verify_bundle(&ws, &main, &[]);
    assert_eq!(
        code(&out),
        Some(3),
        "[E06] `claim verify` rejects the claim (exit 3) after A -> B -> A, so the old bundle must \
         be rejected too: {}",
        describe(&out)
    );
}

#[test]
fn e08_verify_on_another_branch_does_not_silently_use_the_source_branch() {
    let mut ws = Workspace::new("e08");
    let main = exported_claim(&mut ws);
    ws.ok(&[
        "fork",
        "main@head",
        "--name",
        "feat",
        "--mount",
        path_str(&main),
    ]);
    let feat = ws.mount_as("feat", NO_COALESCE, &[]);
    put_synced(&feat.join("foo"), "CHANGED");
    for out in [
        verify_bundle(&ws, &main, &[]),
        verify_bundle(&ws, &feat, &["--branch", "main"]),
    ] {
        assert!(out.status.success(), "{}", describe(&out));
        assert!(!String::from_utf8_lossy(&out.stderr).contains("cross-branch"));
    }

    for out in [
        verify_bundle(&ws, &feat, &[]),
        verify_bundle(&ws, &main, &["--branch", "feat"]),
    ] {
        assert_eq!(out.status.code(), Some(3), "{}", describe(&out));
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["branch_id"], "feat");
        assert_eq!(report["verdict"], "Reject");
        assert!(String::from_utf8_lossy(&out.stderr).contains(
            "note: cross-branch verification: bundle source branch 'main' verified against target branch 'feat'"
        ));
    }

    let out = ws.cli(&[
        "--lang",
        "zh",
        "handoff",
        "verify",
        "bundle.json",
        "--mount",
        path_str(&feat),
        "--strict-tree",
    ]);
    assert_eq!(out.status.code(), Some(3), "{}", describe(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout)
            .contains("交接包来源分支“main”正在按目标分支“feat”进行核验")
    );
}

#[test]
fn e09_export_and_verify_reject_unknown_branches() {
    let ws = Workspace::new("e09");
    put(&ws.lower.join("foo"), "A");
    ws.init();
    let state = path_str(&ws.state);
    let export = |branch: &str, out: &str| {
        ws.cli(&[
            "handoff",
            "export",
            "--state-dir",
            state,
            "--session",
            "s1",
            "--branch",
            branch,
            "--out",
            out,
        ])
    };
    let verify = |branch: &str| {
        ws.cli(&[
            "handoff",
            "verify",
            "good.json",
            "--state-dir",
            state,
            "--branch",
            branch,
        ])
    };
    let good = export("main", "good.json");
    assert!(
        good.status.success(),
        "SETUP: export main: {}",
        describe(&good)
    );
    let good = verify("main");
    assert!(
        good.status.success(),
        "SETUP: verify main: {}",
        describe(&good)
    );

    let (export, verify) = (export("mian", "typo.json"), verify("mian"));
    assert!(
        !export.status.success() && !verify.status.success(),
        "[E09] branch 'mian' does not exist, so both commands must fail\nexport: {}\nverify: {}",
        describe(&export),
        describe(&verify)
    );
}

// ---------------------------------------------------------------------------------------------
// POSIX behaviour: E10
// ---------------------------------------------------------------------------------------------

#[test]
fn e10_read_only_open_with_truncate_matches_native() {
    /// `O_TRUNC` on every Linux target Rust supports except the MIPS/SPARC families.
    const O_TRUNC: i32 = 0o1000;
    let open_and_read = |path: &Path| {
        let mut text = String::new();
        OpenOptions::new()
            .read(true)
            .custom_flags(O_TRUNC)
            .open(path)
            .and_then(|mut f| f.read_to_string(&mut text))
            .map(|_| text)
            .map_err(|e| e.kind())
    };
    let mut ws = Workspace::new("e10");
    let native = ws.root.join("native");
    put(&native, "abc");
    put(&ws.lower.join("t"), "abc");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);

    let expected = (open_and_read(&native), show(&native));
    assert_eq!(
        expected,
        (Ok(String::new()), String::new()),
        "SETUP: the native filesystem is expected to truncate"
    );
    let read = open_and_read(&mnt.join("t"));
    ws.unmount();
    let actual = (read, show(&ws.lower.join("t")));
    assert_eq!(
        actual, expected,
        "[E10] open(O_RDONLY|O_TRUNC): (bytes read, content afterwards) must match native"
    );
}

// ---------------------------------------------------------------------------------------------
// Files above 64 MiB: N1, BIG
// ---------------------------------------------------------------------------------------------

/// Appends to a tracked 65 MiB file and kills the daemon before the change is committed.
fn crash_with_uncommitted_big_file(tag: &str) -> Workspace {
    let mut ws = Workspace::new(tag);
    put_big(&ws.lower.join("big"), "old!");
    put(&ws.lower.join("small"), "small");
    ws.init();
    let mnt = ws.mount(HOLD_COALESCE);
    put_synced(&mnt.join("committed"), "yes");
    let mut f = OpenOptions::new()
        .append(true)
        .open(mnt.join("big"))
        .expect("SETUP: open big file");
    f.write_all(b"one more line").expect("SETUP: append");
    drop(f);
    ws.crash();
    assert_eq!(
        show_big(&ws.lower.join("big")),
        format!("old!:{}", BIG_LEN + 13),
        "SETUP: the appended line should be on disk after the crash"
    );
    ws
}

#[test]
fn n1_workspace_opens_after_crash_during_big_file_write() {
    let mut ws = crash_with_uncommitted_big_file("n1-open");
    let mnt = ws
        .try_mount("main", NO_COALESCE, &[])
        .unwrap_or_else(|e| panic!("[N1] the workspace must open again after the crash: {e}"));
    let state = (
        show_big(&mnt.join("big")),
        show(&mnt.join("small")),
        show(&mnt.join("committed")),
    );
    assert_eq!(
        state,
        (
            format!("old!:{}", BIG_LEN + 13),
            "small".into(),
            "yes".into()
        ),
        "[N1] the big file cannot be rolled back, so its new content must be kept"
    );
    let log = ws.mount_log();
    assert!(
        log.contains("cannot roll back 'big'"),
        "[N1] the mount must say that it kept uncommitted content: {log}"
    );
}

#[test]
fn n1_repeated_mounts_do_not_pile_up_big_file_copies() {
    let mut ws = crash_with_uncommitted_big_file("n1-copies");
    for _ in 0..3 {
        if ws.try_mount("main", NO_COALESCE, &[]).is_ok() {
            ws.unmount();
        }
    }
    let copies = big_files_below(&ws.state.join("lost+found"));
    assert!(
        copies <= 1,
        "[N1] one crash left {copies} copies of the 65 MiB file in lost+found after 3 mounts"
    );
}

fn big_files_below(dir: &Path) -> usize {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    entries
        .map(|e| e.expect("SETUP: read lost+found").path())
        .map(|p| match fs::symlink_metadata(&p) {
            Ok(m) if m.is_dir() => big_files_below(&p),
            Ok(m) => usize::from(m.len() >= BIG_LEN),
            Err(_) => 0,
        })
        .sum()
}

#[test]
fn big_untouched_file_does_not_block_restore() {
    let mut ws = Workspace::new("big-restore");
    put_big(&ws.lower.join("big"), "same");
    put(&ws.lower.join("a"), "old");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    ws.ok(&["checkpoint", "create", "c", "--mount", path_str(&mnt)]);
    put_synced(&mnt.join("a"), "new");
    let mnt = remount(&mut ws);

    let out = ws.cli(&["restore", "c", "--mount", path_str(&mnt)]);
    let state = (show(&mnt.join("a")), show_big(&mnt.join("big")));
    assert!(
        out.status.success() && state == ("old".into(), format!("same:{BIG_LEN}")),
        "[BIG] nothing has to be done for the unchanged big file, so the restore must succeed; \
         (a, big) = {state:?}, {}",
        describe(&out)
    );
}

#[test]
fn big_modified_file_is_named_when_restore_cannot_roll_it_back() {
    let mut ws = Workspace::new("modified");
    put_big(&ws.lower.join("blob.bin"), "old!");
    put(&ws.lower.join("a"), "old");
    put(&ws.lower.join("z"), "old");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    ws.ok(&["checkpoint", "create", "c", "--mount", path_str(&mnt)]);
    put_synced(&mnt.join("extra"), "new");
    for name in ["a", "z"] {
        put_synced(&mnt.join(name), "new");
    }
    put_big(&mnt.join("blob.bin"), "new!");
    let mnt = remount(&mut ws);
    let out = ws.cli(&["restore", "c", "--mount", path_str(&mnt)]);
    let small = ["a", "z", "extra"].map(|n| show(&mnt.join(n)));
    let big = show_big(&mnt.join("blob.bin"));
    // The old big content was never stored. Refusing the whole restore and restoring everything
    // else while naming the skipped file are both acceptable; anything in between is not.
    let expected = if out.status.success() {
        ["old", "old", "<NotFound>"]
    } else {
        ["new", "new", "new"]
    };
    let write = try_put_synced(&mnt.join("later"), "q");
    assert!(
        small == expected && big == format!("new!:{BIG_LEN}") && write.is_ok(),
        "[BIG] restore must be all or nothing and keep the mount writable; (a, z, extra) = \
         {small:?}, expected {expected:?}; big = {big}; later write: {write:?}; {}",
        describe(&out)
    );
    assert!(
        describe(&out).contains("blob.bin"),
        "[BIG] the output must name the file that cannot be rolled back: {}",
        describe(&out)
    );
}

#[test]
fn big_file_does_not_block_fork() {
    let mut ws = Workspace::new("big-fork");
    put_big(&ws.lower.join("big"), "same");
    put(&ws.lower.join("a"), "a");
    ws.init();
    let state = ws.state.clone();
    let out = ws.cli(&[
        "fork",
        "main@head",
        "--name",
        "kid",
        "--state-dir",
        path_str(&state),
    ]);
    assert!(
        out.status.success(),
        "[BIG] the current content of the big file is on disk, so forking the head must work: {}",
        describe(&out)
    );
    let kid = ws.mount_as("kid", NO_COALESCE, &[]);
    assert_eq!(
        (show(&kid.join("a")), show_big(&kid.join("big"))),
        ("a".into(), format!("same:{BIG_LEN}")),
        "[BIG] the new branch must contain the big file"
    );
}

// ---------------------------------------------------------------------------------------------
// WAL corruption and offline edits: N2, N4
// ---------------------------------------------------------------------------------------------

/// A cleanly unmounted workspace with one damaged byte in the middle of its WAL.
fn cleanly_unmounted_with_damaged_wal(tag: &str) -> Workspace {
    let mut ws = Workspace::new(tag);
    put(&ws.lower.join("a"), "1");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    for name in ["f1", "f2", "wal-needle", "f4", "f5", "f6"] {
        put_synced(&mnt.join(name), name);
    }
    ws.unmount();
    corrupt_wal(&ws.wal(), "wal-needle");
    ws
}

#[test]
fn n2_first_mount_reports_damage_in_the_middle_of_the_wal() {
    let mut ws = cleanly_unmounted_with_damaged_wal("n2-detect");
    let report = match ws.try_mount("main", NO_COALESCE, &[]) {
        Err(refusal) => refusal,
        Ok(_) => format!("mounted; daemon output: {}", ws.mount_log().trim()),
    };
    assert!(
        report.to_lowercase().contains("corrupt"),
        "[N2] the first mount after the damage must refuse or warn about it: {report}"
    );
}

/// The mount error tells the user to run `epochfs fsck`; `meta.db` is intact here, so that has to
/// work. If the repair ends up under another command or flag, only `repair` below changes.
#[test]
fn n2_fsck_repairs_a_damaged_wal_when_metadata_is_intact() {
    let mut ws = cleanly_unmounted_with_damaged_wal("n2-repair");
    let repair = ws.cli(&["fsck", "--state-dir", path_str(&ws.state)]);
    assert!(
        repair.status.success(),
        "[N2] `epochfs fsck` must be able to repair the WAL from intact metadata: {}",
        describe(&repair)
    );
    let mnt = ws
        .try_mount("main", NO_COALESCE, &[])
        .unwrap_or_else(|e| panic!("[N2] the repaired workspace must mount: {e}"));
    for name in ["f1", "f2", "wal-needle", "f4", "f5", "f6"] {
        assert_eq!(show(&mnt.join(name)), name, "[N2] content after repair");
        assert!(
            !ws.events(name).is_empty(),
            "[N2] history of {name} lost by the repair"
        );
    }
}

/// Edits `top` directly in the lower directory while nothing is mounted, then mounts again.
fn mounted_after_offline_edit(tag: &str) -> (Workspace, PathBuf) {
    let mut ws = Workspace::new(tag);
    put(&ws.lower.join("top"), "v1");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    put_synced(&mnt.join("other"), "x");
    ws.unmount();
    put(&ws.lower.join("top"), "edited offline");
    let mnt = ws.mount(NO_COALESCE);
    assert_eq!(
        show(&mnt.join("top")),
        "edited offline",
        "SETUP: the edit should be visible after mounting"
    );
    (ws, mnt)
}

#[test]
fn n4_mount_reports_and_records_offline_edits() {
    let (ws, _mnt) = mounted_after_offline_edit("n4-report");
    let (events, log) = (ws.events("top"), ws.mount_log());
    assert!(
        !events.is_empty() && log.contains("top"),
        "[N4] an offline edit of 'top' must be mentioned at mount and recorded in history; \
         events: {events:?}; daemon output: {}",
        log.trim()
    );
}

#[test]
fn n4_offline_edit_survives_a_later_crash() {
    let (mut ws, mnt) = mounted_after_offline_edit("n4-crash");
    put_synced(&mnt.join("other"), "y");
    ws.crash();
    let mnt = ws.mount(NO_COALESCE);
    assert_eq!(
        show(&mnt.join("top")),
        "edited offline",
        "[N4] recovery from an unrelated crash reverted the offline edit"
    );
}

// ---------------------------------------------------------------------------------------------
// Web workbench: A5, E02
// ---------------------------------------------------------------------------------------------

struct Ui {
    child: Child,
    addr: String,
}

impl Drop for Ui {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Ui {
    fn start(ws: &Workspace) -> Self {
        let mut child = ws
            .cmd()
            .args(["ui", "--state-dir", path_str(&ws.state)])
            .args(["--host", "127.0.0.1", "--port", "0"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("SETUP: spawn epochfs ui");
        let mut banner = String::new();
        let mut out = BufReader::new(child.stdout.take().expect("SETUP: ui stdout"));
        out.read_line(&mut banner).expect("SETUP: read ui banner");
        thread::spawn(move || std::io::copy(&mut out, &mut std::io::sink()));
        let addr = banner
            .split_once("http://")
            .map(|(_, rest)| {
                rest.chars()
                    .take_while(|c| c.is_ascii_digit() || matches!(c, '.' | ':'))
                    .collect()
            })
            .unwrap_or_default();
        let ui = Self { child, addr };
        assert!(
            !ui.addr.is_empty(),
            "SETUP: no address in banner {banner:?}"
        );
        ui
    }

    /// Sends one request with exactly the given headers and returns `(status, body)`.
    fn request(&self, line: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
        let mut req = format!("{line} HTTP/1.1\r\nConnection: close\r\n");
        for (name, value) in headers {
            req.push_str(&format!("{name}: {value}\r\n"));
        }
        req.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
        let mut stream = TcpStream::connect(&self.addr).expect("SETUP: connect to ui");
        stream
            .set_read_timeout(Some(DAEMON_TIMEOUT))
            .expect("SETUP: set timeout");
        stream.write_all(req.as_bytes()).expect("SETUP: send");
        let mut raw = Vec::new();
        // A server that refuses early may reset the connection after its response.
        let _ = stream.read_to_end(&mut raw);
        let text = String::from_utf8_lossy(&raw).into_owned();
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| panic!("SETUP: no HTTP status in {text:?}"));
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        (status, body.to_string())
    }

    fn csrf_token(&self) -> String {
        let (status, page) = self.request("GET /", &[("Host", &self.addr)], "");
        page.split_once("name=\"epochfs-ui-token\"")
            .and_then(|(_, rest)| rest.split_once("content=\""))
            .and_then(|(_, rest)| rest.split_once('"'))
            .map(|(token, _)| token.to_string())
            .unwrap_or_else(|| panic!("SETUP: no token in own page (HTTP {status})"))
    }

    fn create_checkpoint(&self, name: &str, token: &str, host: &str, origin: &str) -> u16 {
        let headers = [
            ("Host", host),
            ("Origin", origin),
            ("X-EpochFS-UI-Token", token),
            ("Content-Type", "application/json"),
        ];
        let body = json!({"branch": "main", "name": name}).to_string();
        self.request("POST /api/checkpoints", &headers, &body).0
    }
}

#[test]
fn a5_workbench_rejects_foreign_host_and_origin() {
    let ws = Workspace::new("a5");
    put(&ws.lower.join("f"), "x");
    ws.init();
    let ui = Ui::start(&ws);
    let (own_host, own_origin) = (ui.addr.as_str(), format!("http://{}", ui.addr));
    let (evil_host, evil_origin) = ("evil.example", "http://evil.example");

    let token = ui.csrf_token();
    let token = token.as_str();
    assert_eq!(
        ui.create_checkpoint("own", token, own_host, &own_origin),
        200,
        "SETUP: same-origin request"
    );

    let (page_status, page) = ui.request("GET /", &[("Host", evil_host)], "");
    let leaked = page.contains(token);
    let rebound = ui.create_checkpoint("rebound", token, evil_host, evil_origin);
    let cross = ui.create_checkpoint("cross", token, own_host, evil_origin);
    let list = ws.ok(&["checkpoint", "list", "--state-dir", path_str(&ws.state)]);
    let created: Vec<_> = ["rebound", "cross"]
        .into_iter()
        .filter(|n| list.contains(n))
        .collect();
    assert!(
        (page_status, rebound, cross) == (403, 403, 403) && !leaked && created.is_empty(),
        "[A5] foreign Host/Origin must get 403: GET / = {page_status} (token leaked: {leaked}), \
         POST with foreign Host = {rebound}, POST with foreign Origin = {cross}, \
         checkpoints created: {created:?}"
    );
}

/// Runs the page's real scripts, in the order `index.html` loads them, against a minimal DOM and a
/// scripted server. Every preview response
/// lists one file named `<branch>~<checkpoint>`, so the page itself says what is on screen when
/// "confirm" is clicked. A preview of a single file adds `--<file>`. Prints one JSON line per scenario.
const E02_DRIVER: &str = r#"
const fs = require("fs"), vm = require("vm"), path = require("path");
const assets = process.argv[2];
const index = fs.readFileSync(path.join(assets, "index.html"), "utf8");
const scripts = [...index.matchAll(/<script src="\/([^"]+)"/g)]
  .map((m) => new vm.Script(fs.readFileSync(path.join(assets, m[1]), "utf8"), { filename: m[1] }));
const settle = async () => { for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); };

function page() {
  const elements = new Map(), previews = [], posts = [];
  const server = { restore: [200, {}], timeline: {} };
  const element = (id) => ({
    id, hidden: id === "restore-preview-panel", disabled: false, checked: false, value: "",
    textContent: "", innerHTML: "", style: { setProperty() {} }, dataset: {}, children: [], listeners: {},
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); },
    setAttribute(k, v) { this[k] = v; }, getAttribute(k) { return this[k] ?? null; },
    removeAttribute(k) { delete this[k]; },
    append(...c) { this.children.push(...c); }, prepend(...c) { this.children.unshift(...c); },
    remove() {}, replaceChildren(...c) { this.children = c; }, focus() {},
    get parentElement() { return element(); },
    querySelector: () => null, querySelectorAll: () => [], closest: () => null,
  });
  const $ = (id) => { if (!elements.has(id)) elements.set(id, element(id)); return elements.get(id); };
  const document = {
    readyState: "complete", getElementById: $, createElement: element, body: element("body"),
    documentElement: element("html"),
    querySelector: (s) => s.includes("default-branch") ? { getAttribute: () => "main" } : null,
    querySelectorAll: () => [], addEventListener() {},
  };
  const screen = () => $("restore-preview-panel").hidden ? null
    : ($("restore-preview-tbody").innerHTML.match(/[\w-]+~[\w-]+/) || [null])[0];
  const reply = (status, data) => ({ ok: status < 400, status, text: async () => JSON.stringify(data) });
  const fetch = (target, opts) => {
    const url = new URL(target, "http://ui");
    if (opts && opts.method === "POST") {
      const body = JSON.parse(opts.body);
      if (url.pathname === "/api/restore") {
        posts.push({ ...body, on_screen: screen() });
        return Promise.resolve(reply(...server.restore));
      }
      if (url.pathname !== "/api/restore/preview") return Promise.resolve(reply(200, {}));
      const shown = [body.branch + "~" + body.rev, ...body.paths].join("--");
      return new Promise((resolve) => previews.push({
        ok: (overrides = {}) => resolve(reply(200, {
          ...body, preview_token: "token-" + shown,
          affected_files: [{ rel_path: shown, delta_kind_zh: "", before_size: 1, after_size: 1 }],
          ...overrides,
        })),
      }));
    }
    if (url.pathname === "/api/timeline") return Promise.resolve(reply(200, server.timeline));
    const cp = url.searchParams.get("preview_cp");
    if (!cp) return Promise.resolve(reply(200, {}));
    const shown = url.searchParams.get("branch") + "~" + cp;
    return new Promise((resolve) => previews.push({
      ok: (overrides = {}) => resolve(reply(200, {
        branch: url.searchParams.get("branch"), preview_cp: cp, preview_token: "token-" + shown,
        affected_files: [{ rel_path: shown, delta_kind_zh: "", before_size: 1, after_size: 1 }],
        ...overrides,
      })),
      fail: () => resolve(reply(500, { error: "scripted failure" })),
    }));
  };
  const window = { addEventListener() {}, history: { replaceState() {}, pushState() {} },
    location: { hash: "", search: "", pathname: "/", href: "http://ui/" } };
  const context = vm.createContext({
    document, window, fetch, console, URLSearchParams, URL, AbortController,
    setTimeout: () => 0, clearTimeout() {}, setInterval: () => 0, clearInterval() {},
    location: window.location, history: window.history,
  });
  for (const script of scripts) script.runInContext(context);
  const fire = async (id, type, target) => {
    const event = { target: target || $(id), preventDefault() {}, stopPropagation() {} };
    for (const fn of $(id).listeners[type] || []) fn(event);
    await settle();
  };
  return {
    previews, server,
    click: () => fire("btn-confirm-restore", "click"),
    only: (file) => fire("restore-preview-tbody", "click", {
      closest: (s) => s.includes("data-only") ? { getAttribute: () => file } : null }),
    async pulse(now, before) {
      context.pulseArgs = [now, before];
      vm.runInContext('UI.views.get("checkpoints").pulse(...pulseArgs)', context);
      await settle();
    },
    preview: (cp) => fire("checkpoints-tbody", "click", {
      closest: (s) => s.includes("data-preview-cp") ? { getAttribute: () => cp } : null }),
    branch: (name) => { $("branch-select").value = name; return fire("branch-select", "change"); },
    async confirm() {
      const before = screen();
      if (!$("btn-confirm-restore").disabled) await fire("btn-confirm-restore", "click");
      for (const p of posts) {
        if (p.preview_token !== "token-" + p.on_screen) throw Error("wrong preview token");
      }
      return { on_screen: posts.length ? posts[0].on_screen : before, submitted: posts.map((p) => [p.branch + "~" + p.rev, ...p.paths].join("--")) };
    },
  };
}

const scenarios = {
  async control(p) { await p.preview("cp-A"); p.previews[0].ok(); },
  async missing_token(p) { await p.preview("cp-A"); p.previews[0].ok({ preview_token: null }); },
  async wrong_branch(p) { await p.preview("cp-A"); p.previews[0].ok({ branch: "feature" }); },
  async wrong_checkpoint(p) { await p.preview("cp-A"); p.previews[0].ok({ preview_cp: "other" }); },
  async missing_list(p) { await p.preview("cp-A"); p.previews[0].ok({ affected_files: null }); },
  async second_preview_pending(p) {
    await p.preview("cp-A"); p.previews[0].ok(); await settle(); await p.preview("cp-B");
  },
  async responses_out_of_order(p) {
    await p.preview("cp-A"); await p.preview("cp-B"); p.previews[1].ok(); await settle(); p.previews[0].ok();
  },
  async second_preview_failed(p) {
    await p.preview("cp-A"); p.previews[0].ok(); await settle(); await p.preview("cp-B"); p.previews[1].fail();
  },
  async branch_switched_while_pending(p) {
    await p.preview("cp-A"); await p.branch("feature"); p.previews[0].ok();
  },
  async single_file(p) {
    await p.preview("cp-A"); p.previews[0].ok(); await settle(); await p.only("notes"); p.previews[1].ok();
  },
  async single_file_answered_for_everything(p) {
    await p.preview("cp-A"); p.previews[0].ok(); await settle(); await p.only("notes"); p.previews[1].ok({ paths: [] });
  },
  async refused_as_stale(p) {
    p.server.restore = [409, { error: "changed", code: "PREVIEW_STALE" }];
    await p.preview("cp-A"); p.previews[0].ok(); await settle(); await p.click();
  },
  async clicked_twice(p) {
    await p.preview("cp-A"); p.previews[0].ok(); await settle(); p.click(); await p.click();
  },
  async changed_while_on_screen(p) {
    p.server.timeline = { events: [], head_seq: 5 };
    await p.preview("cp-A"); p.previews[0].ok(); await settle();
    p.server.timeline = { events: [{ seq: 6, op: "Write", rel_path: "x", timestamp_ns: 1 }], head_seq: 6 };
    await p.pulse({ head_seq: 6 }, { head_seq: 5 });
  },
};
(async () => {
  for (const [name, run] of Object.entries(scenarios)) {
    const p = page(); await settle(); await run(p); await settle();
    console.log(JSON.stringify({ name, ...(await p.confirm()) }));
  }
})().catch((e) => { console.error(e); process.exit(1); });
"#;

#[test]
fn e02_confirmed_restore_matches_the_preview_on_screen() {
    let ws = Workspace::new("e02");
    let driver = ws.root.join("driver.js");
    put(&driver, E02_DRIVER);
    let assets = Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/ui");
    let out = Command::new("node")
        .arg(&driver)
        .arg(&assets)
        .output()
        .unwrap_or_else(|e| panic!("SETUP: `node` is required for this test: {e}"));
    assert!(out.status.success(), "SETUP: driver: {}", describe(&out));
    let results: Vec<Value> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).expect("SETUP: driver JSON"))
        .collect();
    assert_eq!(results.len(), 14, "SETUP: driver: {}", describe(&out));
    for invalid in &results[1..=4] {
        assert!(invalid["on_screen"].is_null(), "{invalid}");
        assert_eq!(invalid["submitted"], json!([]), "{invalid}");
    }
    assert_eq!(
        results[0],
        json!({"name": "control", "on_screen": "main~cp-A", "submitted": ["main~cp-A"]}),
        "SETUP: a single preview must be submitted as shown"
    );
    let submitted = |name: &str| {
        let found = results.iter().find(|r| r["name"] == name);
        found.unwrap_or_else(|| panic!("SETUP: no scenario {name}"))["submitted"].clone()
    };
    assert_eq!(submitted("single_file"), json!(["main~cp-A--notes"]));
    assert_eq!(submitted("single_file_answered_for_everything"), json!([]));
    // Once, and not again until the user has seen a new preview.
    assert_eq!(submitted("refused_as_stale"), json!(["main~cp-A"]));
    assert_eq!(submitted("clicked_twice"), json!(["main~cp-A"]));
    assert_eq!(submitted("changed_while_on_screen"), json!([]));
    // Submitting nothing is fine (confirm disabled while loading); submitting something else is not.
    let wrong: Vec<_> = results
        .iter()
        .filter(|r| {
            r["submitted"]
                .as_array()
                .expect("SETUP: submitted list")
                .iter()
                .any(|s| *s != r["on_screen"])
        })
        .map(Value::to_string)
        .collect();
    assert!(
        wrong.is_empty(),
        "[E02] the submitted branch~checkpoint must be the one on screen: {wrong:#?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Behaviour that only exists once the individual fixes work together
// ---------------------------------------------------------------------------------------------

/// Restoring without a mount used to overwrite offline edits that existed nowhere else.
#[test]
fn offline_restore_records_offline_edits_before_replacing_them() {
    let mut ws = Workspace::new("offline-restore");
    put(&ws.lower.join("a"), "v1");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    put_synced(&mnt.join("a"), "v2");
    let state = path_str(&ws.state).to_string();
    ws.ok(&["checkpoint", "create", "cp", "--state-dir", &state]);
    ws.unmount();

    put(&ws.lower.join("a"), "edited offline");
    ws.ok(&["restore", "cp", "--state-dir", &state]);
    assert_eq!(show(&ws.lower.join("a")), "v2");

    let events = ws.events("a");
    let (edit, _) = *events
        .iter()
        .rfind(|(_, op)| op == "Write")
        .unwrap_or_else(|| panic!("no write event for the offline edit: {events:?}"));
    ws.ok(&["restore", &format!("@seq:{edit}"), "--state-dir", &state]);
    assert_eq!(
        show(&ws.lower.join("a")),
        "edited offline",
        "the replaced edit must stay recoverable"
    );
}

/// Leaves a killed daemon's dead mount behind, with uncommitted versions of `a` and `new` on disk.
fn dead_mount_with_uncommitted_files(tag: &str) -> (Workspace, PathBuf) {
    let mut ws = Workspace::new(tag);
    put(&ws.lower.join("a"), "v1");
    ws.init();
    // The window is long enough that nothing is committed before the kill.
    let mnt = ws.mount(60_000);
    put(&mnt.join("a"), "v2");
    put(&mnt.join("new"), "n1");
    let start = Instant::now();
    while show(&ws.lower.join("new")) != "n1" || show(&ws.lower.join("a")) != "v2" {
        assert!(
            start.elapsed() < DAEMON_TIMEOUT,
            "SETUP: writes not applied"
        );
        thread::sleep(Duration::from_millis(5));
    }
    ws.kill_daemons();
    (ws, mnt)
}

/// [C1] A checkpoint used to succeed with `v1` while the user still saw `v2`, which the next mount
/// then rolled back.
#[test]
fn c1_checkpoint_after_a_killed_daemon_does_not_silently_miss_files() {
    let (mut ws, mnt) = dead_mount_with_uncommitted_files("c1-main");
    let args = ["checkpoint", "create", "cp", "--mount", path_str(&mnt)];

    let out = ws.cli(&args);
    let text = describe(&out);
    assert!(!out.status.success(), "[C1] reported success: {text}");
    assert!(
        text.contains("2 path(s)") && text.contains("rolled back") && text.contains("lost+found"),
        "[C1] must say what happened to the files: {text}"
    );
    let state = path_str(&ws.state).to_string();
    let list = ws.ok(&["checkpoint", "list", "--state-dir", &state, "--json"]);
    assert_eq!(list.trim(), "[]", "[C1] a refused checkpoint was recorded");
    assert_eq!(show(&ws.lower.join("a")), "v1");
    assert_eq!(show(&ws.lower.join("new")), "<NotFound>");

    // The files now match history, so the same command records exactly what is on disk.
    ws.ok(&args);
    ws.crash();
    let mnt = ws.mount(NO_COALESCE);
    assert_eq!(show(&mnt.join("a")), "v1");
    put_synced(&mnt.join("a"), "v3");
    ws.ok(&["restore", "cp", "--mount", path_str(&mnt)]);
    assert_eq!(show(&mnt.join("a")), "v1");
}

/// The web workbench creates checkpoints through the same offline path.
#[test]
fn c1_workbench_checkpoint_after_a_killed_daemon_is_refused() {
    let (ws, _mnt) = dead_mount_with_uncommitted_files("c1-ui");
    let ui = Ui::start(&ws);
    let (token, origin) = (ui.csrf_token(), format!("http://{}", ui.addr));
    let headers = [
        ("Host", ui.addr.as_str()),
        ("Origin", origin.as_str()),
        ("X-EpochFS-UI-Token", token.as_str()),
        ("Content-Type", "application/json"),
    ];
    let body = json!({"branch": "main", "name": "cp"}).to_string();
    let (status, body) = ui.request("POST /api/checkpoints", &headers, &body);
    assert!(
        status != 200 && body.contains("rolled back"),
        "[C1] the workbench must refuse and say why: HTTP {status}: {body}"
    );
}

/// A dead mountpoint cannot tell its branch; the command must not run against `main` instead.
#[test]
fn c1_dead_mount_of_a_fork_is_not_taken_for_main() {
    let mut ws = Workspace::new("c1-fork");
    put(&ws.lower.join("a"), "v1");
    ws.init();
    let state = path_str(&ws.state).to_string();
    ws.ok(&["checkpoint", "create", "base", "--state-dir", &state]);
    ws.ok(&["fork", "base", "--name", "dev", "--state-dir", &state]);
    let mnt = ws.mount_as("dev", NO_COALESCE, &[]);
    put_synced(&mnt.join("a"), "dev version");
    ws.kill_daemons();

    let mnt = path_str(&mnt);
    for args in [
        ["checkpoint", "create", "cp", "--mount", mnt].as_slice(),
        ["restore", "base", "--mount", mnt].as_slice(),
    ] {
        let out = ws.cli(args);
        let text = describe(&out);
        assert!(
            !out.status.success() && text.contains("--branch"),
            "{args:?} must ask for the branch: {text}"
        );
    }
    ws.ok(&[
        "checkpoint",
        "create",
        "cp",
        "--mount",
        mnt,
        "--branch",
        "dev",
    ]);
    let shown = ws.ok(&[
        "checkpoint",
        "list",
        "--branch",
        "dev",
        "--state-dir",
        &state,
    ]);
    assert!(shown.contains("cp"), "{shown}");
}

/// An offline checkpoint used to leave out edits made without a mount.
#[test]
fn offline_checkpoint_includes_offline_edits() {
    let mut ws = Workspace::new("offline-checkpoint");
    put(&ws.lower.join("a"), "v1");
    ws.init();
    ws.mount(NO_COALESCE);
    ws.unmount();
    let state = path_str(&ws.state).to_string();

    put(&ws.lower.join("a"), "edited offline");
    ws.ok(&["checkpoint", "create", "cp", "--state-dir", &state]);
    put(&ws.lower.join("a"), "later");
    ws.ok(&["restore", "cp", "--state-dir", &state]);
    assert_eq!(show(&ws.lower.join("a")), "edited offline");
}

/// Swapping in an empty directory is not an edit, so there is nothing sensible to record.
#[test]
fn offline_checkpoint_refuses_an_unexpectedly_empty_directory() {
    let mut ws = Workspace::new("offline-empty");
    put(&ws.lower.join("a"), "v1");
    ws.init();
    ws.mount(NO_COALESCE);
    ws.unmount();
    fs::remove_file(ws.lower.join("a")).expect("SETUP: empty the directory");
    let state = path_str(&ws.state).to_string();
    let out = ws.cli(&["checkpoint", "create", "cp", "--state-dir", &state]);
    assert!(
        !out.status.success() && describe(&out).contains("is empty"),
        "{}",
        describe(&out)
    );
}

#[test]
fn readset_show_rejects_an_unknown_branch() {
    let mut ws = Workspace::new("readset-branch");
    put(&ws.lower.join("a"), "1");
    ws.init();
    ws.mount(NO_COALESCE);
    ws.unmount();
    let state = path_str(&ws.state);
    let out = ws.cli(&["readset", "show", "--state-dir", state, "--branch", "mian"]);
    assert!(
        !out.status.success() && describe(&out).contains("mian"),
        "{}",
        describe(&out)
    );
}

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .unwrap_or_else(|e| panic!("SETUP: chmod {}: {e}", path.display()));
}

/// Saves `path` the way an editor does that writes in place.
fn save_in_place(path: &Path, content: &str) -> std::io::Result<()> {
    let mut file = OpenOptions::new().write(true).truncate(true).open(path)?;
    file.write_all(content.as_bytes())?;
    file.sync_all()
}

#[test]
fn m1_file_in_read_only_directory_can_be_saved() {
    let mut ws = Workspace::new("m1");
    fs::create_dir(ws.lower.join("d")).expect("SETUP: create directory");
    put(&ws.lower.join("d/a"), "one");
    put(&ws.lower.join("d/b"), "one");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    chmod(&mnt.join("d"), 0o555);
    // Both files are published into the same directory at the same time.
    thread::scope(|scope| {
        for name in ["a", "b"] {
            let path = mnt.join("d").join(name);
            scope.spawn(move || {
                for i in 0..50 {
                    save_in_place(&path, &format!("{name}{i}"))
                        .unwrap_or_else(|e| panic!("[M1] save {i} of {name} failed: {e}"));
                }
            });
        }
    });
    assert_eq!(mode(&mnt.join("d")), 0o555, "[M1] mode changed in the view");
    ws.unmount();
    assert_eq!(
        mode(&ws.lower.join("d")),
        0o555,
        "[M1] mode changed on disk"
    );
    assert_eq!(show(&ws.lower.join("d/a")), "a49");
    assert_eq!(show(&ws.lower.join("d/b")), "b49");
    assert_eq!(ws.drifted_paths("main"), 0);
}

#[test]
fn m2_workspace_with_inaccessible_directories_stays_usable() {
    let mut ws = Workspace::new("m2");
    for dir in ["list", "closed/sub"] {
        fs::create_dir_all(ws.lower.join(dir)).expect("SETUP: create directory");
        put(&ws.lower.join(dir).join("f"), "one");
    }
    ws.init();
    let state = path_str(&ws.state).to_owned();
    let mnt = ws.mount(NO_COALESCE);
    chmod(&mnt.join("list"), 0o644);
    chmod(&mnt.join("closed"), 0o000);
    let names: Vec<_> = fs::read_dir(mnt.join("list"))
        .and_then(|entries| entries.map(|e| Ok(e?.file_name())).collect())
        .unwrap_or_else(|e| panic!("[M2] listing failed: {e}"));
    assert_eq!(names, ["f"], "[M2]");
    let modes = |ws: &Workspace| (mode(&ws.lower.join("list")), mode(&ws.lower.join("closed")));
    ws.unmount();
    assert_eq!(modes(&ws), (0o644, 0));
    assert_eq!(ws.drifted_paths("main"), 0);

    // Fast mount after a clean unmount, then a full recovery after a crash.
    ws.mount(NO_COALESCE);
    ws.crash();
    let mnt = ws.mount(NO_COALESCE);
    ws.ok(&["checkpoint", "create", "base", "--state-dir", &state]);
    chmod(&mnt.join("closed"), 0o755);
    put_synced(&mnt.join("closed/sub/f"), "two");
    chmod(&mnt.join("closed"), 0o000);
    ws.unmount();
    assert_eq!(modes(&ws), (0o644, 0));

    let run = |args: &[&str]| {
        let out = ws.cli(&[args, &["--state-dir", &state]].concat());
        assert!(out.status.success(), "[M2] {args:?}: {}", describe(&out));
    };
    run(&["fork", "--name", "side", "base"]);
    run(&["diff", "base", "@work"]);
    run(&["restore", "base"]);
    assert_eq!(modes(&ws), (0o644, 0));
    assert_eq!(ws.drifted_paths("main"), 0);
    chmod(&ws.lower.join("closed"), 0o700);
    assert_eq!(show(&ws.lower.join("closed/sub/f")), "one", "[M2] restore");
}

#[test]
fn m3_writes_after_rename_out_of_a_bypassed_name_are_recorded() {
    let mut ws = Workspace::new("m3");
    ws.init();
    let mnt = ws.mount(NO_COALESCE);
    let mut file = File::create(mnt.join("x.o")).expect("SETUP: create bypassed file");
    file.write_all(b"one").expect("SETUP: write");
    fs::rename(mnt.join("x.o"), mnt.join("kept")).expect("SETUP: rename");
    file.write_all(b" two").expect("[M3] write after rename");
    drop(file);
    ws.unmount();
    assert_eq!(show(&ws.lower.join("kept")), "one two");
    assert_eq!(
        ws.drifted_paths("main"),
        0,
        "[M3] the write is missing from the history"
    );
}
