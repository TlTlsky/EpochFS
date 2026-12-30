//! S2-4: `epochfs migrate` killed at every step, and restores too large for one format 2 record.

#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use epochfs_core::model::{OpKind, WorkspaceEvent};
use epochfs_core::wal_meta::{FormatVersion, MetaDb};

const TIMEOUT: Duration = Duration::from_secs(60);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Ws(PathBuf);

impl Ws {
    fn new() -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/s2-4-tmp")
            .join(format!("{}-{id}", std::process::id()));
        for sub in ["lower", "mnt", "xdg", "run"] {
            fs::create_dir_all(root.join(sub)).unwrap();
        }
        Self(fs::canonicalize(root).unwrap())
    }

    fn path(&self, sub: &str) -> PathBuf {
        self.0.join(sub)
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.args(args)
            .args(["--state-dir", "state"])
            .current_dir(&self.0)
            .env("XDG_STATE_HOME", self.path("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.path("run"))
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_FAILPOINT")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn ok(&self, args: &[&str]) -> Output {
        let out = self.cmd(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        out
    }

    fn fails(&self, args: &[&str]) -> String {
        let out = self.cmd(args).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{args:?}: {out:?}");
        String::from_utf8(out.stderr).unwrap()
    }

    fn killed_at(&self, failpoint: &str, args: &[&str]) {
        let out = self
            .cmd(args)
            .env("EPOCHFS_FAILPOINT", failpoint)
            .output()
            .unwrap();
        assert!(
            out.status.signal().is_some(),
            "{args:?} did not reach {failpoint}: {out:?}"
        );
    }

    /// Mounts and unmounts, which records changes made to `lower` meanwhile.
    fn adopt_offline_changes(&self) {
        let _ = fs::remove_file(self.path("ready"));
        let mut child = self
            .cmd(&["mount", "--lower", "lower", "--mountpoint", "mnt"])
            .args(["--ready-file", "ready"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !fs::metadata(self.path("ready")).is_ok_and(|m| m.len() > 0) {
            if child.try_wait().unwrap().is_some() || start.elapsed() > TIMEOUT {
                let _ = child.kill();
                panic!("mount failed");
            }
            sleep(Duration::from_millis(5));
        }
        let out = Command::new("fusermount3")
            .arg("-u")
            .arg(self.path("mnt"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert!(child.wait().unwrap().success());
    }

    fn db(&self) -> MetaDb {
        MetaDb::open_read_only(self.path("state/meta.db")).unwrap()
    }

    fn events(&self) -> Vec<WorkspaceEvent> {
        self.db().events_after(0, usize::MAX).unwrap()
    }

    fn format(&self) -> FormatVersion {
        self.db().format().unwrap()
    }
}

impl Drop for Ws {
    fn drop(&mut self) {
        let _ = Command::new("fusermount3")
            .arg("-uzq")
            .arg(self.path("mnt"))
            .stderr(Stdio::null())
            .status();
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                out.insert(path.clone(), fs::read(path).unwrap());
            }
        }
    }
    out
}

/// Kills `args` at each of `steps`, once and twice in a row. The next command, whichever it is, must
/// find a complete workspace in one of the two formats, and the conversion must still be possible.
fn check_interrupted(from: FormatVersion, args: &[&str], to: FormatVersion, steps: &[&str]) {
    for step in steps {
        for next in ["fsck", "checkpoint", "again"] {
            let ws = Ws::new();
            fs::write(ws.path("lower/a"), b"one").unwrap();
            ws.ok(&["init", "--lower", "lower"]);
            ws.ok(&["checkpoint", "create", "c1"]);
            if from == FormatVersion::V3 {
                ws.ok(&["migrate"]);
            }
            let events = ws.events();
            let work = files(&ws.path("lower"));

            ws.killed_at(step, args);
            let mut extra = 0;
            match next {
                "fsck" => drop(ws.ok(&["fsck"])),
                "checkpoint" => {
                    ws.ok(&["checkpoint", "create", "c2"]);
                    extra = 1;
                }
                _ => {
                    // May have nothing left to do, so it may also succeed.
                    ws.cmd(args)
                        .env("EPOCHFS_FAILPOINT", step)
                        .output()
                        .unwrap();
                }
            }
            // Restoring the backup moves `meta.db` away first.
            if !ws.path("state/meta.db").exists() || ws.format() == from {
                ws.ok(args);
            } else {
                // Opening the log finishes what was interrupted after the commit point.
                ws.ok(&["checkpoint", "create", "c3"]);
                extra += 1;
            }
            let ctx = format!("{args:?} killed at {step}, then {next}");
            ws.ok(&["fsck", "--check-only"]);
            assert_eq!(ws.format(), to, "{ctx}");
            let after = ws.events();
            // `--restore-backup` run again drops what was added after the first try.
            assert!(after.len() <= events.len() + extra, "{ctx}: {after:?}");
            assert_eq!(after[..events.len()], events[..], "{ctx}");
            assert_eq!(files(&ws.path("lower")), work, "{ctx}");
        }
    }
}

#[test]
fn killed_migration_can_be_continued() {
    check_interrupted(
        FormatVersion::V2,
        &["migrate"],
        FormatVersion::V3,
        &[
            "migrate_backed_up",
            "migrate_log_ready",
            "migrate_committed",
            "migrate_log_marked",
            "migrate_log_retired",
            "migrate_placeholder",
        ],
    );
}

#[test]
fn killed_conversion_back_can_be_continued() {
    check_interrupted(
        FormatVersion::V3,
        &["migrate", "--to-v2"],
        FormatVersion::V2,
        &[
            "to_v2_started",
            "to_v2_log_ready",
            "to_v2_log_installed",
            "to_v2_committed",
        ],
    );
}

#[test]
fn killed_backup_restore_can_be_continued() {
    check_interrupted(
        FormatVersion::V3,
        &["migrate", "--restore-backup", "--yes"],
        FormatVersion::V2,
        &[
            "restore_backup_started",
            "restore_backup_db_moved",
            "restore_backup_db_ready",
            "restore_backup_committed",
        ],
    );
}

#[test]
fn restore_above_16_mib_needs_format_3() {
    let ws = Ws::new();
    let mut deep = ws.path("lower");
    for i in 0..12 {
        deep.push(format!("{i:0>250}"));
    }
    fs::create_dir_all(&deep).unwrap();
    for i in 0..5600 {
        fs::write(deep.join(format!("f{i}")), b"same").unwrap();
    }
    fs::write(ws.path("lower/kept"), b"kept").unwrap();
    ws.ok(&["init", "--lower", "lower"]);
    ws.ok(&["checkpoint", "create", "full"]);
    fs::remove_dir_all(ws.path("lower").join(format!("{:0>250}", 0))).unwrap();
    ws.adopt_offline_changes();
    ws.ok(&["checkpoint", "create", "empty"]);

    let before = ws.events();
    let err = ws.fails(&["restore", "full"]);
    assert!(err.contains("epochfs migrate"), "{err}");
    assert_eq!(files(&ws.path("lower")).len(), 1, "nothing was restored");
    assert_eq!(ws.events().len(), before.len());

    ws.ok(&["migrate"]);
    // Durable in the log, not yet in `meta.db`: the next command replays it.
    ws.killed_at("after_wal_commit_before_sqlite", &["restore", "full"]);
    ws.ok(&["fsck"]);
    assert_eq!(files(&ws.path("lower")).len(), 5601);
    let last = ws.events().pop().unwrap();
    assert_eq!(last.op, OpKind::Restore);
    let deltas = last.meta.restore.unwrap().deltas;
    let len: usize = deltas.iter().map(|d| d.rel_path.as_str().len()).sum();
    assert!(len > 16 << 20, "{len}");

    // Unwinding across it, and a snapshot that contains it.
    ws.ok(&["restore", "empty"]);
    assert_eq!(files(&ws.path("lower")).len(), 1);
    ws.ok(&["gc"]);
    let events = ws.events();
    for name in ["meta.db", "meta.db-wal", "meta.db-shm"] {
        let _ = fs::remove_file(ws.path("state").join(name));
    }
    ws.ok(&["fsck"]);
    assert!(ws.events() == events, "rebuilt from the snapshot");
    ws.ok(&["fsck", "--check-only"]);

    // Killed before the commit: the restored files must go again.
    ws.killed_at("restore_mid_apply", &["restore", "full"]);
    ws.ok(&["fsck"]);
    assert_eq!(files(&ws.path("lower")).len(), 1);
    let restores = |events: &[WorkspaceEvent]| {
        let is_restore = |e: &&WorkspaceEvent| e.op == OpKind::Restore;
        events.iter().filter(is_restore).count()
    };
    assert_eq!(restores(&ws.events()), restores(&events));

    let err = ws.fails(&["migrate", "--to-v2"]);
    assert!(err.contains("16"), "{err}");
}

#[test]
fn merge_survives_truncation_and_rules_out_format_2() {
    let ws = Ws::new();
    fs::write(ws.path("lower/a"), b"one").unwrap();
    ws.ok(&["init", "--lower", "lower"]);
    ws.ok(&["migrate"]);
    ws.ok(&["checkpoint", "create", "base"]);
    ws.ok(&["fork", "@head", "--name", "work"]);
    fs::write(ws.path("state/forks/work/b"), b"two").unwrap();
    // Records the offline edit of the fork.
    ws.ok(&["checkpoint", "create", "edited", "--branch", "work"]);
    ws.ok(&["merge", "work", "--into", "main"]);
    assert_eq!(fs::read(ws.path("lower/b")).unwrap(), b"two");
    assert!(ws.events().iter().any(|e| e.op == OpKind::Merge));

    ws.ok(&["gc"]);
    let events = ws.events();
    for name in ["meta.db", "meta.db-wal", "meta.db-shm"] {
        let _ = fs::remove_file(ws.path("state").join(name));
    }
    ws.ok(&["fsck"]);
    assert!(ws.events() == events, "rebuilt from the snapshot");
    ws.ok(&["restore", "base"]);
    assert!(!ws.path("lower/b").exists());
    ws.ok(&["fsck", "--check-only"]);

    let err = ws.fails(&["migrate", "--to-v2"]);
    assert!(err.to_lowercase().contains("merge"), "{err}");
    let work = files(&ws.path("lower"));
    ws.ok(&["migrate", "--restore-backup", "--yes"]);
    assert_eq!(ws.format(), FormatVersion::V2);
    assert_eq!(files(&ws.path("lower")), work);
    ws.ok(&["fsck"]);
}
