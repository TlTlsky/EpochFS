//! S3-4: `epochfs merge` changes the target completely or not at all, whatever happens on the way.
//!
//! Branches are edited directly in their work directories where no mount is needed; the next command
//! records such changes as offline edits.

#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::fs::{self, File, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, OpKind, WorkspaceEvent};
use epochfs_core::version::HistoryFilterExt;
use epochfs_core::wal_meta::{MetaDb, open_and_recover_branch_for_mount};
use serde_json::Value;

const TIMEOUT: Duration = Duration::from_secs(20);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Path -> (type and mode, content).
type Snapshot = BTreeMap<String, (String, Vec<u8>)>;

struct Ws {
    root: PathBuf,
    daemons: Vec<(&'static str, Child)>,
}

impl Ws {
    /// `main` with `files`, and a fork `work` of it.
    fn new(files: &[(&str, &str)]) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/s3-4-tmp")
            .join(format!("{}-{id}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        for sub in ["lower", "mnt", "work-mnt", "xdg", "run"] {
            fs::create_dir(root.join(sub)).unwrap();
        }
        let ws = Self {
            root,
            daemons: Vec::new(),
        };
        for (path, text) in files {
            ws.write("lower", path, text);
        }
        ws.ok(&["init", "--lower", "lower", "--state-dir", "state"]);
        ws.ok(&["migrate", "--state-dir", "state"]);
        ws.ok(&["fork", "@head", "--name", "work", "--state-dir", "state"]);
        ws
    }

    fn path(&self, sub: &str) -> PathBuf {
        self.root.join(sub)
    }

    fn work(&self) -> PathBuf {
        self.path("state/forks/work")
    }

    fn write(&self, dir: &str, path: &str, text: &str) {
        let to = self.path(dir).join(path);
        fs::create_dir_all(to.parent().unwrap()).unwrap();
        // Unmounted branches can share inodes, so a file there has to be replaced, not changed.
        if !dir.contains("mnt") {
            let _ = fs::remove_file(&to);
        }
        fs::write(to, text).unwrap();
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.args(args)
            .current_dir(&self.root)
            .env("XDG_STATE_HOME", self.path("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.path("run"))
            .env("EPOCHFS_LANG", "en")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn ok(&self, args: &[&str]) -> Output {
        let out = self.cmd(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        out
    }

    fn merge_cmd(&self, source: &str, target: &str, more: &[&str]) -> Command {
        let mut cmd = self.cmd(&["merge", source, "--into", target, "--state-dir", "state"]);
        cmd.args(more).arg("--json");
        cmd
    }

    /// Runs a merge and returns its report. The exit code must fit the status.
    fn merge(&self, source: &str, target: &str, more: &[&str]) -> Value {
        let out = self.merge_cmd(source, target, more).output().unwrap();
        let report: Value =
            serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {out:?}"));
        let success = matches!(
            report["status"].as_str().unwrap(),
            "merged" | "up_to_date" | "ready"
        );
        assert_eq!(out.status.success(), success, "{report}");
        report
    }

    fn db(&self) -> MetaDb {
        MetaDb::open(self.path("state/meta.db")).unwrap()
    }

    fn merges(&self, branch: &str) -> Vec<WorkspaceEvent> {
        self.db()
            .query_history_ext(&HistoryFilterExt {
                branch: Some(branch.into()),
                op: Some(OpKind::Merge),
                ..HistoryFilterExt::default()
            })
            .unwrap()
    }

    /// What the next mount of `branch` does before it serves anything.
    fn recover(&self, branch: &str) {
        let state = self.path("state");
        let dir = if branch == "main" {
            self.path("lower")
        } else {
            self.path("state/forks").join(branch)
        };
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&dir).unwrap();
        let (_, _, report) =
            open_and_recover_branch_for_mount(&state, &dir, &BranchId::new(branch), &cas, &router)
                .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
    }

    /// `None` when this machine cannot mount FUSE.
    fn mount(&mut self, branch: &'static str, env: &[(&str, &str)]) -> Option<()> {
        if File::options()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_err()
        {
            eprintln!("skipped: /dev/fuse unavailable");
            return None;
        }
        let mnt = if branch == "main" { "mnt" } else { "work-mnt" };
        let ready = self.path(&format!("ready-{branch}"));
        let _ = fs::remove_file(&ready);
        let log = self.path(&format!("{branch}.log"));
        let mut child = self
            .cmd(&["mount", "--lower", "lower", "--state-dir", "state"])
            .args(["--branch", branch, "--mountpoint", mnt])
            .arg("--ready-file")
            .arg(&ready)
            .envs(env.iter().copied())
            .stdout(Stdio::null())
            .stderr(File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !fs::metadata(&ready).is_ok_and(|m| m.len() > 0) {
            assert!(
                child.try_wait().unwrap().is_none() && start.elapsed() < TIMEOUT,
                "mount failed: {}",
                fs::read_to_string(&log).unwrap_or_default()
            );
            sleep(Duration::from_millis(5));
        }
        self.daemons.push((mnt, child));
        Some(())
    }

    fn unmount(&mut self) {
        for (mnt, mut child) in std::mem::take(&mut self.daemons) {
            let start = Instant::now();
            while !self
                .cmd(&["unmount", "--mountpoint", mnt])
                .output()
                .unwrap()
                .status
                .success()
            {
                assert!(start.elapsed() < TIMEOUT, "unmount failed");
                sleep(Duration::from_millis(20));
            }
            assert!(child.wait().unwrap().success());
        }
    }
}

impl Drop for Ws {
    fn drop(&mut self) {
        for (mnt, mut child) in std::mem::take(&mut self.daemons) {
            let _ = child.kill();
            let _ = child.wait();
            let _ = Command::new("fusermount3")
                .args(["-u", "-z"])
                .arg(self.root.join(mnt))
                .stderr(Stdio::null())
                .status();
        }
        if !std::thread::panicking() {
            let _ = Command::new("chmod")
                .args(["-R", "u+rwX"])
                .arg(&self.root)
                .status();
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn snapshot(dir: &Path) -> Snapshot {
    fn walk(root: &Path, dir: &Path, out: &mut Snapshot) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let name = path.strip_prefix(root).unwrap().display().to_string();
            let mode = meta.permissions().mode() & 0o7777;
            if meta.is_dir() {
                out.insert(name, (format!("d{mode:o}"), Vec::new()));
                walk(root, &path, out);
            } else if meta.file_type().is_symlink() {
                let to = fs::read_link(&path).unwrap();
                out.insert(name, ("l".into(), to.display().to_string().into_bytes()));
            } else {
                let data = fs::read(&path).unwrap();
                out.insert(name, (format!("f{mode:o}"), data));
            }
        }
    }
    let mut out = Snapshot::new();
    walk(dir, dir, &mut out);
    out
}

fn text(ws: &Ws, path: &str) -> String {
    fs::read_to_string(ws.path(path)).unwrap()
}

const BASE: &[(&str, &str)] = &[
    ("a.txt", "one\ntwo\nthree\nfour\nfive\n"),
    ("gone.txt", "will be deleted\n"),
    ("keep.txt", "untouched\n"),
    ("olddir/inner.txt", "inner\n"),
    ("swap", "a file that becomes a directory\n"),
    ("tool.sh", "#!/bin/sh\n"),
];

/// Changes of every kind in `work`, and one in `main` that has to survive.
fn edit_both(ws: &Ws) {
    let work = ws.work();
    ws.write("lower", "a.txt", "ONE\ntwo\nthree\nfour\nfive\n");
    ws.write("state/forks/work", "a.txt", "one\ntwo\nthree\nfour\nFIVE\n");
    ws.write("state/forks/work", "new/deep/file.txt", "new\n");
    fs::remove_file(work.join("gone.txt")).unwrap();
    fs::remove_dir_all(work.join("olddir")).unwrap();
    fs::remove_file(work.join("swap")).unwrap();
    ws.write("state/forks/work", "swap/now-a-dir.txt", "x\n");
    // A fork may share the inode with `main`, so the mode must be changed on a private copy.
    fs::remove_file(work.join("tool.sh")).unwrap();
    ws.write("state/forks/work", "tool.sh", "#!/bin/sh\n");
    fs::set_permissions(work.join("tool.sh"), Permissions::from_mode(0o755)).unwrap();
    std::os::unix::fs::symlink("a.txt", work.join("link")).unwrap();
}

#[test]
fn a_merge_brings_every_kind_of_change_and_can_be_undone_and_repeated() {
    let ws = Ws::new(BASE);
    edit_both(&ws);
    let before = snapshot(&ws.path("lower"));
    let source = snapshot(&ws.work());

    let dry = ws.merge("work", "main", &["--dry-run"]);
    assert_eq!(dry["status"], "ready");
    assert_eq!(snapshot(&ws.path("lower")), before, "dry run");
    assert!(ws.merges("main").is_empty());

    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["status"], "merged", "{report}");
    assert_eq!(report["text_merged"], serde_json::json!(["a.txt"]));
    assert_eq!(report["test"], Value::Null);
    let after = snapshot(&ws.path("lower"));
    let mut expected = source.clone();
    expected.get_mut("a.txt").unwrap().1 = b"ONE\ntwo\nthree\nfour\nFIVE\n".to_vec();
    assert_eq!(after, expected);
    assert_eq!(snapshot(&ws.work()), source, "the source must not change");
    assert!(!ws.path("state/recovery/main.needs_sync").exists());

    assert_eq!(ws.merge("work", "main", &[])["status"], "up_to_date");
    assert_eq!(ws.merges("main").len(), 1);

    let undo = report["undo_revision"].as_str().unwrap();
    ws.ok(&["restore", undo, "--branch", "main", "--state-dir", "state"]);
    assert_eq!(snapshot(&ws.path("lower")), before, "undone");

    // The history of a file shows the merge and the restore, although both are events of the tree.
    let history = |path: &str| {
        let args = ["history", "--branch", "main", "--path", path, "--json"];
        let out = ws.ok(&[&args[..], &["--state-dir", "state"]].concat());
        let events: Vec<WorkspaceEvent> = serde_json::from_slice(&out.stdout).unwrap();
        events.iter().map(|ev| ev.op).collect::<Vec<_>>()
    };
    assert_eq!(history("gone.txt"), [OpKind::Restore, OpKind::Merge]);
    assert_eq!(history("keep.txt"), []);

    assert_eq!(ws.merge("work", "main", &[])["status"], "merged");
    assert_eq!(snapshot(&ws.path("lower")), after, "merged again");
    ws.recover("main");
    assert_eq!(snapshot(&ws.path("lower")), after, "recovered");
}

#[test]
fn conflicts_change_nothing_and_can_be_resolved() {
    let ws = Ws::new(BASE);
    ws.write("lower", "a.txt", "main\ntwo\nthree\nfour\nfive\n");
    ws.write(
        "state/forks/work",
        "a.txt",
        "work\ntwo\nthree\nfour\nfive\n",
    );
    ws.write("state/forks/work", "other.txt", "x\n");
    let before = snapshot(&ws.path("lower"));

    let out = ws.path("conflicts");
    let dir = out.to_str().unwrap();
    let report = ws.merge("work", "main", &["--write-conflicts", dir]);
    assert_eq!(report["status"], "conflict");
    assert_eq!(report["conflicts"][0]["path"], "a.txt");
    assert_eq!(snapshot(&ws.path("lower")), before);
    assert!(ws.merges("main").is_empty());
    assert_eq!(
        text(&ws, "conflicts/a.txt/merged"),
        "<<<<<<< main\nmain\n=======\nwork\n>>>>>>> work\ntwo\nthree\nfour\nfive\n"
    );
    assert!(text(&ws, "conflicts/a.txt/base").starts_with("one\n"));

    // Writing them into a branch would change it.
    let inside = ws
        .merge_cmd("work", "main", &["--write-conflicts", "lower/c"])
        .output()
        .unwrap();
    assert!(!inside.status.success());
    assert_eq!(snapshot(&ws.path("lower")), before);

    // The decision is for these versions only.
    let token = report["conflicts"][0]["token"].as_str().unwrap();
    let choice = format!("a.txt=source@{token}");
    ws.write("lower", "a.txt", "newer\ntwo\nthree\nfour\nfive\n");
    let stale = ws.merge("work", "main", &["--resolve", &choice]);
    assert_eq!(stale["status"], "conflict", "{stale}");
    assert_eq!(stale["notices"][0]["kind"], "stale_resolution");

    ws.write("mine", "a.txt", "decided\n");
    let report = ws.merge("work", "main", &["--resolve", "a.txt=file:mine/a.txt"]);
    assert_eq!(report["status"], "merged", "{report}");
    assert_eq!(text(&ws, "lower/a.txt"), "decided\n");
    assert_eq!(text(&ws, "lower/other.txt"), "x\n");
}

#[test]
fn the_test_runs_on_a_private_copy_and_decides() {
    let ws = Ws::new(BASE);
    edit_both(&ws);
    ws.write("lower", "node_modules/dep.js", "dep\n");
    let before = snapshot(&ws.path("lower"));
    let source = snapshot(&ws.work());

    // It sees the result, and whatever it writes stays in the copy.
    let scribble = "grep -q FIVE a.txt && grep -q ONE a.txt && test -f node_modules/dep.js \
        && for f in $(find . -type f); do echo scribble > $f; done && rm -rf new";
    let failing = format!("{scribble}; exit 7");
    let args = ["--test", &failing, "--test-copy", "node_modules"];
    let report = ws.merge("work", "main", &args);
    assert_eq!(report["status"], "test_failed", "{report}");
    assert_eq!(report["test"]["exit_code"], 7);
    let copy = PathBuf::from(report["test"]["copy"].as_str().unwrap());
    assert_eq!(fs::read(copy.join("a.txt")).unwrap(), b"scribble\n");
    assert_eq!(snapshot(&ws.path("lower")), before);
    assert_eq!(snapshot(&ws.work()), source);
    assert!(ws.merges("main").is_empty());

    let slow = ws.merge(
        "work",
        "main",
        &["--test", "sleep 60", "--test-timeout", "1"],
    );
    assert_eq!(slow["status"], "test_failed");
    assert_eq!(slow["test"]["timed_out"], true);
    assert!(!copy.exists(), "the next merge removes the old copy");

    let none = ws.merge("work", "main", &["--require-tests"]);
    assert_eq!(none["refusal"]["code"], "test_required");
    assert_eq!(snapshot(&ws.path("lower")), before);

    let args = ["--test", scribble, "--test-copy", "node_modules"];
    let report = ws.merge("work", "main", &args);
    assert_eq!(report["status"], "merged", "{report}");
    let recorded = ws.merges("main").remove(0).meta.merge.unwrap();
    let test = recorded.test.unwrap();
    assert_eq!(test.tree_root, recorded.result_root);
    assert_eq!(text(&ws, "lower/a.txt"), "ONE\ntwo\nthree\nfour\nFIVE\n");
    let left: Vec<_> = fs::read_dir(ws.path("state/merge")).unwrap().collect();
    assert!(left.is_empty(), "{left:?}");
    ws.ok(&["fsck", "--verify-content", "--state-dir", "state"]);
}

#[test]
fn deleting_a_directory_keeps_ignored_files_in_it() {
    let ws = Ws::new(&[("pkg/a.txt", "a\n"), ("b.txt", "b\n")]);
    ws.write("lower", "pkg/node_modules/x.js", "x\n");
    fs::remove_dir_all(ws.work().join("pkg")).unwrap();
    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["status"], "merged", "{report}");
    assert_eq!(report["kept_dirs"], serde_json::json!(["pkg"]));
    assert!(!ws.path("lower/pkg/a.txt").exists());
    assert_eq!(text(&ws, "lower/pkg/node_modules/x.js"), "x\n");
}

#[test]
fn v2_workspaces_and_unknown_branches_are_refused() {
    let ws = Ws::new(BASE);
    ws.ok(&["migrate", "--to-v2", "--state-dir", "state"]);
    assert_eq!(ws.merge("work", "main", &[])["refusal"]["code"], "needs_v3");
    ws.ok(&["migrate", "--state-dir", "state"]);
    let out = ws.merge_cmd("nope", "main", &[]).output().unwrap();
    assert!(!out.status.success() && out.stdout.is_empty(), "{out:?}");
    assert_eq!(
        ws.merge("main", "main", &[])["refusal"]["code"],
        "same_branch"
    );
}

/// Every step at which an unmounted merge can be killed, and whether it is committed by then.
const KILL_POINTS: &[(&str, bool)] = &[
    ("merge_after_store", false),
    ("merge_before_test", false),
    ("merge_after_marker", false),
    ("merge_after_prepare", false),
    ("merge_after_apply", false),
    ("after_wal_commit_before_sqlite", true),
    ("merge_before_cleanup", true),
    ("merge_before_unmark", true),
];

/// Every kill point, with one for each path that is changed.
fn kill_points() -> Vec<(String, bool)> {
    let mut points: Vec<(String, bool)> = KILL_POINTS
        .iter()
        .map(|(name, committed)| ((*name).to_owned(), *committed))
        .collect();
    points.extend((1..=11).map(|n| (format!("merge_apply_step@{n}"), false)));
    points
}

#[test]
fn killed_at_any_step_the_target_is_as_before_or_after() {
    for (point, committed) in kill_points() {
        let ws = Ws::new(BASE);
        edit_both(&ws);
        ws.recover("main");
        ws.recover("work");
        let before = snapshot(&ws.path("lower"));
        let source = snapshot(&ws.work());
        let out = ws
            .merge_cmd("work", "main", &["--test", "true"])
            .env("EPOCHFS_FAILPOINT", &point)
            .output()
            .unwrap();
        assert_eq!(out.status.signal(), Some(9), "{point}: {out:?}");

        ws.recover("main");
        ws.recover("work");
        let now = snapshot(&ws.path("lower"));
        assert_eq!(ws.merges("main").len(), usize::from(committed), "{point}");
        if committed {
            assert_ne!(now, before, "{point}");
        } else {
            assert_eq!(now, before, "{point}");
        }
        assert_eq!(snapshot(&ws.work()), source, "{point}");
        ws.ok(&["fsck", "--verify-content", "--state-dir", "state"]);

        // Merging again gives the full result, or finds that there is nothing left to do.
        let status = ws.merge("work", "main", &[])["status"].clone();
        assert_eq!(status, if committed { "up_to_date" } else { "merged" });
        let mut expected = source.clone();
        expected.get_mut("a.txt").unwrap().1 = b"ONE\ntwo\nthree\nfour\nFIVE\n".to_vec();
        assert_eq!(snapshot(&ws.path("lower")), expected, "{point}");
    }
}

#[test]
fn a_mounted_target_is_merged_through_its_daemon() {
    let mut ws = Ws::new(BASE);
    if ws.mount("main", &[]).is_none() || ws.mount("work", &[]).is_none() {
        return;
    }
    // Make the kernel cache what is about to change.
    assert_eq!(text(&ws, "mnt/swap"), BASE[4].1);
    assert_eq!(text(&ws, "mnt/a.txt"), BASE[0].1);
    assert!(!ws.path("mnt/new").exists());

    ws.write("mnt", "a.txt", "ONE\ntwo\nthree\nfour\nfive\n");
    ws.write("work-mnt", "new/deep/file.txt", "new\n");
    fs::remove_file(ws.path("work-mnt/swap")).unwrap();
    ws.write("work-mnt", "swap/now-a-dir.txt", "x\n");
    fs::rename(ws.path("work-mnt/a.txt"), ws.path("work-mnt/b.txt")).unwrap();
    fs::rename(ws.path("work-mnt/olddir"), ws.path("work-mnt/newdir")).unwrap();

    // Files of the target that are open for writing are not pulled away.
    let open = File::options()
        .append(true)
        .open(ws.path("mnt/swap"))
        .unwrap();
    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["refusal"]["code"], "target_not_ready", "{report}");
    drop(open);

    // Unsaved changes in the source would silently be missing.
    let mut unsaved = File::options()
        .append(true)
        .open(ws.path("work-mnt/keep.txt"))
        .unwrap();
    std::io::Write::write_all(&mut unsaved, b"more\n").unwrap();
    let report = ws.merge("work", "main", &[]);
    assert_eq!(
        report["refusal"]["code"], "open_files_in_source",
        "{report}"
    );
    drop(unsaved);

    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["status"], "merged", "{report}");
    // The edit in `main` followed the rename in `work`.
    assert_eq!(text(&ws, "mnt/b.txt"), "ONE\ntwo\nthree\nfour\nfive\n");
    assert!(!ws.path("mnt/a.txt").exists() && !ws.path("mnt/olddir").exists());
    assert_eq!(text(&ws, "mnt/newdir/inner.txt"), "inner\n");
    assert_eq!(text(&ws, "mnt/swap/now-a-dir.txt"), "x\n");
    assert_eq!(text(&ws, "mnt/new/deep/file.txt"), "new\n");
    assert_eq!(text(&ws, "mnt/keep.txt"), "untouched\nmore\n");
    assert_eq!(snapshot(&ws.path("mnt")), snapshot(&ws.path("lower")));

    // The mount goes on working, and the other way round is a merge of its own.
    ws.write("mnt", "later.txt", "later\n");
    assert_eq!(ws.merge("work", "main", &[])["status"], "up_to_date");
    let back = ws.merge("main", "work", &[]);
    assert_eq!(back["status"], "merged", "{back}");
    assert_eq!(snapshot(&ws.path("work-mnt")), snapshot(&ws.path("mnt")));
    ws.unmount();
    ws.ok(&["fsck", "--verify-content", "--state-dir", "state"]);
}

#[test]
fn a_killed_daemon_leaves_the_target_as_before_or_after() {
    for (point, committed) in kill_points() {
        if point == "merge_after_store" || point == "merge_before_test" {
            continue; // These run in the command, not in the daemon.
        }
        let mut ws = Ws::new(BASE);
        edit_both(&ws);
        ws.recover("main");
        ws.recover("work");
        let before = snapshot(&ws.path("lower"));
        if ws.mount("main", &[("EPOCHFS_FAILPOINT", &point)]).is_none() {
            return;
        }
        let out = ws.merge_cmd("work", "main", &[]).output().unwrap();
        // The command finds out by itself if the merge went through all the same.
        assert_eq!(
            out.status.success(),
            committed && point != "after_wal_commit_before_sqlite",
            "{point}: {out:?}"
        );
        let (mnt, mut daemon) = ws.daemons.pop().unwrap();
        sleep(Duration::from_millis(100));
        if daemon.try_wait().unwrap().is_none() {
            ws.daemons.push((mnt, daemon));
            panic!("{point} was not reached: {out:?}");
        }
        assert_eq!(daemon.wait().unwrap().signal(), Some(9), "{point}");
        let gone = Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(ws.path(mnt))
            .status()
            .unwrap();
        assert!(gone.success());

        ws.recover("main");
        let now = snapshot(&ws.path("lower"));
        assert_eq!(ws.merges("main").len(), usize::from(committed), "{point}");
        assert_eq!(now == before, !committed, "{point}");
        ws.ok(&["fsck", "--verify-content", "--state-dir", "state"]);
    }
}

#[test]
fn commits_made_during_a_merge_are_never_lost() {
    let mut ws = Ws::new(BASE);
    if ws.mount("main", &[]).is_none() {
        return;
    }
    edit_work_only(&ws);
    let stop = AtomicBool::new(false);
    let mnt = ws.path("mnt");
    let (written, reports) = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut n = 0u32;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                fs::write(mnt.join(format!("log-{n}.txt")), format!("{n}\n")).unwrap();
                // Long enough that a merge gets through now and then.
                sleep(Duration::from_millis(if n.is_multiple_of(10) {
                    150
                } else {
                    5
                }));
            }
            n
        });
        let mut reports: Vec<Value> = Vec::new();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(6) {
            let round = reports.len();
            ws.write("state/forks/work", "round.txt", &format!("{round}\n"));
            // Nothing may panic here, or the writer would never be told to stop.
            let out = ws.merge_cmd("work", "main", &[]).output().unwrap();
            reports.push(serde_json::from_slice(&out.stdout).unwrap_or_else(
                |_| serde_json::json!({ "status": "error", "output": format!("{out:?}") }),
            ));
        }
        stop.store(true, Ordering::Relaxed);
        (writer.join().unwrap(), reports)
    });
    let count = |s: &str| reports.iter().filter(|r| r["status"] == s).count();
    let (merged, busy) = (count("merged"), count("target_busy"));
    eprintln!("{written} files, {merged} merged, {busy} busy");
    assert_eq!(merged + busy, reports.len(), "{reports:?}");
    assert!(merged > 0);
    for n in 1..=written {
        assert_eq!(text(&ws, &format!("mnt/log-{n}.txt")), format!("{n}\n"));
    }
    ws.unmount();
    assert_eq!(ws.merges("main").len(), merged.min(50));
    ws.ok(&["fsck", "--verify-content", "--state-dir", "state"]);
}

fn edit_work_only(ws: &Ws) {
    ws.write("state/forks/work", "from-work.txt", "work\n");
    fs::remove_file(ws.work().join("gone.txt")).unwrap();
}

#[test]
fn writes_around_the_mount_are_not_overwritten() {
    let mut ws = Ws::new(BASE);
    if ws.mount("main", &[]).is_none() {
        return;
    }
    ws.write("state/forks/work", "a.txt", "from work\n");
    // Straight into the lower directory: the daemon does not know about it.
    ws.write("lower", "a.txt", "written around the mount\n");
    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["refusal"]["code"], "target_not_ready", "{report}");
    assert_eq!(text(&ws, "lower/a.txt"), "written around the mount\n");
    assert!(ws.merges("main").is_empty());
    assert!(!ws.path("state/recovery/main.needs_sync").exists());

    // Files that the merge does not touch are left alone, too.
    ws.write("lower", "a.txt", BASE[0].1);
    ws.write("lower", "unknown.txt", "written around the mount\n");
    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["status"], "merged", "{report}");
    assert_eq!(text(&ws, "lower/unknown.txt"), "written around the mount\n");
    ws.unmount();
}

#[test]
fn gc_keeps_what_the_merge_refers_to() {
    let ws = Ws::new(BASE);
    edit_both(&ws);
    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["status"], "merged");
    let after = snapshot(&ws.path("lower"));
    ws.ok(&["gc", "--grace-secs", "0", "--state-dir", "state"]);
    ws.ok(&["fsck", "--verify-content", "--state-dir", "state"]);
    let undo = report["undo_revision"].as_str().unwrap();
    ws.ok(&["restore", undo, "--branch", "main", "--state-dir", "state"]);
    assert_eq!(ws.merge("work", "main", &[])["status"], "merged");
    assert_eq!(snapshot(&ws.path("lower")), after);
}

#[test]
fn dropped_changes_only_come_back_on_request() {
    let ws = Ws::new(BASE);
    // `late` starts from a version of `main` that `main` itself then gives up.
    ws.write("lower", "a.txt", "bad idea\n");
    ws.recover("main");
    ws.ok(&["fork", "@head", "--name", "late", "--state-dir", "state"]);
    ws.ok(&["restore", "@seq:0", "--state-dir", "state"]);
    assert_eq!(text(&ws, "lower/a.txt"), BASE[0].1);
    ws.write("state/forks/late", "fine.txt", "fine\n");

    let report = ws.merge("late", "main", &[]);
    assert_eq!(report["refusal"]["code"], "reintroduces", "{report}");
    assert_eq!(report["refusal"]["paths"], serde_json::json!(["a.txt"]));
    assert!(!ws.path("lower/fine.txt").exists());

    let report = ws.merge("late", "main", &["--allow-reintroduce"]);
    assert_eq!(report["status"], "merged", "{report}");
    assert_eq!(report["reintroduced"], serde_json::json!(["a.txt"]));
    assert_eq!(text(&ws, "lower/a.txt"), "bad idea\n");
}

#[test]
fn paths_restored_one_by_one_are_named_when_they_stay_away() {
    let ws = Ws::new(BASE);
    edit_work_only(&ws);
    let first = ws.merge("work", "main", &[]);
    assert_eq!(first["status"], "merged");
    let undo = first["undo_revision"].as_str().unwrap();
    let args = ["restore", undo, "--paths", "gone.txt", "--branch", "main"];
    ws.ok(&[&args[..], &["--state-dir", "state"]].concat());
    ws.write("state/forks/work", "more.txt", "more\n");

    let report = ws.merge("work", "main", &[]);
    assert_eq!(report["status"], "merged", "{report}");
    assert_eq!(report["not_brought_back"], serde_json::json!(["gone.txt"]));
    assert_eq!(text(&ws, "lower/gone.txt"), BASE[1].1);
    assert_eq!(text(&ws, "lower/more.txt"), "more\n");
}

#[test]
fn removed_names_are_reported_with_who_read_them() {
    let mut ws = Ws::new(&[
        ("lib.py", "def fetch_rows(n):\n    return n\n"),
        ("app.py", "import lib\n"),
    ]);
    ws.write(
        "state/forks/work",
        "lib.py",
        "def load_rows(n):\n    return n\n",
    );
    if ws.mount("main", &[]).is_none() {
        return;
    }
    let edit = "cat mnt/lib.py >/dev/null; printf 'import lib\\nlib.fetch_rows(3)\\n' > mnt/app.py";
    let session = ["run", "--session", "s1", "--actor", "agent:t", "--"];
    ws.ok(&[&session[..], &["sh", "-c", edit]].concat());

    let report = ws.merge("work", "main", &[]);
    assert_eq!(
        report["status"], "merged",
        "a warning must not block: {report}"
    );
    let alert = &report["alerts"][0];
    assert_eq!(alert["name"], "fetch_rows");
    assert_eq!(alert["removed_by_source"], true);
    assert_eq!(alert["used_in"], "app.py");
    let read = &report["stale_reads"][0];
    assert_eq!(
        (&read["path"], &read["session_id"]),
        (&"lib.py".into(), &"s1".into())
    );
    // The workspace was migrated, so older reads may be missing.
    assert_eq!(report["readset_coverage"], "incomplete");
    ws.unmount();
}

#[test]
fn merging_both_ways_at_once_never_leaves_the_branches_unmergeable() {
    let mut ws = Ws::new(BASE);
    if ws.mount("main", &[]).is_none() || ws.mount("work", &[]).is_none() {
        return;
    }
    let mut both = 0;
    for round in 0..12 {
        ws.write("mnt", &format!("main-{round}.txt"), "m\n");
        ws.write("work-mnt", &format!("work-{round}.txt"), "w\n");
        let start = |from, to| {
            let mut cmd = ws.merge_cmd(from, to, &[]);
            cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            cmd.spawn().unwrap()
        };
        let running = [start("work", "main"), start("main", "work")];
        let reports = running.map(|child| {
            let out = child.wait_with_output().unwrap();
            let report: Value =
                serde_json::from_slice(&out.stdout).unwrap_or_else(|_| panic!("{out:?}"));
            assert_eq!(report["status"], "merged", "{report}");
            report
        });
        both += usize::from(reports.iter().any(|r| r["attempts"] != 1));
        for (from, to) in [("work", "main"), ("main", "work")] {
            let status = ws.merge(from, to, &[])["status"].clone();
            assert!(status == "merged" || status == "up_to_date", "{status}");
        }
        assert_eq!(snapshot(&ws.path("mnt")), snapshot(&ws.path("work-mnt")));
    }
    eprintln!("{both} of 12 rounds had to plan again");
    ws.unmount();
}
