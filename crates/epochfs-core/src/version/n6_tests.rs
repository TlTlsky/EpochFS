//! N6: a restore that is interrupted, and whose recovery is interrupted as well, any number of
//! times, must never end up in history as an offline edit. Real offline edits still must.

use std::collections::BTreeMap;
use std::fs::{self, Permissions};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use tempfile::TempDir;

use super::mutation::fault::{self, Fault};
use super::{
    CheckpointOptions, ForkOptions, RestoreOptions, branch_work_dir, create_checkpoint,
    fork_branch, restore_with_journal,
};
use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::model::{BranchId, EpochError, Result};
use crate::wal_meta::{
    FrameKind, FsckReport, HEADER_LEN, Journal, RestoreIntent, crash_recovery_at,
    open_and_recover_branch_for_mount, scan,
};

type Disk = BTreeMap<String, (u32, Vec<u8>)>;

fn disk(root: &Path) -> Disk {
    fn walk(root: &Path, dir: &Path, out: &mut Disk) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let content = if meta.is_dir() {
                walk(root, &path, out);
                Vec::new()
            } else if meta.is_symlink() {
                let target = fs::read_link(&path).unwrap();
                target.as_os_str().as_encoded_bytes().to_vec()
            } else {
                fs::read(&path).unwrap()
            };
            let rel = path.strip_prefix(root).unwrap().to_str().unwrap();
            out.insert(rel.to_owned(), (meta.permissions().mode(), content));
        }
    }
    let mut out = Disk::new();
    walk(root, root, &mut out);
    out
}

fn put(path: PathBuf, data: &str) {
    let _ = fs::remove_file(&path);
    fs::write(&path, data).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
}

struct Ws {
    _tmp: TempDir,
    lower: PathBuf,
    state: PathBuf,
}

impl Ws {
    /// Checkpoint `cp`, then committed changes of every kind on `main` and its fork `kid`.
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let ws = Self {
            lower: tmp.path().join("lower"),
            state: tmp.path().join("state"),
            _tmp: tmp,
        };
        fs::create_dir_all(ws.lower.join("gone")).unwrap();
        for (name, data) in [("edited", "v1"), ("mode", "m"), ("gone/f", "g")] {
            put(ws.lower.join(name), data);
        }
        let main = BranchId::new("main");
        let (mut journal, _) = Journal::open(&ws.state).unwrap();
        let router = PathRouter::load(&ws.lower).unwrap();
        journal
            .ensure_baseline_seeded(&ws.lower, &ws.cas(), &router, &main)
            .unwrap();
        drop(journal);
        let opts = CheckpointOptions {
            name: "cp".into(),
            ..Default::default()
        };
        create_checkpoint(&ws.state, &main, &opts).unwrap();
        let opts = ForkOptions {
            new_branch: "kid".into(),
            source_rev: "cp".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        };
        fork_branch(&ws.state, &ws.lower, &main, &opts).unwrap();
        for branch in ["main", "kid"] {
            let dir = ws.dir(branch);
            put(dir.join("edited"), "v2");
            fs::set_permissions(dir.join("mode"), Permissions::from_mode(0o600)).unwrap();
            fs::remove_dir_all(dir.join("gone")).unwrap();
            fs::create_dir(dir.join("new")).unwrap();
            put(dir.join("new/f"), "n");
            symlink("edited", dir.join("link")).unwrap();
            ws.mount(branch).unwrap();
        }
        ws
    }

    fn cas(&self) -> CasStore {
        CasStore::open(&self.state, CasConfig::default()).unwrap()
    }

    fn dir(&self, branch: &str) -> PathBuf {
        branch_work_dir(&self.state, &self.lower, &BranchId::new(branch))
    }

    fn mount(&self, branch: &str) -> Result<FsckReport> {
        let dir = self.dir(branch);
        let router = PathRouter::load(&dir)?;
        let id = BranchId::new(branch);
        open_and_recover_branch_for_mount(&self.state, &dir, &id, &self.cas(), &router)
            .map(|(_, _, report)| report)
    }

    fn restore(&self, branch: &str) {
        let (dir, id) = (self.dir(branch), BranchId::new(branch));
        let (mut journal, _) = Journal::open_for_branch(&self.state, &id).unwrap();
        let router = PathRouter::load(&dir).unwrap();
        let opts = RestoreOptions {
            rev: "cp".into(),
            ..Default::default()
        };
        restore_with_journal(&mut journal, &dir, &id, &self.cas(), &router, &opts).unwrap();
    }

    /// Kills a restore of `branch` at mutation `step`; `false` if it has fewer.
    fn kill_restore(&self, branch: &str, step: usize) -> bool {
        fault::arm(Some((step, Fault::Crash)), None);
        let result = catch_unwind(AssertUnwindSafe(|| self.restore(branch)));
        let (fired, _) = fault::disarm();
        assert_eq!(result.is_err(), fired);
        fired
    }

    /// Kills recovery at crash point `at`; `false` if it finished first.
    fn kill_mount(&self, branch: &str, at: usize) -> bool {
        crash_recovery_at(at);
        let result = self.mount(branch);
        let fired = !crash_recovery_at(0);
        assert_eq!(result.is_err(), fired, "{result:?}");
        fired
    }

    fn offline_events(&self) -> i64 {
        let (journal, _) = Journal::open(&self.state).unwrap();
        journal
            .db()
            .conn()
            .query_row(
                "SELECT count(*) FROM events WHERE actor_id = 'unknown:offline'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn assert_settled(&self, branch: &str, expected: &Disk, offline: i64, tag: &str) {
        for _ in 0..2 {
            let report = self.mount(branch).unwrap();
            assert!(report.ok, "{tag}: {:?}", report.errors);
            assert_eq!(&disk(&self.dir(branch)), expected, "{tag}");
        }
        assert_eq!(self.offline_events(), offline, "{tag}: recorded as offline");
        let marker = self.state.join(format!("recovery/{branch}.needs_sync"));
        assert!(!marker.exists(), "{tag}");
    }
}

/// Every pair of (restore step, recovery step), with recovery killed there twice in a row.
/// `recover_first` is the branch whose mount finds, and aborts, the unfinished restore of `kid`.
fn sweep(recover_first: &str) {
    let mut step = 0;
    loop {
        step += 1;
        let mut at = 0;
        loop {
            at += 1;
            let ws = Ws::new();
            let (before, offline) = (disk(&ws.dir("kid")), ws.offline_events());
            if !ws.kill_restore("kid", step) {
                assert!(step > 8, "only {step} restore steps");
                return;
            }
            let killed = ws.kill_mount(recover_first, at);
            ws.kill_mount("kid", at);
            let tag = format!("restore step {step}, recovery step {at}");
            ws.assert_settled("kid", &before, offline, &tag);
            if !killed {
                assert!(at > 3, "{tag}: only {at} recovery steps");
                break;
            }
        }
    }
}

#[test]
fn restore_and_its_recovery_may_be_killed_anywhere() {
    sweep("kid");
}

#[test]
fn recovery_of_another_branch_may_be_killed_anywhere() {
    sweep("main");
}

#[test]
fn killed_commit_of_offline_edits_does_not_revert_them() {
    for op_checkpoint in [false, true] {
        let ws = Ws::new();
        let wal = ws.state.join("wal/wal.log");
        put(ws.lower.join("edited"), "by hand");
        put(ws.lower.join("added"), "by hand");
        let before = disk(&ws.lower);
        let offline = ws.offline_events();

        // Obtain the frames of the commit from a copy, and leave out its last one (`Commit`).
        let old_len = fs::metadata(&wal).unwrap().len() as usize;
        let copy = Ws {
            _tmp: tempfile::tempdir().unwrap(),
            lower: ws.lower.clone(),
            state: ws._tmp.path().join("copy"),
        };
        copy_dir(&ws.state, &copy.state);
        if op_checkpoint {
            let opts = CheckpointOptions {
                name: "unfinished".into(),
                ..Default::default()
            };
            create_checkpoint(&copy.state, &BranchId::new("main"), &opts).unwrap();
        } else {
            copy.mount("main").unwrap();
        }
        let bytes = fs::read(copy.state.join("wal/wal.log")).unwrap();
        let last = scan(copy.state.join("wal/wal.log")).unwrap().frames;
        let last = last.last().unwrap();
        assert_eq!(last.kind, FrameKind::Commit);
        let end = bytes.len() - HEADER_LEN;
        assert!(end > old_len);
        fs::write(&wal, &bytes[..end]).unwrap();
        assert_eq!(scan(&wal).unwrap().incomplete_txs.len(), 1);

        for at in 1..4 {
            ws.kill_mount("main", at);
        }
        ws.assert_settled("main", &before, offline + 2, "offline edits");
    }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dst = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &dst);
        } else {
            fs::copy(entry.path(), dst).unwrap();
        }
    }
}

#[test]
fn restore_is_not_aborted_unless_the_marker_could_be_written() {
    let ws = Ws::new();
    let (before, offline) = (disk(&ws.lower), ws.offline_events());
    let main = BranchId::new("main");
    let marker = ws.state.join("recovery/main.needs_sync");
    fs::create_dir_all(&marker).unwrap();
    let (mut journal, _) = Journal::open(&ws.state).unwrap();
    let intent = RestoreIntent {
        branch_id: main,
        target_rev: "cp".into(),
        target_seq: 1,
        paths: Vec::new(),
    };
    let err = journal
        .commit_restore_with_prepare(&intent, |_, _| {
            put(ws.lower.join("edited"), "half");
            Err(EpochError::Storage("cannot go on".into()).into())
        })
        .unwrap_err();
    assert!(err.to_string().contains("cannot go on"), "{err}");
    drop(journal);
    let wal = ws.state.join("wal/wal.log");
    assert_eq!(scan(&wal).unwrap().incomplete_txs.len(), 1);
    fs::remove_dir(&marker).unwrap();
    ws.assert_settled("main", &before, offline, "marker failed");
}
