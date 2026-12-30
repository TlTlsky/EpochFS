//! S1-5: a failed commit (assessment A1) and `open(O_RDONLY | O_TRUNC)` (issue #22 E10).
//!
//! Commits are made to fail for real: `wal/commit.lock` is replaced by a directory, so
//! `Journal::commit_batch` returns an error before it writes any frame.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::intercept::handles::SetattrSpec;
use epochfs_core::intercept::{
    InterceptConfig, SharedInterceptRuntime, ViewSessionCore, errno, open_flags,
};
use epochfs_core::model::{
    ActorId, BranchId, EvidenceSource, OpKind, Result as CoreResult, SessionId, ToolContext,
    TrustLevel, WorkspaceEvent,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::runtime::ROOT_INODE_ID;
use epochfs_core::wal_meta::{Journal, mark_mounted, open_and_recover_branch_for_mount};

const PID: u32 = 101;
const UID: u32 = 1000;

struct OneSession;

impl AttributionProbe for OneSession {
    fn resolve(&self, _view: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        Ok(AttributedIdentity {
            actor_id: ActorId::new("user:local"),
            session_id: SessionId::new("local"),
            tool: ToolContext {
                tool_name: "test".into(),
                pid,
                ppid: 1,
                exe_basename: "test".into(),
            },
            trust_level: TrustLevel::L1,
            evidence: EvidenceSource::UntrackedUid,
        })
    }
}

struct Ws {
    dir: tempfile::TempDir,
    shared: Arc<SharedInterceptRuntime>,
    view: ViewSessionCore,
}

type Tree = BTreeMap<String, String>;

impl Ws {
    /// A mounted workspace whose tracked files are all committed.
    fn new() -> Self {
        let dir = tempfile::TempDir::new().unwrap();
        fs::create_dir(dir.path().join("lower")).unwrap();
        let state = dir.path().join("state");
        let (journal, _) = Journal::open(&state).unwrap();
        mark_mounted(&state, &BranchId::new("main")).unwrap();
        let shared = SharedInterceptRuntime::new(
            dir.path().join("lower"),
            journal,
            CasStore::open(&state, CasConfig::default()).unwrap(),
            InterceptConfig {
                state_dir: state,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(OneSession),
        )
        .unwrap();
        let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let mut ws = Self { dir, shared, view };
        for (name, content) in [("a.txt", "alpha"), ("b.txt", "beta")] {
            ws.create(name, content).unwrap();
        }
        ws.mkdir("empty-dir").unwrap();
        ws
    }

    fn lower(&self) -> PathBuf {
        self.dir.path().join("lower")
    }

    fn commit_lock(&self) -> PathBuf {
        self.dir.path().join("state/wal/commit.lock")
    }

    fn break_commits(&self) {
        fs::remove_file(self.commit_lock()).unwrap();
        fs::create_dir(self.commit_lock()).unwrap();
    }

    fn repair_commits(&self) {
        fs::remove_dir(self.commit_lock()).unwrap();
    }

    fn halted(&self) -> bool {
        self.shared.engine().has_error()
    }

    fn realign_reason(&self) -> Option<String> {
        self.shared.engine().lower_realign_reason()
    }

    /// What the operation left in `lower_dir`: kind, mode and content per path.
    fn tree(&self) -> Tree {
        fn walk(root: &Path, dir: &Path, out: &mut Tree) {
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let meta = fs::symlink_metadata(&path).unwrap();
                let mode = meta.permissions().mode() & 0o7777;
                let what = if meta.is_dir() {
                    walk(root, &path, out);
                    format!("dir {mode:o}")
                } else {
                    format!("file {mode:o} {:?}", fs::read(&path).unwrap())
                };
                let rel = path.strip_prefix(root).unwrap();
                out.insert(rel.to_string_lossy().into_owned(), what);
            }
        }
        let mut out = Tree::new();
        walk(&self.lower(), &self.lower(), &mut out);
        out
    }

    fn events(&self) -> Vec<WorkspaceEvent> {
        self.shared
            .engine()
            .with_journal_mut(true, |j| j.db().events_after(0, 1000))
            .unwrap()
    }

    /// Unmounts without clearing the `mounted` marker and runs the next mount's recovery.
    fn remount(self) -> (tempfile::TempDir, Tree) {
        let Self { dir, shared, view } = self;
        drop(view);
        shared.shutdown();
        drop(shared);
        let (state, lower) = (dir.path().join("state"), dir.path().join("lower"));
        let (journal, _, report) = open_and_recover_branch_for_mount(
            &state,
            &lower,
            &BranchId::new("main"),
            &CasStore::open(&state, CasConfig::default()).unwrap(),
            &PathRouter::load(&lower).unwrap(),
        )
        .unwrap();
        assert!(report.ok, "{report:?}");
        drop(journal);
        // Reuse `tree` on the realigned directory.
        let ws = Self::reopen(dir);
        let tree = ws.tree();
        (ws.dir, tree)
    }

    fn reopen(dir: tempfile::TempDir) -> Self {
        let state = dir.path().join("state");
        let (journal, _) = Journal::open(&state).unwrap();
        let shared = SharedInterceptRuntime::new(
            dir.path().join("lower"),
            journal,
            CasStore::open(&state, CasConfig::default()).unwrap(),
            InterceptConfig {
                state_dir: state,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(OneSession),
        )
        .unwrap();
        let view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        Self { dir, shared, view }
    }

    fn ino(&mut self, name: &str) -> u64 {
        self.view
            .lookup_op(ROOT_INODE_ID, OsStr::new(name))
            .unwrap()
            .ino
    }

    fn create(&mut self, name: &str, content: &str) -> Result<(), i32> {
        let flags = open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL;
        let (_, fh, _) =
            self.view
                .create_file(PID, UID, ROOT_INODE_ID, OsStr::new(name), 0o644, 0, flags)?;
        self.view.write_handle(PID, fh, 0, content.as_bytes())?;
        self.view.release_handle(PID, UID, fh)
    }

    fn mkdir(&mut self, name: &str) -> Result<(), i32> {
        self.view
            .mkdir_op(PID, UID, ROOT_INODE_ID, OsStr::new(name), 0o755, 0)
            .map(drop)
    }

    fn remove(&mut self, name: &str, is_dir: bool) -> Result<(), i32> {
        self.view
            .remove_entry_op(PID, UID, ROOT_INODE_ID, OsStr::new(name), is_dir)
    }

    fn rename(&mut self, from: &OsStr, to: &OsStr) -> Result<(), i32> {
        self.view
            .rename_op(PID, UID, ROOT_INODE_ID, from, ROOT_INODE_ID, to, 0)
    }

    fn setattr(&mut self, name: &str, spec: SetattrSpec) -> Result<(), i32> {
        let ino = self.ino(name);
        self.view.setattr_op(PID, UID, ino, spec).map(drop)
    }
}

type Op = fn(&mut Ws) -> Result<(), i32>;

/// Every kind of change, on paths no other entry depends on.
const OPS: [(&str, Op); 9] = [
    ("unlink", |ws| ws.remove("a.txt", false)),
    ("rename", |ws| {
        ws.rename(OsStr::new("a.txt"), OsStr::new("moved.txt"))
    }),
    ("rename over a file", |ws| {
        ws.rename(OsStr::new("a.txt"), OsStr::new("b.txt"))
    }),
    ("truncate", |ws| {
        let spec = SetattrSpec {
            size: Some(2),
            ..SetattrSpec::default()
        };
        ws.setattr("a.txt", spec)
    }),
    ("chmod", |ws| {
        let spec = SetattrSpec {
            mode: Some(0o600),
            ..SetattrSpec::default()
        };
        ws.setattr("a.txt", spec)
    }),
    ("create", |ws| ws.create("new.txt", "new")),
    ("mkdir", |ws| ws.mkdir("new-dir")),
    ("rmdir", |ws| ws.remove("empty-dir", true)),
    ("open(O_RDONLY|O_TRUNC)", |ws| {
        let ino = ws.ino("a.txt");
        ws.view
            .open_existing(PID, UID, ino, open_flags::O_RDONLY | open_flags::O_TRUNC)
            .map(drop)
    }),
];

#[test]
fn every_change_whose_commit_fails_is_undone_by_the_next_mount() {
    for (name, op) in OPS {
        let mut ws = Ws::new();
        let committed = ws.tree();
        ws.break_commits();
        assert_eq!(op(&mut ws), Err(errno::EIO), "{name}");
        assert!(ws.halted(), "{name}: engine must stop accepting changes");
        assert!(
            ws.realign_reason().is_some(),
            "{name}: must ask for a realign"
        );
        ws.repair_commits();
        let (_dir, tree) = ws.remount();
        assert_eq!(tree, committed, "{name}: lower_dir after the next mount");
    }
}

#[test]
fn halted_engine_refuses_every_change_before_touching_lower_dir() {
    let mut ws = Ws::new();
    let ino = ws.ino("b.txt");
    let (fh, _) = ws
        .view
        .open_existing(PID, UID, ino, open_flags::O_RDWR)
        .unwrap();
    // Untracked paths are part of `lower_dir` too.
    fs::create_dir(ws.lower().join("target")).unwrap();
    fs::write(ws.lower().join("target/out.o"), "obj").unwrap();
    ws.break_commits();
    assert_eq!(ws.mkdir("trip"), Err(errno::EIO));
    ws.repair_commits();

    let before = ws.tree();
    let untracked: [(&str, Op); 2] = [
        ("rename untracked", |ws| {
            ws.rename(OsStr::new("target"), OsStr::new("taken"))
        }),
        ("chmod untracked", |ws| {
            let spec = SetattrSpec {
                mode: Some(0o700),
                ..SetattrSpec::default()
            };
            ws.setattr("target", spec)
        }),
    ];
    for (name, op) in OPS.into_iter().chain(untracked) {
        assert_eq!(op(&mut ws), Err(errno::EROFS), "{name}");
        assert_eq!(ws.tree(), before, "{name}: lower_dir changed");
    }
    assert_eq!(ws.view.write_handle(PID, fh, 0, b"x"), Err(errno::EROFS));
    let by_handle = SetattrSpec {
        size: Some(0),
        fh: Some(fh),
        ..SetattrSpec::default()
    };
    assert_eq!(
        ws.view.setattr_op(PID, UID, ino, by_handle).map(drop),
        Err(errno::EROFS)
    );
    assert_eq!(ws.tree(), before);

    // Reading still works.
    let ino = ws.ino("a.txt");
    let (fh, _) = ws
        .view
        .open_existing(PID, UID, ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(ws.view.read_handle(fh, 0, 16).unwrap(), b"alpha");
}

#[test]
fn healthy_or_refused_operations_do_not_ask_for_a_realign() {
    let mut ws = Ws::new();
    assert_eq!(ws.mkdir("a.txt"), Err(errno::EEXIST));
    assert_eq!(ws.remove("missing", false), Err(errno::ENOENT));
    ws.create("empty-dir-file", "x").unwrap();
    assert_eq!(
        ws.rename(OsStr::new("empty-dir"), OsStr::new("a.txt")),
        Err(errno::ENOTDIR)
    );
    for (name, op) in OPS.into_iter().filter(|(n, _)| !n.contains("over")) {
        let mut ws = Ws::new();
        op(&mut ws).unwrap_or_else(|e| panic!("{name}: errno {e}"));
        assert_eq!(ws.realign_reason(), None, "{name}");
    }
    assert!(!ws.halted());
    assert_eq!(ws.realign_reason(), None);
}

#[test]
fn moving_in_a_tree_with_unrecordable_names_is_refused_before_the_rename() {
    let mut ws = Ws::new();
    let bad = OsString::from_vec(vec![b'x', 0xff]);
    fs::create_dir(ws.lower().join("target")).unwrap();
    fs::write(ws.lower().join("target").join(&bad), "obj").unwrap();
    let before = ws.tree();
    assert_eq!(
        ws.rename(OsStr::new("target"), OsStr::new("kept")),
        Err(errno::EINVAL)
    );
    assert_eq!(ws.tree(), before);
    assert!(!ws.halted());
    assert_eq!(ws.realign_reason(), None);
}

#[test]
fn read_only_open_with_truncate_empties_the_file_and_records_it() {
    let trunc = open_flags::O_RDONLY | open_flags::O_TRUNC;
    let mut ws = Ws::new();
    let ino = ws.ino("a.txt");
    let (fh, _) = ws.view.open_existing(PID, UID, ino, trunc).unwrap();
    assert_eq!(ws.view.read_handle(fh, 0, 16).unwrap(), b"");
    assert_eq!(ws.view.write_handle(PID, fh, 0, b"x"), Err(errno::EBADF));
    assert_eq!(fs::read(ws.lower().join("a.txt")).unwrap(), b"");
    ws.view.release_handle(PID, UID, fh).unwrap();

    // The same through create(), which gets here when the file appeared after the lookup.
    let (attr, fh, _) = ws
        .view
        .create_file(
            PID,
            UID,
            ROOT_INODE_ID,
            OsStr::new("b.txt"),
            0o644,
            0,
            trunc | open_flags::O_CREAT,
        )
        .unwrap();
    assert_eq!(attr.size, 0);
    assert_eq!(ws.view.read_handle(fh, 0, 16).unwrap(), b"");
    assert_eq!(fs::read(ws.lower().join("b.txt")).unwrap(), b"");

    let truncated: Vec<_> = ws
        .events()
        .into_iter()
        .filter(|e| e.op == OpKind::Truncate)
        .map(|e| (e.rel_path.as_str().to_string(), e.after_state.size))
        .collect();
    assert_eq!(truncated, [("a.txt".to_string(), 0), ("b.txt".into(), 0)]);
}

#[test]
fn read_only_open_with_truncate_supersedes_unflushed_writes_of_the_same_session() {
    let mut ws = Ws::new();
    let ino = ws.ino("a.txt");
    let (writer, _) = ws
        .view
        .open_existing(PID, UID, ino, open_flags::O_RDWR)
        .unwrap();
    ws.view.write_handle(PID, writer, 0, b"ALPHA").unwrap();
    let (reader, _) = ws
        .view
        .open_existing(PID, UID, ino, open_flags::O_RDONLY | open_flags::O_TRUNC)
        .unwrap();
    assert_eq!(ws.view.read_handle(reader, 0, 16).unwrap(), b"");
    ws.view.write_handle(PID, writer, 0, b"n").unwrap();
    ws.view.release_handle(PID, UID, writer).unwrap();
    assert_eq!(fs::read(ws.lower().join("a.txt")).unwrap(), b"n");
}
