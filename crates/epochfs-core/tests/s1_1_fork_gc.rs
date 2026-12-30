//! S1-1: gc retention with interleaved branches (E04), refusing forks whose content is gone (E05),
//! and forking files above the large-file limit.

use std::fs;
use std::path::PathBuf;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EpochError, EventMeta, EvidenceSource, FileKind, FileState,
    InodeId, OpKind, RelPath, Result, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::security_gc::gc::{GcOptions, GcReport, run_gc};
use epochfs_core::version::{CheckpointOptions, ForkOptions, create_checkpoint, fork_branch};
use epochfs_core::wal_meta::{FsckMode, Journal, MetaDb, RecoveryOptions, recover_branch};
use epochfs_core::workspace::write_workspace_json;
use tempfile::TempDir;

struct Ws {
    _tmp: TempDir,
    lower: PathBuf,
    state: PathBuf,
}

fn main_branch() -> BranchId {
    BranchId::new("main")
}

fn state_of(data: &[u8]) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: data.len() as u64,
        mode: 0o644,
        content_hash: Some(ContentHash::of(data)),
    }
}

impl Ws {
    fn new(files: &[(&str, &[u8])]) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let lower = tmp.path().join("lower");
        let state = tmp.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        for (name, data) in files {
            fs::write(lower.join(name), data).unwrap();
            set_mode_0644(&lower.join(name));
        }
        write_workspace_json(&state, "s1-1", &lower).unwrap();
        let ws = Self {
            _tmp: tmp,
            lower,
            state,
        };
        let (mut journal, _) = Journal::open(&ws.state).unwrap();
        let router = PathRouter::load(&ws.lower).unwrap();
        journal
            .ensure_baseline_seeded(&ws.lower, &ws.cas(), &router, &main_branch())
            .unwrap();
        drop(journal);
        ws
    }

    fn cas(&self) -> CasStore {
        CasStore::open(&self.state, CasConfig::default()).unwrap()
    }

    fn dir(&self, branch: &str) -> PathBuf {
        match branch {
            "main" => self.lower.clone(),
            other => self.state.join("forks").join(other),
        }
    }

    /// Commits one whole-file write the way a mount does and returns its sequence number.
    fn write(&self, branch: &str, name: &str, data: &[u8]) -> u64 {
        let path = self.dir(branch).join(name);
        let before = fs::read(&path).map_or_else(|_| FileState::default(), |old| state_of(&old));
        let _ = fs::remove_file(&path);
        fs::write(&path, data).unwrap();
        set_mode_0644(&path);
        self.cas().put_bytes(data).unwrap();
        self.commit(branch, name, before, state_of(data))
    }

    fn commit(&self, branch: &str, name: &str, before: FileState, after: FileState) -> u64 {
        let op = if before.exists {
            OpKind::Write
        } else {
            OpKind::Create
        };
        let event = WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("user:test"),
            session_id: SessionId::new("s"),
            tool: ToolContext {
                tool_name: "test".into(),
                pid: 1,
                ppid: 1,
                exe_basename: "test".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op,
            branch_id: BranchId::new(branch),
            rel_path: RelPath::new(name).unwrap(),
            dst_path: None,
            inode_id: InodeId(1),
            before_state: before,
            after_state: after,
            meta: EventMeta::default(),
        };
        let (mut journal, _) = Journal::open(&self.state).unwrap();
        journal.commit(vec![event]).unwrap().seqs[0]
    }

    fn fork(&self, rev: &str, name: &str) -> Result<()> {
        let opts = ForkOptions {
            new_branch: name.into(),
            source_rev: rev.into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        };
        fork_branch(&self.state, &self.lower, &main_branch(), &opts).map(|_| ())
    }

    fn gc(&self, branch: Option<&str>, keep: u64) -> Result<GcReport> {
        run_gc(
            &self.state,
            &GcOptions {
                branch: branch.map(BranchId::new),
                dry_run: false,
                grace_secs: 0,
                keep_events: Some(keep),
            },
        )
    }

    fn has(&self, data: &[u8]) -> bool {
        self.cas().contains(&ContentHash::of(data))
    }

    /// Asserts that metadata, CAS and work tree of `branch` agree.
    fn assert_consistent(&self, branch: &str) {
        let (mut journal, open) = Journal::open(&self.state).unwrap();
        let dir = self.dir(branch);
        let report = recover_branch(
            &mut journal,
            &open,
            &self.state,
            &dir,
            &BranchId::new(branch),
            &self.cas(),
            &PathRouter::load(&dir).unwrap(),
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report.ok, "{branch}: {:?}", report.errors);
        assert_eq!(report.lower_sync.drifted_paths, 0, "{branch} drifted");
    }
}

fn set_mode_0644(path: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// Which of the versions A, B, C, D of `f` on main survive `gc --branch main --keep-events keep`.
fn survivors(keep: u64, side_writes: usize) -> String {
    let ws = Ws::new(&[("g", b"g")]);
    ws.fork("@head", "side").unwrap();
    for v in ["A", "B", "C", "D"] {
        ws.write("main", "f", v.as_bytes());
        for i in 0..side_writes {
            ws.write("side", "g", format!("side-{v}-{i}").as_bytes());
        }
    }
    ws.gc(Some("main"), keep).unwrap();
    for v in ["A", "B", "C", "D"] {
        for i in 0..side_writes {
            assert!(
                ws.has(format!("side-{v}-{i}").as_bytes()),
                "gc on main removed history of side"
            );
        }
    }
    ws.assert_consistent("main");
    ws.assert_consistent("side");
    ["A", "B", "C", "D"]
        .into_iter()
        .filter(|v| ws.has(v.as_bytes()))
        .collect()
}

#[test]
fn e04_retention_counts_only_events_of_the_selected_branch() {
    // The newest N events protect what they wrote and what they replaced; D is also the live file.
    for (keep, expected) in [
        (0, "D"),
        (1, "CD"),
        (2, "BCD"),
        (3, "ABCD"),
        (4, "ABCD"),
        (1000, "ABCD"),
        (u64::MAX, "ABCD"),
    ] {
        for side_writes in [0, 1, 3] {
            assert_eq!(
                survivors(keep, side_writes),
                expected,
                "keep={keep}, {side_writes} write(s) on side between writes on main"
            );
        }
    }
}

#[test]
fn gc_keeps_event_content_when_a_checkpoint_tree_cannot_be_rebuilt() {
    let ws = Ws::new(&[("z", b"z")]);
    ws.write("main", "f", b"in-checkpoint");
    create_checkpoint(
        &ws.state,
        &main_branch(),
        &CheckpointOptions {
            name: "cp".into(),
            ..Default::default()
        },
    )
    .unwrap();
    ws.write("main", "f", b"later");
    let orphan = b"never referenced";
    ws.cas().put_bytes(orphan).unwrap();
    // One unreadable row makes the whole checkpoint tree, and so its references, unknown.
    let set_mode = |mode: i64| {
        let db = MetaDb::open(ws.state.join("meta.db")).unwrap();
        db.conn()
            .execute(
                "UPDATE tree_entries SET mode = ?1 WHERE rel_path = 'z'",
                [mode],
            )
            .unwrap();
    };
    set_mode(-1);
    ws.gc(None, 0).unwrap();
    assert!(
        ws.has(b"in-checkpoint"),
        "content of checkpoint 'cp' is lost"
    );
    assert!(!ws.has(orphan), "real garbage is still collected");

    set_mode(0o644);
    ws.assert_consistent("main");
}

#[test]
fn e05_fork_from_collected_history_names_every_missing_path_and_changes_nothing() {
    let ws = Ws::new(&[("keep", b"keep")]);
    ws.write("main", "one", b"one-A");
    let old = ws.write("main", "two", b"two-A");
    ws.write("main", "one", b"one-B");
    let kept = ws.write("main", "two", b"two-B");
    ws.gc(Some("main"), 1).unwrap();
    assert!(!ws.has(b"one-A"));

    let wal = ws.state.join("wal/wal.log");
    let wal_len = fs::metadata(&wal).unwrap().len();
    let err = ws.fork(&format!("@seq:{old}"), "old").unwrap_err();
    let msg = err.to_string();
    assert!(matches!(err, EpochError::NotFound(_)), "{err:?}");
    assert!(msg.contains("'one'"), "{msg}");
    assert!(!msg.contains("'keep'"), "{msg}");
    assert_eq!(fs::metadata(&wal).unwrap().len(), wal_len);
    let leftovers = fs::read_dir(ws.state.join("forks")).map_or(0, Iterator::count);
    assert_eq!(leftovers, 0, "a refused fork must leave no directory");

    // The name is still free, and a revision whose content survived can be forked.
    ws.fork(&format!("@seq:{kept}"), "old").unwrap();
    assert_eq!(fs::read(ws.dir("old").join("one")).unwrap(), b"one-B");
    ws.assert_consistent("old");
}

/// One byte above the 64 MiB limit, mostly sparse.
fn write_big(path: &std::path::Path, tag: &[u8]) {
    let _ = fs::remove_file(path);
    let file = fs::File::create(path).unwrap();
    file.set_len(CasConfig::default().large_file_threshold + 1)
        .unwrap();
    drop(file);
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    std::io::Write::write_all(&mut file, tag).unwrap();
    set_mode_0644(path);
}

fn same_content(a: &std::path::Path, b: &std::path::Path) -> bool {
    fs::read(a).unwrap() == fs::read(b).unwrap()
}

#[test]
fn large_file_is_forked_from_disk_or_named_when_that_version_is_gone() {
    let ws = Ws::new(&[("a", b"a")]);
    let big = ws.lower.join("big");
    write_big(&big, b"v1");
    // Committed as a hash only, the way the mount records files above the limit.
    let seq = commit_big(&ws, FileState::default());
    let v1 = big_state(&big);
    ws.fork("@head", "head").unwrap();
    assert!(same_content(&big, &ws.dir("head").join("big")));
    ws.assert_consistent("head");

    write_big(&big, b"v2");
    commit_big(&ws, v1);
    let err = ws.fork(&format!("@seq:{seq}"), "old").unwrap_err();
    assert!(matches!(err, EpochError::NotFound(_)), "{err:?}");
    assert!(err.to_string().contains("'big'"), "{err}");
    assert!(!ws.dir("old").exists());

    // Uncommitted changes on disk must not leak into a fork under the committed hash.
    write_big(&big, b"v3");
    let err = ws.fork("@head", "dirty").unwrap_err();
    assert!(err.to_string().contains("'big'"), "{err}");
    assert!(!ws.dir("dirty").exists());
    let names: Vec<_> = fs::read_dir(ws.state.join("forks"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["head"], "failed forks leave nothing behind");
}

fn big_state(path: &std::path::Path) -> FileState {
    state_of(&fs::read(path).unwrap())
}

fn commit_big(ws: &Ws, before: FileState) -> u64 {
    let after = big_state(&ws.lower.join("big"));
    ws.commit("main", "big", before, after)
}
