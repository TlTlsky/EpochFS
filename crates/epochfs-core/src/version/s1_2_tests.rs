//! S1-2: a failed restore changes nothing (E01, N3), mode changes stay inside one branch (E03),
//! and files above the large-file limit do not block a restore that does not need their content.
//!
//! The sweeps inject a fault at every single mutation of the work directory.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, Permissions};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use tempfile::TempDir;

use super::mutation::fault::{self, Fault};
use super::{
    CheckpointOptions, ForkOptions, RestoreOptions, TreeEntry, branch_work_dir, create_checkpoint,
    default_tool, fork_branch, restore_with_journal, seed_workspace_baseline,
};
use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::model::{
    ActorId, BranchId, EpochError, EventMeta, EvidenceSource, FileState, InodeId, OpKind, RelPath,
    RestoreEventMeta, RestoreReport, Result, SessionId, TreeDeltaEntry, TreeItemSnapshot,
    TrustLevel, WorkspaceEvent,
};
use crate::staging::is_internal_promote_name;
use crate::wal_meta::{FsckMode, FsckReport, Journal, RecoveryOptions, recover_branch};

/// Files above this many bytes are "large" here: only their hash is recorded.
const LIMIT: u64 = 64;

fn large(tag: &str) -> Vec<u8> {
    tag.repeat(LIMIT as usize + 1).into_bytes()
}

/// Path -> (type and mode, content, inode). Directories carry no inode: undoing an `rmdir` cannot
/// bring the old one back.
type Disk = BTreeMap<String, (u32, Vec<u8>, u64)>;

fn disk(root: &Path) -> Disk {
    fn walk(root: &Path, dir: &Path, out: &mut Disk) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let (content, ino) = if meta.is_dir() {
                (Vec::new(), 0)
            } else if meta.is_symlink() {
                let target = fs::read_link(&path).unwrap();
                (target.as_os_str().as_encoded_bytes().to_vec(), meta.ino())
            } else {
                (fs::read(&path).unwrap(), meta.ino())
            };
            out.insert(rel, (meta.mode(), content, ino));
            if meta.is_dir() {
                walk(root, &path, out);
            }
        }
    }
    let mut out = Disk::new();
    out.insert(
        ".".into(),
        (fs::metadata(root).unwrap().mode(), Vec::new(), 0),
    );
    walk(root, root, &mut out);
    out
}

/// The same without inode numbers, for comparisons after content was written again.
fn content_only(disk: &Disk) -> BTreeMap<String, (u32, Vec<u8>)> {
    disk.iter()
        .map(|(k, (mode, data, _))| (k.clone(), (*mode, data.clone())))
        .collect()
}

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
}

fn put(path: &Path, data: impl AsRef<[u8]>) {
    let _ = fs::remove_file(path);
    fs::write(path, data).unwrap();
    chmod(path, 0o644);
}

struct Ws {
    _tmp: TempDir,
    lower: PathBuf,
    state: PathBuf,
}

impl Ws {
    fn new(fill: impl FnOnce(&Path)) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let lower = tmp.path().join("lower");
        fs::create_dir(&lower).unwrap();
        chmod(&lower, 0o755);
        fill(&lower);
        let ws = Self {
            state: tmp.path().join("state"),
            lower,
            _tmp: tmp,
        };
        let (mut journal, _) = Journal::open(&ws.state).unwrap();
        let router = PathRouter::load(&ws.lower).unwrap();
        journal
            .ensure_baseline_seeded(&ws.lower, &ws.cas(), &router, &BranchId::new("main"))
            .unwrap();
        ws
    }

    fn cas(&self) -> CasStore {
        CasStore::open(&self.state, CasConfig::new(LIMIT)).unwrap()
    }

    fn dir(&self, branch: &str) -> PathBuf {
        branch_work_dir(&self.state, &self.lower, &BranchId::new(branch))
    }

    fn checkpoint(&self, branch: &str, name: &str) {
        let opts = CheckpointOptions {
            name: name.into(),
            ..Default::default()
        };
        create_checkpoint(&self.state, &BranchId::new(branch), &opts).unwrap();
    }

    fn tree(&self, branch: &str) -> Vec<TreeEntry> {
        let (journal, _) = Journal::open(&self.state).unwrap();
        journal
            .db()
            .list_tree_entries(&BranchId::new(branch))
            .unwrap()
    }

    /// Records the current disk state of `branch` as committed, like writes through a mount.
    fn commit_disk(&self, branch: &str) {
        self.commit_disk_with_modes(branch, &[]);
    }

    fn commit_disk_with_modes(&self, branch: &str, modes: &[(&str, u32)]) {
        let id = BranchId::new(branch);
        let dir = self.dir(branch);
        let snapshot = |entries: Vec<TreeEntry>| -> BTreeMap<RelPath, TreeItemSnapshot> {
            entries
                .into_iter()
                .map(|e| {
                    let item = TreeItemSnapshot {
                        kind: e.kind,
                        mode: e.mode,
                        size: e.size,
                        content_hash: e.content_hash,
                    };
                    (e.rel_path, item)
                })
                .collect()
        };
        let old = snapshot(self.tree(branch));
        let router = PathRouter::load(&dir).unwrap();
        // Record the bytes while still readable, then apply any restrictive chmod.
        let mut new = snapshot(seed_workspace_baseline(&dir, &self.cas(), &router, &id).unwrap());
        for &(name, mode) in modes {
            chmod(&dir.join(name), mode);
            new.get_mut(&RelPath::new(name).unwrap()).unwrap().mode = mode;
        }
        let paths: BTreeSet<_> = old.keys().chain(new.keys()).cloned().collect();
        let deltas = paths
            .into_iter()
            .filter(|p| old.get(p) != new.get(p))
            .map(|p| TreeDeltaEntry {
                before: old.get(&p).cloned(),
                after: new.get(&p).cloned(),
                rel_path: p,
            })
            .collect();
        let event = WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns: 1,
            actor_id: ActorId::new("test"),
            session_id: SessionId::new("test"),
            tool: default_tool("test"),
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Restore,
            branch_id: id,
            rel_path: RelPath::root(),
            dst_path: None,
            inode_id: InodeId(0),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta {
                restore: Some(RestoreEventMeta {
                    target_rev: "test".into(),
                    target_seq: 0,
                    paths: Vec::new(),
                    restored_files: 0,
                    deleted_files: 0,
                    deltas,
                    target_branch: None,
                    skipped_paths: Vec::new(),
                }),
                ..EventMeta::default()
            },
        };
        let (mut journal, _) = Journal::open(&self.state).unwrap();
        journal.commit(vec![event]).unwrap();
    }

    fn restore_with(&self, branch: &str, opts: &RestoreOptions) -> Result<RestoreReport> {
        let id = BranchId::new(branch);
        let dir = self.dir(branch);
        let (mut journal, _) = Journal::open_for_branch(&self.state, &id).unwrap();
        let router = PathRouter::load(&dir).unwrap();
        restore_with_journal(&mut journal, &dir, &id, &self.cas(), &router, opts)
    }

    fn restore(&self, branch: &str, rev: &str, paths: &[&str]) -> Result<RestoreReport> {
        let opts = RestoreOptions {
            rev: rev.into(),
            paths: paths.iter().map(|p| RelPath::new(p).unwrap()).collect(),
            ..Default::default()
        };
        self.restore_with(branch, &opts)
    }

    fn recover(&self, branch: &str, mode: FsckMode) -> FsckReport {
        let (mut journal, open) = Journal::open(&self.state).unwrap();
        let dir = self.dir(branch);
        recover_branch(
            &mut journal,
            &open,
            &self.state,
            &dir,
            &BranchId::new(branch),
            &self.cas(),
            &PathRouter::load(&dir).unwrap(),
            &RecoveryOptions {
                mode,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn assert_consistent(&self, branch: &str) {
        let report = self.recover(branch, FsckMode::OfflineCheck);
        assert!(report.ok, "{:?}", report.errors);
        assert_eq!(report.lower_sync.drifted_paths, 0, "{branch} drifted");
        assert_eq!(report.temp.residue_remaining, 0, "leftover files");
    }

    fn marked_for_sync(&self) -> bool {
        self.state.join("recovery/main.needs_sync").exists()
    }
}

/// Every kind of change a restore can make: content, mode, link breaking, creation and removal of
/// files, symlinks and nested directories, both type swaps, and read-only directories.
fn before_and_after_all_mutations(with_large: bool) -> Ws {
    let ws = Ws::new(|l| {
        put(&l.join("same"), "same");
        put(&l.join("edited"), "v1");
        put(&l.join("mode"), "mode");
        put(&l.join("shared_mode"), "shared");
        put(&l.join("deleted"), "deleted");
        symlink("same", l.join("link")).unwrap();
        symlink("same", l.join("link_gone")).unwrap();
        put(&l.join("file_then_dir"), "file");
        fs::create_dir(l.join("dir_then_file")).unwrap();
        put(&l.join("dir_then_file/x"), "x");
        fs::create_dir_all(l.join("gone/deep")).unwrap();
        put(&l.join("gone/deep/f"), "f");
        fs::create_dir(l.join("ro")).unwrap();
        put(&l.join("ro/edited"), "ro-v1");
        put(&l.join("ro/deleted"), "ro-deleted");
        chmod(&l.join("ro"), 0o555);
        put(&l.join("big_same"), large("s"));
        if with_large {
            put(&l.join("big_old_name"), large("r"));
        }
    });
    ws.checkpoint("main", "cp");
    let l = &ws.lower;
    put(&l.join("edited"), "v2");
    chmod(&l.join("mode"), 0o755);
    chmod(&l.join("shared_mode"), 0o755);
    fs::hard_link(l.join("shared_mode"), ws.state.join("other-link")).unwrap();
    fs::remove_file(l.join("deleted")).unwrap();
    fs::remove_file(l.join("link")).unwrap();
    symlink("edited", l.join("link")).unwrap();
    fs::remove_file(l.join("link_gone")).unwrap();
    fs::remove_file(l.join("file_then_dir")).unwrap();
    fs::create_dir_all(l.join("file_then_dir/sub")).unwrap();
    put(&l.join("file_then_dir/sub/y"), "y");
    fs::remove_dir_all(l.join("dir_then_file")).unwrap();
    put(&l.join("dir_then_file"), "now a file");
    fs::remove_dir_all(l.join("gone")).unwrap();
    chmod(&l.join("ro"), 0o755);
    put(&l.join("ro/edited"), "ro-v2");
    fs::remove_file(l.join("ro/deleted")).unwrap();
    chmod(&l.join("ro"), 0o555);
    fs::create_dir_all(l.join("added/ro_sub")).unwrap();
    put(&l.join("added/ro_sub/n"), "n");
    chmod(&l.join("added/ro_sub"), 0o555);
    symlink("nowhere", l.join("added/link")).unwrap();
    if with_large {
        fs::rename(l.join("big_old_name"), l.join("big_new_name")).unwrap();
        put(&l.join("big_added"), large("a"));
    }
    ws.commit_disk("main");
    ws
}

fn all_mutations_target(with_large: bool) -> BTreeMap<String, (u32, Vec<u8>)> {
    let ws = before_and_after_all_mutations(with_large);
    ws.restore("main", "cp", &[]).unwrap();
    ws.assert_consistent("main");
    let out = content_only(&disk(&ws.lower));
    assert_eq!(out["edited"].1, b"v1");
    assert_eq!(out["shared_mode"].0 & 0o7777, 0o644);
    assert_eq!(out["dir_then_file/x"].1, b"x");
    assert_eq!(out["file_then_dir"].1, b"file");
    assert_eq!(out["ro"].0 & 0o7777, 0o555);
    assert!(!out.contains_key("added"));
    if with_large {
        assert_eq!(out["big_old_name"].1, large("r"));
        assert!(!out.contains_key("big_new_name"));
    }
    out
}

/// An error that halts a live engine would be `Storage` or `Io`.
fn assert_keeps_engine_writable(err: &EpochError) {
    assert!(
        matches!(err, EpochError::Conflict(_) | EpochError::NotFound(_)),
        "{err:?}"
    );
}

#[test]
fn error_at_any_mutation_leaves_disk_and_metadata_unchanged() {
    let target = all_mutations_target(true);
    let ws = before_and_after_all_mutations(true);
    let (disk0, tree0) = (disk(&ws.lower), ws.tree("main"));
    let mut step = 0;
    loop {
        step += 1;
        fault::arm(Some((step, Fault::Error)), None);
        let result = ws.restore("main", "cp", &[]);
        let (fired, _) = fault::disarm();
        if !fired {
            result.unwrap();
            break;
        }
        let err = result.unwrap_err();
        assert_keeps_engine_writable(&err);
        assert!(err.to_string().contains("rolled back"), "{err}");
        assert_eq!(disk(&ws.lower), disk0, "step {step}");
        assert_eq!(ws.tree("main"), tree0, "step {step}");
        assert!(!ws.marked_for_sync(), "step {step}");
    }
    assert!(step > 40, "the scenario only has {step} steps");
    assert_eq!(content_only(&disk(&ws.lower)), target);
    ws.assert_consistent("main");
}

#[test]
fn crash_at_any_mutation_recovers_to_the_state_before_the_restore() {
    // Large files that the restore would replace are left out: after a crash their content is in
    // lost+found only, and keeping such a workspace mountable belongs to recovery (S1-3).
    let mut step = 0;
    loop {
        step += 1;
        let ws = before_and_after_all_mutations(false);
        let before = content_only(&disk(&ws.lower));
        fault::arm(Some((step, Fault::Crash)), None);
        let result = catch_unwind(AssertUnwindSafe(|| ws.restore("main", "cp", &[])));
        let (fired, _) = fault::disarm();
        if !fired {
            result.unwrap().unwrap();
            break;
        }
        assert!(result.is_err());
        ws.recover("main", FsckMode::OfflineRepair);
        assert_eq!(content_only(&disk(&ws.lower)), before, "step {step}");
        ws.assert_consistent("main");
    }
    assert!(step > 40, "the scenario only has {step} steps");
}

#[test]
fn crash_after_the_commit_keeps_the_restored_state() {
    let target = all_mutations_target(true);
    let mut step = 0;
    loop {
        step += 1;
        let ws = before_and_after_all_mutations(true);
        fault::arm(None, Some((step, Fault::Crash)));
        let result = catch_unwind(AssertUnwindSafe(|| ws.restore("main", "cp", &[])));
        let (_, fired) = fault::disarm();
        if !fired {
            result.unwrap().unwrap();
            break;
        }
        assert!(result.is_err());
        ws.recover("main", FsckMode::OfflineRepair);
        assert_eq!(content_only(&disk(&ws.lower)), target, "step {step}");
        ws.assert_consistent("main");
    }
    assert!(step > 8, "only {step} steps");
}

#[test]
fn failure_or_crash_while_rolling_back_is_repaired_by_the_next_recovery() {
    // Fail late, so that there is a lot to undo, and then break every undo step as well.
    let ws = before_and_after_all_mutations(false);
    let mut steps = 0;
    loop {
        fault::arm(Some((steps + 1, Fault::Error)), None);
        let _ = ws.restore("main", "cp", &[]);
        if !fault::disarm().0 {
            break;
        }
        steps += 1;
    }

    for kind in [Fault::Error, Fault::Crash] {
        let mut undo = 0;
        loop {
            undo += 1;
            let ws = before_and_after_all_mutations(false);
            let before = content_only(&disk(&ws.lower));
            fault::arm(Some((steps, Fault::Error)), Some((undo, kind)));
            let result = catch_unwind(AssertUnwindSafe(|| ws.restore("main", "cp", &[])));
            let (_, fired) = fault::disarm();
            if !fired {
                break;
            }
            if kind == Fault::Error {
                // Disk and metadata may differ, so this one must halt a live engine.
                let err = result.unwrap().unwrap_err();
                assert!(matches!(err, EpochError::Storage(_)), "{err:?}");
                assert!(ws.marked_for_sync(), "undo step {undo}");
            } else {
                assert!(result.is_err());
            }
            ws.recover("main", FsckMode::OfflineRepair);
            assert_eq!(content_only(&disk(&ws.lower)), before, "undo step {undo}");
            ws.assert_consistent("main");
        }
        assert!(undo > 20, "only {undo} undo steps");
    }
}

#[test]
fn failed_wal_commit_rolls_the_work_directory_back() {
    let ws = before_and_after_all_mutations(true);
    let (disk0, tree0) = (disk(&ws.lower), ws.tree("main"));
    // The audit event exceeds the maximum WAL payload, which is noticed after applying.
    let mut tool = default_tool("restore");
    tool.tool_name = "x".repeat(crate::wal_meta::MAX_PAYLOAD_LEN + 1);
    let opts = RestoreOptions {
        rev: "cp".into(),
        tool: Some(tool),
        ..Default::default()
    };
    ws.restore_with("main", &opts).unwrap_err();
    assert!(ws.marked_for_sync());
    assert_eq!(disk(&ws.lower), disk0);
    assert_eq!(ws.tree("main"), tree0);
    ws.assert_consistent("main");
}

#[test]
fn e01_restore_below_a_file_is_refused_before_anything_changes() {
    let ws = Ws::new(|l| {
        fs::create_dir(l.join("d")).unwrap();
        put(&l.join("d/f"), "keep");
    });
    ws.checkpoint("main", "clean");
    fs::remove_dir_all(ws.lower.join("d")).unwrap();
    put(&ws.lower.join("d"), "plain");
    put(&ws.lower.join("x.txt"), "new file");
    ws.commit_disk("main");
    let (disk0, tree0) = (disk(&ws.lower), ws.tree("main"));
    let wal = ws.state.join("wal/wal.log");
    let wal_len = fs::metadata(&wal).unwrap().len();

    let err = ws.restore("main", "clean", &["d/f", "x.txt"]).unwrap_err();
    assert_keeps_engine_writable(&err);
    assert!(err.to_string().contains("'d'"), "{err}");
    assert_eq!(disk(&ws.lower), disk0);
    assert_eq!(ws.tree("main"), tree0);
    assert_eq!(
        fs::metadata(&wal).unwrap().len(),
        wal_len,
        "not even Prepare"
    );

    // The two controls of the issue: naming the whole directory, or restoring everything, works.
    ws.restore("main", "clean", &["d", "x.txt"]).unwrap();
    assert_eq!(fs::read(ws.lower.join("d/f")).unwrap(), b"keep");
    assert!(!ws.lower.join("x.txt").exists());
    ws.assert_consistent("main");
}

fn fork(ws: &Ws, rev: &str, name: &str) -> Result<()> {
    let opts = ForkOptions {
        new_branch: name.into(),
        source_rev: rev.into(),
        actor_id: None,
        session_id: None,
        tool: None,
        trust_level: None,
        evidence: None,
    };
    fork_branch(&ws.state, &ws.lower, &BranchId::new("main"), &opts).map(|_| ())
}

#[test]
fn checked_restore_rejects_a_moving_cross_branch_target() {
    let ws = Ws::new(|l| put(&l.join("a"), "keep"));
    ws.checkpoint("main", "before");
    fork(&ws, "@head", "kid").unwrap();
    let id = BranchId::new("main");
    let spec = super::RevisionSpec::parse("kid@head").unwrap();
    let preview = {
        let (journal, _) = Journal::open(&ws.state).unwrap();
        super::preview::restore_preview(journal.db(), &id, &spec, &[], Some(&ws.lower)).unwrap()
    };
    put(&ws.dir("kid").join("a"), "unseen");
    ws.commit_disk("kid");
    let (mut journal, _) = Journal::open_for_branch(&ws.state, &id).unwrap();
    let router = PathRouter::load(&ws.lower).unwrap();
    let opts = RestoreOptions {
        rev: "kid@head".into(),
        ..Default::default()
    };
    let result = super::restore_with_journal_checked(
        &mut journal,
        &ws.lower,
        &id,
        &ws.cas(),
        &router,
        &opts,
        Some(&preview.token),
    );
    assert!(
        matches!(result, Err(EpochError::Conflict(msg)) if msg == super::preview::PREVIEW_STALE)
    );
    assert_eq!(fs::read(ws.lower.join("a")).unwrap(), b"keep");
}

#[test]
fn e03_mode_restored_on_a_child_does_not_reach_the_parent() {
    let ws = Ws::new(|l| put(&l.join("run.sh"), "echo hi"));
    ws.checkpoint("main", "c1");
    let parent = ws.lower.join("run.sh");
    chmod(&parent, 0o755);
    ws.commit_disk("main");
    fork(&ws, "@head", "kid").unwrap();
    let kid = ws.dir("kid").join("run.sh");
    let ino = |p: &Path| fs::metadata(p).unwrap().ino();
    let mode = |p: &Path| fs::metadata(p).unwrap().mode() & 0o7777;
    assert_eq!(ino(&parent), ino(&kid), "the fork shares the inode");
    let mtime = fs::metadata(&kid).unwrap().modified().unwrap();

    ws.restore("kid", "c1", &[]).unwrap();
    assert_eq!((mode(&parent), mode(&kid)), (0o755, 0o644));
    assert_ne!(ino(&parent), ino(&kid));
    assert_eq!(fs::metadata(&kid).unwrap().modified().unwrap(), mtime);
    ws.assert_consistent("main");
    ws.assert_consistent("kid");

    // Control: a file that is not shared keeps its inode.
    let before = ino(&parent);
    ws.restore("main", "c1", &[]).unwrap();
    assert_eq!((mode(&parent), ino(&parent)), (0o644, before));
}

#[test]
fn e03_restoring_unreadable_hardlinks_keeps_parent_permissions_and_bytes() {
    let modes = [("same", 0o000), ("changed", 0o000), ("write-only", 0o200)];
    let ws = Ws::new(|l| {
        for (name, _) in modes {
            put(&l.join(name), "original");
        }
    });
    ws.checkpoint("main", "readable");
    put(&ws.lower.join("changed"), "modified");
    ws.commit_disk_with_modes("main", &modes);
    fork(&ws, "@head", "kid").unwrap();
    let kid = ws.dir("kid");
    let main_tree = ws.tree("main");
    let mut parents = Vec::new();
    for (name, mode) in modes {
        let parent = fs::metadata(ws.lower.join(name)).unwrap();
        let child = fs::metadata(kid.join(name)).unwrap();
        assert_eq!(parent.nlink(), 2, "{name}");
        assert_eq!((parent.dev(), parent.ino()), (child.dev(), child.ino()));
        assert_eq!(parent.mode() & 0o7777, mode);
        parents.push((name, mode, parent.ino()));
    }

    ws.restore("kid", "readable", &[]).unwrap();
    assert_eq!(ws.tree("main"), main_tree);
    for (name, mode, ino) in parents {
        let path = ws.lower.join(name);
        let parent = fs::metadata(&path).unwrap();
        let child = fs::metadata(kid.join(name)).unwrap();
        assert_eq!(
            (parent.ino(), parent.mode() & 0o7777),
            (ino, mode),
            "{name}"
        );
        assert_eq!((parent.nlink(), child.nlink()), (1, 1), "{name}");
        assert_ne!(child.ino(), ino);
        assert_eq!(child.mode() & 0o7777, 0o644);
        assert_eq!(fs::read(kid.join(name)).unwrap(), b"original");
        // Inspect the parent's bytes only after checking both modes and inode identities.
        chmod(&path, 0o600);
        let expected = if name == "changed" {
            b"modified"
        } else {
            b"original"
        };
        assert_eq!(fs::read(&path).unwrap(), expected);
        chmod(&path, mode);
    }
    ws.assert_consistent("kid");
}

#[test]
fn recovery_of_a_child_does_not_change_the_mode_of_the_parent() {
    let ws = Ws::new(|l| put(&l.join("run.sh"), "echo hi"));
    fork(&ws, "@head", "kid").unwrap();
    // Drift in the mode of the shared inode; recovery of the child must fix only the child.
    let parent = ws.lower.join("run.sh");
    chmod(&parent, 0o755);
    crate::wal_meta::touch_needs_sync(&ws.state, &BranchId::new("kid")).unwrap();
    ws.recover("kid", FsckMode::OfflineRepair);
    let mode = |p: &Path| fs::metadata(p).unwrap().mode() & 0o7777;
    assert_eq!(mode(&ws.dir("kid").join("run.sh")), 0o644);
    assert_eq!(mode(&parent), 0o755);
}

#[test]
fn large_file_is_only_needed_when_its_content_must_change() {
    let ws = Ws::new(|l| {
        put(&l.join("big"), large("1"));
        put(&l.join("other_big"), large("o"));
        put(&l.join("a"), "old");
    });
    ws.checkpoint("main", "cp");

    // Unchanged content, changed mode.
    put(&ws.lower.join("a"), "new");
    chmod(&ws.lower.join("big"), 0o600);
    ws.commit_disk("main");
    ws.restore("main", "cp", &[]).unwrap();
    assert_eq!(fs::read(ws.lower.join("a")).unwrap(), b"old");
    assert_eq!(
        fs::metadata(ws.lower.join("big")).unwrap().mode() & 0o777,
        0o644
    );
    ws.assert_consistent("main");

    // Changed content was never stored: refuse, name the file, change nothing.
    put(&ws.lower.join("a"), "new");
    put(&ws.lower.join("big"), large("2"));
    fs::remove_file(ws.lower.join("other_big")).unwrap();
    ws.commit_disk("main");
    let disk0 = disk(&ws.lower);
    let err = ws.restore("main", "cp", &[]).unwrap_err();
    assert_keeps_engine_writable(&err);
    let msg = err.to_string();
    assert!(
        msg.contains("'big'") && msg.contains("'other_big'"),
        "{msg}"
    );
    assert!(!msg.contains("'a'"), "{msg}");
    assert_eq!(disk(&ws.lower), disk0);

    // The other paths can still be restored on their own.
    ws.restore("main", "cp", &["a"]).unwrap();
    assert_eq!(fs::read(ws.lower.join("a")).unwrap(), b"old");
    ws.assert_consistent("main");
}

#[test]
fn damaged_cas_object_is_reported_only_when_it_is_needed() {
    let ws = Ws::new(|l| {
        put(&l.join("a"), "a1");
        put(&l.join("b"), "b1");
    });
    ws.checkpoint("main", "cp");
    let obj = ws.cas().object_path(&crate::model::ContentHash::of(b"a1"));
    fs::remove_file(&obj).unwrap();
    fs::write(&obj, "xx").unwrap();
    put(&ws.lower.join("b"), "b2");
    ws.commit_disk("main");
    ws.restore("main", "cp", &[]).unwrap();
    assert_eq!(fs::read(ws.lower.join("b")).unwrap(), b"b1");

    put(&ws.lower.join("a"), "a2");
    ws.commit_disk("main");
    let disk0 = disk(&ws.lower);
    let err = ws.restore("main", "cp", &[]).unwrap_err();
    assert_keeps_engine_writable(&err);
    assert!(err.to_string().contains("damaged"), "{err}");
    assert_eq!(disk(&ws.lower), disk0);
}

#[test]
fn successful_restore_leaves_no_kept_originals_even_in_read_only_directories() {
    let ws = before_and_after_all_mutations(true);
    ws.restore("main", "cp", &[]).unwrap();
    let left: Vec<_> = disk(&ws.lower)
        .into_keys()
        .filter(|p| is_internal_promote_name(p.rsplit('/').next().unwrap()))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

#[test]
fn error_at_any_mutation_of_a_fork_leaves_no_trace() {
    let ws = before_and_after_all_mutations(false);
    // `fork_branch` always applies the real limit, below which this file is expected in CAS.
    let cas = CasStore::open(&ws.state, CasConfig::default()).unwrap();
    cas.put_bytes(&large("s")).unwrap();
    let (disk0, tree0) = (disk(&ws.lower), ws.tree("main"));
    let mut step = 0;
    loop {
        step += 1;
        // The checkpoint differs from the work directory, so files are linked as well as copied.
        fault::arm(Some((step, Fault::Error)), None);
        let result = fork(&ws, "cp", "kid");
        let (fired, _) = fault::disarm();
        assert_eq!(disk(&ws.lower), disk0, "step {step}");
        assert_eq!(ws.tree("main"), tree0, "step {step}");
        if !fired {
            result.unwrap();
            break;
        }
        result.unwrap_err();
        assert!(ws.tree("kid").is_empty(), "step {step}");
        let left = fs::read_dir(ws.state.join("forks")).unwrap().count();
        assert_eq!(left, 0, "step {step}");
    }
    assert!(step > 10, "only {step} steps");
    ws.assert_consistent("kid");
    ws.assert_consistent("main");
}
