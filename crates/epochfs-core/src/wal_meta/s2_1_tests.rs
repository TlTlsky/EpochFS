//! S2-1: the single tree-root encoder and the single unwind against the implementations they replaced.
//!
//! The golden digests were produced by the old implementations on the same fixed-seed inputs.

use std::collections::BTreeMap;

use rusqlite::params;

use crate::model::{
    ActorId, BranchId, ContentHash, EventMeta, EvidenceSource, FileKind, FileState, InodeId,
    OpKind, RelPath, RestoreEventMeta, SessionId, ToolContext, TreeDeltaEntry, TreeItemSnapshot,
    TrustLevel, WorkspaceEvent,
};
use crate::version::TreeEntry;

use super::recovery::s2_1_oracle;
use super::sqlite::{
    MetaDb, s2_1_oracle_root_conn, s2_1_oracle_unwind_event, unified_tree_root_conn,
};
use super::tree_root::tree_root_of_entries;
use super::unwind::{UnwindEvent, op_changes_tree, unwind_event};

type Tree = BTreeMap<RelPath, TreeEntry>;

const TREE_ROOT_GOLDEN: &str = "68043952659346c8adbcd4465b064e0adbaaf3fcd78c2596288009812c6f51dc";
const UNWIND_GOLDEN: &str = "043585eb41bd0c341187dd24bf4aad684c4cf14520ea2ce2bb86452ad26c625f";

const OPS: [OpKind; 17] = [
    OpKind::Create,
    OpKind::Write,
    OpKind::Truncate,
    OpKind::Unlink,
    OpKind::Rename,
    OpKind::Mkdir,
    OpKind::Rmdir,
    OpKind::Symlink,
    OpKind::Chmod,
    OpKind::Read,
    OpKind::Checkpoint,
    OpKind::Restore,
    OpKind::Fork,
    OpKind::GitTransition,
    OpKind::BypassWrite,
    OpKind::RecoverySync,
    OpKind::Purge,
];

/// SplitMix64, so that inputs never change with a dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % n as u64).unwrap()
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }

    fn hash(&mut self) -> ContentHash {
        ContentHash::of(&self.next().to_le_bytes())
    }

    fn kind(&mut self) -> FileKind {
        self.pick(&[FileKind::File, FileKind::Dir, FileKind::Symlink])
    }

    fn mode(&mut self) -> u32 {
        self.pick(&[
            0,
            0o7,
            0o600,
            0o644,
            0o755,
            0o777,
            0o4755,
            0o100_644,
            u32::MAX,
        ])
    }

    /// Few distinct names, so that events hit existing entries, plus names that sort around `/`.
    fn path(&mut self) -> RelPath {
        const NAMES: [&str; 8] = ["a", "b", "a-b", "a.b", "a0", "目录", "c d", "z"];
        let mut raw = self.pick(&NAMES).to_owned();
        while self.chance(45) {
            raw = format!("{raw}/{}", self.pick(&NAMES));
        }
        RelPath::new(&raw).unwrap()
    }

    fn path_or_root(&mut self) -> RelPath {
        if self.chance(4) {
            RelPath::root()
        } else {
            self.path()
        }
    }

    fn state(&mut self) -> FileState {
        FileState {
            exists: self.chance(75),
            kind: self.chance(80).then(|| self.kind()),
            size: self.next() % 5000,
            mode: self.mode(),
            content_hash: self.chance(80).then(|| self.hash()),
        }
    }

    fn snapshot(&mut self) -> TreeItemSnapshot {
        TreeItemSnapshot {
            kind: self.kind(),
            mode: self.mode(),
            size: self.next() % 5000,
            content_hash: self.chance(80).then(|| self.hash()),
        }
    }

    fn tree(&mut self, max: usize) -> Tree {
        let mut out = Tree::new();
        for _ in 0..self.below(max + 1) {
            let rel_path = self.path();
            let snap = self.snapshot();
            let updated_seq = self.next() % 1000;
            out.insert(rel_path.clone(), entry(&rel_path, &snap, updated_seq));
        }
        out
    }

    /// Any field combination, including ones no recorder would write.
    fn arbitrary_event(&mut self) -> WorkspaceEvent {
        let mut op = self.pick(&OPS);
        if self.chance(35) {
            op = OpKind::Rename;
        }
        let rel_path = self.path_or_root();
        let dst_path = if self.chance(8) {
            None
        } else if self.chance(8) {
            Some(rel_path.clone())
        } else {
            Some(self.path_or_root())
        };
        let mut ev = event(op, rel_path, self.state(), self.state());
        ev.seq = self.next() % 1000;
        ev.dst_path = dst_path;
        ev.meta.audit_reason = self
            .pick(&[None, None, Some("rename_exchange"), Some("other")])
            .map(str::to_owned);
        if self.chance(70) {
            let deltas = (0..self.below(5))
                .map(|_| TreeDeltaEntry {
                    rel_path: self.path_or_root(),
                    before: self.chance(60).then(|| self.snapshot()),
                    after: self.chance(60).then(|| self.snapshot()),
                })
                .collect();
            ev.meta.restore = Some(restore_meta(deltas));
        }
        ev
    }
}

fn main_branch() -> BranchId {
    BranchId::new("main")
}

fn entry(rel_path: &RelPath, snap: &TreeItemSnapshot, updated_seq: u64) -> TreeEntry {
    TreeEntry {
        branch_id: main_branch(),
        rel_path: rel_path.clone(),
        kind: snap.kind,
        mode: snap.mode,
        size: snap.size,
        content_hash: snap.content_hash,
        updated_seq,
    }
}

fn restore_meta(deltas: Vec<TreeDeltaEntry>) -> RestoreEventMeta {
    RestoreEventMeta {
        target_rev: "0".into(),
        target_seq: 0,
        paths: Vec::new(),
        restored_files: 0,
        deleted_files: 0,
        deltas,
    }
}

fn event(op: OpKind, rel_path: RelPath, before: FileState, after: FileState) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 0,
        actor_id: ActorId::new("agent:test"),
        session_id: SessionId::new("s"),
        tool: ToolContext {
            tool_name: "t".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "t".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: main_branch(),
        rel_path,
        dst_path: None,
        inode_id: InodeId(1),
        before_state: before,
        after_state: after,
        meta: EventMeta::default(),
    }
}

/// The same event as the checkpoint scan passes it: columns that `op` does not need stay undecoded.
fn sparse(ev: &WorkspaceEvent) -> UnwindEvent<'_> {
    let needs_after = matches!(
        ev.op,
        OpKind::Create | OpKind::Write | OpKind::Truncate | OpKind::Rename
    );
    UnwindEvent {
        dst_path: ev.dst_path.as_ref().filter(|_| ev.op == OpKind::Rename),
        before_state: (ev.op != OpKind::Restore).then_some(&ev.before_state),
        after_state: needs_after.then_some(&ev.after_state),
        meta: matches!(ev.op, OpKind::Rename | OpKind::Restore).then_some(&ev.meta),
        ..UnwindEvent::from(ev)
    }
}

/// Unwinds `ev` with every implementation and requires the same result, error and resulting map.
fn unwind_all(tree: &mut Tree, branch: &BranchId, ev: &WorkspaceEvent) -> Result<(), String> {
    let run = |f: &dyn Fn(&mut Tree) -> crate::model::Result<()>| {
        let mut map = tree.clone();
        let result = f(&mut map).map_err(|e| format!("{e:?}"));
        (map, result)
    };
    let new = run(&|m| unwind_event(m, branch, &UnwindEvent::from(ev)));
    let new_sparse = run(&|m| unwind_event(m, branch, &sparse(ev)));
    let old_event = run(&|m| s2_1_oracle_unwind_event(m, branch, ev));
    let old_fields = run(&|m| s2_1_oracle::unwind_fields(m, branch, &sparse(ev)));
    assert_eq!(new, old_event, "{ev:?}");
    assert_eq!(new, old_fields, "{ev:?}");
    assert_eq!(new, new_sparse, "{ev:?}");
    if !op_changes_tree(ev.op) {
        assert_eq!(&new.0, tree, "{ev:?}");
    }
    *tree = new.0;
    new.1
}

fn map_root(tree: &Tree) -> ContentHash {
    let root = tree_root_of_entries(tree.values());
    assert_eq!(root, s2_1_oracle::root_from_map(tree));
    root
}

/// Root of the stored rows; errors must agree in kind (message wording differed between the old two).
fn db_root(db: &MetaDb, branch: &BranchId) -> Option<ContentHash> {
    let new = unified_tree_root_conn(db.conn(), branch);
    let old_conn = s2_1_oracle_root_conn(db.conn(), branch);
    let old_fast = s2_1_oracle::root_fast(db, branch);
    match new {
        Ok(root) => {
            assert_eq!(root, old_conn.unwrap());
            assert_eq!(root, old_fast.unwrap());
            Some(root)
        }
        Err(err) => {
            for e in [err, old_conn.unwrap_err(), old_fast.unwrap_err()] {
                assert!(matches!(e, crate::model::EpochError::Storage(_)), "{e:?}");
            }
            None
        }
    }
}

fn load_tree(db: &MetaDb, branch: &BranchId) -> Tree {
    db.list_tree_entries(branch)
        .unwrap()
        .into_iter()
        .map(|e| (e.rel_path.clone(), e))
        .collect()
}

#[test]
fn tree_root_matches_old_implementations_on_random_trees() {
    let mut rng = Rng(1);
    let mut golden = blake3::Hasher::new();
    let mut db = MetaDb::open_in_memory().unwrap();
    for i in 0..600 {
        let tree = rng.tree(if i % 10 == 0 { 200 } else { 12 });
        let entries: Vec<TreeEntry> = tree.values().cloned().collect();
        db.replace_baseline_entries(&main_branch(), &entries)
            .unwrap();
        let root = map_root(&tree);
        assert_eq!(db_root(&db, &main_branch()), Some(root));
        golden.update(root.as_bytes());
    }
    assert_eq!(golden.finalize().to_hex().as_str(), TREE_ROOT_GOLDEN);
}

/// Rows a damaged or foreign `meta.db` may hold are hashed as stored, not normalized.
#[test]
fn tree_root_matches_old_implementations_on_raw_rows() {
    let hex = ContentHash::of(b"x").to_hex();
    let upper = hex.to_uppercase();
    let max = i64::from(u32::MAX);
    let text = |s: &str| rusqlite::types::Value::Text(s.to_owned());
    let null = rusqlite::types::Value::Null;
    let blob = rusqlite::types::Value::Blob(vec![0xff, 0xfe]);
    let int = rusqlite::types::Value::Integer;
    let cases = [
        (text("a"), text("File"), int(0o644), text(&upper), true),
        (text("a"), text("Bogus"), int(0), text("nothex"), true),
        (text("a//../b"), text(""), int(max), text(""), true),
        (text(""), text("Dir"), int(0o755), null.clone(), true),
        (text("a"), text("File"), int(max + 1), null.clone(), false),
        (text("a"), text("File"), int(-1), null.clone(), false),
        (text("a"), text("File"), text("x"), null.clone(), false),
        (blob.clone(), text("File"), int(1), null.clone(), false),
        (text("a"), blob.clone(), int(1), null.clone(), false),
        (text("a"), text("File"), int(1), blob, false),
    ];
    for (rel_path, kind, mode, blake3, ok) in cases {
        let db = MetaDb::open_in_memory().unwrap();
        db.conn()
            .execute(
                "INSERT INTO tree_entries VALUES ('main', ?1, ?2, ?3, 0, ?4, 0), ('main', 'zz', 'File', 420, 0, NULL, 0)",
                params![rel_path, kind, mode, blake3],
            )
            .unwrap();
        assert_eq!(
            db_root(&db, &main_branch()).is_some(),
            ok,
            "{rel_path:?} {kind:?} {mode:?}"
        );
    }
}

#[test]
fn unwind_matches_old_implementations_on_arbitrary_events() {
    let mut rng = Rng(2);
    let mut golden = blake3::Hasher::new();
    let mut errors = 0;
    for _ in 0..20_000 {
        let mut tree = rng.tree(14);
        for _ in 0..=rng.below(4) {
            let ev = rng.arbitrary_event();
            let result = unwind_all(&mut tree, &main_branch(), &ev);
            errors += usize::from(result.is_err());
            golden.update(format!("{result:?}").as_bytes());
        }
        golden.update(map_root(&tree).as_bytes());
        for e in tree.values() {
            golden.update(&e.size.to_le_bytes());
            golden.update(&e.updated_seq.to_le_bytes());
        }
    }
    assert!(errors > 100, "error paths not reached: {errors}");
    assert_eq!(golden.finalize().to_hex().as_str(), UNWIND_GOLDEN);
}

/// Unwinds every event of every branch from the materialized head, checking all implementations at
/// each step, and every checkpoint root reached on the way.
fn check_db(db: &MetaDb) -> (usize, usize) {
    let mut events_checked = 0;
    let mut checkpoints_checked = 0;
    let events = db.events_after(0, usize::MAX).unwrap();
    let checkpoints = db.list_checkpoints(None).unwrap();
    let mut branches: Vec<String> = db
        .conn()
        .prepare("SELECT branch_id FROM tree_entries UNION SELECT branch_id FROM events")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    branches.sort();
    for branch in branches {
        let branch = BranchId::new(branch);
        let mut tree = load_tree(db, &branch);
        assert_eq!(db_root(db, &branch), Some(map_root(&tree)));
        let on_branch = events.iter().rev().filter(|e| e.branch_id == branch);
        for ev in on_branch {
            for cp in checkpoints
                .iter()
                .filter(|c| c.branch_id == branch && c.seq == ev.seq)
            {
                assert_eq!(map_root(&tree), cp.tree_root, "checkpoint {}", cp.name);
                checkpoints_checked += 1;
            }
            unwind_all(&mut tree, &branch, ev).unwrap();
            map_root(&tree);
            events_checked += 1;
        }
    }
    (events_checked, checkpoints_checked)
}

fn state_of(tree: &Tree, path: &RelPath) -> FileState {
    tree.get(path)
        .map_or_else(FileState::default, |e| FileState {
            exists: true,
            kind: Some(e.kind),
            size: e.size,
            mode: e.mode,
            content_hash: e.content_hash,
        })
}

fn snapshot_of(e: &TreeEntry) -> TreeItemSnapshot {
    TreeItemSnapshot {
        kind: e.kind,
        mode: e.mode,
        size: e.size,
        content_hash: e.content_hash,
    }
}

/// One event a correct recorder could write for the current tree, or `None` if the draw does not apply.
fn valid_event(rng: &mut Rng, tree: &Tree, history: &[Tree]) -> Option<WorkspaceEvent> {
    let path = if tree.is_empty() || rng.chance(40) {
        rng.path()
    } else {
        tree.keys().nth(rng.below(tree.len())).unwrap().clone()
    };
    let before = state_of(tree, &path);
    let new_state = |rng: &mut Rng, kind: FileKind| FileState {
        exists: true,
        kind: Some(kind),
        size: rng.next() % 5000,
        mode: rng.pick(&[0o600, 0o644, 0o755]),
        content_hash: (kind != FileKind::Dir).then(|| rng.hash()),
    };
    let has_children = |p: &RelPath| {
        let slash = format!("{p}/");
        tree.keys().any(|k| k.as_str().starts_with(&slash))
    };
    let parent_is_dir = |p: &RelPath| {
        p.as_str().rsplit_once('/').is_none_or(|(parent, _)| {
            state_of(tree, &RelPath::new(parent).unwrap()).kind == Some(FileKind::Dir)
        })
    };
    if !parent_is_dir(&path) {
        return None;
    }
    let is_dir = before.kind == Some(FileKind::Dir);
    let (op, after) = match rng.below(12) {
        0..=2 if !before.exists => (OpKind::Create, new_state(rng, FileKind::File)),
        3 if !before.exists => (OpKind::Mkdir, new_state(rng, FileKind::Dir)),
        4 if !before.exists => (OpKind::Symlink, new_state(rng, FileKind::Symlink)),
        0..=2 if before.kind == Some(FileKind::File) => (
            rng.pick(&[OpKind::Write, OpKind::Truncate]),
            new_state(rng, FileKind::File),
        ),
        5 if before.exists => {
            let mut after = before.clone();
            after.mode ^= 0o111;
            (OpKind::Chmod, after)
        }
        6 if before.exists && !is_dir => (OpKind::Unlink, FileState::default()),
        7 if is_dir && !has_children(&path) => (OpKind::Rmdir, FileState::default()),
        8 | 9 if before.exists => {
            let dst = if rng.chance(50) {
                rng.path()
            } else {
                tree.keys().nth(rng.below(tree.len())).unwrap().clone()
            };
            let nested = |a: &RelPath, b: &RelPath| a.as_str().starts_with(&format!("{b}/"));
            if !parent_is_dir(&dst) || dst == path || nested(&dst, &path) || nested(&path, &dst) {
                return None;
            }
            let replaced = state_of(tree, &dst);
            let exchange = replaced.exists && rng.chance(50);
            if !exchange && replaced.exists {
                let dst_is_dir = replaced.kind == Some(FileKind::Dir);
                if dst_is_dir != is_dir || has_children(&dst) {
                    return None;
                }
            }
            let mut ev = event(OpKind::Rename, path, replaced, before);
            ev.dst_path = Some(dst);
            ev.meta.audit_reason = exchange.then(|| "rename_exchange".to_owned());
            return Some(ev);
        }
        10 => {
            let target = &history[rng.below(history.len())];
            let deltas = tree
                .keys()
                .chain(target.keys().filter(|k| !tree.contains_key(*k)))
                .filter(|k| state_of(tree, k) != state_of(target, k))
                .map(|k| TreeDeltaEntry {
                    rel_path: k.clone(),
                    before: tree.get(k).map(snapshot_of),
                    after: target.get(k).map(snapshot_of),
                })
                .collect();
            let none = FileState::default();
            let mut ev = event(OpKind::Restore, RelPath::root(), none.clone(), none);
            ev.meta.restore = Some(restore_meta(deltas));
            return Some(ev);
        }
        11 => (OpKind::Read, before.clone()),
        _ => return None,
    };
    Some(event(op, path, before, after))
}

/// Forward application and unwinding must agree at every sequence of a valid history.
#[test]
fn reconstructed_roots_match_recorded_roots_on_random_histories() {
    for seed in 0..40 {
        let mut rng = Rng(1000 + seed);
        let mut db = MetaDb::open_in_memory().unwrap();
        let mut history = vec![Tree::new()];
        while history.len() <= 80 {
            let tree = history.last().unwrap();
            let Some(mut ev) = valid_event(&mut rng, tree, &history) else {
                continue;
            };
            ev.seq = history.len() as u64;
            ev.tx_id = ev.seq;
            db.insert_tx(ev.tx_id, &[ev]).unwrap();
            history.push(load_tree(&db, &main_branch()));
        }
        assert_eq!(check_db(&db).0, 80);
        for (seq, tree) in history.iter().enumerate() {
            let rebuilt = db
                .reconstruct_tree_at_seq(&main_branch(), seq as u64)
                .unwrap();
            assert_eq!(
                tree_root_of_entries(&rebuilt),
                map_root(tree),
                "seed {seed} seq {seq}"
            );
        }
    }
}

/// `EPOCHFS_SAMPLE_DBS`: colon-separated `meta.db` paths of existing workspaces (opened read-only).
#[test]
fn sample_workspaces_match() {
    let Ok(list) = std::env::var("EPOCHFS_SAMPLE_DBS") else {
        println!("EPOCHFS_SAMPLE_DBS not set: no sample workspaces checked");
        return;
    };
    for path in list.split(':').filter(|p| !p.is_empty()) {
        let db = MetaDb::open_read_only_offline(path).unwrap();
        let (events, checkpoints) = check_db(&db);
        println!("{path}: {events} events, {checkpoints} checkpoints");
    }
}
