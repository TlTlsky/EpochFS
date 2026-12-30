//! Runs the merge on directories from outside the repository and prints what it finds.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use epochfs_core::model::{ContentHash, FileKind, RelPath, TreeItemSnapshot};

use epochfs_core::merge::alerts::name_alerts;
use epochfs_core::merge::tree::{Content, MergeOptions, Renames, Sides, Tree, merge_trees};

#[derive(Default)]
pub(super) struct Memory(pub(super) HashMap<ContentHash, Vec<u8>>);

impl Memory {
    pub(super) fn put(&mut self, data: &[u8]) -> ContentHash {
        let hash = ContentHash::of(data);
        self.0.insert(hash, data.to_vec());
        hash
    }
}

impl Content for Memory {
    fn read(&self, hash: &ContentHash) -> Result<Vec<u8>, String> {
        self.0.get(hash).cloned().ok_or_else(|| "missing".into())
    }

    fn check(&self, hash: &ContentHash) -> Result<(), String> {
        self.read(hash).map(drop)
    }
}

fn load(root: &Path, dir: &Path, store: &mut Memory, tree: &mut Tree) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let rel = path.strip_prefix(root).unwrap().to_str().unwrap();
        let mut item = TreeItemSnapshot {
            kind: FileKind::Dir,
            mode: 0o755,
            size: 0,
            content_hash: None,
        };
        if path.is_dir() {
            load(root, &path, store, tree);
        } else {
            let data = fs::read(&path).unwrap();
            item.kind = FileKind::File;
            item.size = data.len() as u64;
            item.content_hash = Some(store.put(&data));
        }
        tree.insert(RelPath::new(rel).unwrap(), item);
    }
}

/// `$EPOCHFS_MERGE_REPLAY/cases.tsv` has one merge per line: any label, then the directories of the
/// base, the source and the target. The results go to `out.tsv` next to it: the line, the
/// conflicting paths, and the alerts.
#[test]
#[ignore = "set EPOCHFS_MERGE_REPLAY to a directory with cases.tsv"]
fn replay() {
    let root = std::env::var("EPOCHFS_MERGE_REPLAY").unwrap();
    let root = Path::new(&root);
    let cases = fs::read_to_string(root.join("cases.tsv")).unwrap();
    let mut store = Memory::default();
    let mut trees: BTreeMap<&str, Tree> = BTreeMap::new();
    for name in cases.lines().flat_map(|l| l.split('\t').skip(1).take(3)) {
        trees.entry(name).or_insert_with(|| {
            let mut tree = Tree::new();
            load(&root.join(name), &root.join(name), &mut store, &mut tree);
            tree
        });
    }
    let options = MergeOptions {
        union_paths: BTreeSet::from([RelPath::new("CHANGES.rst").unwrap()]),
        ..MergeOptions::default()
    };
    let none = Renames::new();
    let mut out = String::new();
    for case in cases.lines() {
        let [base, source, target] =
            <[&str; 3]>::try_from(&case.split('\t').collect::<Vec<_>>()[1..4])
                .unwrap()
                .map(|name| &trees[name]);
        let sides = Sides {
            base,
            source,
            target,
            source_renames: &none,
            target_renames: &none,
        };
        let merge = merge_trees(sides, &store, &options);
        let report = name_alerts(sides, &store);
        let conflicts: Vec<&str> = merge.conflicts.iter().map(|c| c.path.as_str()).collect();
        let alerts = serde_json::to_string(&report.alerts).unwrap();
        writeln!(out, "{case}\t{}\t{alerts}", conflicts.join(",")).unwrap();
    }
    fs::write(root.join("out.tsv"), out).unwrap();
}
