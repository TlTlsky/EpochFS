//! Random branch histories checked against an independent rule for what a merge must contain, and
//! random trees checked against `git merge-tree`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

use epochfs_core::model::{BranchId, FileKind, RelPath, Seq, TreeItemSnapshot};

use crate::replay_tests::Memory;
use crate::text_tests::Rng;
use crate::tree_tests::p;
use epochfs_core::merge::lineage::{Leg, Lineage, MergeParent, Turn, Version};
use epochfs_core::merge::renames::{PathStep, track_renames};
use epochfs_core::merge::tree::{
    ConflictKind, Entry, MergeOptions, Renames, Sides, Tree, TreeMerge, merge_trees,
};

const DIR: TreeItemSnapshot = TreeItemSnapshot {
    kind: FileKind::Dir,
    mode: 0o755,
    size: 0,
    content_hash: None,
};

/// What an event did to the tree, as the journal would tell.
struct Event {
    seq: Seq,
    steps: Vec<PathStep>,
    /// For merges: the moves seen from the source.
    from_source: Vec<PathStep>,
}

#[derive(Default)]
struct World {
    seq: Seq,
    lineage: Lineage,
    store: Memory,
    /// Every version of every branch.
    trees: BTreeMap<Version, Tree>,
    events: BTreeMap<BranchId, Vec<Event>>,
    next_line: u64,
    /// Never use a path twice. If a path of the base is used again for another file, a move to it
    /// is not followed, and the rule in `check_contents` does not apply.
    fresh_names: bool,
}

impl World {
    fn head(&self, branch: &BranchId) -> Version {
        let last = self.events.get(branch).and_then(|e| e.last());
        Version {
            branch: branch.clone(),
            seq: last.map_or(0, |e| e.seq),
        }
    }

    fn commit(
        &mut self,
        branch: &BranchId,
        tree: Tree,
        steps: Vec<PathStep>,
        from_source: Vec<PathStep>,
        turn: Option<Turn>,
    ) -> Version {
        self.seq += 1;
        let version = Version {
            branch: branch.clone(),
            seq: self.seq,
        };
        if let Some(turn) = turn {
            self.lineage.add(version.clone(), turn).unwrap();
        }
        self.trees.insert(version.clone(), tree);
        self.events.entry(branch.clone()).or_default().push(Event {
            seq: self.seq,
            steps,
            from_source,
        });
        version
    }

    fn file(&mut self, lines: &[String]) -> TreeItemSnapshot {
        let data = lines.concat();
        TreeItemSnapshot {
            kind: FileKind::File,
            mode: 0o644,
            size: data.len() as u64,
            content_hash: Some(self.store.put(data.as_bytes())),
        }
    }

    fn lines(&self, item: &TreeItemSnapshot) -> Vec<String> {
        item.content_hash.map_or_else(Vec::new, |hash| {
            let text = String::from_utf8(self.store.0[&hash].clone()).unwrap();
            text.split_inclusive('\n').map(str::to_owned).collect()
        })
    }

    /// Lines are unique, so the set of all of them says which edits a tree contains.
    fn all_lines(&self, tree: &Tree) -> BTreeSet<String> {
        tree.values().flat_map(|item| self.lines(item)).collect()
    }

    fn new_lines(&mut self, n: usize) -> Vec<String> {
        (0..n)
            .map(|_| {
                self.next_line += 1;
                format!("{}\n", self.next_line)
            })
            .collect()
    }

    /// One random edit of `branch`.
    fn edit(&mut self, rng: &mut Rng, branch: &BranchId) {
        let mut tree = self.trees[&self.head(branch)].clone();
        let files: Vec<RelPath> = tree
            .iter()
            .filter(|(_, item)| item.kind == FileKind::File)
            .map(|(path, _)| path.clone())
            .collect();
        let dirs: Vec<RelPath> = tree
            .iter()
            .filter(|(_, item)| item.kind == FileKind::Dir)
            .map(|(path, _)| path.clone())
            .collect();
        let fresh = self.fresh_names;
        let unique = 100 + usize::try_from(self.seq).unwrap();
        let place = |rng: &mut Rng, stem: &str| {
            let name = format!("{stem}{}", if fresh { unique } else { rng.below(12) });
            match dirs.get(rng.below(dirs.len() + 2)) {
                Some(dir) => p(&format!("{dir}/{name}")),
                None => p(&name),
            }
        };
        let mut steps = Vec::new();
        let action = rng.below(20);
        if files.is_empty() || action < 3 {
            let path = place(rng, "f");
            if tree.contains_key(&path) {
                return;
            }
            let lines = self.new_lines(8);
            let item = self.file(&lines);
            tree.insert(path, item);
        } else if action < 12 {
            let path = &files[rng.below(files.len())];
            let mut lines = self.lines(&tree[path]);
            let at = rng.below(lines.len() + 1);
            let removed = rng.below(3).min(lines.len() - at);
            let new = self.new_lines(1 + rng.below(2));
            lines.splice(at..at + removed, new);
            let item = self.file(&lines);
            let mode = tree[path].mode;
            tree.insert(path.clone(), TreeItemSnapshot { mode, ..item });
        } else if action == 12 {
            let path = &files[rng.below(files.len())];
            tree.get_mut(path).unwrap().mode ^= 0o111;
        } else if action == 13 {
            let path = files[rng.below(files.len())].clone();
            tree.remove(&path);
            steps.push(PathStep::Remove { path });
        } else if action == 14 {
            let name = if fresh { unique } else { rng.below(4) };
            tree.entry(p(&format!("d{name}"))).or_insert(DIR);
        } else {
            let from = if action < 18 || dirs.is_empty() {
                files[rng.below(files.len())].clone()
            } else {
                dirs[rng.below(dirs.len())].clone()
            };
            let to = if tree[&from].kind == FileKind::Dir {
                p(&format!("d{}", if fresh { unique } else { rng.below(8) }))
            } else {
                place(rng, "f")
            };
            if tree.contains_key(&to) {
                return;
            }
            let prefix = format!("{from}/");
            let moved: Vec<RelPath> = tree
                .keys()
                .filter(|path| **path == from || path.as_str().starts_with(&prefix))
                .cloned()
                .collect();
            for path in moved {
                let item = tree.remove(&path).unwrap();
                let new = format!("{to}{}", &path.as_str()[from.as_str().len()..]);
                tree.insert(p(&new), item);
            }
            steps.push(PathStep::Rename { from, to });
        }
        self.commit(branch, tree, steps, Vec::new(), None);
    }

    fn renames(&self, base: &Version, end: &Version) -> Renames {
        let mut steps: Vec<&PathStep> = Vec::new();
        for leg in self.lineage.route(base, end).unwrap() {
            match leg {
                Leg::Events {
                    branch,
                    after,
                    through,
                } => {
                    let events = self.events.get(&branch).into_iter().flatten();
                    steps.extend(
                        events
                            .filter(|e| after < e.seq && e.seq <= through)
                            .flat_map(|e| &e.steps),
                    );
                }
                Leg::Merge { at, from } => {
                    let event = self.events[&at.branch]
                        .iter()
                        .find(|e| e.seq == at.seq)
                        .unwrap();
                    steps.extend(match from {
                        MergeParent::Target => &event.steps,
                        MergeParent::Source => &event.from_source,
                    });
                }
            }
        }
        track_renames(&self.trees[base], steps, &self.trees[end])
    }

    /// Merges without committing, also with the sides swapped, and checks the outcome. `None` if there is no usable base.
    fn plan(&self, source: &Version, target: &Version) -> Option<(Version, TreeMerge)> {
        let base = self.lineage.merge_base(source, target).unwrap().ok()?.base;
        let (source_renames, target_renames) =
            (self.renames(&base, source), self.renames(&base, target));
        let sides = Sides {
            base: &self.trees[&base],
            source: &self.trees[source],
            target: &self.trees[target],
            source_renames: &source_renames,
            target_renames: &target_renames,
        };
        let options = MergeOptions::default();
        let merge = merge_trees(sides, &self.store, &options);

        let swapped = Sides {
            source: sides.target,
            target: sides.source,
            source_renames: sides.target_renames,
            target_renames: sides.source_renames,
            ..sides
        };
        let mirrored = merge_trees(swapped, &self.store, &options);
        assert_eq!(merge.conflicts.is_empty(), mirrored.conflicts.is_empty());
        if merge.conflicts.is_empty() {
            assert_eq!(merge.result, mirrored.result);
            if self.fresh_names {
                self.check_contents(sides, &merge);
            }
        }
        Some((base, merge))
    }

    /// The rule for a clean merge, stated without paths: an edit of either side is there, and a
    /// line is gone exactly if one side removed it.
    fn check_contents(&self, sides: Sides<'_>, merge: &TreeMerge) {
        let [b, s, t] = [sides.base, sides.source, sides.target].map(|t| self.all_lines(t));
        let mut expected: BTreeSet<String> = b
            .iter()
            .filter(|l| s.contains(*l) && t.contains(*l))
            .cloned()
            .collect();
        expected.extend(s.difference(&b).cloned());
        expected.extend(t.difference(&b).cloned());
        let mut found = BTreeSet::new();
        for (path, item) in &merge.result {
            for (at, _) in path.as_str().match_indices('/') {
                let parent = &merge.result[&p(&path.as_str()[..at])];
                assert_eq!(parent.kind, FileKind::Dir, "parent of {path}");
            }
            let Some(hash) = item.content_hash else {
                continue;
            };
            let data = merge
                .new_contents
                .get(&hash)
                .unwrap_or_else(|| &self.store.0[&hash]);
            for line in String::from_utf8(data.clone())
                .unwrap()
                .split_inclusive('\n')
            {
                found.insert(line.to_owned());
            }
        }
        assert_eq!(found, expected);
    }

    fn commit_merge(&mut self, source: &Version, target: &BranchId, merge: TreeMerge) -> Version {
        for data in merge.new_contents.values() {
            self.store.put(data);
        }
        let moves = |pick: fn(&epochfs_core::model::MergeMove) -> &Option<RelPath>| {
            let moved = merge
                .moves
                .iter()
                .filter_map(|m| Some((pick(m).clone()?, m.result_path.clone())))
                .filter(|(from, to)| from != to)
                .collect();
            vec![PathStep::Moves(moved)]
        };
        let steps = moves(|m| &m.target_path);
        let from_source = moves(|m| &m.source_path);
        let turn = Turn::Merge {
            source: source.clone(),
        };
        self.commit(target, merge.result, steps, from_source, Some(turn))
    }
}

#[test]
fn random_histories() {
    let runs: u64 = std::env::var("EPOCHFS_MERGE_CASES").map_or(300, |v| v.parse().unwrap());
    let mut count = BTreeMap::<&str, usize>::new();
    for run in 1..=runs {
        let mut rng = Rng(run.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut world = World {
            fresh_names: run % 2 == 0,
            ..World::default()
        };
        let branches = ["main", "b1", "b2", "b3"].map(BranchId::new);
        world.trees.insert(world.head(&branches[0]), Tree::new());
        for _ in 0..10 {
            world.edit(&mut rng, &branches[0]);
        }
        let mut live = 1;
        for _ in 0..60 {
            let here = branches[rng.below(live)].clone();
            let other = branches[rng.below(live)].clone();
            match rng.below(12) {
                0 if live < branches.len() => {
                    let parent = world.head(&here);
                    let tree = world.trees[&parent].clone();
                    let turn = Turn::Fork { parent };
                    let new = branches[live].clone();
                    world.commit(&new, tree, Vec::new(), Vec::new(), Some(turn));
                    live += 1;
                }
                1 if world.events[&here].len() > 1 => {
                    let events = &world.events[&here];
                    let to = Version {
                        branch: here.clone(),
                        seq: events[rng.below(events.len())].seq,
                    };
                    let tree = world.trees[&to].clone();
                    world.commit(
                        &here,
                        tree,
                        Vec::new(),
                        Vec::new(),
                        Some(Turn::Restore { to }),
                    );
                }
                2 | 3 if here != other => {
                    let (source, target) = (world.head(&other), world.head(&here));
                    let Some((_, merge)) = world.plan(&source, &target) else {
                        *count.entry("no base").or_default() += 1;
                        continue;
                    };
                    if !merge.conflicts.is_empty() {
                        *count.entry("conflict").or_default() += 1;
                        continue;
                    }
                    *count.entry("merged").or_default() += 1;
                    *count.entry("moves").or_default() += usize::from(!merge.moves.is_empty());
                    *count.entry("text").or_default() += usize::from(!merge.text_merged.is_empty());
                    let result = merge.result.clone();
                    let merged = world.commit_merge(&source, &here, merge);

                    // Merging again has nothing to do; the other way round copies the result.
                    let again = world.lineage.merge_base(&source, &merged).unwrap().unwrap();
                    assert!(again.up_to_date);
                    let (_, back) = world.plan(&merged, &source).unwrap();
                    assert_eq!(back.conflicts, []);
                    assert_eq!(back.result, result);

                    if rng.below(3) == 0 {
                        // Undo it, and merge once more: the same result.
                        let tree = world.trees[&target].clone();
                        let turn = Turn::Restore { to: target.clone() };
                        let undone = world.commit(&here, tree, Vec::new(), Vec::new(), Some(turn));
                        let (_, repeated) = world.plan(&source, &undone).unwrap();
                        assert_eq!(repeated.conflicts, []);
                        assert_eq!(repeated.result, result);
                        *count.entry("undone").or_default() += 1;
                    }
                }
                _ => world.edit(&mut rng, &here),
            }
        }
    }
    println!("{count:?}");
    for kind in ["merged", "conflict", "moves", "text", "undone", "no base"] {
        assert!(count.contains_key(kind), "no case of '{kind}': {count:?}");
    }
}

/// Trees without renames, merged by `git merge-tree` as well.
#[test]
fn random_trees_merge_like_git() {
    const CASES: usize = 1500;
    let mut rng = Rng(0x5DEE_CE66_D123_4567);
    let mut store = Memory::default();
    let mut import = String::new();
    let mut verdicts = Vec::new();
    let mut commit = |store: &Memory, name: String, tree: &Tree| {
        write!(
            import,
            "commit refs/heads/{name}\ncommitter x <x@localhost> 0 +0000\ndata 0\n"
        )
        .unwrap();
        for (path, item) in tree {
            let (mode, hash) = match (item.kind, item.content_hash) {
                (FileKind::Symlink, Some(hash)) => ("120000", hash),
                (_, Some(hash)) if item.mode & 0o100 != 0 => ("100755", hash),
                (_, Some(hash)) => ("100644", hash),
                _ => continue,
            };
            let data = String::from_utf8(store.0[&hash].clone()).unwrap();
            write!(
                import,
                "M {mode} inline {path}\ndata {}\n{data}\n",
                data.len()
            )
            .unwrap();
        }
        import.push('\n');
    };
    for case in 0..CASES {
        let base = random_tree(&mut rng, &mut store);
        let source = random_change(&mut rng, &mut store, &base);
        let target = random_change(&mut rng, &mut store, &base);
        let none = Renames::new();
        let sides = Sides {
            base: &base,
            source: &source,
            target: &target,
            source_renames: &none,
            target_renames: &none,
        };
        let merge = merge_trees(sides, &store, &MergeOptions::default());
        for data in merge.new_contents.values() {
            store.put(data);
        }
        commit(&store, format!("case-b{case}"), &base);
        commit(&store, format!("case-s{case}"), &source);
        commit(&store, format!("case-t{case}"), &target);
        commit(&store, format!("case-r{case}"), &merge.result);
        verdicts.push(merge.conflicts);
    }

    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q", "--bare"], "");
    git(dir.path(), &["fast-import", "--quiet", "--force"], &import);
    let mut requests = String::new();
    let mut names = String::new();
    for case in 0..CASES {
        writeln!(requests, "case-b{case} -- case-t{case} case-s{case}").unwrap();
        writeln!(names, "case-r{case}^{{tree}}").unwrap();
    }
    let trees = git(
        dir.path(),
        &["cat-file", "--batch-check=%(objectname)"],
        &names,
    );
    let args = [
        "merge-tree",
        "--stdin",
        "-X",
        "no-renames",
        "--name-only",
        "--no-messages",
    ];
    let merged = git(dir.path(), &args, &requests);
    let mut fields = merged.split('\0');
    let (mut clean, mut stricter) = (0, 0);
    for (case, (conflicts, ours)) in verdicts.iter().zip(trees.lines()).enumerate() {
        let git_clean = fields.next().unwrap().trim_start() == "1";
        let git_tree = fields.next().unwrap();
        while fields.next().is_some_and(|name| !name.is_empty()) {}
        if conflicts.is_empty() {
            assert!(git_clean, "case {case}: git reports a conflict, we do not");
            assert_eq!(ours, git_tree, "case {case}: different clean results");
            clean += 1;
        } else if git_clean {
            // Deleting a file whose mode the other side changed conflicts here, but not in git. Nor
            // does deleting a directory that the other side replaced by a file, or the reverse: git has no directories.
            for conflict in conflicts {
                let changed = conflict.source.as_ref().or(conflict.target.as_ref());
                let content = |e: Option<&Entry>| e.and_then(|e| e.item.content_hash);
                let base = conflict.base.as_ref();
                let is_dir = |e: Option<&Entry>| e.is_some_and(|e| e.item.kind == FileKind::Dir);
                assert!(
                    matches!(conflict.kind, ConflictKind::DeletedAndChanged { .. })
                        && (is_dir(base) || is_dir(changed) || content(changed) == content(base)),
                    "case {case}: only we report {conflict:?}"
                );
            }
            stricter += 1;
        }
    }
    println!("{clean} of {CASES} clean; {stricter} conflicts that git does not report");
    assert!(clean > CASES / 10);
    assert!(clean < CASES * 9 / 10);
}

fn git(dir: &Path, args: &[&str], input: &str) -> String {
    let mut child = Command::new("git")
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("git is required for this test");
    let mut stdin = child.stdin.take().unwrap();
    let output = std::thread::scope(|scope| {
        scope.spawn(move || stdin.write_all(input.as_bytes()).unwrap());
        child.wait_with_output().unwrap()
    });
    assert!(output.status.success(), "git {args:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn random_item(rng: &mut Rng, store: &mut Memory) -> TreeItemSnapshot {
    let kind = rng.below(10);
    let data: String = if kind == 0 {
        format!("target{}", rng.below(3))
    } else {
        (0..2 + rng.below(8))
            .map(|n| format!("line {n} {}\n", rng.below(3)))
            .collect()
    };
    TreeItemSnapshot {
        kind: if kind == 0 {
            FileKind::Symlink
        } else {
            FileKind::File
        },
        mode: match kind {
            0 => 0o777,
            1 => 0o755,
            _ => 0o644,
        },
        size: data.len() as u64,
        content_hash: Some(store.put(data.as_bytes())),
    }
}

const PLACES: &[&str] = &["a", "b", "c", "d/x", "d/y", "d/e/z", "e", "e/x", "f"];

fn put(tree: &mut Tree, path: &str, item: TreeItemSnapshot) {
    let below = format!("{path}/");
    tree.retain(|other, _| !other.as_str().starts_with(&below));
    for (at, _) in path.match_indices('/') {
        tree.insert(p(&path[..at]), DIR);
    }
    tree.insert(p(path), item);
}

/// Drops directories without files, which git does not record.
fn drop_empty_dirs(tree: &mut Tree) {
    let files: Vec<String> = tree
        .iter()
        .filter(|(_, item)| item.kind != FileKind::Dir)
        .map(|(path, _)| path.to_string())
        .collect();
    tree.retain(|path, item| {
        let prefix = format!("{path}/");
        item.kind != FileKind::Dir || files.iter().any(|f| f.starts_with(&prefix))
    });
}

fn random_tree(rng: &mut Rng, store: &mut Memory) -> Tree {
    let mut tree = Tree::new();
    for path in PLACES {
        if rng.below(3) > 0 {
            let item = random_item(rng, store);
            put(&mut tree, path, item);
        }
    }
    drop_empty_dirs(&mut tree);
    tree
}

fn random_change(rng: &mut Rng, store: &mut Memory, base: &Tree) -> Tree {
    let mut tree = base.clone();
    for _ in 0..1 + rng.below(5) {
        let path = PLACES[rng.below(PLACES.len())];
        let is_file = tree
            .get(&p(path))
            .is_some_and(|item| item.kind == FileKind::File);
        match rng.below(6) {
            0 => {
                let below = format!("{path}/");
                tree.retain(|o, _| o.as_str() != path && !o.as_str().starts_with(&below));
            }
            1 if is_file => tree.get_mut(&p(path)).unwrap().mode ^= 0o111,
            2 => {
                let item = random_item(rng, store);
                put(&mut tree, path, item);
            }
            _ if is_file => {
                let item = tree.get_mut(&p(path)).unwrap();
                let text = String::from_utf8(store.0[&item.content_hash.unwrap()].clone()).unwrap();
                let mut lines: Vec<String> =
                    text.split_inclusive('\n').map(str::to_owned).collect();
                let at = rng.below(lines.len());
                lines[at] = format!("edit {}\n", rng.below(4));
                let data = lines.concat();
                item.size = data.len() as u64;
                item.content_hash = Some(store.put(data.as_bytes()));
            }
            _ => {}
        }
    }
    drop_empty_dirs(&mut tree);
    tree
}
