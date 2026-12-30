//! One test case per row of the tables in `docs/merge.md` section 3, then what spans rows.

use std::collections::{BTreeMap, BTreeSet};

use epochfs_core::model::{ContentHash, FileKind, RelPath, TreeItemSnapshot};

use crate::replay_tests::Memory;
use epochfs_core::merge::tree::{
    Choice, Conflict, ConflictKind, MergeOptions, Notice, Renames, Resolution, Sides, Tree,
    TreeMerge, deltas, merge_trees,
};

pub(super) fn p(path: &str) -> RelPath {
    RelPath::new(path).unwrap()
}

/// Reads a tree from `name=content` words: `x*=1` is executable, `l@=t` a symlink to `t`, `d/` a
/// directory. `\n` in contents is a line break. Parent directories are added.
pub(super) fn tree(store: &mut Memory, spec: &str) -> Tree {
    let mut out = Tree::new();
    let dir = TreeItemSnapshot {
        kind: FileKind::Dir,
        mode: 0o755,
        size: 0,
        content_hash: None,
    };
    for word in spec.split_whitespace() {
        let (name, content) = word.split_once('=').unwrap_or((word, ""));
        let (name, kind, mode) = match name.as_bytes().last().unwrap() {
            b'/' => (&name[..name.len() - 1], FileKind::Dir, 0o755),
            b'@' => (&name[..name.len() - 1], FileKind::Symlink, 0o777),
            b'*' => (&name[..name.len() - 1], FileKind::File, 0o755),
            _ => (name, FileKind::File, 0o644),
        };
        for (at, _) in name.match_indices('/') {
            out.entry(p(&name[..at])).or_insert_with(|| dir.clone());
        }
        let content = content.replace("\\n", "\n").replace("\\0", "\0");
        let item = if kind == FileKind::Dir {
            dir.clone()
        } else {
            TreeItemSnapshot {
                kind,
                mode,
                size: content.len() as u64,
                content_hash: Some(store.put(content.as_bytes())),
            }
        };
        out.insert(p(name), item);
    }
    out
}

fn renames(spec: &str) -> Renames {
    spec.split_whitespace()
        .map(|word| word.split_once('>').unwrap())
        .map(|(from, to)| (p(from), p(to)))
        .collect()
}

#[derive(Default)]
struct Case {
    base: &'static str,
    source: &'static str,
    target: &'static str,
    source_renames: &'static str,
    target_renames: &'static str,
    options: MergeOptions,
}

impl Case {
    fn new(base: &'static str, source: &'static str, target: &'static str) -> Self {
        Self {
            base,
            source,
            target,
            options: MergeOptions {
                bypass_enabled: true,
                ..MergeOptions::default()
            },
            ..Self::default()
        }
    }

    fn renamed(mut self, source: &'static str, target: &'static str) -> Self {
        (self.source_renames, self.target_renames) = (source, target);
        self
    }

    fn resolve(mut self, path: &str, choice: Choice, token: Option<String>) -> Self {
        self.options
            .resolutions
            .insert(p(path), Resolution { choice, token });
        self
    }

    fn run(&self) -> TreeMerge {
        self.run_without(&[])
    }

    fn run_without(&self, lost: &[&str]) -> TreeMerge {
        let mut store = Memory::default();
        let base = tree(&mut store, self.base);
        let source = tree(&mut store, self.source);
        let target = tree(&mut store, self.target);
        for content in lost {
            store.0.remove(&ContentHash::of(content.as_bytes()));
        }
        let (source_renames, target_renames) =
            (renames(self.source_renames), renames(self.target_renames));
        let merge = merge_trees(
            Sides {
                base: &base,
                source: &source,
                target: &target,
                source_renames: &source_renames,
                target_renames: &target_renames,
            },
            &store,
            &self.options,
        );
        assert_eq!(merge.deltas, deltas(&target, &merge.result));
        merge
    }

    #[track_caller]
    fn gives(&self, expected: &str) -> TreeMerge {
        let merge = self.run();
        assert_eq!(merge.conflicts, [], "unexpected conflicts");
        assert_eq!(merge.result, tree(&mut Memory::default(), expected));
        merge
    }

    #[track_caller]
    fn conflicts(&self, path: &str, kind: &ConflictKind) -> Conflict {
        let merge = self.run();
        assert_eq!(merge.conflicts.len(), 1, "{:?}", merge.conflicts);
        let conflict = merge.conflicts.into_iter().next().unwrap();
        assert_eq!((&conflict.path, &conflict.kind), (&p(path), kind));
        conflict
    }
}

const TEXT: ConflictKind = ConflictKind::Text {
    only_insertions: false,
};

const fn deleted(deleted_by_source: bool) -> ConflictKind {
    ConflictKind::DeletedAndChanged { deleted_by_source }
}

#[test]
fn a_change_on_one_side_is_taken() {
    Case::new("a=1 b=1", "a=1 b=1", "a=2 b=1 c=1").gives("a=2 b=1 c=1");
    Case::new("a=1 b=1", "a=2 b=1 c=1", "a=1 b=1").gives("a=2 b=1 c=1");
    Case::new("a=1 b=1", "a=2 b=1", "a=1 b=3").gives("a=2 b=3");
    Case::new("a=1", "a=2", "a=2").gives("a=2");
    Case::new("a=1", "a=1 b=2", "a=1 b=2").gives("a=1 b=2");
    Case::new("a=1", "", "a=1").gives("");
    Case::new("a=1", "a=1", "").gives("");
    Case::new("a=1", "", "").gives("");
}

#[test]
fn text_files_are_merged_by_line() {
    let merge =
        Case::new("a=1\\n2\\n3\\n", "a=X\\n2\\n3\\n", "a=1\\n2\\nY\\n").gives("a=X\\n2\\nY\\n");
    assert_eq!(merge.text_merged, [p("a")]);
    assert_eq!(merge.new_contents.len(), 1);
    Case::new("a=1\\n", "a=2\\n", "a=3\\n").conflicts("a", &TEXT);
    let insertions = ConflictKind::Text {
        only_insertions: true,
    };
    Case::new("a=1\\n", "a=1\\n2\\n", "a=1\\n3\\n").conflicts("a", &insertions);
}

#[test]
fn binary_and_large_files_conflict() {
    Case::new("a=1\\n2\\n3\\0", "a=X\\n2\\n3\\0", "a=1\\n2\\nY\\0")
        .conflicts("a", &ConflictKind::Binary);
    Case::new("a=1\\0", "a=2\\0", "a=1\\0").gives("a=2\\0");

    let mut store = Memory::default();
    let [base, mut source, target] =
        ["a=1\\n2\\n3\\n", "a=X\\n2\\n3\\n", "a=1\\n2\\nY\\n"].map(|t| tree(&mut store, t));
    source.get_mut(&p("a")).unwrap().size = epochfs_core::merge::tree::MAX_TEXT_BYTES + 1;
    let none = Renames::new();
    let sides = Sides {
        base: &base,
        source: &source,
        target: &target,
        source_renames: &none,
        target_renames: &none,
    };
    let merge = merge_trees(sides, &store, &MergeOptions::default());
    assert_eq!(merge.conflicts[0].kind, ConflictKind::Binary);
}

#[test]
fn deleting_what_the_other_side_changed_conflicts() {
    Case::new("a=1", "", "a=2").conflicts("a", &deleted(true));
    Case::new("a=1", "a=2", "").conflicts("a", &deleted(false));
    Case::new("a=1", "", "a*=1").conflicts("a", &deleted(true));
    Case::new("a=1", "a*=1", "").conflicts("a", &deleted(false));
}

#[test]
fn two_different_new_files_conflict() {
    Case::new("", "a=1", "a=2").conflicts("a", &ConflictKind::BothAdded);
    Case::new("", "a=1", "a@=1").conflicts("a", &ConflictKind::BothAdded);
    Case::new("", "a=1", "a*=1").conflicts("a", &ConflictKind::Mode);
}

#[test]
fn type_changes() {
    Case::new("a=1", "a@=x", "a=1").gives("a@=x");
    Case::new("a=1", "a=1", "a@=x").gives("a@=x");
    Case::new("a=1", "a@=x", "a@=x").gives("a@=x");
    Case::new("a=1", "a@=x", "a=2").conflicts("a", &ConflictKind::Type);
    Case::new("a=1", "a@=x", "a*=1").conflicts("a", &ConflictKind::Type);
    Case::new("d/x=1", "d=1", "d/x=1").gives("d=1");
    Case::new("d=1", "d=1", "d/x=1").gives("d/x=1");
}

#[test]
fn a_file_and_entries_below_it_conflict() {
    Case::new("d/x=1", "d=1", "d/x=1 d/y=1").conflicts("d", &ConflictKind::NotADirectory);
    Case::new("", "d/x=1", "d=1").conflicts("d", &ConflictKind::BothAdded);
}

#[test]
fn symlink_targets_are_not_merged_as_text() {
    Case::new("a@=x", "a@=y", "a@=x").gives("a@=y");
    Case::new("a@=x", "a@=y", "a@=z").conflicts("a", &ConflictKind::SymlinkTarget);
}

#[test]
fn mode_and_content_are_independent() {
    Case::new("a=1", "a*=1", "a=2").gives("a*=2");
    Case::new("a=1", "a=2", "a*=1").gives("a*=2");
    Case::new("a=1", "a*=1", "a*=1").gives("a*=1");
    let mut store = Memory::default();
    let [base, mut source, target] = ["a=1", "a=1", "a*=1"].map(|t| tree(&mut store, t));
    source.get_mut(&p("a")).unwrap().mode = 0o600;
    let none = Renames::new();
    let sides = Sides {
        base: &base,
        source: &source,
        target: &target,
        source_renames: &none,
        target_renames: &none,
    };
    let merge = merge_trees(sides, &store, &MergeOptions::default());
    assert_eq!(merge.conflicts[0].kind, ConflictKind::Mode);
}

#[test]
fn directories_stay_while_something_is_in_them() {
    Case::new("d/x=1", "", "d/x=1").gives("");
    Case::new("d/x=1", "", "d/x=1 d/y=1").gives("d/y=1");
    Case::new("d/x=1", "d/x=1 d/y=1", "").gives("d/y=1");
    Case::new("d/", "", "d/").gives("");
    Case::new("d/e/x=1", "", "d/e/x=1 d/e/y=1").gives("d/e/y=1");
}

#[test]
fn renamed_entries() {
    // Rename and edit meet at the new name, from either side.
    let merge = Case::new("a=1", "b=1", "a=2")
        .renamed("a>b", "")
        .gives("b=2");
    assert_eq!(merge.moves.len(), 1);
    assert_eq!(merge.moves[0].source_path, Some(p("b")));
    assert_eq!(merge.moves[0].target_path, Some(p("a")));
    assert_eq!(merge.moves[0].result_path, p("b"));
    Case::new("a=1", "a=2", "b=1")
        .renamed("", "a>b")
        .gives("b=2");
    Case::new("a=1", "b=1", "a=1")
        .renamed("a>b", "")
        .gives("b=1");
    Case::new("a=1", "b=1", "b=1")
        .renamed("a>b", "a>b")
        .gives("b=1");
    Case::new("a=1\\n2\\n3\\n", "b=X\\n2\\n3\\n", "a*=1\\n2\\nY\\n")
        .renamed("a>b", "")
        .gives("b*=X\\n2\\nY\\n");

    Case::new("a=1", "x=1", "y=1")
        .renamed("a>x", "a>y")
        .conflicts("y", &ConflictKind::BothRenamed);
    Case::new("a=1", "b=1", "")
        .renamed("a>b", "")
        .conflicts("b", &deleted(false));
    Case::new("a=1", "", "b=1")
        .renamed("", "a>b")
        .conflicts("b", &deleted(true));
    Case::new("a=1", "x=1", "a=1 x=2")
        .renamed("a>x", "")
        .conflicts("x", &ConflictKind::SamePath);
    Case::new("a=1 b=2", "x=1 b=2", "a=1 x=2")
        .renamed("a>x", "b>x")
        .conflicts("x", &ConflictKind::SamePath);
}

#[test]
fn directory_renames() {
    let merge = Case::new("d/x=1", "e/x=1", "d/x=2 d/new=1")
        .renamed("d>e d/x>e/x", "")
        .gives("e/x=2 d/new=1");
    assert_eq!(
        merge.notices,
        [Notice::LeftInOldDirectory {
            path: p("d/new"),
            old_dir: p("d"),
            new_dir: p("e"),
        }]
    );
    Case::new("d/x=1", "d/x=1 d/new=1", "e/x=1")
        .renamed("", "d>e d/x>e/x")
        .gives("e/x=1 d/new=1");
    Case::new("d/x=1", "e/x=1", "d/x=1 e/y=1")
        .renamed("d>e d/x>e/x", "")
        .gives("e/x=1 e/y=1");
}

#[test]
fn unavailable_content_conflicts_only_if_needed() {
    let unavailable = |merge: &TreeMerge| {
        matches!(
            merge.conflicts.as_slice(),
            [Conflict {
                kind: ConflictKind::ContentUnavailable { .. },
                ..
            }]
        )
    };
    let take_source = Case::new("a=1", "a=2", "a=1");
    assert!(unavailable(&take_source.run_without(&["2"])));
    assert!(take_source.run_without(&["1"]).conflicts.is_empty());
    let take_target = Case::new("a=1", "a=1", "a=2");
    assert!(take_target.run_without(&["1", "2"]).conflicts.is_empty());
    let text = Case::new("a=1\\n2\\n3\\n", "a=X\\n2\\n3\\n", "a=1\\n2\\nY\\n");
    assert!(unavailable(&text.run_without(&["1\n2\n3\n"])));
}

#[test]
fn merge_rules_come_from_the_target() {
    let (base, source, target) = ("log=1\\n", "log=1\\n2\\n", "log=1\\n3\\n");
    let mut case = Case::new(base, source, target);
    case.options.union_paths = BTreeSet::from([p("log")]);
    case.gives("log=1\\n3\\n2\\n");

    // The spec format has no spaces, so write the attribute files by hand.
    let with_rules = |in_source: bool, in_target: bool| {
        let mut store = Memory::default();
        let [mut base, mut source, mut target] =
            [base, source, target].map(|t| tree(&mut store, t));
        let rules = tree(&mut store, ".gitattributes=RULES");
        let mut item = rules[&p(".gitattributes")].clone();
        item.content_hash = Some(store.put(b"log merge=union\n"));
        for (tree, add) in [
            (&mut base, in_source && in_target),
            (&mut source, in_source),
            (&mut target, in_target),
        ] {
            if add {
                tree.insert(p(".gitattributes"), item.clone());
            }
        }
        let none = Renames::new();
        let sides = Sides {
            base: &base,
            source: &source,
            target: &target,
            source_renames: &none,
            target_renames: &none,
        };
        merge_trees(sides, &store, &MergeOptions::default()).conflicts
    };
    assert_eq!(with_rules(true, true), []);
    assert_eq!(with_rules(false, true), []);
    assert_eq!(with_rules(true, false).len(), 1);
}

#[test]
fn ignore_rules_must_agree_on_changed_paths() {
    // The source adds what the target ignores.
    let merge = Case::new("", "gen/x=1", ".epochfsignore=gen/**").run();
    let found: Vec<_> = merge.conflicts.iter().map(|c| (&c.path, &c.kind)).collect();
    assert_eq!(
        found,
        [
            (&p("gen"), &ConflictKind::IgnoreRules),
            (&p("gen/x"), &ConflictKind::IgnoreRules)
        ]
    );
    // Rules that do not concern any change of the source are merged like other files.
    Case::new("", "a=1 .epochfsignore=gen/**", "gen/x=1")
        .gives("a=1 gen/x=1 .epochfsignore=gen/**");
    Case::new("", "a=1 .epochfsignore=gen/**", "b=1").gives("a=1 b=1 .epochfsignore=gen/**");
}

#[test]
fn broken_json_is_not_a_clean_merge() {
    Case::new(
        "a.json=[\\n1,\\n2\\n]\\n",
        "a.json=[\\n1,\\n2,\\n3\\n]\\n",
        "a.json=[\\n0\\n]\\n",
    )
    .conflicts("a.json", &TEXT);
    // Each side drops another separator that the other one still needs.
    Case::new(
        "a.json=[\\n1,\\n2,\\n3\\n]\\n",
        "a.json=[\\n1\\n]\\n",
        "a.json=[\\n1,\\n2,\\n3\\n]\\n",
    )
    .gives("a.json=[\\n1\\n]\\n");
    Case::new(
        "a.json={\\n\"a\":1\\n\\n}\\n",
        "a.json={\\n\"b\":0,\\n\"a\":1\\n\\n}\\n",
        "a.json={\\n\"a\":1\\n\\n,\"c\":2}\\n",
    )
    .gives("a.json={\\n\"b\":0,\\n\"a\":1\\n\\n,\"c\":2}\\n");
    Case::new(
        "a.json={\\n\\n\\n}\\n",
        "a.json={\\n\"a\":1\\n\\n\\n}\\n",
        "a.json={\\n\\n\\n\"b\":2\\n}\\n",
    )
    .conflicts("a.json", &ConflictKind::InvalidJson);
}

#[test]
fn lock_files_are_pointed_out() {
    let merge = Case::new(
        "Cargo.lock=1\\n2\\n3\\n",
        "Cargo.lock=X\\n2\\n3\\n",
        "Cargo.lock=1\\n2\\nY\\n",
    )
    .run();
    let path = p("Cargo.lock");
    assert_eq!(merge.notices, [Notice::RegenerateLockFile { path }]);
}

#[test]
fn resolutions() {
    let new = || Case::new("a=1", "a=2", "a*=3");
    let token = new().conflicts("a", &TEXT).token;
    // Only the content was in question, so the mode change stays.
    for (choice, content) in [
        (Choice::Source, "a*=2"),
        (Choice::Target, "a*=3"),
        (Choice::Base, "a*=1"),
        (Choice::Content(b"4".to_vec()), "a*=4"),
    ] {
        let merge = new()
            .resolve("a", choice, Some(token.clone()))
            .gives(content);
        assert_eq!(merge.resolved.len(), 1);
    }
    new().resolve("a", Choice::Source, None).gives("a*=2");

    let stale = new()
        .resolve("a", Choice::Source, Some("other".into()))
        .run();
    assert_eq!(stale.conflicts.len(), 1);
    assert_eq!(stale.notices, [Notice::StaleResolution { path: p("a") }]);
    let unused = new().resolve("b", Choice::Source, None).run();
    assert_eq!(unused.notices, [Notice::UnusedResolution { path: p("b") }]);

    // Deletions can be chosen as well.
    let deleted = || Case::new("a=1", "", "a=2");
    deleted().resolve("a", Choice::Source, None).gives("");
    deleted().resolve("a", Choice::Target, None).gives("a=2");
}

#[test]
fn every_conflict_leaves_the_other_paths_alone() {
    let merge = Case::new("a=1 b=1", "a=2 b=2", "a=3 b=1").run();
    assert_eq!(merge.conflicts.len(), 1);
    let kinds: BTreeMap<_, _> = merge
        .deltas
        .iter()
        .map(|d| (d.rel_path.as_str(), d.after.is_some()))
        .collect();
    assert_eq!(kinds, BTreeMap::from([("b", true)]));
}
