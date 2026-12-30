//! Merge base, repeated merges and undone merges; following renames along the way.

use epochfs_core::model::{BranchId, Seq};

use crate::replay_tests::Memory;
use crate::tree_tests::{p, tree};
use epochfs_core::merge::lineage::{BaseError, Leg, Lineage, MergeParent, Turn, Version};
use epochfs_core::merge::renames::{PathStep, track_renames};
use epochfs_core::merge::tree::Renames;

fn v(branch: &str, seq: Seq) -> Version {
    Version {
        branch: BranchId::new(branch),
        seq,
    }
}

/// `s<main@5@6` forks, `t:s@8@12` merges `s@8` into `t` at 12, `t~t@3@9` restores.
fn lineage(events: &[&str]) -> Lineage {
    let mut lineage = Lineage::default();
    for event in events {
        let at = event.find(['<', ':', '~']).unwrap();
        let mut parts = event[at + 1..].split('@');
        let other = v(
            parts.next().unwrap(),
            parts.next().unwrap().parse().unwrap(),
        );
        let seq = parts.next().unwrap().parse().unwrap();
        let turn = match &event[at..=at] {
            "<" => Turn::Fork { parent: other },
            ":" => Turn::Merge { source: other },
            _ => Turn::Restore { to: other },
        };
        lineage.add(v(&event[..at], seq), turn).unwrap();
    }
    lineage
}

#[track_caller]
fn base(events: &[&str], source: Version, target: Version) -> (Version, bool, Vec<Version>) {
    let found = lineage(events)
        .merge_base(&source, &target)
        .unwrap()
        .unwrap();
    (found.base, found.up_to_date, found.withdrawn)
}

#[test]
fn fork_point_is_the_first_base() {
    let events = ["s<main@5@6", "t<main@7@8"];
    assert_eq!(
        base(&events, v("s", 9), v("main", 10)),
        (v("main", 5), false, vec![])
    );
    assert_eq!(
        base(&events, v("s", 9), v("t", 10)),
        (v("main", 5), false, vec![])
    );
    assert_eq!(
        base(&events, v("main", 10), v("s", 9)),
        (v("main", 5), false, vec![])
    );
    // Nothing happened on main since the fork.
    assert_eq!(
        base(&events, v("main", 5), v("s", 9)),
        (v("main", 5), true, vec![])
    );
}

#[test]
fn a_merge_becomes_the_next_base() {
    let events = ["s<main@5@6", "main:s@8@9"];
    assert_eq!(
        base(&events, v("s", 12), v("main", 11)),
        (v("s", 8), false, vec![])
    );
    assert_eq!(
        base(&events, v("s", 8), v("main", 11)),
        (v("s", 8), true, vec![])
    );
    // The other way: s gets everything main did since.
    assert_eq!(
        base(&events, v("main", 11), v("s", 12)),
        (v("s", 8), false, vec![])
    );
}

#[test]
fn an_undone_merge_can_be_repeated() {
    let events = ["s<main@5@6", "main:s@8@9", "main~main@7@10"];
    assert_eq!(
        base(&events, v("s", 8), v("main", 11)),
        (v("main", 5), false, vec![])
    );
}

#[test]
fn changes_that_the_target_withdrew_are_reported() {
    // s was forked from main@5, then main went back to 3.
    let events = ["s<main@5@6", "main~main@3@7"];
    assert_eq!(
        base(&events, v("s", 8), v("main", 9)),
        (v("main", 3), false, vec![v("main", 5)])
    );
    // Going back to a version after the fork withdraws nothing that s has.
    let events = ["s<main@5@6", "main~main@7@9"];
    assert_eq!(
        base(&events, v("s", 8), v("main", 10)),
        (v("main", 5), false, vec![])
    );
    // t went back to a version before its own fork, whose changes s still has.
    let events = ["s<main@5@6", "t<main@5@7", "t~main@2@8"];
    assert_eq!(
        base(&events, v("s", 9), v("t", 9)),
        (v("main", 2), false, vec![v("main", 5)])
    );
    // The source going back is an ordinary change of the source.
    let events = ["s<main@5@6", "s~main@3@7"];
    assert_eq!(
        base(&events, v("s", 8), v("main", 9)),
        (v("main", 3), false, vec![])
    );
}

#[test]
fn criss_cross_is_refused() {
    let events = [
        "a<main@1@2",
        "b<main@1@3",
        "x<a@4@6",
        "y<b@5@7",
        "x:b@5@8",
        "y:a@4@9",
    ];
    let found = lineage(&events)
        .merge_base(&v("x", 10), &v("y", 11))
        .unwrap();
    assert_eq!(
        found,
        Err(BaseError::CrissCross(vec![v("a", 4), v("b", 5)]))
    );
}

#[test]
fn bad_histories_are_errors() {
    let mut l = Lineage::default();
    let fork = |branch, seq| Turn::Fork {
        parent: v(branch, seq),
    };
    assert!(l.add(v("s", 3), fork("nowhere", 1)).is_err());
    assert!(l.add(v("s", 3), fork("main", 4)).is_err());
    let merge = Turn::Merge {
        source: v("main", 1),
    };
    assert!(l.add(v("s", 3), merge.clone()).is_err());
    l.add(v("s", 3), fork("main", 1)).unwrap();
    assert!(l.add(v("s", 5), fork("main", 1)).is_err());
    l.add(v("s", 6), merge.clone()).unwrap();
    assert!(l.add(v("s", 5), merge).is_err());
    assert!(l.merge_base(&v("s", 7), &v("t", 7)).is_err());
}

#[test]
fn partial_restores_after_a_merge_are_reported() {
    let mut l = lineage(&["s<main@5@6", "main:s@8@9"]);
    l.add_partial_restore(v("main", 10));
    let found = l.partial_restores_since_merge(&v("s", 8), &v("main", 11));
    assert_eq!(found.unwrap(), [&v("main", 10)]);
    let found = l.partial_restores_since_merge(&v("main", 5), &v("main", 11));
    assert!(found.unwrap().is_empty());
}

fn events(branch: &str, after: Seq, through: Seq) -> Leg {
    Leg::Events {
        branch: BranchId::new(branch),
        after,
        through,
    }
}

#[test]
fn routes_go_through_the_parent_that_has_the_base() {
    let l = lineage(&["s<main@5@6", "main:s@8@9"]);
    assert_eq!(
        l.route(&v("main", 5), &v("main", 11)).unwrap(),
        [
            events("main", 5, 8),
            Leg::Merge {
                at: v("main", 9),
                from: MergeParent::Target
            },
            events("main", 9, 11),
        ]
    );
    assert_eq!(
        l.route(&v("s", 8), &v("main", 11)).unwrap(),
        [
            events("s", 8, 8),
            Leg::Merge {
                at: v("main", 9),
                from: MergeParent::Source
            },
            events("main", 9, 11),
        ]
    );
    let l = lineage(&["s<main@5@6", "s~main@3@7"]);
    assert_eq!(
        l.route(&v("main", 2), &v("s", 9)).unwrap(),
        [events("main", 2, 3), events("s", 7, 9)]
    );
    assert!(l.route(&v("main", 4), &v("s", 9)).is_err());
}

#[track_caller]
fn check_renames(base: &str, steps: &[PathStep], end: &str, expected: &[(&str, &str)]) {
    let mut store = Memory::default();
    let (base, end) = (tree(&mut store, base), tree(&mut store, end));
    let expected: Renames = expected.iter().map(|(a, b)| (p(a), p(b))).collect();
    assert_eq!(track_renames(&base, steps, &end), expected);
}

fn mv(from: &str, to: &str) -> PathStep {
    PathStep::Rename {
        from: p(from),
        to: p(to),
    }
}

fn rm(path: &str) -> PathStep {
    PathStep::Remove { path: p(path) }
}

#[test]
fn renames_are_followed() {
    check_renames("a=1", &[mv("a", "b"), mv("b", "c")], "c=1", &[("a", "c")]);
    check_renames("a=1", &[mv("a", "b"), mv("b", "a")], "a=1", &[]);
    check_renames(
        "d/x=1 d-e=1",
        &[mv("d", "e"), mv("e/x", "e/y")],
        "e/y=1 d-e=1",
        &[("d", "e"), ("d/x", "e/y")],
    );
    // Saving through a temporary file, with and without a backup.
    check_renames("a=1", &[mv("tmp", "a")], "a=2", &[]);
    check_renames("a=1", &[mv("a", "a~"), mv("tmp", "a")], "a=2 a~=1", &[]);
    // Removed and created again under the new name.
    check_renames("a=1", &[mv("a", "b"), rm("b")], "b=2", &[]);
    // Over an existing file.
    check_renames("a=1 b=1", &[mv("a", "b")], "b=1", &[]);
    let swap = PathStep::Exchange {
        a: p("a"),
        b: p("t"),
    };
    check_renames("a=1", &[swap], "t=1", &[("a", "t")]);
    let moves = PathStep::Moves(vec![(p("a"), p("b")), (p("c"), p("d"))]);
    check_renames("a=1 c=1", &[moves], "b=1 d=1", &[("a", "b"), ("c", "d")]);
}
