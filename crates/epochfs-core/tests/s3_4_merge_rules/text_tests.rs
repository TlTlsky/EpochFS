//! Text merge: hand-written cases, then differential tests against `git merge-file`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use epochfs_core::merge::text::{Labels, OnOverlap, merge_text};

const LABELS: Labels<'static> = Labels {
    source: "source",
    target: "target",
};

fn ours(base: &[u8], source: &[u8], target: &[u8], mode: OnOverlap) -> (bool, Vec<u8>) {
    let m = merge_text(base, source, target, mode, LABELS);
    (m.conflicts.is_empty(), m.merged)
}

/// `(clean, output)` of `git merge-file`.
fn git(dir: &Path, base: &[u8], source: &[u8], target: &[u8], union: bool) -> (bool, Vec<u8>) {
    for (name, data) in [("base", base), ("source", source), ("target", target)] {
        fs::write(dir.join(name), data).unwrap();
    }
    let mut cmd = Command::new("git");
    cmd.current_dir(dir).args(["merge-file", "-p"]);
    if union {
        cmd.arg("--union");
    }
    let out = cmd
        .args(["-L", "target", "-L", "base", "-L", "source"])
        .args(["target", "base", "source"])
        .output()
        .expect("git is required for this test");
    let code = out.status.code().unwrap();
    assert!((0..128).contains(&code), "{out:?}");
    (code == 0, out.stdout)
}

pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn random_edit(rng: &mut Rng, base: &[String], edits: usize, vocabulary: usize) -> Vec<String> {
    let mut out = base.to_vec();
    for _ in 0..rng.below(edits) {
        let at = rng.below(out.len() + 1);
        let len = rng.below(4).min(out.len() - at);
        let new: Vec<String> = (0..rng.below(4)).map(|_| line(rng, vocabulary)).collect();
        out.splice(at..at + len, new);
    }
    out
}

fn line(rng: &mut Rng, vocabulary: usize) -> String {
    match rng.below(6) {
        0 => "\n".into(),
        1 => "}\n".into(),
        _ => format!("line {}\n", rng.below(vocabulary)),
    }
}

/// How the merge of one case compares with git.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    cases: usize,
    clean: usize,
    /// Same verdict and both conflict, but the conflicts are drawn around other lines.
    drawn_differently: usize,
    union_differs: usize,
}

impl Tally {
    fn add(&mut self, dir: &Path, base: &[u8], source: &[u8], target: &[u8]) {
        let (clean, merged) = ours(base, source, target, OnOverlap::Conflict);
        let (git_clean, git_merged) = git(dir, base, source, target, false);
        let same = merged == git_merged;
        if clean != git_clean || (clean && !same) {
            let show = |b: &[u8]| String::from_utf8_lossy(b).escape_debug().to_string();
            panic!(
                "ours clean={clean}, git clean={git_clean}\nbase   {}\nsource {}\ntarget {}\nours   {}\ngit    {}",
                show(base),
                show(source),
                show(target),
                show(&merged),
                show(&git_merged)
            );
        }
        self.cases += 1;
        self.clean += usize::from(clean);
        self.drawn_differently += usize::from(!same);
        let union = ours(base, source, target, OnOverlap::KeepBoth).1;
        self.union_differs += usize::from(union != git(dir, base, source, target, true).1);
    }
}

/// The verdict and every clean result must equal git's. `EPOCHFS_MERGE_CASES` sets the number of
/// cases per shape.
#[test]
fn random_merges_equal_git_merge_file() {
    let cases: usize = std::env::var("EPOCHFS_MERGE_CASES").map_or(60, |v| v.parse().unwrap());
    // (lines, upper bound of edits per side, distinct lines)
    let shapes = [
        (8, 5, 3),
        (40, 5, 10),
        (200, 8, 1000),
        (200, 60, 12),
        (30, 20, 4),
        (2000, 300, 40),
    ];
    std::thread::scope(|scope| {
        for (n, shape) in shapes.into_iter().enumerate() {
            scope.spawn(move || {
                let dir = tempfile::tempdir().unwrap();
                let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (n as u64 + 1));
                let mut tally = Tally::default();
                for case in 0..cases {
                    let [base, source, target] = random_case(&mut rng, case, shape);
                    tally.add(
                        dir.path(),
                        base.as_bytes(),
                        source.as_bytes(),
                        target.as_bytes(),
                    );
                }
                println!("{shape:?}: {tally:?}");
                assert!(tally.drawn_differently * 50 <= cases, "{tally:?}");
                assert!(tally.union_differs * 50 <= cases, "{tally:?}");
            });
        }
    });
}

fn random_case(
    rng: &mut Rng,
    case: usize,
    (size, edits, vocabulary): (usize, usize, usize),
) -> [String; 3] {
    let len = rng.below(size) + 1;
    let base: Vec<String> = (0..len).map(|_| line(rng, vocabulary)).collect();
    let mut side = || {
        let mut text = random_edit(rng, &base, edits, vocabulary).concat();
        match rng.below(8) {
            0 => drop(text.pop()),
            1 => text = text.replace("line 1", "changed"),
            _ => {}
        }
        text
    };
    let (source, target) = (side(), side());
    let texts = [base.concat(), source, target];
    if case.is_multiple_of(5) {
        texts.map(|t| t.replace('\n', "\r\n"))
    } else {
        texts
    }
}

/// Merges versions of the files in a real repository: older and newer than a common middle one.
#[test]
#[ignore = "set EPOCHFS_MERGE_REPO to a git repository"]
fn file_histories_merge_like_git() {
    let repo = std::env::var("EPOCHFS_MERGE_REPO").unwrap();
    let run = |args: &[&str]| {
        let out = Command::new("git")
            .args(["-C", &repo])
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        out.stdout
    };
    let log = run(&[
        "log",
        "--format=",
        "--raw",
        "--no-abbrev",
        "--no-renames",
        "--",
        "*.rs",
        "*.md",
        "*.py",
        "*.toml",
        "*.sh",
    ]);
    let log = String::from_utf8(log).unwrap();
    let mut versions: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for entry in log.lines() {
        let (blobs, path) = entry.split_once('\t').unwrap();
        let fields: Vec<&str> = blobs.split(' ').collect();
        for blob in [fields[3], fields[2]] {
            let list = versions.entry(path).or_default();
            if !blob.starts_with("0000000") && !list.contains(&blob) {
                list.push(blob);
            }
        }
    }
    let mut triples = Vec::new();
    for list in versions.values() {
        for step in [1, 2, 5] {
            for w in list.windows(2 * step + 1) {
                triples.push([w[step], w[0], w[2 * step]]);
            }
        }
    }
    let next = AtomicUsize::new(0);
    let threads: Vec<Tally> = std::thread::scope(|scope| {
        let work = || {
            let dir = tempfile::tempdir().unwrap();
            let mut tally = Tally::default();
            while let Some(triple) = triples.get(next.fetch_add(1, Ordering::Relaxed)) {
                let [b, s, t] = triple.map(|blob| run(&["cat-file", "blob", blob]));
                tally.add(dir.path(), &b, &s, &t);
            }
            tally
        };
        let handles: Vec<_> = (0..4).map(|_| scope.spawn(work)).collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    println!("{} triples: {threads:?}", triples.len());
}

#[test]
fn edits_on_separate_lines_are_combined() {
    let base = b"a\nb\nc\n";
    let m = ours(base, b"A\nb\nc\n", b"a\nb\nC\n", OnOverlap::Conflict);
    assert_eq!(m, (true, b"A\nb\nC\n".to_vec()));
    // Neighbouring lines without a common line in between conflict.
    let m = merge_text(
        base,
        b"A\nb\nc\n",
        b"a\nB\nc\n",
        OnOverlap::Conflict,
        LABELS,
    );
    assert_eq!(m.conflicts.len(), 1);
    assert!(!m.conflicts[0].only_insertions);
}

#[test]
fn the_same_edit_on_both_sides_is_no_conflict() {
    let m = ours(b"a\nb\n", b"a\nX\n", b"a\nX\n", OnOverlap::Conflict);
    assert_eq!(m, (true, b"a\nX\n".to_vec()));
}

#[test]
fn two_insertions_can_both_be_kept() {
    let (base, source, target) = (b"log\n", b"log\n- s\n", b"log\n- t\n");
    let m = merge_text(base, source, target, OnOverlap::Conflict, LABELS);
    assert_eq!(m.conflicts.len(), 1);
    assert!(m.conflicts[0].only_insertions);
    assert_eq!(
        m.merged,
        b"log\n<<<<<<< target\n- t\n=======\n- s\n>>>>>>> source\n"
    );
    let union = ours(base, source, target, OnOverlap::KeepBoth);
    assert_eq!(union, (true, b"log\n- t\n- s\n".to_vec()));
}

#[test]
fn very_different_large_files_finish() {
    let mut rng = Rng(7);
    let mut text = |n: usize| -> String { (0..n).map(|_| line(&mut rng, 20_000)).collect() };
    let (base, source, target) = (text(60_000), text(60_000), text(60_000));
    let m = ours(
        base.as_bytes(),
        source.as_bytes(),
        target.as_bytes(),
        OnOverlap::Conflict,
    );
    assert!(!m.0);
}
