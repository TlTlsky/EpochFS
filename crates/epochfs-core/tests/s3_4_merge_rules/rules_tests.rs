//! `.gitattributes`, compared with `git check-attr`; lexing; and the name alerts.

use std::fs;
use std::process::Command;

use crate::replay_tests::Memory;
use crate::tree_tests::{p, tree};
use epochfs_core::merge::alerts::name_alerts;
use epochfs_core::merge::attributes::{AttributesFile, Driver, merge_driver};
use epochfs_core::merge::source_code::{identifiers, language_of};
use epochfs_core::merge::tree::{Renames, Sides, Tree};

#[test]
fn attributes_mean_what_git_says() {
    let top = r#"
# comment
*.md merge=union
docs/*.md -merge
/top.txt merge=union
*.bin binary
[abc]?.t merge=union
[!a-c]z.t -merge
deep/**/log merge=union
**/any/x -merge
sub/** merge=custom
"with space" merge=union
!neg merge=union
dir/ merge=union
star*r/f merge=union
esc\*x merge=union
CHANGES.* merge=union text
CHANGES.txt !merge
"#;
    let nested = "*.md merge=binary\n/log merge\n";
    let paths = [
        "a.md",
        "docs/a.md",
        "docs/x/a.md",
        "top.txt",
        "x/top.txt",
        "f.bin",
        "ab.t",
        "dz.t",
        "az.t",
        "deep/log",
        "deep/a/log",
        "deep/a/b/log",
        "x/deep/log",
        "any/x",
        "q/any/x",
        "sub/a",
        "sub/a/b",
        "sub",
        "with space",
        "neg",
        "dir/f",
        "starr/f",
        "star-r/f",
        "sta/r/f",
        "esc*x",
        "escax",
        "CHANGES.rst",
        "CHANGES.txt",
        "n/a.md",
        "n/log",
        "n/m/log",
        "n/x",
    ];
    let dir = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .current_dir(dir.path())
            .args(["-c", "core.attributesFile=/dev/null"])
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    git(&["init", "-q"]);
    fs::create_dir(dir.path().join("n")).unwrap();
    fs::write(dir.path().join(".gitattributes"), top).unwrap();
    fs::write(dir.path().join("n/.gitattributes"), nested).unwrap();
    let file = |dir: &str, content: &str| AttributesFile {
        dir: dir.into(),
        content: content.into(),
    };
    let files = [file("", top), file("n", nested)];
    for path in paths {
        let shown = git(&["check-attr", "-z", "merge", "--", path]);
        let expected = match shown.split('\0').nth(2).unwrap() {
            "unspecified" | "set" | "text" => Driver::Text,
            "unset" | "binary" => Driver::Binary,
            "union" => Driver::Union,
            other => Driver::Unknown(other.into()),
        };
        assert_eq!(merge_driver(&files, &p(path)), expected, "{path}");
    }
}

#[track_caller]
fn names(file: &str, text: &str, expected: &[&str]) {
    let stripped = language_of(&p(file)).unwrap().without_comments(text);
    assert_eq!(stripped.lines().count(), text.lines().count());
    let found: Vec<&str> = identifiers(&stripped).collect();
    assert_eq!(found, expected, "{stripped:?}");
}

#[test]
fn comments_and_strings_are_skipped() {
    names(
        "a.py",
        "name1 = 'skip' # skip\n\"\"\"skip\n'skip\n\"\"\"\nname2(r\"skip\\\" skip\", f'')\nname3 = 'open\nname4\n",
        &["name1", "name2", "name3", "name4"],
    );
    names(
        "a.rs",
        "name1::<'static>('\"', '\\'', \"skip // \\\" skip\"); // skip\n/* skip /* skip */ skip */ name2 r#\"skip \" skip\"# name3 b\"skip\" for_r\"skip\"",
        &["name1", "static", "name2", "name3", "for_r"],
    );
    names(
        "a.ts",
        "name1 /* skip /* */ `skip\nskip ${skip}` name2",
        &["name1", "name2"],
    );
    names("a.sh", "name1 # kept", &["name1", "kept"]);
    names("a.go", "x := \"unterminated", &[]);
    assert!(language_of(&p("README.md")).is_none());
    assert!(language_of(&p("a/.py")).is_none());
}

fn alerts(base: &str, source: &str, target: &str, renamed: &[(&str, &str)]) -> Vec<String> {
    let mut store = Memory::default();
    let [base, source, target]: [Tree; 3] = [base, source, target].map(|t| tree(&mut store, t));
    let renames: Renames = renamed.iter().map(|(a, b)| (p(a), p(b))).collect();
    let sides = Sides {
        base: &base,
        source: &source,
        target: &target,
        source_renames: &renames,
        target_renames: &Renames::new(),
    };
    let report = name_alerts(sides, &store);
    assert!(report.not_checked.is_empty());
    let show = |a: &epochfs_core::merge::alerts::NameAlert| {
        let by = if a.removed_by_source {
            "source"
        } else {
            "target"
        };
        format!(
            "{by} removed {} from {}, used in {}:{:?}, elsewhere {:?}",
            a.name, a.removed_in, a.used_in, a.lines, a.still_elsewhere
        )
    };
    report.alerts.iter().map(show).collect()
}

#[test]
fn removed_names_used_by_new_code() {
    let base = "lib.py=def_(helper)\\n use.py=pass\\n";
    // Both directions.
    assert_eq!(
        alerts(
            base,
            "lib.py=def_(better)\\n use.py=pass\\n",
            "lib.py=def_(helper)\\n use.py=pass\\nhelper()\\n",
            &[]
        ),
        ["source removed helper from lib.py, used in use.py:[2], elsewhere Some(false)"]
    );
    assert_eq!(
        alerts(
            base,
            "lib.py=def_(helper)\\n use.py=pass\\n new.py=helper()\\n",
            "use.py=helper\\n",
            &[]
        ),
        ["target removed helper from lib.py, used in new.py:[1], elsewhere Some(true)"]
    );
    // A use that was there before, a comment, and a document are no reason for an alert.
    let base = "lib.py=helper\\n use.py=helper\\n1\\n";
    assert!(
        alerts(
            base,
            "lib.py=better\\n use.py=helper\\n1\\n",
            "lib.py=helper\\n use.py=helper\\n2#helper\\n doc.md=helper\\n",
            &[]
        )
        .is_empty()
    );
    // Renaming the file does not remove its names.
    assert!(
        alerts(
            "a.py=helper\\n",
            "b.py=helper\\n",
            "a.py=helper\\n c.py=helper\\n",
            &[("a.py", "b.py")]
        )
        .is_empty()
    );
}

#[test]
fn unreadable_code_is_reported_as_not_checked() {
    let mut store = Memory::default();
    let base = tree(&mut store, "a.py=one1");
    let source = tree(&mut store, "a.py=two2");
    store.0.clear();
    let none = Renames::new();
    let sides = Sides {
        base: &base,
        source: &source,
        target: &base,
        source_renames: &none,
        target_renames: &none,
    };
    assert_eq!(name_alerts(sides, &store).not_checked, [p("a.py")]);
}
