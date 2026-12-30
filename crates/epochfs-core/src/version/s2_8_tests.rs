//! S2-8: a fork skips hashing only for files that provably did not change, and damaged content is
//! never handed out.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tempfile::TempDir;

use super::fork::{ForkReport, fork_with_report};
use super::witness::parallel_map;
use super::{ForkOptions, seed_workspace_baseline};
use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::model::{BranchId, ContentHash, EpochError, Result};
use crate::wal_meta::Journal;

struct Ws {
    _tmp: TempDir,
    lower: PathBuf,
    state: PathBuf,
}

impl Ws {
    /// A seeded workspace whose files are old enough to be remembered.
    fn new(files: &[(&str, &str)]) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let ws = Self {
            lower: tmp.path().join("lower"),
            state: tmp.path().join("state"),
            _tmp: tmp,
        };
        for (name, data) in files {
            let path = ws.lower.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, data).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        let main = BranchId::new("main");
        let router = PathRouter::load(&ws.lower).unwrap();
        let (mut journal, _) = Journal::open(&ws.state).unwrap();
        journal
            .ensure_baseline_seeded(&ws.lower, &ws.cas(), &router, &main)
            .unwrap();
        settle();
        ws
    }

    fn cas(&self) -> CasStore {
        CasStore::open(&self.state, CasConfig::default()).unwrap()
    }

    fn fork_from(&self, source: &str, name: &str) -> Result<ForkReport> {
        let opts = ForkOptions {
            new_branch: name.into(),
            source_rev: "@head".into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        };
        fork_with_report(&self.state, &self.lower, &BranchId::new(source), &opts)
            .map(|(_, report)| report)
    }

    fn fork(&self, name: &str) -> ForkReport {
        self.fork_from("main", name).unwrap()
    }

    fn in_branch(&self, branch: &str, file: &str) -> PathBuf {
        self.state.join("forks").join(branch).join(file)
    }

    fn read(&self, branch: &str, file: &str) -> String {
        fs::read_to_string(self.in_branch(branch, file)).unwrap()
    }

    fn damage(&self, content: &str) {
        let obj = self.cas().object_path(&ContentHash::of(content.as_bytes()));
        fs::set_permissions(&obj, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&obj, "X".repeat(content.len())).unwrap();
    }

    fn assert_refused(&self, name: &str, file: &str) {
        let err = self.fork_from("main", name).unwrap_err();
        assert!(matches!(err, EpochError::NotFound(_)), "{err:?}");
        let msg = err.to_string();
        assert!(msg.contains(&format!("'{file}'")), "{msg}");
        let left = fs::read_dir(self.state.join("forks")).map_or(0, |dir| {
            dir.map(|e| e.unwrap().file_name().into_string().unwrap())
                .filter(|n| n == name || n.starts_with('.'))
                .count()
        });
        assert_eq!(left, 0, "a refused fork leaves nothing behind");
    }

    /// Whether this file system is one whose timestamps are trusted; elsewhere every fork hashes.
    fn remembers(&self) -> bool {
        self.fork("probe");
        self.state.join("fork_witness.bin").exists()
    }
}

fn settle() {
    std::thread::sleep(Duration::from_millis(80));
}

fn counts(linked: usize, copied: usize, hash_reused: usize, hash_computed: usize) -> ForkReport {
    ForkReport {
        linked,
        copied,
        hash_reused,
        hash_computed,
    }
}

/// Overwrites in place with content of the same length and puts `mtime` back.
fn edit_keeping_mtime(path: &Path, data: &str) {
    let before = fs::metadata(path).unwrap();
    assert_eq!(before.len(), data.len() as u64);
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(data.as_bytes(), 0).unwrap();
    file.set_modified(before.modified().unwrap()).unwrap();
    let after = fs::metadata(path).unwrap();
    assert_eq!(
        (before.ino(), before.mtime(), before.mtime_nsec()),
        (after.ino(), after.mtime(), after.mtime_nsec())
    );
}

#[test]
fn second_fork_reads_no_file_and_branches_share_what_is_known() {
    let ws = Ws::new(&[("a", "aaaa"), ("d/b", "bbbb"), ("d/e/c", "cccc")]);
    assert_eq!(ws.fork("first"), counts(3, 0, 0, 3));
    if !ws.state.join("fork_witness.bin").exists() {
        eprintln!("file system without trusted ctime; nothing is remembered");
        return;
    }
    assert_eq!(ws.fork("second"), counts(3, 0, 3, 0));
    // A child holds the same inodes, so nothing has to be read for a grandchild either.
    assert_eq!(ws.fork_from("second", "third").unwrap(), counts(3, 0, 3, 0));
    for (file, data) in [("a", "aaaa"), ("d/b", "bbbb"), ("d/e/c", "cccc")] {
        assert_eq!(ws.read("third", file), data);
        let ino = |p: PathBuf| fs::metadata(p).unwrap().ino();
        assert_eq!(ino(ws.lower.join(file)), ino(ws.in_branch("third", file)));
    }
}

#[test]
fn edit_that_keeps_size_and_mtime_is_noticed() {
    let ws = Ws::new(&[("a", "old-text"), ("b", "bbbb")]);
    ws.fork("first");
    ws.fork("second");
    settle();
    edit_keeping_mtime(&ws.lower.join("a"), "new-text");

    let report = ws.fork("third");
    assert_eq!((report.linked, report.copied), (1, 1));
    assert_eq!(ws.read("third", "a"), "old-text");
    let ino = |p: PathBuf| fs::metadata(p).unwrap().ino();
    assert_ne!(ino(ws.lower.join("a")), ino(ws.in_branch("third", "a")));

    // Changed back, again without a trace in mtime: read once more and shared again.
    edit_keeping_mtime(&ws.lower.join("a"), "old-text");
    assert_eq!(ws.fork("fourth").linked, 2);
}

#[test]
fn edit_right_after_a_fork_is_noticed() {
    // No pause: the edit may fall into the timer tick of the link, where only mtime tells.
    let ws = Ws::new(&[("a", "old-text")]);
    for i in 0..20 {
        ws.fork(&format!("before{i}"));
        fs::write(ws.lower.join("a"), "new-text").unwrap();
        ws.fork(&format!("after{i}"));
        assert_eq!(ws.read(&format!("after{i}"), "a"), "old-text", "round {i}");
        fs::write(ws.lower.join("a"), "old-text").unwrap();
    }
}

#[test]
fn store_through_an_already_dirty_mapping_is_noticed() {
    let ws = Ws::new(&[("a", "old-text")]);
    let path = ws.lower.join("a");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    // SAFETY: maps one page of an open regular file; only bytes below its length are touched.
    let map = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            4096,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    assert_ne!(map, libc::MAP_FAILED);
    drop(file);
    let store = |byte: u8| unsafe { map.cast::<u8>().write_volatile(byte) };
    // The first store makes the page writable; later ones need not reach the kernel.
    store(b'o');
    settle();
    ws.fork("first");
    ws.fork("second");
    store(b'X');
    ws.fork("third");
    assert_eq!(ws.read("third", "a"), "old-text");
    unsafe { libc::munmap(map, 4096) };
}

#[test]
fn file_open_for_writing_is_read_every_time() {
    let ws = Ws::new(&[("a", "aaaa"), ("b", "bbbb")]);
    let writer = OpenOptions::new()
        .write(true)
        .open(ws.lower.join("a"))
        .unwrap();
    if !ws.remembers() {
        return;
    }
    assert_eq!(ws.fork("one"), counts(2, 0, 1, 1));
    drop(writer);
    settle();
    ws.fork("two");
    assert_eq!(ws.fork("three"), counts(2, 0, 2, 0));
}

#[test]
fn unusable_store_is_ignored() {
    let ws = Ws::new(&[("a", "aaaa")]);
    if !ws.remembers() {
        return;
    }
    let path = ws.state.join("fork_witness.bin");
    let good = fs::read(&path).unwrap();
    assert_eq!(good.len(), 8 + 32 + 88 + 32);
    let sealed = |mut body: Vec<u8>| {
        let sum = ContentHash::of(&body);
        body.extend_from_slice(sum.as_bytes());
        body
    };
    let flipped = |at: usize| {
        let mut bytes = good[..good.len() - 32].to_vec();
        bytes[at] ^= 1;
        bytes
    };
    let mut torn = flipped(60);
    torn.extend_from_slice(&good[good.len() - 32..]);
    for (i, (what, bytes)) in [
        ("empty", Vec::new()),
        ("truncated", good[..good.len() - 1].to_vec()),
        ("bit flip", torn),
        ("written before a reboot", sealed(flipped(8))),
        ("other version", sealed(flipped(7))),
        (
            "partial record",
            sealed(good[..good.len() - 32 - 5].to_vec()),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        settle();
        fs::write(&path, bytes).unwrap();
        assert_eq!(ws.fork(&format!("f{i}")), counts(1, 0, 0, 1), "{what}");
        assert_eq!(ws.fork(&format!("g{i}")), counts(1, 0, 1, 0), "{what}");
    }
}

#[test]
fn damaged_object_is_found_by_whoever_needs_its_bytes() {
    let ws = Ws::new(&[("a", "old-text"), ("b", "bbbb")]);
    ws.fork("first");
    ws.damage("old-text");
    // The file is shared, so the object is not used and the branch is right.
    ws.fork("second");
    assert_eq!(ws.read("second", "a"), "old-text");

    // Now the object is the only source. The fork is refused before anything wrong is written.
    fs::write(ws.lower.join("a"), "new-text").unwrap();
    ws.assert_refused("third", "a");
    fs::remove_file(ws.lower.join("a")).unwrap();
    ws.assert_refused("third", "a");
}

#[test]
fn missing_object_refuses_a_fork_even_if_the_file_is_on_disk() {
    let ws = Ws::new(&[("a", "aaaa")]);
    ws.fork("first");
    let obj = ws.cas().object_path(&ContentHash::of(b"aaaa"));
    fs::remove_file(obj).unwrap();
    ws.assert_refused("second", "a");
}

#[test]
fn damaged_ignore_rules_are_not_applied() {
    let ws = Ws::new(&[(".epochfsignore", "*.gen\n"), ("a", "aaaa")]);
    ws.fork("first");
    ws.damage("*.gen\n");
    ws.assert_refused("second", ".epochfsignore");
}

#[test]
fn damaged_object_is_not_copied_when_linking_fails_late() {
    use super::materialize_tree_cow_hardlink_with;
    let ws = Ws::new(&[("a", "aaaa")]);
    let router = PathRouter::load(&ws.lower).unwrap();
    let main = BranchId::new("main");
    let entries = seed_workspace_baseline(&ws.lower, &ws.cas(), &router, &main).unwrap();
    ws.damage("aaaa");
    let dst = ws.state.join("dst");
    fs::create_dir(&dst).unwrap();
    let err = materialize_tree_cow_hardlink_with(
        &dst,
        &ws.cas(),
        &router,
        &entries,
        &ws.lower,
        &entries,
        |_, _| Err(std::io::Error::from_raw_os_error(libc::EMLINK)),
    )
    .unwrap_err();
    assert!(err.to_string().contains("'a'"), "{err}");
    assert_eq!(fs::read_dir(&dst).unwrap().count(), 0);
}

#[test]
fn write_between_check_and_link_is_not_shared() {
    use super::materialize_tree_cow_hardlink_with;
    let ws = Ws::new(&[("a", "old-text")]);
    let router = PathRouter::load(&ws.lower).unwrap();
    let main = BranchId::new("main");
    let entries = seed_workspace_baseline(&ws.lower, &ws.cas(), &router, &main).unwrap();
    let dst = ws.state.join("dst");
    fs::create_dir(&dst).unwrap();
    materialize_tree_cow_hardlink_with(
        &dst,
        &ws.cas(),
        &router,
        &entries,
        &ws.lower,
        &entries,
        |from, to| {
            File::create(from)?.write_all(b"new-text")?;
            fs::hard_link(from, to)
        },
    )
    .unwrap();
    assert_eq!(fs::read_to_string(dst.join("a")).unwrap(), "old-text");
}

#[test]
fn parallel_map_keeps_order() {
    for n in [0, 1, 127, 128, 129, 5000] {
        let items: Vec<usize> = (0..n).collect();
        let doubled: Vec<usize> = items.iter().map(|i| i * 2).collect();
        assert_eq!(parallel_map(&items, |i| i * 2), doubled);
    }
}
