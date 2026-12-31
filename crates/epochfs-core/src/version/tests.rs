//! Unit tests for diff helpers and tree materialization.

use std::fs;
#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::sync::atomic::Ordering;

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
#[cfg(unix)]
use crate::fsutil;
use crate::wal_meta::Journal;

use super::format_git_diff_path;

#[test]
fn format_git_diff_path_quotes_control_chars_quotes_and_backslashes() {
    // Unquoted paths (plain ASCII, spaces, leading/trailing spaces, commas, leading '-', UTF-8)
    for plain in [
        "src/lib.rs",
        "space file.txt",
        "  lead_space.txt",
        "trail_space.txt  ",
        "  ",
        "dir,1/file,2.rs",
        "-leading.txt",
        "中文目录/测试文件.txt",
    ] {
        assert_eq!(format_git_diff_path("a/", plain), format!("a/{plain}"));
        assert_eq!(format_git_diff_path("b/", plain), format!("b/{plain}"));
    }

    // Quoted paths (quote wraps the entire `a/...` / `b/...` prefix, core.quotepath=false style)
    assert_eq!(
        format_git_diff_path("a/", "notes\tv2.txt"),
        "\"a/notes\\tv2.txt\""
    );
    assert_eq!(
        format_git_diff_path("b/", "中文\t测试.txt"),
        "\"b/中文\\t测试.txt\""
    );
    assert_eq!(
        format_git_diff_path("a/", "trail.txt\t"),
        "\"a/trail.txt\\t\""
    );
    assert_eq!(
        format_git_diff_path("b/", "quote\"file.txt"),
        "\"b/quote\\\"file.txt\""
    );
    assert_eq!(
        format_git_diff_path("a/", r"back\slash.txt"),
        r#""a/back\\slash.txt""#
    );
    assert_eq!(
        format_git_diff_path(
            "a/",
            "ctrl_\x00_\x01_\x07_\x08_\t_\n_\x0b_\x0c_\r_\x1f_\x7f.txt"
        ),
        "\"a/ctrl_\\000_\\001_\\a_\\b_\\t_\\n_\\v_\\f_\\r_\\037_\\177.txt\""
    );
}

#[cfg(unix)]
#[test]
fn materialize_tree_cow_hardlink_falls_back_on_exdev_emlink_and_refuses_cas_inodes() {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::sync::atomic::AtomicUsize;

    let dir = tempfile::TempDir::new().unwrap();
    let state = dir.path().join("state");
    let lower = dir.path().join("lower");
    fs::create_dir_all(&lower).unwrap();
    fs::write(lower.join("first.txt"), b"first-bytes\n").unwrap();
    fs::set_permissions(lower.join("first.txt"), fs::Permissions::from_mode(0o644)).unwrap();
    fs::write(lower.join("second.txt"), b"second-bytes\n").unwrap();
    fs::set_permissions(lower.join("second.txt"), fs::Permissions::from_mode(0o755)).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let main = BranchId::new("main");
    let entries = super::seed_workspace_baseline(&lower, &cas, &router, &main).unwrap();

    // 1. Injected EXDEV on all hard_link calls -> transparent fallback to physical CAS copy.
    let dst_exdev = dir.path().join("fork_exdev");
    fs::create_dir_all(&dst_exdev).unwrap();
    super::materialize_tree_cow_hardlink_with(
        &dst_exdev,
        &cas,
        &router,
        &entries,
        &lower,
        &entries,
        |_src, _dst| Err(io::Error::from_raw_os_error(libc::EXDEV)),
    )
    .unwrap();

    for (name, expected_bytes, expected_mode) in [
        ("first.txt", &b"first-bytes\n"[..], 0o644u32),
        ("second.txt", &b"second-bytes\n"[..], 0o755u32),
    ] {
        let src_meta = fs::symlink_metadata(lower.join(name)).unwrap();
        let dst_meta = fs::symlink_metadata(dst_exdev.join(name)).unwrap();
        let cas_meta =
            fs::symlink_metadata(cas.object_path(&ContentHash::of(expected_bytes))).unwrap();
        assert_ne!(src_meta.ino(), dst_meta.ino());
        assert_ne!(cas_meta.ino(), dst_meta.ino());
        assert_eq!(src_meta.nlink(), 1);
        assert_eq!(dst_meta.nlink(), 1);
        assert_eq!(cas_meta.nlink(), 1);
        assert_eq!(dst_meta.permissions().mode() & 0o7777, expected_mode);
        assert_eq!(fs::read(dst_exdev.join(name)).unwrap(), expected_bytes);
    }

    // 2. Partial failure: first hard_link succeeds, second fails with EMLINK -> mixed CoW + copy.
    let dst_emlink = dir.path().join("fork_emlink");
    fs::create_dir_all(&dst_emlink).unwrap();
    let calls = AtomicUsize::new(0);
    super::materialize_tree_cow_hardlink_with(
        &dst_emlink,
        &cas,
        &router,
        &entries,
        &lower,
        &entries,
        |src, dst| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                fs::hard_link(src, dst)
            } else {
                Err(io::Error::from_raw_os_error(libc::EMLINK))
            }
        },
    )
    .unwrap();

    assert_eq!(
        fs::symlink_metadata(lower.join("first.txt")).unwrap().ino(),
        fs::symlink_metadata(dst_emlink.join("first.txt"))
            .unwrap()
            .ino()
    );
    assert_ne!(
        fs::symlink_metadata(lower.join("second.txt"))
            .unwrap()
            .ino(),
        fs::symlink_metadata(dst_emlink.join("second.txt"))
            .unwrap()
            .ino()
    );
    assert_eq!(
        fs::read(dst_emlink.join("second.txt")).unwrap(),
        b"second-bytes\n"
    );

    // 3. Defense-in-depth invariant: even if a source file somehow shared an inode with `cas/`,
    // `materialize_tree_cow_hardlink` refuses to hardlink it and copies from CAS instead.
    let rogue_lower = dir.path().join("rogue_lower");
    fs::create_dir_all(&rogue_lower).unwrap();
    let h_rogue = cas.put_bytes(b"cas-protected").unwrap().hash;
    let cas_obj = cas.object_path(&h_rogue);
    fs::hard_link(&cas_obj, rogue_lower.join("rogue.txt")).unwrap();
    assert_eq!(fs::symlink_metadata(&cas_obj).unwrap().nlink(), 2);

    let rogue_entries = vec![super::TreeEntry {
        branch_id: main,
        rel_path: RelPath::new("rogue.txt").unwrap(),
        kind: FileKind::File,
        mode: 0o400,
        size: 13,
        content_hash: Some(h_rogue),
        updated_seq: 0,
    }];
    let dst_safe = dir.path().join("fork_safe");
    fs::create_dir_all(&dst_safe).unwrap();
    super::materialize_tree_cow_hardlink(
        &dst_safe,
        &cas,
        &router,
        &rogue_entries,
        &rogue_lower,
        &rogue_entries,
    )
    .unwrap();

    let cas_meta = fs::symlink_metadata(&cas_obj).unwrap();
    let safe_meta = fs::symlink_metadata(dst_safe.join("rogue.txt")).unwrap();
    assert_ne!(cas_meta.ino(), safe_meta.ino());
    assert_eq!(cas_meta.nlink(), 2); // did NOT increment to 3
    assert_eq!(safe_meta.nlink(), 1);
}

#[test]
fn compute_side_by_side_diff_handles_chinese_utf8_alignment_binary_and_truncation() {
    use super::{MAX_SIDE_BY_SIDE_DIFF_ROWS, SideBySideChangeKind, compute_side_by_side_diff};

    let before = "# 日志读取配置\nbatch_limit = 100\n旧注释行\ntimeout_sec = 5\n";
    let after = "# 日志读取配置\nbatch_limit = 200\ntimeout_sec = 5\n新增中文说明 = true\n";
    let diff = compute_side_by_side_diff(before.as_bytes(), after.as_bytes());
    assert!(!diff.is_binary);
    assert!(!diff.truncated);
    assert_eq!(diff.left_total_lines, 4);
    assert_eq!(diff.right_total_lines, 4);
    assert_eq!(diff.modified_lines, 1);
    assert_eq!(diff.deleted_lines, 1);
    assert_eq!(diff.added_lines, 1);

    assert_eq!(diff.rows[0].change_kind, SideBySideChangeKind::Equal);
    assert_eq!(diff.rows[0].left_lineno, Some(1));
    assert_eq!(diff.rows[0].right_lineno, Some(1));

    assert_eq!(diff.rows[1].change_kind, SideBySideChangeKind::Modify);
    assert_eq!(diff.rows[1].left_lineno, Some(2));
    assert_eq!(diff.rows[1].left_text.as_deref(), Some("batch_limit = 100"));
    assert_eq!(diff.rows[1].right_lineno, Some(2));
    assert_eq!(
        diff.rows[1].right_text.as_deref(),
        Some("batch_limit = 200")
    );

    assert_eq!(diff.rows[2].change_kind, SideBySideChangeKind::Delete);
    assert_eq!(diff.rows[2].left_lineno, Some(3));
    assert_eq!(diff.rows[2].left_text.as_deref(), Some("旧注释行"));
    assert_eq!(diff.rows[2].right_lineno, None);

    assert_eq!(diff.rows[3].change_kind, SideBySideChangeKind::Equal);
    assert_eq!(diff.rows[3].left_lineno, Some(4));
    assert_eq!(diff.rows[3].right_lineno, Some(3));

    assert_eq!(diff.rows[4].change_kind, SideBySideChangeKind::Add);
    assert_eq!(diff.rows[4].left_lineno, None);
    assert_eq!(diff.rows[4].right_lineno, Some(4));
    assert_eq!(
        diff.rows[4].right_text.as_deref(),
        Some("新增中文说明 = true")
    );

    // Binary payload with NUL byte -> `is_binary = true` and empty rows.
    let bin = compute_side_by_side_diff(b"\x7fELF\x00binary", b"plain");
    assert!(bin.is_binary);
    assert!(bin.rows.is_empty());

    // Huge line count triggers row cap truncation safely.
    let huge: String = (0..(MAX_SIDE_BY_SIDE_DIFF_ROWS + 50))
        .map(|i| format!("第 {i} 行中文日志记录\n"))
        .collect();
    let huge_diff = compute_side_by_side_diff(b"", huge.as_bytes());
    assert!(!huge_diff.is_binary);
    assert!(huge_diff.truncated);
    assert_eq!(huge_diff.rows.len(), MAX_SIDE_BY_SIDE_DIFF_ROWS);
}

/// Checks the promises of the side-by-side diff that hold for every pair of texts: together,
/// `rows` and `omitted` are each side exactly once and in order, equal rows are equal, no change is
/// passed off as unchanged, and the numbers add up. Returns the diff.
fn checked_side_by_side(old: &str, new: &str) -> super::SideBySideDiff {
    use super::{SideBySideChangeKind as Kind, compute_side_by_side_diff};
    let diff = compute_side_by_side_diff(old.as_bytes(), new.as_bytes());
    let (a, b): (Vec<&str>, Vec<&str>) = (old.lines().collect(), new.lines().collect());
    let (mut l, mut r) = (0, 0);
    let mut omitted = diff.omitted.iter().peekable();
    let (mut missing, mut shown) = (0, 0);
    for i in 0..=diff.rows.len() {
        while let Some(o) = omitted.next_if(|o| o.row == i) {
            assert_eq!((o.left_start, o.right_start), (l + 1, r + 1), "{o:?}");
            if !o.changed {
                assert_eq!(a[l..l + o.left_lines], b[r..r + o.right_lines]);
            }
            missing += usize::from(o.changed);
            l += o.left_lines;
            r += o.right_lines;
        }
        let Some(row) = diff.rows.get(i) else { break };
        if row.left_lineno.is_some() {
            assert_eq!(row.left_lineno, Some(l + 1));
            assert!(a[l].starts_with(row.left_text.as_deref().unwrap()));
            l += 1;
        }
        if row.right_lineno.is_some() {
            assert_eq!(row.right_lineno, Some(r + 1));
            assert!(b[r].starts_with(row.right_text.as_deref().unwrap()));
            r += 1;
        }
        if row.change_kind == Kind::Equal {
            assert_eq!(a[l - 1], b[r - 1]);
        } else {
            shown += 1;
        }
    }
    assert!(omitted.next().is_none());
    assert_eq!((l, r), (a.len(), b.len()));
    assert_eq!(
        (diff.left_total_lines, diff.right_total_lines),
        (a.len(), b.len())
    );
    let changed = diff.added_lines + diff.deleted_lines + diff.modified_lines;
    assert_eq!(changed, shown + diff.omitted_changed_rows);
    let unread = diff.left_unread_bytes + diff.right_unread_bytes;
    assert_eq!(diff.truncated, diff.omitted_changed_rows > 0 || unread > 0);
    assert!(diff.truncated || missing == 0);
    assert!(shown <= super::MAX_SIDE_BY_SIDE_DIFF_ROWS);
    assert!(diff.rows.len() - shown <= super::MAX_SIDE_BY_SIDE_EQUAL_ROWS);
    diff
}

fn numbered(lines: std::ops::Range<usize>) -> String {
    lines.map(|i| format!("line {i}\n")).collect()
}

fn shows(diff: &super::SideBySideDiff, text: &str) -> bool {
    let is = |side: &Option<String>| side.as_deref() == Some(text);
    diff.rows
        .iter()
        .any(|r| is(&r.right_text) || is(&r.left_text))
}

#[test]
fn side_by_side_diff_shows_changes_anywhere_in_a_long_file() {
    // At the end only, far beyond the old limit of 4,000 rows.
    let old = numbered(0..30_000);
    let new = old.replace("line 29990\n", "changed\n");
    let diff = checked_side_by_side(&old, &new);
    assert!(shows(&diff, "changed"));
    assert!(!diff.truncated);
    assert_eq!(diff.omitted.len(), 1);
    assert!(!diff.omitted[0].changed);

    // At both ends.
    let both = new.replace("line 3\n", "first\n");
    let diff = checked_side_by_side(&old, &both);
    assert!(shows(&diff, "first") && shows(&diff, "changed"));
    assert!(!diff.truncated);

    // A long insertion is shortened, not what comes after it.
    let block: String = (0..9_000).map(|i| format!("block {i}\n")).collect();
    let diff = checked_side_by_side(&old, &(block + &new));
    assert!(shows(&diff, "block 0") && shows(&diff, "changed"));
    assert!(diff.truncated);
    assert_eq!(diff.omitted_changed_rows, 9_001 - 4_000);

    // More edits than the old search could follow, which made it report everything as changed.
    let scattered: String = (0..30_000)
        .map(|i| match i % 10 {
            0 => format!("edit {i}\n"),
            _ => format!("line {i}\n"),
        })
        .collect();
    let diff = checked_side_by_side(&old, &scattered);
    assert_eq!(diff.modified_lines, 3_000);
    assert!(shows(&diff, "edit 29990") && !diff.truncated);

    // Nothing changed.
    let diff = checked_side_by_side(&old, &old);
    assert!(!diff.truncated && diff.rows[0].left_lineno == Some(1));
}

#[test]
fn side_by_side_diff_names_what_was_not_compared() {
    // 14 MB, the changes are in the first and in the last line.
    let line = "x".repeat(99);
    let body: String = (0..140_000).map(|i| format!("{i:08}{line}\n")).collect();
    let diff = checked_side_by_side(&format!("a\n{body}b\n"), &format!("c\n{body}d\n"));
    assert!(diff.truncated && diff.left_unread_bytes > 0 && diff.right_unread_bytes > 0);
    assert!(diff.omitted.iter().any(|o| o.changed && o.left_lines > 0));

    // One of them alone is found.
    let diff = checked_side_by_side(&format!("{body}b\n"), &format!("{body}d\n"));
    assert!(shows(&diff, "d") && !diff.truncated);
    let text = |d: &super::SideBySideDiff| -> usize {
        let len = |t: &Option<String>| t.as_ref().map_or(0, String::len);
        d.rows
            .iter()
            .map(|r| len(&r.left_text) + len(&r.right_text))
            .sum()
    };
    assert!(text(&diff) < 5 << 20);

    // A single line longer than everything that is returned.
    let (old, new) = ("中".repeat(4_000_000), "文".repeat(4_000_000));
    let diff = checked_side_by_side(&old, &new);
    assert!(diff.truncated && diff.rows.len() == 1);
    assert_eq!(diff.modified_lines, 1);
}

#[test]
fn side_by_side_diff_accounts_for_every_line_of_random_texts() {
    let mut state = 7u64;
    let mut random = |n: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) as usize % n
    };
    for round in 0..400 {
        let words = 2 + random(40);
        let mut lines: Vec<String> = (0..random(60))
            .map(|_| format!("w{}", random(words)))
            .collect();
        let end = |n| ["", "\n", "\r\n"][n];
        let old = lines.join("\n") + end(random(3));
        for _ in 0..random(12) {
            let at = random(lines.len() + 1);
            if random(2) == 0 || at == lines.len() {
                lines.insert(at, format!("w{}", random(words)));
            } else {
                lines.remove(at);
            }
        }
        let new = lines.join(if round % 5 == 0 { "\r\n" } else { "\n" }) + end(random(3));
        let diff = checked_side_by_side(&old, &new);
        assert!(!diff.truncated && diff.omitted.is_empty());
    }
}

/// `cargo test --release -p epochfs-core --lib side_by_side_cost -- --ignored --nocapture`
#[test]
#[ignore = "measurement"]
fn side_by_side_cost() {
    let mut state = 7u64;
    let mut noise = |lines: usize, words: u64| -> String {
        (0..lines)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                format!("{:x}\n", (state >> 33) % words)
            })
            .collect()
    };
    let body = numbered(0..30_000);
    let huge = numbered(0..5_000_000);
    let cases = [
        (
            "30k lines, last changed",
            body.clone(),
            body.clone() + "z\n",
        ),
        (
            "30k lines, all rewritten",
            body.clone(),
            noise(30_000, 1 << 30),
        ),
        ("60 MB, last changed", huge.clone(), huge + "z\n"),
        (
            "1M different lines",
            noise(1_000_000, 1 << 30),
            noise(1_000_000, 1 << 30),
        ),
        (
            "1M lines of 16 kinds",
            noise(1_000_000, 16),
            noise(1_000_000, 16),
        ),
        (
            "1M lines of 5000 kinds",
            noise(1_000_000, 5000),
            noise(1_000_000, 5000),
        ),
    ];
    for (name, old, new) in cases {
        let start = std::time::Instant::now();
        let diff = super::compute_side_by_side_diff(old.as_bytes(), new.as_bytes());
        let took = start.elapsed();
        let json = serde_json::to_string(&diff).unwrap().len();
        println!(
            "{name}: {took:?}, {} rows, {} KiB, truncated {}",
            diff.rows.len(),
            json / 1024,
            diff.truncated
        );
    }
}

#[test]
fn nul_byte_after_8kib_detected_as_binary_and_compact_myers_backtracks_accurately() {
    use super::{
        ByteSource, DiffSummary, LineEdit, SideBySideChangeKind, TreeEntry, build_added_diff,
        build_both_diff, build_deleted_diff, compute_side_by_side_diff, is_binary_payload,
        myers_ses,
    };
    use crate::model::{BranchId, ContentHash, FileKind, RelPath};

    // 1. Valid UTF-8 prefix > 8 KiB followed by a NUL byte at ~10 KiB must be treated as binary.
    let mut late_nul = "0123456789abcdef\n".repeat(600).into_bytes(); // 10,200 bytes (> 8192)
    assert!(!is_binary_payload(&late_nul));
    let clean_prefix = late_nul.clone();
    late_nul.push(0);
    late_nul.extend_from_slice(b"trailing-valid-utf8\n");
    assert!(std::str::from_utf8(&late_nul).is_ok());
    assert!(is_binary_payload(&late_nul));

    let sbs = compute_side_by_side_diff(&clean_prefix, &late_nul);
    assert!(sbs.is_binary);
    assert!(sbs.rows.is_empty());

    let tmp = tempfile::TempDir::new().unwrap();
    let dir_old = tmp.path().join("old");
    let dir_new = tmp.path().join("new");
    std::fs::create_dir_all(&dir_old).unwrap();
    std::fs::create_dir_all(&dir_new).unwrap();
    std::fs::write(dir_old.join("blob.dat"), &clean_prefix).unwrap();
    std::fs::write(dir_new.join("blob.dat"), &late_nul).unwrap();

    let entry_old = TreeEntry {
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new("blob.dat").unwrap(),
        kind: FileKind::File,
        mode: 0o644,
        size: clean_prefix.len() as u64,
        content_hash: Some(ContentHash::of(&clean_prefix)),
        updated_seq: 1,
    };
    let entry_new = TreeEntry {
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new("blob.dat").unwrap(),
        kind: FileKind::File,
        mode: 0o644,
        size: late_nul.len() as u64,
        content_hash: Some(ContentHash::of(&late_nul)),
        updated_seq: 2,
    };
    let src_old = ByteSource::WorkDir(dir_old);
    let src_new = ByteSource::WorkDir(dir_new);

    let added = build_added_diff(&entry_new, &src_new).unwrap();
    assert!(added.is_binary);
    assert!(
        added
            .patch
            .contains("Binary files /dev/null and b/blob.dat differ")
    );

    let deleted = build_deleted_diff(&entry_old, &src_old).unwrap();
    assert!(!deleted.is_binary);
    let deleted_bin = build_deleted_diff(&entry_new, &src_new).unwrap();
    assert!(deleted_bin.is_binary);

    let mut summary = DiffSummary::default();
    let modified = build_both_diff(&entry_old, &entry_new, &src_old, &src_new, 3, &mut summary)
        .unwrap()
        .unwrap();
    assert!(modified.is_binary);
    assert!(
        modified
            .patch
            .contains("Binary files a/blob.dat and b/blob.dat differ")
    );

    // 2. Compact Myers SES trace reconstructs exact edit script across boundary diagonals.
    let old_lines: Vec<String> = (0..120).map(|i| format!("line-{i}")).collect();
    let mut new_lines = old_lines.clone();
    new_lines.remove(10); // delete at 10 (-d boundary early)
    new_lines.insert(40, "inserted-A".to_string());
    new_lines.insert(41, "inserted-B".to_string());
    new_lines[85] = "replaced-85".to_string();
    new_lines.push("tail-insert".to_string()); // +d boundary

    let old_refs: Vec<&str> = old_lines.iter().map(String::as_str).collect();
    let new_refs: Vec<&str> = new_lines.iter().map(String::as_str).collect();
    let ops = myers_ses(&old_refs, &new_refs, 64).expect("within max_d");

    let mut reconstructed_old = Vec::new();
    let mut reconstructed_new = Vec::new();
    for op in ops {
        match op {
            LineEdit::Equal(s) => {
                reconstructed_old.push(s);
                reconstructed_new.push(s);
            }
            LineEdit::Delete(s) => reconstructed_old.push(s),
            LineEdit::Insert(s) => reconstructed_new.push(s),
        }
    }
    assert_eq!(reconstructed_old, old_refs);
    assert_eq!(reconstructed_new, new_refs);

    let old_blob = old_lines.join("\n");
    let new_blob = new_lines.join("\n");
    let aligned = compute_side_by_side_diff(old_blob.as_bytes(), new_blob.as_bytes());
    assert!(!aligned.is_binary);
    assert_eq!(aligned.deleted_lines, 1);
    assert_eq!(aligned.modified_lines, 1);
    assert_eq!(aligned.added_lines, 3);
    assert!(
        aligned
            .rows
            .iter()
            .any(|r| r.change_kind == SideBySideChangeKind::Modify
                && r.left_text.as_deref() == Some("line-84")
                && r.right_text.as_deref() == Some("replaced-85"))
    );
}

#[test]
fn fork_branch_isolates_writes_between_parent_and_child() {
    use super::*;
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    let parent_file = lower_dir.join("shared.txt");
    fs::write(&parent_file, b"parent-original\n").unwrap();

    let main = BranchId::new("main");
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &main)
            .unwrap();
    }

    fork_branch(
        &state_dir,
        &lower_dir,
        &main,
        &ForkOptions {
            new_branch: "child".to_string(),
            source_rev: "@head".to_string(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        },
    )
    .unwrap();

    let child_file = state_dir.join("forks").join("child").join("shared.txt");
    assert_eq!(fs::read(&child_file).unwrap(), b"parent-original\n");

    // On Unix, CoW hardlinks are broken by `break_hardlink_if_shared` before mutating.
    // On Windows/non-Unix, fork materializes a private copy so even direct in-place writes
    // or metadata changes on the child branch can never pollute the parent branch.
    #[cfg(unix)]
    {
        assert!(fsutil::break_hardlink_if_shared(&child_file).unwrap());
    }
    fs::write(&child_file, b"child-mutated\n").unwrap();

    assert_eq!(
        fs::read(&parent_file).unwrap(),
        b"parent-original\n",
        "modifying forked child branch file must not pollute parent branch"
    );
    assert_eq!(fs::read(&child_file).unwrap(), b"child-mutated\n");
}
