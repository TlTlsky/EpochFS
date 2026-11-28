use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::Duration;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, ContentHash, OpKind, RelPath};
use epochfs_core::version::{HistoryFilter, collect_workspace_stats};
use epochfs_core::wal_meta::{Journal, MetaDb};
use epochfs_linux::fuse_fs::{EpochFuseFs, InterceptConfig, mount_options};

fn fuse_available() -> bool {
    let fuse_ok = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_ok();
    let fusermount_ok = Command::new("fusermount3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    fuse_ok && fusermount_ok
}

fn setup_intercepted_mount(
    root: &Path,
    ws_id: &str,
    coalesce_window: Duration,
    seed_files: &[(&str, &[u8])],
) -> (
    std::path::PathBuf,
    std::path::PathBuf,
    std::path::PathBuf,
    fuser::BackgroundSession,
) {
    let lower = root.join("lower");
    let mnt = root.join("mnt");
    let state_dir = root.join("state");
    fs::create_dir_all(&lower).unwrap();
    fs::create_dir_all(&mnt).unwrap();

    for (rel, bytes) in seed_files {
        let p = lower.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&p, bytes).unwrap();
    }

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let branch_id = BranchId::new("main");
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
        .unwrap();

    let fs_impl = EpochFuseFs::with_interception(
        lower.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id,
            coalesce_window,
        },
    )
    .unwrap();

    let session = fuser::spawn_mount2(fs_impl, &mnt, &mount_options(ws_id)).expect("spawn_mount2");
    (lower, mnt, state_dir, session)
}

#[test]
fn test1_staging_isolation_and_read_your_own_writes() {
    if !fuse_available() {
        eprintln!("skipping test1_staging_isolation_and_read_your_own_writes: FUSE unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t1",
        Duration::from_millis(50),
        &[("doc.txt", b"v1\n")],
    );

    let target = mnt.join("doc.txt");
    let mut writer = OpenOptions::new()
        .read(true)
        .write(true)
        .truncate(true)
        .open(&target)
        .unwrap();
    writer.write_all(b"half-written-v2").unwrap();

    // Same writer handle sees its own uncommitted staged content (read-your-own-writes).
    writer.seek(SeekFrom::Start(0)).unwrap();
    let mut own_buf = String::new();
    writer.read_to_string(&mut own_buf).unwrap();
    assert_eq!(own_buf, "half-written-v2");

    // Concurrent O_RDONLY reader on mountpoint and backing lower_dir still see committed "v1\n".
    assert_eq!(fs::read(&target).unwrap(), b"v1\n");
    assert_eq!(fs::read(lower.join("doc.txt")).unwrap(), b"v1\n");

    // Close writer -> seal promotes staged payload atomically.
    drop(writer);
    assert_eq!(fs::read(&target).unwrap(), b"half-written-v2");
    assert_eq!(fs::read(lower.join("doc.txt")).unwrap(), b"half-written-v2");

    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("doc.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].before_state.content_hash,
        Some(ContentHash::of(b"v1\n"))
    );
    assert_eq!(
        events[0].after_state.content_hash,
        Some(ContentHash::of(b"half-written-v2"))
    );
}

#[test]
fn test2_handle_and_200ms_burst_coalescing() {
    if !fuse_available() {
        eprintln!("skipping test2_handle_and_200ms_burst_coalescing: FUSE unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t2",
        Duration::from_millis(200),
        &[("burst.log", b"init\n")],
    );

    let target = mnt.join("burst.log");

    // Phase A: 10 chunked writes within a single open handle.
    {
        let mut f = OpenOptions::new().append(true).open(&target).unwrap();
        for i in 0..10 {
            write!(f, "c{i}-").unwrap();
        }
    }

    // Phase B: 5 rapid open-append-close loops within the 200ms coalescing window.
    for j in 0..5 {
        let mut f = OpenOptions::new().append(true).open(&target).unwrap();
        write!(f, "r{j}-").unwrap();
    }

    let expected = b"init\nc0-c1-c2-c3-c4-c5-c6-c7-c8-c9-r0-r1-r2-r3-r4-";
    assert_eq!(fs::read(lower.join("burst.log")).unwrap(), expected);

    // Wait slightly past 200ms so background flusher commits while mounted.
    thread::sleep(Duration::from_millis(320));

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("burst.log").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        events.len(),
        1,
        "expected 1 coalesced event, got {events:?}"
    );
    assert_eq!(events[0].op, OpKind::Write);
    assert_eq!(
        events[0].before_state.content_hash,
        Some(ContentHash::of(b"init\n"))
    );
    assert_eq!(
        events[0].after_state.content_hash,
        Some(ContentHash::of(expected))
    );
    assert!(
        events[0].meta.coalesced_count >= 15,
        "expected coalesced_count >= 15, got {}",
        events[0].meta.coalesced_count
    );

    session.join();
}

#[test]
fn test3_static_gcc_binary_capture() {
    if !fuse_available() {
        eprintln!("skipping test3_static_gcc_binary_capture: FUSE unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/static_patcher.c");
    let bin = root.path().join("static_patcher");
    let cc = Command::new("gcc")
        .args(["-std=c11", "-static", "-O2", "-Wall", "-Wextra", "-o"])
        .arg(&bin)
        .arg(&src)
        .output()
        .expect("invoke gcc -static");
    assert!(
        cc.status.success(),
        "gcc -static failed: {}",
        String::from_utf8_lossy(&cc.stderr)
    );

    let (_lower, mnt, state_dir, session) =
        setup_intercepted_mount(root.path(), "t3", Duration::from_millis(200), &[]);

    let payload = b"static-binary-payload-4chunks";
    let target = mnt.join("patched.txt");
    let out = Command::new(&bin)
        .arg(&target)
        .arg(std::str::from_utf8(payload).unwrap())
        .args(["--chunks", "4", "--fsync"])
        .output()
        .expect("run static_patcher");
    assert!(
        out.status.success(),
        "static_patcher failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(fs::read(&target).unwrap(), payload);

    // Live read-only query while mounted (--fsync forced immediate WAL+SQLite commit).
    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("patched.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].op, OpKind::Create);
    assert_eq!(events[0].tool.tool_name, "static_patcher");
    assert_eq!(events[0].tool.exe_basename, "static_patcher");
    assert_eq!(events[0].meta.coalesced_count, 4);
    assert_eq!(
        events[0].after_state.content_hash,
        Some(ContentHash::of(payload))
    );

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert_eq!(cas.get(&ContentHash::of(payload)).unwrap(), payload);

    session.join();
}

#[test]
fn test4_git_protection_and_epochfsignore_bypass() {
    if !fuse_available() {
        eprintln!("skipping test4_git_protection_and_epochfsignore_bypass: FUSE unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (_lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t4",
        Duration::from_millis(50),
        &[("src/lib.rs", b"pub fn one() -> u32 { 1 }\n")],
    );

    // Write bypassed build artifact under target/
    let obj_dir = mnt.join("target/debug/deps");
    fs::create_dir_all(&obj_dir).unwrap();
    let obj_payload = b"ELF-mock-object-bytes";
    fs::write(obj_dir.join("a.o"), obj_payload).unwrap();

    // Update tracked file
    let mut f = File::create(mnt.join("src/lib.rs")).unwrap();
    f.write_all(b"pub fn one() -> u32 { 2 }\n").unwrap();
    f.sync_all().unwrap();
    drop(f);

    // Run real git init/add/commit/fsck inside mountpoint
    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .arg("-C")
            .arg(&mnt)
            .args(args)
            .output()
            .expect("invoke git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&["init", "-q"]);
    run_git(&[
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@local",
        "add",
        "src/lib.rs",
    ]);
    run_git(&[
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@local",
        "commit",
        "-qm",
        "day3",
    ]);
    run_git(&["fsck", "--full", "--strict"]);

    // Wait for coalescer flush then unmount
    thread::sleep(Duration::from_millis(120));
    session.join();

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert!(
        !cas.contains(&ContentHash::of(obj_payload)),
        "bypassed target/ object must not be stored in CAS"
    );

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
    assert!(
        !tree
            .iter()
            .any(|e| e.rel_path.as_str().starts_with("target")
                || e.rel_path.as_str().starts_with(".git")),
        "tree_entries must exclude target/ and .git/: {tree:?}"
    );
    assert!(tree.iter().any(|e| e.rel_path.as_str() == "src/lib.rs"));

    let all_events = db
        .query_history(&HistoryFilter {
            limit: 100,
            ..Default::default()
        })
        .unwrap();
    assert!(
        all_events
            .iter()
            .any(|e| e.op == OpKind::BypassWrite && e.rel_path.as_str() == "target"),
        "expected BypassWrite for target/, got {all_events:?}"
    );
    assert!(
        !all_events
            .iter()
            .any(|e| e.rel_path.as_str().starts_with(".git")),
        ".git/** must never appear in events"
    );

    let stats = collect_workspace_stats(&state_dir, &BranchId::new("main")).unwrap();
    assert!(stats.bypass_events >= 1);
    assert!(stats.bypass_raw_ops >= 1);

    // Extra sanity: read_at on FileExt works on tracked file
    let f = File::open(root.path().join("lower/src/lib.rs")).unwrap();
    let mut buf = [0u8; 3];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 3);
    assert_eq!(&buf, b"pub");
}
