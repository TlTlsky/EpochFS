use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd};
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
        "coalesce",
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
            .any(|e| e.op != OpKind::GitTransition && e.rel_path.as_str().starts_with(".git")),
        "non-GitTransition .git/** events must never appear in events"
    );
    assert!(
        all_events.iter().any(|e| {
            e.op == OpKind::GitTransition
                && e.rel_path.as_str() == ".git/HEAD"
                && e.meta.git_head_before.is_none()
                && e.meta.git_head_after.is_some()
                && e.meta.audit_reason.as_deref().is_some_and(|r| {
                    r.starts_with("git_op=Commit;branch_before=none;branch_after=")
                })
        }),
        "expected GitTransition Commit event for .git/HEAD, got {all_events:?}"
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

fn raw_open(path: &Path, flags: libc::c_int, mode: libc::mode_t) -> io::Result<File> {
    let cpath = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
    // SAFETY: cpath is a valid NUL-terminated path and mode is passed for O_CREAT.
    let fd = unsafe { libc::open(cpath.as_ptr(), flags, mode) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is a freshly opened owned file descriptor.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[test]
fn test5_cross_route_dir_rename_and_open_handle_rerouting() {
    if !fuse_available() {
        eprintln!(
            "skipping test5_cross_route_dir_rename_and_open_handle_rerouting: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) =
        setup_intercepted_mount(root.path(), "t5", Duration::from_millis(50), &[]);

    fs::create_dir_all(mnt.join("target/gen/nested")).unwrap();
    fs::write(mnt.join("target/gen/a.txt"), b"gen-a").unwrap();
    fs::write(mnt.join("target/gen/nested/b.txt"), b"gen-b").unwrap();
    fs::write(mnt.join("target/gen/ignored.o"), b"obj-bytes").unwrap();
    std::os::unix::fs::symlink("a.txt", mnt.join("target/gen/link")).unwrap();

    fs::create_dir_all(mnt.join("src")).unwrap();
    fs::rename(mnt.join("target/gen"), mnt.join("src/gen")).unwrap();

    // Also open a TrackedWritable file, write to it, rename into target/ while open, then close.
    let mut moving = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(mnt.join("src/moving.txt"))
        .unwrap();
    moving.write_all(b"moved-secret-payload").unwrap();
    fs::rename(mnt.join("src/moving.txt"), mnt.join("target/moving.txt")).unwrap();
    drop(moving);

    assert_eq!(
        fs::read(lower.join("target/moving.txt")).unwrap(),
        b"moved-secret-payload"
    );

    thread::sleep(Duration::from_millis(120));
    session.join();

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert!(cas.contains(&ContentHash::of(b"gen-a")));
    assert!(cas.contains(&ContentHash::of(b"gen-b")));
    assert!(!cas.contains(&ContentHash::of(b"obj-bytes")));
    assert!(!cas.contains(&ContentHash::of(b"moved-secret-payload")));

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
    let paths: Vec<&str> = tree.iter().map(|e| e.rel_path.as_str()).collect();
    assert!(paths.contains(&"src/gen"), "missing src/gen: {paths:?}");
    assert!(paths.contains(&"src/gen/a.txt"), "missing a.txt: {paths:?}");
    assert!(
        paths.contains(&"src/gen/nested"),
        "missing nested: {paths:?}"
    );
    assert!(
        paths.contains(&"src/gen/nested/b.txt"),
        "missing b.txt: {paths:?}"
    );
    assert!(paths.contains(&"src/gen/link"), "missing link: {paths:?}");
    assert!(
        !paths.contains(&"src/gen/ignored.o"),
        "ignored.o should stay bypassed: {paths:?}"
    );
    assert!(
        !paths.contains(&"src/moving.txt") && !paths.contains(&"target/moving.txt"),
        "moving.txt should not remain in tree_entries: {paths:?}"
    );
}

#[test]
fn test6_symlink_chmod_eopnotsupp_and_futimens_preserved_across_close() {
    if !fuse_available() {
        eprintln!(
            "skipping test6_symlink_chmod_eopnotsupp_and_futimens_preserved_across_close: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let external_target = root.path().join("external_target.txt");
    fs::write(&external_target, b"outside").unwrap();
    fs::set_permissions(&external_target, fs::Permissions::from_mode(0o600)).unwrap();

    let (lower, mnt, _state_dir, session) =
        setup_intercepted_mount(root.path(), "t6", Duration::from_millis(50), &[]);

    let sym = mnt.join("sym_ext");
    std::os::unix::fs::symlink(&external_target, &sym).unwrap();
    let csym = CString::new(sym.as_os_str().as_bytes()).unwrap();
    // SAFETY: csym is a valid NUL-terminated path.
    let rc = unsafe {
        libc::fchmodat(
            libc::AT_FDCWD,
            csym.as_ptr(),
            0o777,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    assert_eq!(rc, -1);
    let errno = io::Error::last_os_error().raw_os_error();
    assert_eq!(errno, Some(libc::EOPNOTSUPP));
    assert_eq!(
        fs::symlink_metadata(&external_target).unwrap().mode() & 0o777,
        0o600
    );

    // Case 1: futimens after write on a newly created file.
    let f1_path = mnt.join("timed_after.txt");
    let mut f1 = raw_open(
        &f1_path,
        libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
        0o644,
    )
    .unwrap();
    f1.write_all(b"timed-1").unwrap();
    let t1 = [
        libc::timespec {
            tv_sec: 1_700_000_100,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: 1_700_000_555,
            tv_nsec: 0,
        },
    ];
    // SAFETY: f1 is an open fd and t1 has 2 valid timespecs.
    assert_eq!(unsafe { libc::futimens(f1.as_raw_fd(), t1.as_ptr()) }, 0);
    drop(f1);
    assert_eq!(
        fs::symlink_metadata(&f1_path).unwrap().mtime(),
        1_700_000_555
    );
    assert_eq!(
        fs::symlink_metadata(lower.join("timed_after.txt"))
            .unwrap()
            .mtime(),
        1_700_000_555
    );

    // Case 2: futimens before write on a newly created file (POSIX: write advances mtime).
    let f2_path = mnt.join("timed_before.txt");
    let mut f2 = raw_open(
        &f2_path,
        libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
        0o644,
    )
    .unwrap();
    let t2 = [
        libc::timespec {
            tv_sec: 1_700_000_200,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: 1_700_000_777,
            tv_nsec: 0,
        },
    ];
    // SAFETY: f2 is an open fd and t2 has 2 valid timespecs.
    assert_eq!(unsafe { libc::futimens(f2.as_raw_fd(), t2.as_ptr()) }, 0);
    f2.write_all(b"timed-2").unwrap();
    drop(f2);
    assert!(
        fs::symlink_metadata(&f2_path).unwrap().mtime() > 1_700_000_777,
        "write after futimens must advance mnt mtime"
    );
    assert!(
        fs::symlink_metadata(lower.join("timed_before.txt"))
            .unwrap()
            .mtime()
            > 1_700_000_777,
        "write after futimens must advance lower mtime"
    );

    session.join();
}

#[test]
fn test7_create_unlink_before_close_emits_create_then_unlink() {
    if !fuse_available() {
        eprintln!(
            "skipping test7_create_unlink_before_close_emits_create_then_unlink: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (_lower, mnt, state_dir, session) =
        setup_intercepted_mount(root.path(), "t7", Duration::from_millis(200), &[]);

    // 0-byte create + unlink before close
    let p_empty = mnt.join("empty_ephemeral.txt");
    {
        let _f = raw_open(&p_empty, libc::O_RDWR | libc::O_CREAT | libc::O_EXCL, 0o644).unwrap();
        fs::remove_file(&p_empty).unwrap();
    }

    // create + write + unlink + ftruncate before close
    let p_written = mnt.join("written_ephemeral.txt");
    {
        let mut f = raw_open(
            &p_written,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            0o644,
        )
        .unwrap();
        f.write_all(b"ephemeral-payload").unwrap();
        fs::remove_file(&p_written).unwrap();
        f.set_len(5).unwrap();
        let mut buf = [0u8; 5];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 5);
        assert_eq!(&buf, b"ephem");
    }

    thread::sleep(Duration::from_millis(280));
    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    for name in ["empty_ephemeral.txt", "written_ephemeral.txt"] {
        let mut events = db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new(name).unwrap()),
                limit: 20,
                ..Default::default()
            })
            .unwrap();
        events.sort_by_key(|e| e.seq);
        assert_eq!(
            events.len(),
            2,
            "expected [Create, Unlink] for {name}, got {events:?}"
        );
        assert_eq!(events[0].op, OpKind::Create);
        assert_eq!(events[1].op, OpKind::Unlink);
    }

    let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
    assert!(
        !tree
            .iter()
            .any(|e| e.rel_path.as_str() == "empty_ephemeral.txt"
                || e.rel_path.as_str() == "written_ephemeral.txt")
    );
}

#[test]
fn test8_ordwr_mmap_shared_and_dup_fd_after_flush_keep_distinct_cas_objects() {
    if !fuse_available() {
        eprintln!(
            "skipping test8_ordwr_mmap_shared_and_dup_fd_after_flush_keep_distinct_cas_objects: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t8",
        Duration::from_millis(50),
        &[("shared.bin", b"AAAAAAAAAAAAAAAA")],
    );

    let p = mnt.join("shared.bin");
    let f1 = raw_open(&p, libc::O_RDWR, 0).unwrap();
    // SAFETY: dup on a valid open fd.
    let fd2 = unsafe { libc::dup(f1.as_raw_fd()) };
    assert!(fd2 >= 0);
    // SAFETY: fd2 is a freshly duplicated owned fd.
    let f2 = unsafe { File::from_raw_fd(fd2) };

    let len = 16usize;
    // SAFETY: mapping 16 bytes of open O_RDWR fd f1.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            f1.as_raw_fd(),
            0,
        )
    };
    assert_ne!(ptr, libc::MAP_FAILED, "mmap MAP_SHARED failed");
    // SAFETY: ptr points to len writable mapped bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(b"BBBBBBBBBBBBBBBB".as_ptr(), ptr.cast::<u8>(), len);
        assert_eq!(libc::msync(ptr, len, libc::MS_SYNC), 0);
        assert_eq!(libc::munmap(ptr, len), 0);
    }

    // Close f1 -> triggers FUSE flush and seals BBBB... into CAS + promotes lower.
    drop(f1);
    assert_eq!(
        fs::read(lower.join("shared.bin")).unwrap(),
        b"BBBBBBBBBBBBBBBB"
    );

    thread::sleep(Duration::from_millis(120));

    // Write second payload via dup'd fd2, then close.
    assert_eq!(f2.write_at(b"CCCCCCCCCCCCCCCC", 0).unwrap(), 16);
    drop(f2);
    assert_eq!(
        fs::read(lower.join("shared.bin")).unwrap(),
        b"CCCCCCCCCCCCCCCC"
    );

    thread::sleep(Duration::from_millis(120));
    session.join();

    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    assert_eq!(
        cas.get(&ContentHash::of(b"BBBBBBBBBBBBBBBB")).unwrap(),
        b"BBBBBBBBBBBBBBBB"
    );
    assert_eq!(
        cas.get(&ContentHash::of(b"CCCCCCCCCCCCCCCC")).unwrap(),
        b"CCCCCCCCCCCCCCCC"
    );
}

#[test]
fn test9_internal_promote_name_rejected_with_eacces() {
    if !fuse_available() {
        eprintln!("skipping test9_internal_promote_name_rejected_with_eacces: FUSE unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, _state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t9",
        Duration::from_millis(50),
        &[("normal.txt", b"ok")],
    );

    let err_create = File::create(mnt.join(".epochfs-promote.user")).unwrap_err();
    assert_eq!(err_create.raw_os_error(), Some(libc::EACCES));

    let err_mkdir = fs::create_dir(mnt.join(".epochfs-promote.dir")).unwrap_err();
    assert_eq!(err_mkdir.raw_os_error(), Some(libc::EACCES));

    let err_sym =
        std::os::unix::fs::symlink("normal.txt", mnt.join(".epochfs-promote.sym")).unwrap_err();
    assert_eq!(err_sym.raw_os_error(), Some(libc::EACCES));

    let err_ren = fs::rename(mnt.join("normal.txt"), mnt.join(".epochfs-promote.ren")).unwrap_err();
    assert_eq!(err_ren.raw_os_error(), Some(libc::EACCES));

    assert!(!lower.join(".epochfs-promote.user").exists());
    assert!(!lower.join(".epochfs-promote.dir").exists());
    assert!(!lower.join(".epochfs-promote.sym").exists());
    assert!(!lower.join(".epochfs-promote.ren").exists());
    assert!(lower.join("normal.txt").exists());

    session.join();
}

#[test]
fn test10_fork_exec_child_cloexec_flush_does_not_seal_staging() {
    if !fuse_available() {
        eprintln!(
            "skipping test10_fork_exec_child_cloexec_flush_does_not_seal_staging: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t10",
        Duration::from_millis(50),
        &[("doc.txt", b"v1\n"), ("doc_wo.txt", b"v1\n")],
    );

    let target = mnt.join("doc.txt");
    let mut writer = OpenOptions::new()
        .read(true)
        .write(true)
        .truncate(true)
        .open(&target)
        .unwrap();
    writer.write_all(b"half-written").unwrap();

    let target_wo = mnt.join("doc_wo.txt");
    let mut writer_wo = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&target_wo)
        .unwrap();
    writer_wo.write_all(b"half-written-wo").unwrap();

    // Spawning a child triggers fork()+execve() closing inherited O_CLOEXEC fds,
    // which emits FUSE_FLUSH from the child PID. Staging must NOT be sealed.
    let status = Command::new("/bin/true").status().expect("run /bin/true");
    assert!(status.success());

    assert_eq!(fs::read(&target).unwrap(), b"v1\n");
    assert_eq!(fs::read(lower.join("doc.txt")).unwrap(), b"v1\n");
    assert_eq!(fs::read(&target_wo).unwrap(), b"v1\n");
    assert_eq!(fs::read(lower.join("doc_wo.txt")).unwrap(), b"v1\n");

    drop(writer);
    drop(writer_wo);
    assert_eq!(fs::read(&target).unwrap(), b"half-written");
    assert_eq!(fs::read(lower.join("doc.txt")).unwrap(), b"half-written");
    assert_eq!(fs::read(&target_wo).unwrap(), b"half-written-wo");
    assert_eq!(
        fs::read(lower.join("doc_wo.txt")).unwrap(),
        b"half-written-wo"
    );

    thread::sleep(Duration::from_millis(120));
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
        Some(ContentHash::of(b"half-written"))
    );
}

#[test]
fn test11_create_existing_o_trunc_returns_zero_size_and_rdonly_fchmod() {
    if !fuse_available() {
        eprintln!(
            "skipping test11_create_existing_o_trunc_returns_zero_size_and_rdonly_fchmod: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t11",
        Duration::from_millis(50),
        &[
            ("trunc_only.txt", b"existing-non-empty-data"),
            ("trunc_write.txt", b"existing-non-empty-data"),
            ("ro_chmod.txt", b"readonly-content"),
        ],
    );

    // O_WRONLY | O_CREAT | O_TRUNC on existing non-empty file must report size == 0 immediately.
    let p_only = mnt.join("trunc_only.txt");
    let f_only = raw_open(
        &p_only,
        libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC,
        0o644,
    )
    .unwrap();
    assert_eq!(f_only.metadata().unwrap().len(), 0);
    drop(f_only);
    assert_eq!(fs::read(&p_only).unwrap(), b"");
    assert_eq!(fs::read(lower.join("trunc_only.txt")).unwrap(), b"");

    let p_write = mnt.join("trunc_write.txt");
    let mut f_write = raw_open(
        &p_write,
        libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC,
        0o644,
    )
    .unwrap();
    assert_eq!(f_write.metadata().unwrap().len(), 0);
    f_write.write_all(b"short").unwrap();
    drop(f_write);
    assert_eq!(fs::read(&p_write).unwrap(), b"short");
    assert_eq!(fs::read(lower.join("trunc_write.txt")).unwrap(), b"short");

    // fchmod on an O_RDONLY fd succeeds and records OpKind::Chmod.
    let p_ro = mnt.join("ro_chmod.txt");
    let ro = raw_open(&p_ro, libc::O_RDONLY, 0).unwrap();
    let before_mode = ro.metadata().unwrap().mode() & 0o7777;
    // SAFETY: ro is a valid open file descriptor.
    assert_eq!(unsafe { libc::fchmod(ro.as_raw_fd(), 0o750) }, 0);
    assert_eq!(ro.metadata().unwrap().mode() & 0o7777, 0o750);
    drop(ro);
    assert_eq!(
        fs::symlink_metadata(lower.join("ro_chmod.txt"))
            .unwrap()
            .mode()
            & 0o7777,
        0o750
    );

    thread::sleep(Duration::from_millis(120));
    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let chmod_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("ro_chmod.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(chmod_events.len(), 1);
    assert_eq!(chmod_events[0].op, OpKind::Chmod);
    assert_eq!(chmod_events[0].before_state.mode, before_mode);
    assert_eq!(chmod_events[0].after_state.mode, 0o750);
}

#[test]
fn test12_fsync_and_tight_close_stat_consistency_plus_create_write_count() {
    if !fuse_available() {
        eprintln!(
            "skipping test12_fsync_and_tight_close_stat_consistency_plus_create_write_count: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) =
        setup_intercepted_mount(root.path(), "t12", Duration::from_millis(300), &[]);

    // 1. write -> futimens(t1) -> fsync (keeping fd open): both stat(mnt) and fstat(fd) see t1.
    let fsync_path = mnt.join("fsync_timed.txt");
    let mut f = raw_open(
        &fsync_path,
        libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
        0o644,
    )
    .unwrap();
    f.write_all(b"fsync-payload").unwrap();
    let t1 = [
        libc::timespec {
            tv_sec: 1_700_000_111,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: 1_700_000_333,
            tv_nsec: 0,
        },
    ];
    // SAFETY: f is a valid open fd and t1 has 2 valid timespecs.
    assert_eq!(unsafe { libc::futimens(f.as_raw_fd(), t1.as_ptr()) }, 0);
    f.sync_all().unwrap();
    assert_eq!(
        fs::symlink_metadata(&fsync_path).unwrap().mtime(),
        1_700_000_333
    );
    assert_eq!(f.metadata().unwrap().mtime(), 1_700_000_333);
    assert_eq!(
        fs::symlink_metadata(lower.join("fsync_timed.txt"))
            .unwrap()
            .mtime(),
        1_700_000_333
    );
    drop(f);

    // 2. Tight loop (no sleep): write -> futimens(t_i) -> close -> symlink_metadata must always see t_i.
    let tight_path = mnt.join("tight_loop.txt");
    for i in 0..20_i64 {
        let mut fh = raw_open(
            &tight_path,
            libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
            0o644,
        )
        .unwrap();
        write!(fh, "iter-{i}").unwrap();
        let ts_sec = 1_700_001_000 + i;
        let ts = [
            libc::timespec {
                tv_sec: ts_sec,
                tv_nsec: 0,
            },
            libc::timespec {
                tv_sec: ts_sec,
                tv_nsec: 0,
            },
        ];
        // SAFETY: fh is a valid open fd and ts has 2 valid timespecs.
        assert_eq!(unsafe { libc::futimens(fh.as_raw_fd(), ts.as_ptr()) }, 0);
        drop(fh);
        assert_eq!(
            fs::symlink_metadata(&tight_path).unwrap().mtime(),
            ts_sec,
            "tight loop iteration {i} saw stale mtime"
        );
    }

    // 3a. create + single write + close => Create event with coalesced_count == 1.
    let create_one = mnt.join("create_one.txt");
    {
        let mut f1 = raw_open(
            &create_one,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            0o644,
        )
        .unwrap();
        f1.write_all(b"one").unwrap();
    }
    thread::sleep(Duration::from_millis(450));

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let one_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("create_one.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(one_events.len(), 1);
    assert_eq!(one_events[0].op, OpKind::Create);
    assert_eq!(one_events[0].meta.coalesced_count, 1);

    // 3b. create + 1 write + close, then another write in the same window => coalesced_count == 2.
    let create_two = mnt.join("create_two.txt");
    {
        let mut f2 = raw_open(
            &create_two,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            0o644,
        )
        .unwrap();
        f2.write_all(b"first").unwrap();
    }
    {
        let mut f2_append = OpenOptions::new().append(true).open(&create_two).unwrap();
        f2_append.write_all(b"-second").unwrap();
    }

    session.join();

    let db_after = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let two_events = db_after
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("create_two.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(two_events.len(), 1);
    assert_eq!(two_events[0].op, OpKind::Create);
    assert_eq!(two_events[0].meta.coalesced_count, 2);
}

#[test]
fn test13_path_truncate_with_open_dirty_handle_and_write_only_modes() {
    if !fuse_available() {
        eprintln!(
            "skipping test13_path_truncate_with_open_dirty_handle_and_write_only_modes: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) =
        setup_intercepted_mount(root.path(), "t13", Duration::from_millis(50), &[]);

    // Scenario A1: open O_RDWR dirty -> path truncate(4) -> write("!") at offset 4 -> close.
    let mnt_rw = mnt.join("trunc_dirty_write.txt");
    {
        let mut f = raw_open(&mnt_rw, libc::O_RDWR | libc::O_CREAT | libc::O_EXCL, 0o644).unwrap();
        f.write_all(b"0123456789").unwrap();
        nix::unistd::truncate(&mnt_rw, 4).unwrap();
        assert_eq!(f.write_at(b"!", 4).unwrap(), 1);
    }
    assert_eq!(fs::read(&mnt_rw).unwrap(), b"0123!");
    assert_eq!(
        fs::read(lower.join("trunc_dirty_write.txt")).unwrap(),
        b"0123!"
    );

    // Scenario A2: open O_RDWR dirty -> write("0123456789") -> path truncate(4) -> close.
    let mnt_close = mnt.join("trunc_dirty_close.txt");
    {
        let mut f = raw_open(
            &mnt_close,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            0o644,
        )
        .unwrap();
        f.write_all(b"0123456789").unwrap();
        nix::unistd::truncate(&mnt_close, 4).unwrap();
    }
    assert_eq!(fs::read(&mnt_close).unwrap(), b"0123");
    assert_eq!(
        fs::read(lower.join("trunc_dirty_close.txt")).unwrap(),
        b"0123"
    );

    // Scenario B1: O_WRONLY | O_CREAT 0o200 -> write -> close -> O_APPEND -> O_TRUNC -> chmod 0o644.
    let p200 = mnt.join("mode200.txt");
    {
        let mut f = raw_open(&p200, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL, 0o200).unwrap();
        f.write_all(b"secret").unwrap();
    }
    {
        let mut f = raw_open(&p200, libc::O_WRONLY | libc::O_APPEND, 0).unwrap();
        f.write_all(b"-more").unwrap();
    }
    {
        let mut f = raw_open(&p200, libc::O_WRONLY | libc::O_TRUNC, 0).unwrap();
        f.write_all(b"reset").unwrap();
    }
    fs::set_permissions(&p200, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(fs::read(&p200).unwrap(), b"reset");
    assert_eq!(fs::read(lower.join("mode200.txt")).unwrap(), b"reset");

    // Scenario B1b: path truncate(0) on a 0o200 file.
    let p200_trunc = mnt.join("mode200_trunc0.txt");
    {
        let mut f = raw_open(
            &p200_trunc,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o200,
        )
        .unwrap();
        f.write_all(b"nonempty").unwrap();
    }
    nix::unistd::truncate(&p200_trunc, 0).unwrap();
    fs::set_permissions(&p200_trunc, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(fs::read(&p200_trunc).unwrap(), b"");
    assert_eq!(fs::read(lower.join("mode200_trunc0.txt")).unwrap(), b"");

    // Scenario B1c: non-empty 0o200 shrink truncate(4) + O_WRONLY | O_APPEND "!" -> chmod 0o644 -> "0123!".
    let p200_shrink = mnt.join("mode200_shrink.txt");
    {
        let mut f = raw_open(
            &p200_shrink,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o200,
        )
        .unwrap();
        f.write_all(b"0123456789").unwrap();
    }
    nix::unistd::truncate(&p200_shrink, 4).unwrap();
    {
        let mut f = raw_open(&p200_shrink, libc::O_WRONLY | libc::O_APPEND, 0).unwrap();
        f.write_all(b"!").unwrap();
    }
    fs::set_permissions(&p200_shrink, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(fs::read(&p200_shrink).unwrap(), b"0123!");
    assert_eq!(
        fs::read(lower.join("mode200_shrink.txt")).unwrap(),
        b"0123!"
    );

    // Scenario B1d: empty 0o200 zero-extend truncate(5) + O_WRONLY | O_APPEND "x" -> chmod 0o644 -> b"\0\0\0\0\0x".
    let p200_ext = mnt.join("mode200_extend.txt");
    {
        let _f = raw_open(
            &p200_ext,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o200,
        )
        .unwrap();
    }
    nix::unistd::truncate(&p200_ext, 5).unwrap();
    {
        let mut f = raw_open(&p200_ext, libc::O_WRONLY | libc::O_APPEND, 0).unwrap();
        f.write_all(b"x").unwrap();
    }
    fs::set_permissions(&p200_ext, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(fs::read(&p200_ext).unwrap(), b"\0\0\0\0\0x");
    assert_eq!(
        fs::read(lower.join("mode200_extend.txt")).unwrap(),
        b"\0\0\0\0\0x"
    );

    // Scenario B1e: O_RDWR readable file -> fchmod(fd, 0o200) -> write("fchmod-200") -> fsync(fd) -> fstat(fd).
    let p_fchmod = mnt.join("fchmod200.txt");
    {
        let mut f = raw_open(
            &p_fchmod,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            0o644,
        )
        .unwrap();
        f.write_all(b"init").unwrap();
    }
    {
        let mut f = raw_open(&p_fchmod, libc::O_RDWR, 0).unwrap();
        f.set_permissions(fs::Permissions::from_mode(0o200))
            .unwrap();
        f.write_all(b"fchmod-200").unwrap();
        f.sync_all().unwrap();
        let meta = f.metadata().unwrap();
        assert_eq!(meta.len(), 10);
        assert_eq!(meta.mode() & 0o7777, 0o200);
        assert_eq!(meta.nlink(), 1);
    }
    fs::set_permissions(&p_fchmod, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(fs::read(&p_fchmod).unwrap(), b"fchmod-200");
    assert_eq!(
        fs::read(lower.join("fchmod200.txt")).unwrap(),
        b"fchmod-200"
    );

    // Scenario B2: O_RDWR | O_CREAT 0o000 -> write -> same-handle read_at -> close -> chmod 0o600.
    let p000 = mnt.join("mode000.txt");
    {
        let mut f = raw_open(&p000, libc::O_RDWR | libc::O_CREAT | libc::O_EXCL, 0o000).unwrap();
        f.write_all(b"zero-mode").unwrap();
        let mut buf = [0u8; 9];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 9);
        assert_eq!(&buf, b"zero-mode");
    }
    fs::set_permissions(&p000, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(fs::read(&p000).unwrap(), b"zero-mode");
    assert_eq!(fs::read(lower.join("mode000.txt")).unwrap(), b"zero-mode");

    thread::sleep(Duration::from_millis(120));
    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

    // Verify Scenario A2 history: [Create("0123456789"), Truncate(10 -> 4)]
    let mut close_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("trunc_dirty_close.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    close_events.sort_by_key(|e| e.seq);
    assert_eq!(
        close_events.len(),
        2,
        "expected [Create, Truncate], got {close_events:?}"
    );
    assert_eq!(close_events[0].op, OpKind::Create);
    assert_eq!(close_events[0].after_state.size, 10);
    assert_eq!(
        close_events[0].after_state.content_hash,
        Some(ContentHash::of(b"0123456789"))
    );
    assert_eq!(close_events[1].op, OpKind::Truncate);
    assert_eq!(close_events[1].before_state, close_events[0].after_state);
    assert_eq!(close_events[1].after_state.size, 4);
    assert_eq!(
        close_events[1].after_state.content_hash,
        Some(ContentHash::of(b"0123"))
    );

    // Verify Scenario A1 history: [Create("0123456789"), Truncate(10 -> 4), Write(4 -> 5, "0123!")]
    let mut write_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("trunc_dirty_write.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    write_events.sort_by_key(|e| e.seq);
    assert_eq!(
        write_events.len(),
        3,
        "expected [Create, Truncate, Write], got {write_events:?}"
    );
    assert_eq!(write_events[0].op, OpKind::Create);
    assert_eq!(write_events[1].op, OpKind::Truncate);
    assert_eq!(write_events[1].before_state, write_events[0].after_state);
    assert_eq!(write_events[2].op, OpKind::Write);
    assert_eq!(write_events[2].before_state, write_events[1].after_state);
    assert_eq!(
        write_events[2].after_state.content_hash,
        Some(ContentHash::of(b"0123!"))
    );

    // Verify Scenario B events & CAS hashes.
    let mut p200_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("mode200.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    p200_events.sort_by_key(|e| e.seq);
    assert_eq!(
        p200_events.len(),
        4,
        "expected [Create, Write(append), Write(trunc), Chmod], got {p200_events:?}"
    );
    assert_eq!(p200_events[0].op, OpKind::Create);
    assert_eq!(
        p200_events[0].after_state.content_hash,
        Some(ContentHash::of(b"secret"))
    );
    assert_eq!(p200_events[1].op, OpKind::Write);
    assert_eq!(p200_events[1].before_state, p200_events[0].after_state);
    assert_eq!(
        p200_events[1].after_state.content_hash,
        Some(ContentHash::of(b"secret-more"))
    );
    assert_eq!(p200_events[2].op, OpKind::Write);
    assert_eq!(p200_events[2].before_state, p200_events[1].after_state);
    assert_eq!(
        p200_events[2].after_state.content_hash,
        Some(ContentHash::of(b"reset"))
    );
    assert_eq!(p200_events[3].op, OpKind::Chmod);
    assert_eq!(p200_events[3].before_state, p200_events[2].after_state);
    assert_eq!(p200_events[3].after_state.mode, 0o644);
    assert_eq!(cas.get(&ContentHash::of(b"reset")).unwrap(), b"reset");

    let mut p000_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("mode000.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    p000_events.sort_by_key(|e| e.seq);
    assert_eq!(p000_events.len(), 2);
    assert_eq!(p000_events[0].op, OpKind::Create);
    assert_eq!(
        p000_events[0].after_state.content_hash,
        Some(ContentHash::of(b"zero-mode"))
    );
    assert_eq!(p000_events[1].op, OpKind::Chmod);
    assert_eq!(p000_events[1].after_state.mode, 0o600);
    assert_eq!(
        cas.get(&ContentHash::of(b"zero-mode")).unwrap(),
        b"zero-mode"
    );

    // Verify Scenario B1c history & CAS objects.
    let mut p200_shrink_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("mode200_shrink.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    p200_shrink_events.sort_by_key(|e| e.seq);
    assert_eq!(
        p200_shrink_events.len(),
        4,
        "expected [Create, Truncate, Write, Chmod], got {p200_shrink_events:?}"
    );
    assert_eq!(p200_shrink_events[0].op, OpKind::Create);
    assert_eq!(
        p200_shrink_events[0].after_state.content_hash,
        Some(ContentHash::of(b"0123456789"))
    );
    assert_eq!(p200_shrink_events[1].op, OpKind::Truncate);
    assert_eq!(
        p200_shrink_events[1].before_state,
        p200_shrink_events[0].after_state
    );
    assert_eq!(p200_shrink_events[1].after_state.size, 4);
    assert_eq!(p200_shrink_events[1].after_state.mode, 0o200);
    assert_eq!(
        p200_shrink_events[1].after_state.content_hash,
        Some(ContentHash::of(b"0123"))
    );
    assert_eq!(p200_shrink_events[2].op, OpKind::Write);
    assert_eq!(
        p200_shrink_events[2].before_state,
        p200_shrink_events[1].after_state
    );
    assert_eq!(
        p200_shrink_events[2].after_state.content_hash,
        Some(ContentHash::of(b"0123!"))
    );
    assert_eq!(p200_shrink_events[3].op, OpKind::Chmod);
    assert_eq!(p200_shrink_events[3].after_state.mode, 0o644);
    assert_eq!(cas.get(&ContentHash::of(b"0123")).unwrap(), b"0123");
    assert_eq!(cas.get(&ContentHash::of(b"0123!")).unwrap(), b"0123!");

    // Verify Scenario B1d history & CAS objects.
    let mut p200_ext_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("mode200_extend.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    p200_ext_events.sort_by_key(|e| e.seq);
    assert_eq!(
        p200_ext_events.len(),
        4,
        "expected [Create, Truncate, Write, Chmod], got {p200_ext_events:?}"
    );
    assert_eq!(p200_ext_events[0].op, OpKind::Create);
    assert_eq!(p200_ext_events[0].after_state.size, 0);
    assert_eq!(p200_ext_events[1].op, OpKind::Truncate);
    assert_eq!(
        p200_ext_events[1].before_state,
        p200_ext_events[0].after_state
    );
    assert_eq!(p200_ext_events[1].after_state.size, 5);
    assert_eq!(p200_ext_events[1].after_state.mode, 0o200);
    assert_eq!(
        p200_ext_events[1].after_state.content_hash,
        Some(ContentHash::of(b"\0\0\0\0\0"))
    );
    assert_eq!(p200_ext_events[2].op, OpKind::Write);
    assert_eq!(
        p200_ext_events[2].before_state,
        p200_ext_events[1].after_state
    );
    assert_eq!(
        p200_ext_events[2].after_state.content_hash,
        Some(ContentHash::of(b"\0\0\0\0\0x"))
    );
    assert_eq!(p200_ext_events[3].op, OpKind::Chmod);
    assert_eq!(p200_ext_events[3].after_state.mode, 0o644);
    assert_eq!(
        cas.get(&ContentHash::of(b"\0\0\0\0\0")).unwrap(),
        b"\0\0\0\0\0"
    );
    assert_eq!(
        cas.get(&ContentHash::of(b"\0\0\0\0\0x")).unwrap(),
        b"\0\0\0\0\0x"
    );

    // Verify Scenario B1e history & CAS object.
    let mut fchmod_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("fchmod200.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    fchmod_events.sort_by_key(|e| e.seq);
    assert_eq!(
        fchmod_events.len(),
        4,
        "expected [Create, Chmod(0o200), Write(fchmod-200), Chmod(0o644)], got {fchmod_events:?}"
    );
    assert_eq!(fchmod_events[0].op, OpKind::Create);
    assert_eq!(fchmod_events[1].op, OpKind::Chmod);
    assert_eq!(fchmod_events[1].after_state.mode, 0o200);
    assert_eq!(fchmod_events[2].op, OpKind::Write);
    assert_eq!(fchmod_events[2].before_state, fchmod_events[1].after_state);
    assert_eq!(fchmod_events[2].after_state.size, 10);
    assert_eq!(fchmod_events[2].after_state.mode, 0o200);
    assert_eq!(
        fchmod_events[2].after_state.content_hash,
        Some(ContentHash::of(b"fchmod-200"))
    );
    assert_eq!(fchmod_events[3].op, OpKind::Chmod);
    assert_eq!(fchmod_events[3].after_state.mode, 0o644);
    assert_eq!(
        cas.get(&ContentHash::of(b"fchmod-200")).unwrap(),
        b"fchmod-200"
    );
}

#[test]
fn test14_cross_route_rename_exchange_returns_exdev() {
    if !fuse_available() {
        eprintln!("skipping test14_cross_route_rename_exchange_returns_exdev: FUSE unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t14",
        Duration::from_millis(50),
        &[("src/tracked.txt", b"tracked-payload")],
    );

    fs::create_dir_all(mnt.join("target")).unwrap();
    let tracked = mnt.join("src/tracked.txt");
    let bypassed = mnt.join("target/bypassed.txt");
    fs::write(&bypassed, b"bypassed-payload").unwrap();

    let err_fwd = nix::fcntl::renameat2(
        None,
        &tracked,
        None,
        &bypassed,
        nix::fcntl::RenameFlags::RENAME_EXCHANGE,
    )
    .unwrap_err();
    assert_eq!(err_fwd, nix::errno::Errno::EXDEV);

    let err_rev = nix::fcntl::renameat2(
        None,
        &bypassed,
        None,
        &tracked,
        nix::fcntl::RenameFlags::RENAME_EXCHANGE,
    )
    .unwrap_err();
    assert_eq!(err_rev, nix::errno::Errno::EXDEV);

    assert_eq!(fs::read(&tracked).unwrap(), b"tracked-payload");
    assert_eq!(fs::read(&bypassed).unwrap(), b"bypassed-payload");
    assert_eq!(
        fs::read(lower.join("src/tracked.txt")).unwrap(),
        b"tracked-payload"
    );
    assert_eq!(
        fs::read(lower.join("target/bypassed.txt")).unwrap(),
        b"bypassed-payload"
    );

    thread::sleep(Duration::from_millis(120));
    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
    let tracked_entry = tree
        .iter()
        .find(|e| e.rel_path.as_str() == "src/tracked.txt")
        .expect("src/tracked.txt must remain in tree_entries");
    assert_eq!(
        tracked_entry.content_hash,
        Some(ContentHash::of(b"tracked-payload"))
    );
    assert!(
        !tree
            .iter()
            .any(|e| e.rel_path.as_str() == "target/bypassed.txt"),
        "target/bypassed.txt must not enter tree_entries: {tree:?}"
    );

    let tracked_events = db
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("src/tracked.txt").unwrap()),
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    assert!(
        tracked_events.is_empty(),
        "failed cross-route RENAME_EXCHANGE must not emit history events: {tracked_events:?}"
    );
}

#[test]
fn test15_same_session_concurrent_o_append_preserves_all_lines_without_conflicts() {
    use epochfs_core::model::ConflictStatusFilter;

    if !fuse_available() {
        eprintln!(
            "skipping test15_same_session_concurrent_o_append_preserves_all_lines_without_conflicts: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let (lower, mnt, state_dir, session) = setup_intercepted_mount(
        root.path(),
        "t15",
        Duration::from_millis(100),
        &[("append_shared.log", b"init\n")],
    );

    let target = mnt.join("append_shared.log");
    let mut expected = String::from("init\n");

    for round in 0..5usize {
        let mut h1 = OpenOptions::new().append(true).open(&target).unwrap();
        let mut h2 = OpenOptions::new().append(true).open(&target).unwrap();

        let l1 = format!("round-{round}-handle-1\n");
        let l2 = format!("round-{round}-handle-2\n");

        h1.write_all(l1.as_bytes()).unwrap();
        h2.write_all(l2.as_bytes()).unwrap();
        expected.push_str(&l1);
        expected.push_str(&l2);
        if round == 3 {
            // A further append on h1 after h2's write must still land last (#5).
            let l3 = format!("round-{round}-handle-1-again\n");
            h1.write_all(l3.as_bytes()).unwrap();
            expected.push_str(&l3);
        }

        // Append order follows write(2) order regardless of close order (#5).
        if round % 2 == 0 {
            drop(h1);
            drop(h2);
        } else {
            drop(h2);
            drop(h1);
        }

        assert_eq!(
            fs::read_to_string(&target).unwrap(),
            expected,
            "mount content mismatch at round {round}"
        );
        assert_eq!(
            fs::read_to_string(lower.join("append_shared.log")).unwrap(),
            expected,
            "lower content mismatch at round {round}"
        );
    }

    thread::sleep(Duration::from_millis(180));
    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let conflicts = db
        .list_conflicts(None, ConflictStatusFilter::All, None)
        .unwrap();
    assert!(
        conflicts.is_empty(),
        "expected zero conflicts for same-session O_APPEND, got {conflicts:?}"
    );
    for entry in fs::read_dir(&lower).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !name.contains(".epochfs-conflict."),
            "unexpected conflict sidecar in lower_dir: {name}"
        );
    }
}

#[test]
fn test16_same_session_independent_handles_keep_fsynced_positional_writes() {
    use epochfs_core::model::ConflictStatusFilter;

    if !fuse_available() {
        eprintln!(
            "skipping test16_same_session_independent_handles_keep_fsynced_positional_writes: FUSE unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let seeds: [(&str, &[u8]); 5] = [
        ("closed.txt", b"00000000"),
        ("held.txt", b"00000000"),
        ("trunc.txt", b"00000000"),
        ("reopen.txt", b"00000000"),
        ("dup.txt", b"00000000"),
    ];
    let (lower, mnt, state_dir, session) =
        setup_intercepted_mount(root.path(), "t16", Duration::from_millis(200), &seeds);
    let rw = |name: &str| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt.join(name))
            .unwrap()
    };
    let check = |name: &str, expected: &[u8]| {
        assert_eq!(fs::read(mnt.join(name)).unwrap(), expected, "mount {name}");
        assert_eq!(
            fs::read(lower.join(name)).unwrap(),
            expected,
            "lower {name}"
        );
    };

    // #9: `a` writes + fsyncs + closes before the independently opened `b` writes.
    let a = rw("closed.txt");
    let b = rw("closed.txt");
    a.write_all_at(b"AAAA", 0).unwrap();
    a.sync_all().unwrap();
    assert_eq!(fs::read(mnt.join("closed.txt")).unwrap(), b"AAAA0000");
    drop(a);
    b.write_all_at(b"BBBB", 4).unwrap();
    b.sync_all().unwrap();
    drop(b);
    check("closed.txt", b"AAAABBBB");

    // `a` stays open until `b` has synced.
    let a = rw("held.txt");
    let b = rw("held.txt");
    a.write_all_at(b"AAAA", 0).unwrap();
    a.sync_all().unwrap();
    b.write_all_at(b"BBBB", 4).unwrap();
    b.sync_all().unwrap();
    drop(a);
    drop(b);
    check("held.txt", b"AAAABBBB");

    // `a` truncates to 3 bytes and syncs; `b` then rewrites one byte.
    let a = rw("trunc.txt");
    let b = rw("trunc.txt");
    a.set_len(3).unwrap();
    a.sync_all().unwrap();
    drop(a);
    b.write_all_at(b"X", 1).unwrap();
    b.sync_all().unwrap();
    drop(b);
    check("trunc.txt", b"0X0");

    // Controls: `b` reopened after `a` closed, and `b = dup(a)`.
    let a = rw("reopen.txt");
    a.write_all_at(b"AAAA", 0).unwrap();
    a.sync_all().unwrap();
    drop(a);
    let b = rw("reopen.txt");
    b.write_all_at(b"BBBB", 4).unwrap();
    b.sync_all().unwrap();
    drop(b);
    check("reopen.txt", b"AAAABBBB");

    let a = rw("dup.txt");
    let b = a.try_clone().unwrap();
    a.write_all_at(b"AAAA", 0).unwrap();
    a.sync_all().unwrap();
    drop(a);
    b.write_all_at(b"BBBB", 4).unwrap();
    b.sync_all().unwrap();
    drop(b);
    check("dup.txt", b"AAAABBBB");

    thread::sleep(Duration::from_millis(300));
    session.join();

    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let conflicts = db
        .list_conflicts(None, ConflictStatusFilter::All, None)
        .unwrap();
    assert!(
        conflicts.is_empty(),
        "same-session handles must not conflict: {conflicts:?}"
    );
    let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
    for (name, expected) in [
        ("closed.txt", &b"AAAABBBB"[..]),
        ("held.txt", b"AAAABBBB"),
        ("trunc.txt", b"0X0"),
    ] {
        let entry = tree
            .iter()
            .find(|e| e.rel_path.as_str() == name)
            .unwrap_or_else(|| panic!("{name} missing from tree_entries"));
        assert_eq!(
            entry.content_hash,
            Some(ContentHash::of(expected)),
            "{name}"
        );
    }
}

#[test]
fn test_e10_open_rdonly_trunc_aligns_with_linux_ext4_across_cache_policies() {
    use epochfs_core::model::{ActorId, ConflictMode, SessionId};
    use epochfs_core::readset::{ClaimStatus, readset_status};
    use epochfs_linux::mount::{
        DaemonRequest, DaemonResponse, TtlPolicy, build_multiview_probe,
        run_mount_multiview_with_ttl_policy, send_daemon_request, unmount,
    };
    use std::time::Instant;

    if !fuse_available() {
        eprintln!("skipping test_e10_open_rdonly_trunc: FUSE unavailable");
        return;
    }

    let raw_open = |p: &Path, flags: i32| -> io::Result<File> {
        let c = CString::new(p.as_os_str().as_bytes()).unwrap();
        // SAFETY: valid NUL-terminated path, non-creating open flags.
        let fd = unsafe { libc::open(c.as_ptr(), flags) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: fresh owned fd returned by libc::open.
            Ok(unsafe { File::from_raw_fd(fd) })
        }
    };

    let configs = [
        ("ttl0_c0", 0u64, 0u64, TtlPolicy::Fixed),
        ("ttl1000_c200", 1000u64, 200u64, TtlPolicy::Fixed),
        ("adaptive_c200", 0u64, 200u64, TtlPolicy::Adaptive),
    ];

    for (tag, ttl_ms, coalesce_ms, policy) in configs {
        let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let lower = root.path().join("lower");
        let mnt = root.path().join("mnt");
        let state_dir = root.path().join("state");
        let runtime_dir = root.path().join("runtime");
        let ready = root.path().join("ready");
        for d in [&lower, &mnt, &state_dir, &runtime_dir] {
            fs::create_dir_all(d).unwrap();
        }
        fs::create_dir_all(lower.join("target")).unwrap();
        fs::write(lower.join("doc.txt"), b"abc").unwrap();
        fs::write(lower.join("ro.txt"), b"abc").unwrap();
        fs::set_permissions(lower.join("ro.txt"), fs::Permissions::from_mode(0o444)).unwrap();
        fs::write(lower.join("ctrl.txt"), b"abc").unwrap();
        fs::write(lower.join("target/byp.bin"), b"abc").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &BranchId::new("main"))
            .unwrap();

        let (probe, callbacks) = build_multiview_probe(&mnt, Some(runtime_dir), None).unwrap();
        let (lower_bg, mnt_bg, state_bg, ready_bg) =
            (lower.clone(), mnt.clone(), state_dir.clone(), ready.clone());
        let daemon = thread::spawn(move || {
            run_mount_multiview_with_ttl_policy(
                &lower_bg,
                &mnt_bg,
                "e10-ws",
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_millis(coalesce_ms),
                },
                probe,
                callbacks,
                ConflictMode::Sidecar,
                true,
                Duration::from_millis(ttl_ms),
                policy,
            )
        });
        struct MountGuard {
            mnt: std::path::PathBuf,
            daemon: Option<thread::JoinHandle<epochfs_core::model::Result<()>>>,
        }
        impl MountGuard {
            fn stop(mut self) {
                if let Some(d) = self.daemon.take() {
                    unmount(&self.mnt).unwrap();
                    d.join().unwrap().unwrap();
                }
            }
        }
        impl Drop for MountGuard {
            fn drop(&mut self) {
                if let Some(d) = self.daemon.take() {
                    let _ = unmount(&self.mnt);
                    let _ = d.join();
                }
            }
        }
        let guard = MountGuard {
            mnt: mnt.clone(),
            daemon: Some(daemon),
        };
        let start = Instant::now();
        while !ready.exists() {
            assert!(
                !guard.daemon.as_ref().unwrap().is_finished(),
                "{tag}: daemon exited early"
            );
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "{tag}: mount timeout"
            );
            thread::sleep(Duration::from_millis(10));
        }

        let create_view = |id: &str| {
            let resp = send_daemon_request(
                &state_dir,
                &DaemonRequest::CreateView {
                    view_id: Some(id.to_string()),
                    mountpoint: root.path().join(format!("mnt_{id}")),
                    actor_id: ActorId::new(format!("agent:{id}")),
                    session_id: SessionId::new(format!("{id}-s")),
                },
            )
            .unwrap();
            match resp {
                DaemonResponse::ViewCreated { view } => view.mountpoint,
                other => panic!("{tag}: CreateView failed: {other:?}"),
            }
        };
        let view_a = create_view("va");
        let view_b = create_view("vb");

        // Warm attr & page cache on both views and bind ReadSet on view_b.
        assert_eq!(fs::read(view_a.join("doc.txt")).unwrap(), b"abc", "{tag}");
        assert_eq!(fs::read(view_b.join("doc.txt")).unwrap(), b"abc", "{tag}");
        assert_eq!(
            fs::read(view_b.join("target/byp.bin")).unwrap(),
            b"abc",
            "{tag}"
        );

        // 1. Tracked `O_RDONLY | O_TRUNC` on `"abc"`.
        let mut f = raw_open(&view_a.join("doc.txt"), libc::O_RDONLY | libc::O_TRUNC)
            .unwrap_or_else(|e| panic!("{tag}: O_RDONLY|O_TRUNC failed: {e}"));
        let mut read_back = Vec::new();
        f.read_to_end(&mut read_back).unwrap();
        assert_eq!(
            read_back, b"",
            "{tag}: fd read must be empty after O_RDONLY|O_TRUNC"
        );
        let write_err = f
            .write_all(b"nope")
            .expect_err("write to O_RDONLY|O_TRUNC fd must fail with EBADF");
        assert_eq!(write_err.raw_os_error(), Some(libc::EBADF), "{tag}");
        assert_eq!(
            f.metadata().unwrap().len(),
            0,
            "{tag}: fstat len during mount"
        );
        assert_eq!(
            fs::metadata(view_a.join("doc.txt")).unwrap().len(),
            0,
            "{tag}: same-view stat len during mount"
        );
        assert_eq!(
            fs::metadata(lower.join("doc.txt")).unwrap().len(),
            0,
            "{tag}: lower disk len during mount"
        );
        // Before view_b re-reads `doc.txt`, its earlier ReadSet for `"abc"` must already be Stale!
        let flushed = send_daemon_request(&state_dir, &DaemonRequest::FlushReadSets).unwrap();
        assert!(matches!(flushed, DaemonResponse::Flushed));
        {
            let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
            let rs = readset_status(
                &db,
                Some(&SessionId::new("vb-s")),
                &BranchId::new("main"),
                false,
            )
            .unwrap();
            let stale_abc = rs
                .iter()
                .find(|e| {
                    e.rel_path.as_str() == "doc.txt" && e.content_hash == ContentHash::of(b"abc")
                })
                .unwrap_or_else(|| panic!("{tag}: missing view_b ReadSet for abc: {rs:?}"));
            assert_eq!(stale_abc.status, ClaimStatus::Stale, "{tag}");
        }

        // Cross-view must immediately see truncated empty content (page cache & attr invalidated),
        // and re-reading rebinds view_b's ReadSet to Fresh empty content.
        assert_eq!(
            fs::read(view_b.join("doc.txt")).unwrap(),
            b"",
            "{tag}: cross-view read stale after O_RDONLY|O_TRUNC"
        );
        assert_eq!(
            fs::metadata(view_b.join("doc.txt")).unwrap().len(),
            0,
            "{tag}: cross-view stat stale after O_RDONLY|O_TRUNC"
        );
        drop(f);
        let flushed = send_daemon_request(&state_dir, &DaemonRequest::FlushReadSets).unwrap();
        assert!(matches!(flushed, DaemonResponse::Flushed));
        {
            let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
            let rs = readset_status(
                &db,
                Some(&SessionId::new("vb-s")),
                &BranchId::new("main"),
                false,
            )
            .unwrap();
            let fresh_empty = rs
                .iter()
                .find(|e| {
                    e.rel_path.as_str() == "doc.txt" && e.content_hash == ContentHash::of(b"")
                })
                .unwrap_or_else(|| panic!("{tag}: missing view_b ReadSet for empty: {rs:?}"));
            assert_eq!(fresh_empty.status, ClaimStatus::Fresh, "{tag}");
        }

        // 2. Read-only `0444` file -> `EACCES`, retains `"abc"`.
        let ro_err = raw_open(&view_a.join("ro.txt"), libc::O_RDONLY | libc::O_TRUNC)
            .expect_err("0444 O_RDONLY|O_TRUNC must fail with EACCES");
        assert_eq!(ro_err.raw_os_error(), Some(libc::EACCES), "{tag}");
        assert_eq!(fs::read(view_a.join("ro.txt")).unwrap(), b"abc", "{tag}");

        // 3. Bypassed file `O_RDONLY | O_TRUNC` -> truncates, RO fd, cross-view invalidated.
        let mut bf = raw_open(
            &view_a.join("target/byp.bin"),
            libc::O_RDONLY | libc::O_TRUNC,
        )
        .unwrap_or_else(|e| panic!("{tag}: bypassed O_RDONLY|O_TRUNC failed: {e}"));
        let mut b_buf = Vec::new();
        bf.read_to_end(&mut b_buf).unwrap();
        assert_eq!(b_buf, b"", "{tag}: bypassed read");
        assert_eq!(
            bf.write_all(b"x").unwrap_err().raw_os_error(),
            Some(libc::EBADF),
            "{tag}: bypassed write"
        );
        assert_eq!(
            fs::read(view_b.join("target/byp.bin")).unwrap(),
            b"",
            "{tag}"
        );
        drop(bf);

        // 4. Control: `O_RDWR | O_TRUNC`.
        let mut cf = raw_open(&view_a.join("ctrl.txt"), libc::O_RDWR | libc::O_TRUNC).unwrap();
        let mut c_buf = Vec::new();
        cf.read_to_end(&mut c_buf).unwrap();
        assert_eq!(c_buf, b"", "{tag}: O_RDWR|O_TRUNC control read");
        cf.write_all(b"z").unwrap();
        drop(cf);
        assert_eq!(fs::read(view_b.join("ctrl.txt")).unwrap(), b"z", "{tag}");

        guard.stop();

        // After unmount: disk state & `OpKind::Truncate` history verification.
        assert_eq!(
            fs::metadata(lower.join("doc.txt")).unwrap().len(),
            0,
            "{tag}"
        );
        assert_eq!(fs::read(lower.join("ro.txt")).unwrap(), b"abc", "{tag}");
        assert_eq!(fs::read(lower.join("ctrl.txt")).unwrap(), b"z", "{tag}");
        assert_eq!(
            fs::metadata(lower.join("target/byp.bin")).unwrap().len(),
            0,
            "{tag}"
        );

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                path: Some(RelPath::new("doc.txt").unwrap()),
                ..Default::default()
            })
            .unwrap();
        let trunc_ev = events
            .iter()
            .find(|e| e.op == OpKind::Truncate)
            .unwrap_or_else(|| panic!("{tag}: missing OpKind::Truncate event: {events:?}"));
        assert_eq!(trunc_ev.before_state.size, 3, "{tag}");
        assert_eq!(trunc_ev.after_state.size, 0, "{tag}");
        assert_eq!(trunc_ev.actor_id.as_str(), "agent:va", "{tag}");
        assert_eq!(trunc_ev.session_id.as_str(), "va-s", "{tag}");
    }
}
