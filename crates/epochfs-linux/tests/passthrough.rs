use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::path::Path;
use std::process::Command;

use epochfs_linux::fuse_fs::{EpochFuseFs, mount_options};
use nix::fcntl::{RenameFlags, renameat2};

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

fn is_mounted(mnt: &Path) -> bool {
    let canon = fs::canonicalize(mnt).unwrap_or_else(|_| mnt.to_path_buf());
    let mounts = fs::read_to_string("/proc/self/mounts").unwrap_or_default();
    let target = canon.to_string_lossy();
    mounts.lines().any(|line| {
        line.split_whitespace()
            .nth(1)
            .is_some_and(|field| field == target)
    })
}

#[test]
fn passthrough_posix_roundtrip() {
    if !fuse_available() {
        eprintln!("skipping passthrough_posix_roundtrip: /dev/fuse rw or fusermount3 unavailable");
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let lower = root.path().join("lower");
    let mnt = root.path().join("mnt");
    fs::create_dir_all(&lower).unwrap();
    fs::create_dir_all(&mnt).unwrap();

    // Seed lower directory
    fs::write(lower.join("seed.txt"), b"hello-seed\n").unwrap();
    fs::create_dir_all(lower.join("sub")).unwrap();
    fs::write(lower.join("sub/nested.txt"), b"nested-data").unwrap();

    let session = fuser::spawn_mount2(
        EpochFuseFs::new(lower.clone()),
        &mnt,
        &mount_options("test"),
    )
    .expect("spawn_mount2");
    assert!(
        is_mounted(&mnt),
        "mountpoint should appear in /proc/self/mounts"
    );

    // read_dir lists seed
    let mut names: Vec<String> = fs::read_dir(&mnt)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, vec!["seed.txt", "sub"]);

    // read seed
    assert_eq!(fs::read(mnt.join("seed.txt")).unwrap(), b"hello-seed\n");
    assert_eq!(
        fs::read(mnt.join("sub/nested.txt")).unwrap(),
        b"nested-data"
    );

    // create + write
    let created = mnt.join("created.txt");
    {
        let mut f = File::create(&created).unwrap();
        f.write_all(b"alpha").unwrap();
    }
    assert_eq!(fs::read(lower.join("created.txt")).unwrap(), b"alpha");

    // append (O_APPEND)
    {
        let mut f = OpenOptions::new().append(true).open(&created).unwrap();
        f.write_all(b"-beta").unwrap();
    }
    assert_eq!(fs::read(lower.join("created.txt")).unwrap(), b"alpha-beta");
    assert_eq!(fs::metadata(&created).unwrap().len(), 10);

    // truncate (OpenOptions truncate + set_len)
    {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&created)
            .unwrap();
        f.write_all(b"1234567890").unwrap();
        f.set_len(4).unwrap();
    }
    assert_eq!(fs::read(lower.join("created.txt")).unwrap(), b"1234");
    assert_eq!(fs::metadata(&created).unwrap().len(), 4);

    // mkdir + rename across dirs + rename overwrite
    fs::create_dir(mnt.join("dir_a")).unwrap();
    fs::create_dir(mnt.join("dir_b")).unwrap();
    fs::write(mnt.join("dir_a/item.txt"), b"from-a").unwrap();
    fs::write(mnt.join("dir_b/target.txt"), b"old-b").unwrap();
    fs::rename(mnt.join("dir_a/item.txt"), mnt.join("dir_b/moved.txt")).unwrap();
    assert!(!lower.join("dir_a/item.txt").exists());
    assert_eq!(fs::read(lower.join("dir_b/moved.txt")).unwrap(), b"from-a");

    fs::rename(mnt.join("dir_b/moved.txt"), mnt.join("dir_b/target.txt")).unwrap();
    assert!(!lower.join("dir_b/moved.txt").exists());
    assert_eq!(fs::read(lower.join("dir_b/target.txt")).unwrap(), b"from-a");

    // symlink + read_link
    std::os::unix::fs::symlink("target.txt", mnt.join("dir_b/link.txt")).unwrap();
    assert_eq!(
        fs::read_link(mnt.join("dir_b/link.txt")).unwrap(),
        Path::new("target.txt")
    );
    assert_eq!(
        fs::read_link(lower.join("dir_b/link.txt")).unwrap(),
        Path::new("target.txt")
    );
    let mut link_content = String::new();
    File::open(mnt.join("dir_b/link.txt"))
        .unwrap()
        .read_to_string(&mut link_content)
        .unwrap();
    assert_eq!(link_content, "from-a");

    // chmod
    fs::set_permissions(
        mnt.join("dir_b/target.txt"),
        fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    assert_eq!(
        fs::symlink_metadata(lower.join("dir_b/target.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o640
    );

    // unlink + rmdir
    fs::remove_file(mnt.join("dir_b/link.txt")).unwrap();
    assert!(!lower.join("dir_b/link.txt").exists());
    fs::remove_dir(mnt.join("dir_a")).unwrap();
    assert!(!lower.join("dir_a").exists());

    // Drop session -> unmounted
    drop(session);
    assert!(
        !is_mounted(&mnt),
        "mountpoint should be unmounted after drop"
    );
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
fn passthrough_edge_cases_and_errnos() {
    if !fuse_available() {
        eprintln!(
            "skipping passthrough_edge_cases_and_errnos: /dev/fuse rw or fusermount3 unavailable"
        );
        return;
    }

    let root = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");
    let lower = root.path().join("lower");
    let mnt = root.path().join("mnt");
    fs::create_dir_all(&lower).unwrap();
    fs::create_dir_all(&mnt).unwrap();

    let session = fuser::spawn_mount2(
        EpochFuseFs::new(lower.clone()),
        &mnt,
        &mount_options("test-edge"),
    )
    .expect("spawn_mount2");

    // 1. New file O_WRONLY|O_CREAT|O_APPEND|O_TRUNC succeeds and appends.
    let append_path = mnt.join("append_trunc.txt");
    {
        let mut f = raw_open(
            &append_path,
            libc::O_WRONLY | libc::O_CREAT | libc::O_APPEND | libc::O_TRUNC,
            0o644,
        )
        .expect("O_WRONLY|O_CREAT|O_APPEND|O_TRUNC");
        f.write_all(b"first-").unwrap();
    }
    {
        let mut f = raw_open(&append_path, libc::O_WRONLY | libc::O_APPEND, 0)
            .expect("reopen O_WRONLY|O_APPEND");
        f.write_all(b"second").unwrap();
    }
    assert_eq!(fs::read(&append_path).unwrap(), b"first-second");
    assert_eq!(
        fs::read(lower.join("append_trunc.txt")).unwrap(),
        b"first-second"
    );

    // 2. New file O_RDONLY|O_CREAT|O_TRUNC succeeds.
    let ro_path = mnt.join("ro_creat_trunc.txt");
    {
        let _f = raw_open(
            &ro_path,
            libc::O_RDONLY | libc::O_CREAT | libc::O_TRUNC,
            0o644,
        )
        .expect("O_RDONLY|O_CREAT|O_TRUNC");
    }
    assert_eq!(fs::read(lower.join("ro_creat_trunc.txt")).unwrap(), b"");

    // 3. Unlink-while-open: fstat size ok, ftruncate ok, futimens ok, read ok.
    let unlink_path = mnt.join("unlinked.txt");
    {
        let mut f = raw_open(
            &unlink_path,
            libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
            0o644,
        )
        .expect("open unlink_path");
        f.write_all(b"hello-unlink").unwrap();
        fs::remove_file(&unlink_path).unwrap();
        assert!(!lower.join("unlinked.txt").exists());

        let fd = f.as_raw_fd();
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::fstat(fd, &mut st) }, 0);
        assert_eq!(st.st_size, 12);

        assert_eq!(unsafe { libc::ftruncate(fd, 5) }, 0);
        assert_eq!(unsafe { libc::fstat(fd, &mut st) }, 0);
        assert_eq!(st.st_size, 5);

        let times = [
            libc::timespec {
                tv_sec: 1_700_000_000,
                tv_nsec: 111_000_000,
            },
            libc::timespec {
                tv_sec: 1_700_000_123,
                tv_nsec: 456_000_000,
            },
        ];
        assert_eq!(unsafe { libc::futimens(fd, times.as_ptr()) }, 0);
        assert_eq!(unsafe { libc::fstat(fd, &mut st) }, 0);
        assert_eq!(st.st_mtime, 1_700_000_123);

        let mut buf = [0u8; 5];
        let n = unsafe { libc::pread(fd, buf.as_mut_ptr().cast(), buf.len(), 0) };
        assert_eq!(n, 5);
        assert_eq!(&buf, b"hello");
    }

    // 4. RENAME_EXCHANGE swaps contents and both remain readable via the mount.
    let ex_a = mnt.join("ex_a.txt");
    let ex_b = mnt.join("ex_b.txt");
    fs::write(&ex_a, b"aaa").unwrap();
    fs::write(&ex_b, b"bbb").unwrap();
    renameat2(None, &ex_a, None, &ex_b, RenameFlags::RENAME_EXCHANGE).expect("RENAME_EXCHANGE");
    assert_eq!(fs::read(&ex_a).unwrap(), b"bbb");
    assert_eq!(fs::read(&ex_b).unwrap(), b"aaa");

    // 5. Table-style errno assertions.
    let nonempty_dir = mnt.join("nonempty");
    fs::create_dir(&nonempty_dir).unwrap();
    fs::write(nonempty_dir.join("inside.txt"), b"x").unwrap();

    let existing_dir = mnt.join("existing_dir");
    fs::create_dir(&existing_dir).unwrap();

    let table: Vec<(&str, i32, io::Result<()>)> = vec![
        (
            "RENAME_NOREPLACE onto existing",
            libc::EEXIST,
            renameat2(None, &ex_a, None, &ex_b, RenameFlags::RENAME_NOREPLACE)
                .map_err(|e| io::Error::from_raw_os_error(e as i32)),
        ),
        (
            "rmdir non-empty",
            libc::ENOTEMPTY,
            fs::remove_dir(&nonempty_dir),
        ),
        (
            "open missing",
            libc::ENOENT,
            File::open(mnt.join("does_not_exist.txt")).map(|_| ()),
        ),
        (
            "mkdir existing",
            libc::EEXIST,
            fs::create_dir(&existing_dir),
        ),
        (
            "hard_link",
            libc::EPERM,
            fs::hard_link(&ex_a, mnt.join("hard_linked.txt")),
        ),
    ];
    for (case, expected_errno, res) in table {
        let err = res.expect_err(&format!("{case} should fail"));
        assert_eq!(
            err.raw_os_error(),
            Some(expected_errno),
            "{case}: unexpected error {err:?}"
        );
    }

    // 6. mkdir inside a 2775 dir keeps S_ISGID (same as on ext4 directly).
    let ext4_sgid = lower.join("ext4_sgid");
    fs::create_dir(&ext4_sgid).unwrap();
    fs::set_permissions(&ext4_sgid, fs::Permissions::from_mode(0o2775)).unwrap();
    let ext4_child = ext4_sgid.join("child");
    fs::create_dir(&ext4_child).unwrap();
    let ext4_mode = fs::symlink_metadata(&ext4_child).unwrap().mode() & 0o7777;

    let mnt_sgid = mnt.join("mnt_sgid");
    fs::create_dir(&mnt_sgid).unwrap();
    fs::set_permissions(&mnt_sgid, fs::Permissions::from_mode(0o2775)).unwrap();
    let mnt_child = mnt_sgid.join("child");
    fs::create_dir(&mnt_child).unwrap();
    let mnt_mode = fs::symlink_metadata(&mnt_child).unwrap().mode() & 0o7777;

    assert_ne!(ext4_mode & libc::S_ISGID, 0, "ext4 child must keep S_ISGID");
    assert_eq!(mnt_mode, ext4_mode, "FUSE child mode must match ext4");

    drop(session);
    assert!(
        !is_mounted(&mnt),
        "mountpoint should be unmounted after drop"
    );
}
