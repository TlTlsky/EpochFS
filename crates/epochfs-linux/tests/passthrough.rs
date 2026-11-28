use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

use epochfs_linux::fuse_fs::{EpochFuseFs, mount_options};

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
