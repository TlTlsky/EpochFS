use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use epoch_fuse::attribution::VfsAuditRecord;
use epoch_fuse::{
    default_mount_options, spawn_loopback_mount, EpochFuseFs, LoopbackMountConfig, ReadObservation,
    ReadTelemetryCallback,
};
use tempfile::tempdir;

fn is_mountpoint_in_proc_mounts(mnt: &Path) -> bool {
    let canon = mnt.canonicalize().unwrap_or_else(|_| mnt.to_path_buf());
    let needle = canon.to_string_lossy();
    let mounts = std::fs::read_to_string("/proc/mounts").unwrap_or_default();
    mounts.lines().any(|line| {
        line.split_whitespace()
            .nth(1)
            .is_some_and(|mp| mp == needle.as_ref())
    })
}

#[test]
fn loopback_fuse_posix_operations_h01_and_clean_unmount() {
    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let ready = tmp.path().join("ready.marker");
    std::fs::create_dir_all(backing.join(".epoch")).expect("create .epoch dir");
    std::fs::create_dir_all(&mnt).expect("create mountpoint");

    // Seed an existing file + hidden .epoch file in backing before mount.
    std::fs::write(backing.join(".epoch/secret_meta.txt"), b"internal-only").unwrap();
    std::fs::write(backing.join("hello.txt"), b"v1_initial").unwrap();

    let observations: Arc<Mutex<Vec<ReadObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let obs_clone = Arc::clone(&observations);
    let hook: ReadTelemetryCallback = Arc::new(move |obs: &ReadObservation| {
        obs_clone.lock().unwrap().push(obs.clone());
    });

    let fs = EpochFuseFs::new(&backing)
        .expect("init EpochFuseFs")
        .with_read_hook(hook);
    let inodes_ref = Arc::clone(fs.inodes());

    let cfg = LoopbackMountConfig {
        workspace: backing.clone(),
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: Some(ready.clone()),
    };

    // Ensure mount options never include AllowOther or AutoUnmount.
    let opts = default_mount_options();
    assert!(!opts.contains(&epoch_fuse::MountOption::AllowOther));
    assert!(!opts.contains(&epoch_fuse::MountOption::AutoUnmount));

    let session = spawn_loopback_mount(&cfg, fs).expect("spawn loopback mount");
    assert_eq!(std::fs::read_to_string(&ready).unwrap(), "ready\n");
    assert!(is_mountpoint_in_proc_mounts(&mnt));

    // 1. `.epoch` is hidden from readdir and blocked on open/create/mkdir/unlink/rename.
    let root_entries: Vec<String> = std::fs::read_dir(&mnt)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(!root_entries.iter().any(|n| n == ".epoch"));
    assert!(root_entries.iter().any(|n| n == "hello.txt"));

    assert_eq!(
        File::open(mnt.join(".epoch")).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        File::open(mnt.join(".epoch/secret_meta.txt"))
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        std::fs::create_dir(mnt.join(".epoch")).unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(
        File::create(mnt.join(".epoch")).unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );

    // 2. H-01 live check: open reader File, overwrite via second handle, reader sees updated bytes!
    let mut reader = File::open(mnt.join("hello.txt")).expect("open reader before overwrite");
    {
        let mut writer = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(mnt.join("hello.txt"))
            .expect("open second writer handle");
        writer.write_all(b"v2_overwritten_payload").unwrap();
        writer.sync_all().unwrap();
    }
    let mut read_back = String::new();
    reader
        .read_to_string(&mut read_back)
        .expect("read from first handle");
    assert_eq!(read_back, "v2_overwritten_payload");
    drop(reader);

    let recorded_obs = observations.lock().unwrap().clone();
    assert!(
        recorded_obs
            .iter()
            .any(|o| o.rel_path == Path::new("hello.txt")
                && o.bytes == b"v2_overwritten_payload"),
        "expected read telemetry hook to receive updated v2 bytes at read time, got: {recorded_obs:?}"
    );

    // 3. File create, append, chmod, truncate, hard link, symlink + readlink.
    {
        let mut f = File::create(mnt.join("notes.txt")).unwrap();
        f.write_all(b"line1\n").unwrap();
        f.flush().unwrap();
    }
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(mnt.join("notes.txt"))
            .unwrap();
        f.write_all(b"line2\n").unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(mnt.join("notes.txt")).unwrap(),
        "line1\nline2\n"
    );

    std::fs::set_permissions(
        mnt.join("notes.txt"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    let mode = std::fs::metadata(mnt.join("notes.txt")).unwrap().mode() & 0o777;
    assert_eq!(mode, 0o640);

    // Truncate via OpenOptions::set_len
    {
        let f = OpenOptions::new()
            .write(true)
            .open(mnt.join("notes.txt"))
            .unwrap();
        f.set_len(5).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(mnt.join("notes.txt")).unwrap(),
        "line1"
    );

    // Hard link + unlink preservation
    std::fs::hard_link(mnt.join("notes.txt"), mnt.join("notes_hard.txt")).unwrap();
    assert_eq!(std::fs::metadata(mnt.join("notes.txt")).unwrap().nlink(), 2);
    std::fs::remove_file(mnt.join("notes.txt")).unwrap();
    assert_eq!(
        std::fs::read_to_string(mnt.join("notes_hard.txt")).unwrap(),
        "line1"
    );

    // Symlink + readlink
    std::os::unix::fs::symlink("notes_hard.txt", mnt.join("notes_link")).unwrap();
    assert_eq!(
        std::fs::read_link(mnt.join("notes_link")).unwrap(),
        Path::new("notes_hard.txt")
    );
    assert_eq!(
        std::fs::read_to_string(mnt.join("notes_link")).unwrap(),
        "line1"
    );

    // 4. Atomic `.git/index.lock -> .git/index` overwrite rename.
    std::fs::create_dir_all(mnt.join(".git")).unwrap();
    std::fs::write(mnt.join(".git/index"), b"old-index").unwrap();
    std::fs::write(mnt.join(".git/index.lock"), b"new-index-v2").unwrap();
    std::fs::rename(mnt.join(".git/index.lock"), mnt.join(".git/index")).unwrap();
    assert!(!mnt.join(".git/index.lock").exists());
    assert_eq!(
        std::fs::read(mnt.join(".git/index")).unwrap(),
        b"new-index-v2"
    );

    // RENAME_NOREPLACE and RENAME_EXCHANGE via libc::renameat2
    std::fs::write(mnt.join("ex_a.txt"), b"AAA").unwrap();
    std::fs::write(mnt.join("ex_b.txt"), b"BBB").unwrap();
    let c_a = CString::new(mnt.join("ex_a.txt").as_os_str().as_bytes()).unwrap();
    let c_b = CString::new(mnt.join("ex_b.txt").as_os_str().as_bytes()).unwrap();
    let rc_noreplace = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            c_a.as_ptr(),
            libc::AT_FDCWD,
            c_b.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    assert_eq!(rc_noreplace, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EEXIST)
    );

    let rc_exchange = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            c_a.as_ptr(),
            libc::AT_FDCWD,
            c_b.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if rc_exchange == 0 {
        assert_eq!(std::fs::read(mnt.join("ex_a.txt")).unwrap(), b"BBB");
        assert_eq!(std::fs::read(mnt.join("ex_b.txt")).unwrap(), b"AAA");
    } else {
        // fuser built with `default-features = false` negotiates FUSE ABI 7.8 (pre-FUSE_RENAME2),
        // so the Linux kernel returns EINVAL/EOPNOTSUPP for RENAME_EXCHANGE before dispatch.
        let errno = std::io::Error::last_os_error().raw_os_error();
        assert!(
            matches!(
                errno,
                Some(libc::EINVAL) | Some(libc::EOPNOTSUPP) | Some(libc::ENOSYS)
            ),
            "unexpected errno for RENAME_EXCHANGE under ABI 7.8: {errno:?}"
        );
    }

    // Verify executable scripts inside mountpoint can be chmod +x and executed (no noexec).
    let script_path = mnt.join("run_me.sh");
    std::fs::write(&script_path, b"#!/bin/sh\necho fuse-exec-ok\n").unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    let exec_out = Command::new(&script_path)
        .output()
        .expect("exec script inside fuse");
    assert!(exec_out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&exec_out.stdout).trim(),
        "fuse-exec-ok"
    );

    // 5. mkdir + nested subdirectory rename updates cached relative paths.
    std::fs::create_dir_all(mnt.join("pkg/sub")).unwrap();
    std::fs::write(mnt.join("pkg/sub/mod.rs"), b"pub fn x() -> u32 { 7 }").unwrap();
    let file_meta = std::fs::symlink_metadata(mnt.join("pkg/sub/mod.rs")).unwrap();
    let file_ino = file_meta.ino();
    std::fs::rename(mnt.join("pkg"), mnt.join("pkg_renamed")).unwrap();
    assert_eq!(
        std::fs::read_to_string(mnt.join("pkg_renamed/sub/mod.rs")).unwrap(),
        "pub fn x() -> u32 { 7 }"
    );
    assert_eq!(
        inodes_ref.get_path_info(file_ino),
        Some((std::path::PathBuf::from("pkg_renamed/sub/mod.rs"), false))
    );

    // 6. Clean unmount on session drop.
    drop(session);
    assert!(
        !is_mountpoint_in_proc_mounts(&mnt),
        "mountpoint must be cleanly unmounted after BackgroundSession drop"
    );

    // 7. Verify `.epoch/m1_vfs_audit.jsonl` recorded structured attribution records.
    let audit_raw = std::fs::read_to_string(backing.join(".epoch/m1_vfs_audit.jsonl")).unwrap();
    let records: Vec<VfsAuditRecord> = audit_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("parse audit jsonl"))
        .collect();
    assert!(!records.is_empty());
    assert!(records
        .iter()
        .any(|r| r.op == "read" && r.rel_path == "hello.txt"));
    assert!(records
        .iter()
        .any(|r| r.op == "rename" && r.dst_rel_path.as_deref() == Some(".git/index")));
}

#[test]
fn git_toolchain_and_session_attribution_inside_mountpoint() {
    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    std::fs::create_dir_all(backing.join(".epoch")).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();

    let fs = EpochFuseFs::new(&backing).expect("init EpochFuseFs");
    let cfg = LoopbackMountConfig {
        workspace: backing.clone(),
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .current_dir(&mnt)
            .env("EPOCH_SESSION_ID", "sess-git-m1")
            .env("EPOCH_PRINCIPAL_ID", "agent:antigravity:sess-git-m1")
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {args:?} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    };

    run_git(&["init"]);
    run_git(&["config", "user.email", "epoch@example.com"]);
    run_git(&["config", "user.name", "Epoch Tester"]);

    std::fs::write(mnt.join("README.md"), b"# EpochFS Test\n").unwrap();
    run_git(&["add", "README.md"]);
    run_git(&["commit", "-m", "initial commit over fuse"]);
    run_git(&["fsck", "--full"]);

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));

    let audit_raw = std::fs::read_to_string(backing.join(".epoch/m1_vfs_audit.jsonl")).unwrap();
    let records: Vec<VfsAuditRecord> = audit_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        records
            .iter()
            .any(|r| r.session_id == "sess-git-m1"
                && r.principal_id == "agent:antigravity:sess-git-m1"),
        "expected git subprocess attribution with EPOCH_SESSION_ID=sess-git-m1"
    );
}
