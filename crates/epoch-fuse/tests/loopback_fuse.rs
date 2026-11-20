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

#[test]
fn h01_partial_reads_n1_overwrite_dirty_burst_and_unverified_fallback() {
    use std::os::unix::fs::FileExt;
    use std::sync::atomic::{AtomicBool, Ordering};

    use epoch_core::traits::{NoopKnowledgeInvalidator, ReadSetRecorder};
    use epoch_core::types::{
        CasCompression, CasObjectMeta, ChangedFileChange, EntryKind, EpochError, EpochKind,
        EpochTreeEntry,
    };
    use epoch_core::wal_store::WalStore;
    use epoch_fuse::handle::hash_read_bytes;

    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();

    let v1_bytes: Vec<u8> = (0..(256 * 1024))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let v1_whole_hash = hash_read_bytes(&v1_bytes);
    std::fs::write(backing.join("module.bin"), &v1_bytes).unwrap();

    // Initialize out-of-band WalStore and commit E#1 containing module.bin @ v1_whole_hash.
    let wal = Arc::new(WalStore::open(store_dir.join("meta.sqlite")).expect("open WalStore"));
    wal.upsert_cas_object(&CasObjectMeta {
        blob_hash: v1_whole_hash.clone(),
        raw_size: v1_bytes.len() as u64,
        stored_size: v1_bytes.len() as u64,
        compression: CasCompression::None,
        created_at_ms: 100,
        ref_count: 1,
    })
    .unwrap();
    let e1 = wal
        .commit_epoch_with_invalidation(
            EpochKind::ManualCheckpoint,
            "seed v1",
            "user:tester",
            &[EpochTreeEntry {
                epoch_id: 1,
                rel_path: "module.bin".into(),
                entry_kind: EntryKind::File,
                mode: 0o100644,
                size: v1_bytes.len() as u64,
                mtime_ns: 1000,
                blob_hash: Some(v1_whole_hash.clone()),
                symlink_target: None,
                is_sensitive: false,
            }],
            &[ChangedFileChange {
                rel_path: "module.bin".into(),
                old_blob_hash: None,
                new_blob_hash: Some(v1_whole_hash.clone()),
                entry_kind: EntryKind::File,
                is_sensitive: false,
            }],
            &NoopKnowledgeInvalidator,
        )
        .expect("commit E#1");
    assert_eq!(e1.epoch_id, 1);

    let observations: Arc<Mutex<Vec<ReadObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let obs_clone = Arc::clone(&observations);
    let hook: ReadTelemetryCallback = Arc::new(move |obs: &ReadObservation| {
        obs_clone.lock().unwrap().push(obs.clone());
    });
    let force_unverified = Arc::new(AtomicBool::new(false));
    let recorder: Arc<dyn ReadSetRecorder> = Arc::clone(&wal) as Arc<dyn ReadSetRecorder>;

    let fs = EpochFuseFs::new_with_store_dir(&backing, &store_dir)
        .expect("init EpochFuseFs")
        .with_wal_store(Arc::clone(&wal))
        .with_readset_recorder(recorder)
        .with_read_hook(hook)
        .with_force_unverified_reads(Arc::clone(&force_unverified));

    let cfg = LoopbackMountConfig {
        workspace: backing.clone(),
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    // 1. Multi-chunk / non-zero-offset partial FUSE reads across distinct 64 KiB / 192 KiB regions
    //    (exceeding kernel page size so FUSE receives genuine partial non-zero-offset reads!):
    //    slice_hash differs per chunk, whereas ReadSetEntry.blob_hash is ALWAYS v1_whole_hash
    //    with hash_verified = true and read_at_epoch = Some(1)!
    let off_b: u64 = 64 * 1024;
    let off_c: u64 = 192 * 1024;
    {
        let f = File::open(mnt.join("module.bin")).unwrap();
        let mut c1 = [0u8; 64];
        let mut c2 = [0u8; 64];
        let mut c3 = [0u8; 64];
        assert_eq!(f.read_at(&mut c1, 0).unwrap(), 64);
        assert_eq!(f.read_at(&mut c2, off_b).unwrap(), 64);
        assert_eq!(f.read_at(&mut c3, off_c).unwrap(), 64);
        assert_eq!(&c1[..], &v1_bytes[0..64]);
        assert_eq!(&c2[..], &v1_bytes[off_b as usize..off_b as usize + 64]);
        assert_eq!(&c3[..], &v1_bytes[off_c as usize..off_c as usize + 64]);
    }

    let obs_snapshot = observations.lock().unwrap().clone();
    let module_obs: Vec<&ReadObservation> = obs_snapshot
        .iter()
        .filter(|o| o.rel_path == Path::new("module.bin"))
        .collect();
    assert!(
        module_obs.len() >= 3,
        "expected >=3 partial FUSE reads across disjoint offsets, got {}",
        module_obs.len()
    );
    assert!(
        module_obs.iter().any(|o| o.offset > 0),
        "expected non-zero offset FUSE read observation"
    );
    assert_ne!(module_obs[0].slice_hash, module_obs[1].slice_hash);
    for obs in &module_obs {
        assert!(
            obs.bytes.len() < v1_bytes.len(),
            "each FUSE read must be a partial slice of the 256 KiB file"
        );
        assert_ne!(obs.slice_hash, v1_whole_hash);
        assert_eq!(obs.file_blob_hash.as_ref(), Some(&v1_whole_hash));
        assert!(obs.hash_verified);
        assert_eq!(obs.read_at_epoch, Some(1));
    }

    let pid_session = module_obs[0].principal.session_id.clone();
    let entries_v1 = wal.list_read_set_entries_for_session(&pid_session).unwrap();
    assert!(entries_v1.len() >= 3);
    for entry in &entries_v1 {
        assert_eq!(entry.blob_hash.as_ref(), Some(&v1_whole_hash));
        assert!(entry.hash_verified);
        assert_eq!(entry.read_at_epoch, Some(1));
        entry
            .can_bind_knowledge()
            .expect("committed whole-file verified read must be eligible for knowledge binding");
    }

    // 2. Counterexample N1 + Dirty-Burst Window:
    //    Open reader handle while file is v1, concurrently overwrite with v2 (unsealed — no E#2),
    //    then issue a non-zero-offset partial read (at 128 KiB) on the already-open reader handle!
    let v2_bytes: Vec<u8> = (0..(256 * 1024))
        .map(|i| ((i * 17 + 99) % 253) as u8)
        .collect();
    let v2_whole_hash = hash_read_bytes(&v2_bytes);
    let off_n1: u64 = 128 * 1024;
    let reader_n1 = File::open(mnt.join("module.bin")).expect("open reader before N1 overwrite");
    // Prime kernel page cache at `off_n1` with `v1` on `reader_n1` before concurrent overwrite.
    let mut pre_v1 = [0u8; 64];
    assert_eq!(reader_n1.read_at(&mut pre_v1, off_n1).unwrap(), 64);
    assert_eq!(
        &pre_v1[..],
        &v1_bytes[off_n1 as usize..off_n1 as usize + 64]
    );
    let count_before_n1_overwrite = wal
        .list_read_set_entries_for_session(&pid_session)
        .unwrap()
        .len();
    {
        // In-place overwrite without O_TRUNC on an O_WRONLY handle: must evict primed v1 page
        // cache and force `reader_n1`'s subsequent partial read to hit `EpochFuseFs::read()`.
        let mut writer = OpenOptions::new()
            .write(true)
            .open(mnt.join("module.bin"))
            .expect("open concurrent writer");
        writer.write_all(&v2_bytes).unwrap();
        writer.sync_all().unwrap();
    }
    let mut partial_v2 = [0u8; 64];
    assert_eq!(reader_n1.read_at(&mut partial_v2, off_n1).unwrap(), 64);
    assert_eq!(
        &partial_v2[..],
        &v2_bytes[off_n1 as usize..off_n1 as usize + 64]
    );
    drop(reader_n1);

    let entries_after_n1 = wal.list_read_set_entries_for_session(&pid_session).unwrap();
    assert!(
        entries_after_n1.len() > count_before_n1_overwrite,
        "post-overwrite read on already-open reader handle must trigger FUSE_READ and append ReadSetEntry"
    );
    let n1_entry = entries_after_n1.last().expect("N1 read entry recorded");
    assert!(n1_entry.byte_offset > 0);
    assert!((n1_entry.byte_len as usize) < v2_bytes.len());
    assert_eq!(
        n1_entry.blob_hash.as_ref(),
        Some(&v2_whole_hash),
        "N1 partial read must record v2 whole-file hash, neither stale v1 nor partial page hash"
    );
    assert!(n1_entry.hash_verified);
    assert_eq!(
        n1_entry.read_at_epoch, None,
        "Dirty-Burst unsealed v2 read must leave read_at_epoch = None, never pinned to stale E#1"
    );
    assert!(matches!(
        n1_entry.can_bind_knowledge(),
        Err(EpochError::DirtyBurstUnsealedBindingRejected)
    ));

    // 3. Unverified race fallback (`hash_verified = false`, `blob_hash = None`, `read_at_epoch = None`).
    force_unverified.store(true, Ordering::Release);
    {
        let f = File::open(mnt.join("module.bin")).unwrap();
        let mut buf = [0u8; 64];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 64);
    }
    force_unverified.store(false, Ordering::Release);

    let entries_after_unverified = wal.list_read_set_entries_for_session(&pid_session).unwrap();
    let unverified_entry = entries_after_unverified
        .last()
        .expect("unverified read entry");
    assert!(!unverified_entry.hash_verified);
    assert_eq!(unverified_entry.blob_hash, None);
    assert_eq!(unverified_entry.read_at_epoch, None);
    assert!(matches!(
        unverified_entry.can_bind_knowledge(),
        Err(EpochError::UnverifiedReadBindingRejected)
    ));

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));
    assert!(!backing.join(".epoch").exists());
    assert!(store_dir.join("m1_vfs_audit.jsonl").is_file());
}

#[test]
fn h01_o_rdwr_inplace_overwrite_records_readset_and_audit_on_same_and_readonly_handles() {
    use std::os::unix::fs::FileExt;

    use epoch_core::traits::{NoopKnowledgeInvalidator, ReadSetRecorder};
    use epoch_core::types::{
        CasCompression, CasObjectMeta, ChangedFileChange, EntryKind, EpochKind, EpochTreeEntry,
    };
    use epoch_core::wal_store::WalStore;
    use epoch_fuse::handle::hash_read_bytes;
    use epoch_fuse::VfsAuditRecord;

    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();

    // Seed two 16 KiB files (`same_rdwr.bin` and `cross_rdwr.bin`) committed at E#1.
    let page_off: usize = 4096;
    let page_len: usize = 4096;
    let file_len: usize = 16 * 1024;

    let a1_bytes: Vec<u8> = (0..file_len).map(|i| ((i * 13 + 5) % 251) as u8).collect();
    let a2_bytes: Vec<u8> = (0..file_len).map(|i| ((i * 29 + 11) % 251) as u8).collect();
    let a1_hash = hash_read_bytes(&a1_bytes);
    let a2_hash = hash_read_bytes(&a2_bytes);

    std::fs::write(backing.join("same_rdwr.bin"), &a1_bytes).unwrap();
    std::fs::write(backing.join("cross_rdwr.bin"), &a2_bytes).unwrap();

    let wal = Arc::new(WalStore::open(store_dir.join("meta.sqlite")).expect("open WalStore"));
    for (h, raw_len) in [(&a1_hash, file_len), (&a2_hash, file_len)] {
        wal.upsert_cas_object(&CasObjectMeta {
            blob_hash: h.clone(),
            raw_size: raw_len as u64,
            stored_size: raw_len as u64,
            compression: CasCompression::None,
            created_at_ms: 100,
            ref_count: 1,
        })
        .unwrap();
    }
    wal.commit_epoch_with_invalidation(
        EpochKind::ManualCheckpoint,
        "seed E#1 for O_RDWR N1 regression",
        "user:tester",
        &[
            EpochTreeEntry {
                epoch_id: 1,
                rel_path: "same_rdwr.bin".into(),
                entry_kind: EntryKind::File,
                mode: 0o100644,
                size: file_len as u64,
                mtime_ns: 1000,
                blob_hash: Some(a1_hash.clone()),
                symlink_target: None,
                is_sensitive: false,
            },
            EpochTreeEntry {
                epoch_id: 1,
                rel_path: "cross_rdwr.bin".into(),
                entry_kind: EntryKind::File,
                mode: 0o100644,
                size: file_len as u64,
                mtime_ns: 1000,
                blob_hash: Some(a2_hash.clone()),
                symlink_target: None,
                is_sensitive: false,
            },
        ],
        &[
            ChangedFileChange {
                rel_path: "same_rdwr.bin".into(),
                old_blob_hash: None,
                new_blob_hash: Some(a1_hash.clone()),
                entry_kind: EntryKind::File,
                is_sensitive: false,
            },
            ChangedFileChange {
                rel_path: "cross_rdwr.bin".into(),
                old_blob_hash: None,
                new_blob_hash: Some(a2_hash.clone()),
                entry_kind: EntryKind::File,
                is_sensitive: false,
            },
        ],
        &NoopKnowledgeInvalidator,
    )
    .expect("commit E#1");

    let recorder: Arc<dyn ReadSetRecorder> = Arc::clone(&wal) as Arc<dyn ReadSetRecorder>;
    let fs = EpochFuseFs::new_with_store_dir(&backing, &store_dir)
        .expect("init EpochFuseFs")
        .with_wal_store(Arc::clone(&wal))
        .with_readset_recorder(recorder);

    let cfg = LoopbackMountConfig {
        workspace: backing,
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    let count_audit_reads_covering = |rel: &str, target_off: u64| -> usize {
        let raw = std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl")).unwrap_or_default();
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<VfsAuditRecord>(l).unwrap())
            .filter(|r| {
                if r.op != "read" || r.rel_path != rel {
                    return false;
                }
                match (r.byte_offset, r.byte_len) {
                    (Some(off), Some(sz)) => {
                        off <= target_off && off.saturating_add(sz) > target_off
                    }
                    _ => false,
                }
            })
            .count()
    };

    // =========================================================================
    // Scenario 1: Same `O_RDWR` handle (`pread` A @ 4 KiB -> `pwrite` B @ 4 KiB + `fsync` -> `pread` B @ 4 KiB)
    // =========================================================================
    let rdwr_same = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt.join("same_rdwr.bin"))
        .expect("open O_RDWR handle");

    let mut page_buf = vec![0u8; page_len];
    assert_eq!(
        rdwr_same.read_at(&mut page_buf, page_off as u64).unwrap(),
        page_len
    );
    assert_eq!(&page_buf[..], &a1_bytes[page_off..page_off + page_len]);

    let same_reads_before = count_audit_reads_covering("same_rdwr.bin", page_off as u64);
    assert!(
        same_reads_before >= 1,
        "initial O_RDWR pread @ 4 KiB must record at least 1 FUSE read covering offset 4096"
    );

    let patch_b1 = vec![0xB1u8; page_len];
    let mut b1_whole = a1_bytes.clone();
    b1_whole[page_off..page_off + page_len].copy_from_slice(&patch_b1);
    let b1_whole_hash = hash_read_bytes(&b1_whole);

    assert_eq!(
        rdwr_same.write_at(&patch_b1, page_off as u64).unwrap(),
        page_len
    );
    rdwr_same.sync_all().unwrap();

    let mut page_after_b1 = vec![0u8; page_len];
    assert_eq!(
        rdwr_same
            .read_at(&mut page_after_b1, page_off as u64)
            .unwrap(),
        page_len
    );
    assert_eq!(&page_after_b1[..], &patch_b1[..]);
    drop(rdwr_same);

    let same_reads_after = count_audit_reads_covering("same_rdwr.bin", page_off as u64);
    assert!(
        same_reads_after > same_reads_before,
        "O_RDWR same-handle pread @ 4 KiB after overwrite+fsync must trigger a new FUSE read ({same_reads_before} -> {same_reads_after})"
    );

    // =========================================================================
    // Scenario 2: Separate already-open `O_RDONLY` handle + `O_RDWR` in-place writer
    // =========================================================================
    let ro_reader = File::open(mnt.join("cross_rdwr.bin")).expect("open O_RDONLY reader");
    let rdwr_writer = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt.join("cross_rdwr.bin"))
        .expect("open O_RDWR writer");

    let mut ro_page_before = vec![0u8; page_len];
    assert_eq!(
        ro_reader
            .read_at(&mut ro_page_before, page_off as u64)
            .unwrap(),
        page_len
    );
    assert_eq!(
        &ro_page_before[..],
        &a2_bytes[page_off..page_off + page_len]
    );

    let cross_reads_before = count_audit_reads_covering("cross_rdwr.bin", page_off as u64);
    assert!(
        cross_reads_before >= 1,
        "initial O_RDONLY pread @ 4 KiB must record at least 1 FUSE read covering offset 4096"
    );

    let patch_b2 = vec![0xB2u8; page_len];
    let mut b2_whole = a2_bytes.clone();
    b2_whole[page_off..page_off + page_len].copy_from_slice(&patch_b2);
    let b2_whole_hash = hash_read_bytes(&b2_whole);

    assert_eq!(
        rdwr_writer.write_at(&patch_b2, page_off as u64).unwrap(),
        page_len
    );
    rdwr_writer.sync_all().unwrap();

    let mut ro_page_after = vec![0u8; page_len];
    assert_eq!(
        ro_reader
            .read_at(&mut ro_page_after, page_off as u64)
            .unwrap(),
        page_len
    );
    assert_eq!(&ro_page_after[..], &patch_b2[..]);
    drop(ro_reader);
    drop(rdwr_writer);

    let cross_reads_after = count_audit_reads_covering("cross_rdwr.bin", page_off as u64);
    assert!(
        cross_reads_after > cross_reads_before,
        "O_RDONLY pread @ 4 KiB after O_RDWR overwrite+fsync must trigger a new FUSE read ({cross_reads_before} -> {cross_reads_after})"
    );

    // Verify ReadSet entries in WalStore for both scenarios!
    let audit_raw = std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl")).unwrap();
    let sample_rec: VfsAuditRecord =
        serde_json::from_str(audit_raw.lines().next().unwrap()).unwrap();
    let all_entries = wal
        .list_read_set_entries_for_session(&sample_rec.session_id)
        .unwrap();

    let same_entries: Vec<_> = all_entries
        .iter()
        .filter(|e| e.rel_path == "same_rdwr.bin")
        .collect();
    assert!(same_entries.len() >= 2);
    assert_eq!(
        same_entries.first().unwrap().blob_hash.as_ref(),
        Some(&a1_hash)
    );
    assert!(same_entries.first().unwrap().hash_verified);
    assert_eq!(same_entries.first().unwrap().read_at_epoch, Some(1));
    let latest_same = same_entries.last().unwrap();
    assert_eq!(latest_same.blob_hash.as_ref(), Some(&b1_whole_hash));
    assert!(latest_same.hash_verified);
    assert_eq!(
        latest_same.read_at_epoch, None,
        "unsealed O_RDWR overwrite on same handle must record read_at_epoch = None"
    );

    let cross_entries: Vec<_> = all_entries
        .iter()
        .filter(|e| e.rel_path == "cross_rdwr.bin")
        .collect();
    assert!(cross_entries.len() >= 2);
    assert_eq!(
        cross_entries.first().unwrap().blob_hash.as_ref(),
        Some(&a2_hash)
    );
    assert_eq!(cross_entries.first().unwrap().read_at_epoch, Some(1));
    let latest_cross = cross_entries.last().unwrap();
    assert_eq!(latest_cross.blob_hash.as_ref(), Some(&b2_whole_hash));
    assert!(latest_cross.hash_verified);
    assert_eq!(
        latest_cross.read_at_epoch, None,
        "unsealed O_RDWR overwrite observed via open O_RDONLY handle must record read_at_epoch = None"
    );

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));
}

#[test]
fn o_rdwr_shared_mmap_read_and_write_coexist_with_h01_readset_tracking() {
    use std::os::unix::fs::FileExt;
    use std::os::unix::io::AsRawFd;

    use epoch_core::traits::{NoopKnowledgeInvalidator, ReadSetRecorder};
    use epoch_core::types::{
        CasCompression, CasObjectMeta, ChangedFileChange, EntryKind, EpochKind, EpochTreeEntry,
    };
    use epoch_core::wal_store::WalStore;
    use epoch_fuse::handle::hash_read_bytes;
    use epoch_fuse::VfsAuditRecord;

    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();

    let page_len: usize = 4096;
    let initial_bytes: Vec<u8> = (0..(2 * page_len)).map(|i| b'A' + (i % 26) as u8).collect();
    let initial_hash = hash_read_bytes(&initial_bytes);
    std::fs::write(backing.join("shared_map.bin"), &initial_bytes).unwrap();

    let wal = Arc::new(WalStore::open(store_dir.join("meta.sqlite")).expect("open WalStore"));
    wal.upsert_cas_object(&CasObjectMeta {
        blob_hash: initial_hash.clone(),
        raw_size: initial_bytes.len() as u64,
        stored_size: initial_bytes.len() as u64,
        compression: CasCompression::None,
        created_at_ms: 100,
        ref_count: 1,
    })
    .unwrap();
    wal.commit_epoch_with_invalidation(
        EpochKind::ManualCheckpoint,
        "seed shared_map.bin E#1",
        "user:tester",
        &[EpochTreeEntry {
            epoch_id: 1,
            rel_path: "shared_map.bin".into(),
            entry_kind: EntryKind::File,
            mode: 0o100644,
            size: initial_bytes.len() as u64,
            mtime_ns: 1000,
            blob_hash: Some(initial_hash.clone()),
            symlink_target: None,
            is_sensitive: false,
        }],
        &[ChangedFileChange {
            rel_path: "shared_map.bin".into(),
            old_blob_hash: None,
            new_blob_hash: Some(initial_hash.clone()),
            entry_kind: EntryKind::File,
            is_sensitive: false,
        }],
        &NoopKnowledgeInvalidator,
    )
    .expect("commit E#1");

    let recorder: Arc<dyn ReadSetRecorder> = Arc::clone(&wal) as Arc<dyn ReadSetRecorder>;
    let fs = EpochFuseFs::new_with_store_dir(&backing, &store_dir)
        .expect("init EpochFuseFs")
        .with_wal_store(Arc::clone(&wal))
        .with_readset_recorder(recorder);

    let cfg = LoopbackMountConfig {
        workspace: backing.clone(),
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    let rdwr_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt.join("shared_map.bin"))
        .expect("open shared_map.bin O_RDWR");
    let ro_observer = File::open(mnt.join("shared_map.bin")).expect("open O_RDONLY observer");

    // 1. `O_RDWR` + `MAP_SHARED` + `PROT_READ` mapping of 1 page must succeed (no ENODEV!).
    unsafe {
        let ro_map = libc::mmap(
            std::ptr::null_mut(),
            page_len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            rdwr_file.as_raw_fd(),
            0,
        );
        assert_ne!(
            ro_map,
            libc::MAP_FAILED,
            "O_RDWR MAP_SHARED + PROT_READ failed with errno {}",
            std::io::Error::last_os_error()
        );
        let mapped_slice = std::slice::from_raw_parts(ro_map as *const u8, page_len);
        assert_eq!(mapped_slice, &initial_bytes[0..page_len]);
        assert_eq!(libc::munmap(ro_map, page_len), 0);
    }

    // 2. `O_RDWR` + `MAP_SHARED` + `PROT_READ | PROT_WRITE` mapping, mutate bytes, msync + fsync!
    let patch = b"SHARED_MMAP_UPDATED_BYTES_OK!";
    let mut expected_whole = initial_bytes.clone();
    expected_whole[0..patch.len()].copy_from_slice(patch);
    let expected_whole_hash = hash_read_bytes(&expected_whole);

    unsafe {
        let rw_map = libc::mmap(
            std::ptr::null_mut(),
            page_len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            rdwr_file.as_raw_fd(),
            0,
        );
        assert_ne!(
            rw_map,
            libc::MAP_FAILED,
            "O_RDWR MAP_SHARED + PROT_READ|PROT_WRITE failed with errno {}",
            std::io::Error::last_os_error()
        );
        let mapped_mut = std::slice::from_raw_parts_mut(rw_map as *mut u8, page_len);
        mapped_mut[0..patch.len()].copy_from_slice(patch);
        assert_eq!(
            libc::msync(rw_map, page_len, libc::MS_SYNC),
            0,
            "msync(MS_SYNC) failed: {}",
            std::io::Error::last_os_error()
        );
        assert_eq!(libc::munmap(rw_map, page_len), 0);
    }
    rdwr_file
        .sync_all()
        .expect("fsync O_RDWR after MAP_SHARED flush");

    // Backing file state must reflect the flushed shared mmap mutation!
    assert_eq!(
        std::fs::read(backing.join("shared_map.bin")).unwrap(),
        expected_whole
    );

    // Subsequent pread on both `rdwr_file` and already-open `ro_observer` must return updated bytes
    // AND record the verified updated whole-file hash in ReadSet (`read_at_epoch = None`)!
    let mut check_buf = [0u8; 64];
    assert_eq!(rdwr_file.read_at(&mut check_buf, 0).unwrap(), 64);
    assert_eq!(&check_buf[..patch.len()], patch);

    let mut obs_buf = [0u8; 64];
    assert_eq!(ro_observer.read_at(&mut obs_buf, 0).unwrap(), 64);
    assert_eq!(&obs_buf[..patch.len()], patch);

    drop(ro_observer);
    drop(rdwr_file);

    let audit_raw = std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl")).unwrap();
    let sample_rec: VfsAuditRecord =
        serde_json::from_str(audit_raw.lines().next().unwrap()).unwrap();
    let entries = wal
        .list_read_set_entries_for_session(&sample_rec.session_id)
        .unwrap();
    let latest = entries
        .iter()
        .rfind(|e| e.rel_path == "shared_map.bin")
        .expect("expected ReadSet entry after post-mmap pread");
    assert_eq!(latest.blob_hash.as_ref(), Some(&expected_whole_hash));
    assert!(latest.hash_verified);
    assert_eq!(latest.read_at_epoch, None);

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));
}

#[test]
fn o_append_shared_mmap_writeback_and_fcntl_f_setfl_pwrite_match_ext4() {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};
    use std::os::unix::io::AsRawFd;

    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();

    // Seed 8192-byte file for O_RDWR | O_APPEND + MAP_SHARED test.
    let init_8k: Vec<u8> = (0..8192).map(|i| b'a' + (i % 26) as u8).collect();
    std::fs::write(backing.join("append_mmap.bin"), &init_8k).unwrap();

    let fs = EpochFuseFs::new_with_store_dir(&backing, &store_dir).expect("init EpochFuseFs");
    let cfg = LoopbackMountConfig {
        workspace: backing.clone(),
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    // 1. Open 8192-byte file with `O_RDWR | O_APPEND`, mutate offset 0 via `MAP_SHARED`, msync + fsync:
    //    offset 0 must update in place and length MUST remain 8192 (never growing to 12288!).
    let append_rw = OpenOptions::new()
        .read(true)
        .append(true)
        .open(mnt.join("append_mmap.bin"))
        .expect("open O_RDWR | O_APPEND");
    let mmap_patch = b"OFFSET_ZERO_INPLACE_PATCH!";
    unsafe {
        let ptr = libc::mmap(
            std::ptr::null_mut(),
            4096,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            append_rw.as_raw_fd(),
            0,
        );
        assert_ne!(
            ptr,
            libc::MAP_FAILED,
            "MAP_SHARED on O_RDWR|O_APPEND failed"
        );
        let slice = std::slice::from_raw_parts_mut(ptr as *mut u8, 4096);
        slice[..mmap_patch.len()].copy_from_slice(mmap_patch);
        assert_eq!(libc::msync(ptr, 4096, libc::MS_SYNC), 0);
        assert_eq!(libc::munmap(ptr, 4096), 0);
    }
    append_rw.sync_all().unwrap();
    drop(append_rw);

    let on_disk_8k = std::fs::read(backing.join("append_mmap.bin")).unwrap();
    assert_eq!(
        on_disk_8k.len(),
        8192,
        "MAP_SHARED writeback on O_RDWR|O_APPEND must preserve 8192-byte length"
    );
    assert_eq!(&on_disk_8k[..mmap_patch.len()], mmap_patch);
    assert_eq!(
        &on_disk_8k[mmap_patch.len()..],
        &init_8k[mmap_patch.len()..]
    );

    // 2. Open "abcdef" with O_APPEND (`O_WRONLY` and `O_RDWR` x 10 rounds), clear O_APPEND via
    //    `fcntl(F_SETFL)`, verify via `F_GETFL`, then `pwrite(fd, "XY", 0)` + `fsync` -> "XYcdef" (len 6)!
    for (mode_name, read_flag) in [("O_WRONLY", false), ("O_RDWR", true)] {
        for round in 0..10 {
            let fname = format!("fsetfl_{mode_name}_{round}.txt");
            std::fs::write(mnt.join(&fname), b"abcdef").unwrap();

            let f = OpenOptions::new()
                .read(read_flag)
                .write(true)
                .custom_flags(libc::O_APPEND)
                .open(mnt.join(&fname))
                .expect("open with O_APPEND");
            let fd = f.as_raw_fd();
            let cur_flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            assert!(cur_flags >= 0 && (cur_flags & libc::O_APPEND) != 0);

            let rc = unsafe { libc::fcntl(fd, libc::F_SETFL, cur_flags & !libc::O_APPEND) };
            assert_eq!(rc, 0, "F_SETFL clearing O_APPEND must succeed");
            let after_flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            assert_eq!(
                after_flags & libc::O_APPEND,
                0,
                "F_GETFL must confirm O_APPEND cleared"
            );

            assert_eq!(f.write_at(b"XY", 0).unwrap(), 2);
            f.sync_all().unwrap();
            drop(f);

            let got_mnt = std::fs::read(mnt.join(&fname)).unwrap();
            let got_backing = std::fs::read(backing.join(&fname)).unwrap();
            assert_eq!(
                got_mnt, b"XYcdef",
                "{mode_name} round {round}: expected XYcdef (len 6) on mount"
            );
            assert_eq!(got_backing, b"XYcdef");
        }
    }

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));
}

#[test]
fn sequential_two_open_handles_reread_and_new_rdwr_immediate_pwrite_pread_40_rounds() {
    use std::os::unix::fs::FileExt;

    use epoch_core::traits::ReadSetRecorder;
    use epoch_core::wal_store::WalStore;
    use epoch_fuse::handle::hash_read_bytes;
    use epoch_fuse::VfsAuditRecord;

    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();

    let init_data = vec![b'A'; 8192];
    std::fs::write(backing.join("seq_two_handles.bin"), &init_data).unwrap();

    let wal = Arc::new(WalStore::open(store_dir.join("meta.sqlite")).expect("open WalStore"));
    let recorder: Arc<dyn ReadSetRecorder> = Arc::clone(&wal) as Arc<dyn ReadSetRecorder>;
    let fs = EpochFuseFs::new_with_store_dir(&backing, &store_dir)
        .expect("init EpochFuseFs")
        .with_wal_store(Arc::clone(&wal))
        .with_readset_recorder(recorder);

    let cfg = LoopbackMountConfig {
        workspace: backing,
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    let parse_audit = || -> Vec<VfsAuditRecord> {
        let raw = std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl")).unwrap_or_default();
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<VfsAuditRecord>(l).unwrap())
            .collect()
    };

    // Variant 1 (40 rounds): Both `fh_rdwr` and `fh_ro` open before overwrite ->
    // `pwrite -> fsync -> O_RDWR pread -> O_RDONLY pread`, asserting PER-HANDLE audit & ReadSet increments!
    let fh_rdwr_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(mnt.join("seq_two_handles.bin"))
        .unwrap();
    let fh_ro_file = File::open(mnt.join("seq_two_handles.bin")).unwrap();

    let initial_opens: Vec<u64> = parse_audit()
        .into_iter()
        .filter(|r| r.op == "open" && r.rel_path == "seq_two_handles.bin")
        .filter_map(|r| r.fh)
        .collect();
    assert_eq!(initial_opens.len(), 2);
    let fh_rdwr_id = initial_opens[0];
    let fh_ro_id = initial_opens[1];

    // Prime initial reads on both handles.
    let mut buf = [0u8; 4096];
    assert_eq!(fh_rdwr_file.read_at(&mut buf, 4096).unwrap(), 4096);
    assert_eq!(fh_ro_file.read_at(&mut buf, 4096).unwrap(), 4096);

    let sample_session = parse_audit().first().unwrap().session_id.clone();

    for round in 0..40u8 {
        let before_audit = parse_audit();
        let rdwr_reads_before = before_audit
            .iter()
            .filter(|r| r.op == "read" && r.fh == Some(fh_rdwr_id))
            .count();
        let ro_reads_before = before_audit
            .iter()
            .filter(|r| r.op == "read" && r.fh == Some(fh_ro_id))
            .count();
        let readset_before = wal
            .list_read_set_entries_for_session(&sample_session)
            .unwrap()
            .len();

        let fill_byte = b'B'.wrapping_add(round);
        let patch = vec![fill_byte; 4096];
        let mut expected_whole = vec![b'A'; 8192];
        expected_whole[4096..8192].copy_from_slice(&patch);
        let expected_hash = hash_read_bytes(&expected_whole);

        assert_eq!(fh_rdwr_file.write_at(&patch, 4096).unwrap(), 4096);
        fh_rdwr_file.sync_all().unwrap();

        let mut got_rdwr = [0u8; 4096];
        let mut got_ro = [0u8; 4096];
        assert_eq!(fh_rdwr_file.read_at(&mut got_rdwr, 4096).unwrap(), 4096);
        assert_eq!(fh_ro_file.read_at(&mut got_ro, 4096).unwrap(), 4096);
        assert!(got_rdwr.iter().all(|&b| b == fill_byte));
        assert!(got_ro.iter().all(|&b| b == fill_byte));

        let after_audit = parse_audit();
        let rdwr_reads_after = after_audit
            .iter()
            .filter(|r| r.op == "read" && r.fh == Some(fh_rdwr_id))
            .count();
        let ro_reads_after = after_audit
            .iter()
            .filter(|r| r.op == "read" && r.fh == Some(fh_ro_id))
            .count();
        assert!(
            rdwr_reads_after > rdwr_reads_before,
            "round {round}: O_RDWR handle fh={fh_rdwr_id} missed FUSE read audit ({rdwr_reads_before} -> {rdwr_reads_after})"
        );
        assert!(
            ro_reads_after > ro_reads_before,
            "round {round}: second open O_RDONLY handle fh={fh_ro_id} missed FUSE read audit ({ro_reads_before} -> {ro_reads_after})"
        );

        let rs_after = wal
            .list_read_set_entries_for_session(&sample_session)
            .unwrap();
        assert!(
            rs_after.len() >= readset_before + 2,
            "round {round}: expected >=2 new ReadSet entries (one per handle), got {} -> {}",
            readset_before,
            rs_after.len()
        );
        let tail = &rs_after[rs_after.len() - 2..];
        for entry in tail {
            assert_eq!(entry.blob_hash.as_ref(), Some(&expected_hash));
            assert!(entry.hash_verified);
            assert_eq!(entry.read_at_epoch, None);
        }
    }
    drop(fh_ro_file);
    drop(fh_rdwr_file);

    // Variant 2 (40 rounds): Newly created O_RDWR file -> immediate `pwrite -> pread` (no fsync!).
    for round in 0..40u8 {
        let rel_name = format!("new_immediate_{round}.bin");
        let f = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(mnt.join(&rel_name))
            .unwrap();

        let payload = vec![0x90u8.wrapping_add(round); 4096];
        let expected_hash = hash_read_bytes(&payload);

        assert_eq!(f.write_at(&payload, 0).unwrap(), 4096);
        let mut out = [0u8; 4096];
        assert_eq!(f.read_at(&mut out, 0).unwrap(), 4096);
        assert_eq!(&out[..], &payload[..]);
        drop(f);

        let audit_for_file: Vec<_> = parse_audit()
            .into_iter()
            .filter(|r| r.op == "read" && r.rel_path == rel_name)
            .collect();
        assert!(
            !audit_for_file.is_empty(),
            "round {round}: immediate pwrite -> pread on new O_RDWR file '{rel_name}' missed FUSE read audit"
        );

        let rs_entries = wal
            .list_read_set_entries_for_session(&sample_session)
            .unwrap();
        let matched_rs: Vec<_> = rs_entries
            .iter()
            .filter(|e| e.rel_path == rel_name)
            .collect();
        assert!(
            !matched_rs.is_empty(),
            "round {round}: immediate pwrite -> pread on new O_RDWR file '{rel_name}' missed ReadSet"
        );
        assert_eq!(
            matched_rs.last().unwrap().blob_hash.as_ref(),
            Some(&expected_hash)
        );
        assert!(matched_rs.last().unwrap().hash_verified);
    }

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));
}

#[test]
fn same_pid_execve_updates_tool_comm_while_preserving_session_and_hardlinks_track_aliases() {
    use std::process::Command;

    use epoch_core::traits::ReadSetRecorder;
    use epoch_core::wal_store::WalStore;
    use epoch_fuse::VfsAuditRecord;

    let tmp = tempdir().expect("create tempdir");
    let backing = tmp.path().join("backing");
    let mnt = tmp.path().join("mnt");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();

    std::fs::write(backing.join("before_exec.txt"), b"read-by-python3\n").unwrap();
    std::fs::write(backing.join("after_exec.txt"), b"read-by-cat\n").unwrap();
    std::fs::write(backing.join("original.txt"), b"hardlink-shared-payload\n").unwrap();

    let wal = Arc::new(WalStore::open(store_dir.join("meta.sqlite")).expect("open WalStore"));
    let recorder: Arc<dyn ReadSetRecorder> = Arc::clone(&wal) as Arc<dyn ReadSetRecorder>;
    let fs = EpochFuseFs::new_with_store_dir(&backing, &store_dir)
        .expect("init EpochFuseFs")
        .with_wal_store(Arc::clone(&wal))
        .with_readset_recorder(recorder);

    let cfg = LoopbackMountConfig {
        workspace: backing,
        mountpoint: mnt.clone(),
        allow_non_empty: false,
        ready_file: None,
    };
    let session = spawn_loopback_mount(&cfg, fs).expect("spawn mount");

    // 1. Same-PID `python3` -> `os.execv("/bin/cat", ...)` across 10 rounds:
    for round in 0..10 {
        let sess_id = format!("sess-execve-{round}");
        let princ_id = format!("agent:test:{sess_id}");
        let py_code = "import os\nwith open('before_exec.txt', 'rb') as f:\n    assert f.read() == b'read-by-python3\\n'\nos.execv('/bin/cat', ['cat', 'after_exec.txt'])\n";
        let out = Command::new("python3")
            .arg("-c")
            .arg(py_code)
            .current_dir(&mnt)
            .env("EPOCH_SESSION_ID", &sess_id)
            .env("EPOCH_PRINCIPAL_ID", &princ_id)
            .output()
            .expect("spawn python3 -> execv(cat)");
        assert!(out.status.success(), "execve child failed: {out:?}");
        assert_eq!(out.stdout, b"read-by-cat\n");
    }

    let raw = std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl")).unwrap();
    let records: Vec<VfsAuditRecord> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();

    for round in 0..10 {
        let sess_id = format!("sess-execve-{round}");
        let princ_id = format!("agent:test:{sess_id}");

        let before_read = records
            .iter()
            .find(|r| r.session_id == sess_id && r.op == "read" && r.rel_path == "before_exec.txt")
            .unwrap_or_else(|| panic!("round {round}: missing before_exec.txt read audit"));
        let after_read = records
            .iter()
            .find(|r| r.session_id == sess_id && r.op == "read" && r.rel_path == "after_exec.txt")
            .unwrap_or_else(|| panic!("round {round}: missing after_exec.txt read audit"));

        assert_eq!(
            before_read.pid, after_read.pid,
            "execve must keep identical PID"
        );
        assert_eq!(before_read.principal_id, princ_id);
        assert_eq!(after_read.principal_id, princ_id);
        assert!(
            before_read.comm.starts_with("python"),
            "before execve expected python*, got '{}'",
            before_read.comm
        );
        assert_eq!(
            after_read.comm, "cat",
            "after execve on same PID expected comm='cat', got '{}'",
            after_read.comm
        );
    }

    // 2. Hard-link path attribution & explicit ambiguity semantics:
    std::fs::hard_link(mnt.join("original.txt"), mnt.join("alias.txt"))
        .expect("create hard link alias.txt");

    // 2a. Reading solely via `alias.txt` must record `rel_path == "alias.txt"` (NOT "original.txt")!
    let alias_data = std::fs::read(mnt.join("alias.txt")).expect("read via alias.txt");
    assert_eq!(alias_data, b"hardlink-shared-payload\n");

    let post_alias_records: Vec<VfsAuditRecord> =
        std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl"))
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
    let alias_read = post_alias_records
        .iter()
        .rfind(|r| r.op == "read" && r.rel_path == "alias.txt")
        .expect("reading alias.txt must record rel_path = 'alias.txt', not 'original.txt'");
    assert!(!alias_read.path_ambiguous);
    assert_eq!(
        alias_read.candidate_paths,
        vec!["alias.txt".to_string(), "original.txt".to_string()]
    );

    let alias_rs = wal
        .list_read_set_entries_for_session(&alias_read.session_id)
        .unwrap();
    assert!(
        alias_rs.iter().any(|e| e.rel_path == "alias.txt"),
        "ReadSet must also record confirmed hard-link path 'alias.txt'"
    );

    // 2b. When BOTH `original.txt` and `alias.txt` are held open simultaneously in the same PID,
    //     FUSE `read` cannot confirm which FD triggered the read and MUST preserve explicit ambiguity!
    let f_orig = File::open(mnt.join("original.txt")).unwrap();
    let f_alias = File::open(mnt.join("alias.txt")).unwrap();
    let mut ambig_buf = [0u8; 8];
    use std::os::unix::fs::FileExt;
    assert_eq!(f_alias.read_at(&mut ambig_buf, 0).unwrap(), 8);
    drop(f_alias);
    drop(f_orig);

    let final_records: Vec<VfsAuditRecord> =
        std::fs::read_to_string(store_dir.join("m1_vfs_audit.jsonl"))
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
    let ambig_read = final_records
        .iter()
        .rfind(|r| r.op == "read")
        .expect("expected ambiguous hard-link read record");
    assert!(
        ambig_read.path_ambiguous,
        "simultaneous multi-alias open in same PID must set path_ambiguous = true, got: {ambig_read:?}"
    );
    assert!(ambig_read.rel_path.starts_with("ambiguous:ino="));
    assert_eq!(
        ambig_read.candidate_paths,
        vec!["alias.txt".to_string(), "original.txt".to_string()]
    );

    drop(session);
    assert!(!is_mountpoint_in_proc_mounts(&mnt));
}
