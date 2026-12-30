//! Live-FUSE regression tests for round-2 read-path caching: controlled `FOPEN_KEEP_CACHE`,
//! same-view/cross-view page-cache eviction, retained `O_RDONLY` `A -> B -> A` snapshots,
//! pre-bound ReadSets on warm page-cache hits, `TtlPolicy::{Fixed, Adaptive}`, and `readdirplus`.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{ActorId, BranchId, ContentHash, SessionId};
use epochfs_core::readset::{ClaimStatus, ReadSetStatusEntry, readset_status};
use epochfs_core::wal_meta::{Journal, MetaDb};
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    DaemonRequest, DaemonResponse, TtlPolicy, build_multiview_probe,
    run_mount_multiview_with_ttl_policy, send_daemon_request, unmount,
};
use tempfile::TempDir;

static SERIAL: Mutex<()> = Mutex::new(());

fn fuse_available() -> bool {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_ok()
        && Command::new("fusermount3")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
}

const POLICIES: [(u64, TtlPolicy); 3] = [
    (0, TtlPolicy::Fixed),
    (1000, TtlPolicy::Fixed),
    (0, TtlPolicy::Adaptive),
];

struct Env {
    root: TempDir,
    lower: PathBuf,
    mnt: PathBuf,
    state_dir: PathBuf,
    daemon: Option<JoinHandle<epochfs_core::model::Result<()>>>,
}

impl Env {
    fn start(seed: &[(&str, &[u8])], ttl_ms: u64, policy: TtlPolicy, git: bool) -> Self {
        let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let lower = root.path().join("lower");
        let mnt = root.path().join("mnt");
        let state_dir = root.path().join("state");
        let runtime_dir = root.path().join("runtime");
        let ready = root.path().join("ready");
        for d in [&lower, &mnt, &state_dir, &runtime_dir] {
            fs::create_dir_all(d).unwrap();
        }
        for (rel, bytes) in seed {
            let p = lower.join(rel);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(&p, bytes).unwrap();
        }
        if git {
            for args in [
                &["init", "-q"][..],
                &["config", "user.name", "t"],
                &["config", "user.email", "t@t"],
                &["add", "-A"],
                &["commit", "-q", "-m", "base"],
            ] {
                run_git(&lower, args);
            }
        }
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
                "pc-ttl",
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_millis(50),
                },
                probe,
                callbacks,
                epochfs_core::model::ConflictMode::Sidecar,
                true,
                Duration::from_millis(ttl_ms),
                policy,
            )
        });
        let start = Instant::now();
        while !ready.exists() {
            assert!(!daemon.is_finished(), "daemon exited before ready");
            assert!(start.elapsed() < Duration::from_secs(10), "mount timeout");
            thread::sleep(Duration::from_millis(10));
        }
        Self {
            lower: fs::canonicalize(&lower).unwrap(),
            mnt: fs::canonicalize(&mnt).unwrap(),
            state_dir: fs::canonicalize(&state_dir).unwrap(),
            root,
            daemon: Some(daemon),
        }
    }

    fn view(&self, id: &str) -> PathBuf {
        let resp = send_daemon_request(
            &self.state_dir,
            &DaemonRequest::CreateView {
                view_id: Some(id.to_string()),
                mountpoint: self.root.path().join(format!("mnt_{id}")),
                actor_id: ActorId::new(format!("agent:{id}")),
                session_id: SessionId::new(format!("{id}-s")),
            },
        )
        .unwrap();
        match resp {
            DaemonResponse::ViewCreated { view } => view.mountpoint,
            other => panic!("CreateView failed: {other:?}"),
        }
    }

    fn readset(&self, view: &str) -> Vec<ReadSetStatusEntry> {
        let flushed = send_daemon_request(&self.state_dir, &DaemonRequest::FlushReadSets).unwrap();
        assert!(matches!(flushed, DaemonResponse::Flushed), "{flushed:?}");
        let db = MetaDb::open_read_only(self.state_dir.join("meta.db")).unwrap();
        readset_status(
            &db,
            Some(&SessionId::new(format!("{view}-s"))),
            &BranchId::new("main"),
            false,
        )
        .unwrap()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        if let Some(d) = self.daemon.take() {
            let _ = unmount(&self.mnt);
            let res = d.join().expect("daemon panicked");
            if !thread::panicking() {
                res.expect("daemon returned error");
            }
        }
    }
}

fn run_git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn read_all(path: &Path) -> Vec<u8> {
    let mut buf = Vec::new();
    File::open(path).unwrap().read_to_end(&mut buf).unwrap();
    buf
}

fn overwrite(path: &Path, bytes: &[u8]) {
    let mut f = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(path)
        .unwrap();
    f.write_all(bytes).unwrap();
}

/// Counts pages of `path` resident in this mount's kernel page cache via `mmap` + `mincore`.
fn resident_pages(path: &Path) -> (usize, usize) {
    let f = File::open(path).unwrap();
    let len = f.metadata().unwrap().len() as usize;
    let pages = len.div_ceil(4096);
    let mut vec = vec![0u8; pages];
    // SAFETY: read-only private mapping of a live file, unmapped before return; `vec` holds one
    // byte per page as required by `mincore`.
    unsafe {
        let p = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_PRIVATE,
            f.as_raw_fd(),
            0,
        );
        assert_ne!(p, libc::MAP_FAILED, "mmap failed");
        assert_eq!(libc::mincore(p, len, vec.as_mut_ptr()), 0);
        libc::munmap(p, len);
    }
    (vec.iter().filter(|b| **b & 1 == 1).count(), pages)
}

fn blob(tag: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| tag.wrapping_add((i % 251) as u8))
        .collect()
}

#[test]
fn warm_reopen_is_served_from_page_cache_and_readset_is_prebound_at_open() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    let a = blob(b'a', 256 * 1024);
    for (ttl, policy) in POLICIES {
        let env = Env::start(&[("warm.bin", &a), ("cold.bin", &a)], ttl, policy, false);
        let r = env.view("rd");
        assert_eq!(read_all(&r.join("warm.bin")), a);
        let (resident, total) = resident_pages(&r.join("warm.bin"));
        assert_eq!(
            resident, total,
            "{policy:?}/{ttl}: clean O_RDONLY reopen must keep warm page cache (FOPEN_KEEP_CACHE)"
        );
        // Opening without issuing a single FUSE_READ still binds the ReadSet.
        drop(File::open(r.join("cold.bin")).unwrap());
        let rs = env.readset("rd");
        let h = ContentHash::of(&a);
        for path in ["warm.bin", "cold.bin"] {
            let e = rs
                .iter()
                .find(|e| e.rel_path.as_str() == path)
                .unwrap_or_else(|| panic!("{policy:?}/{ttl}: missing ReadSet for {path}: {rs:?}"));
            assert_eq!(e.content_hash, h);
            assert_eq!(e.status, ClaimStatus::Fresh);
        }
    }
}

#[test]
fn same_view_and_cross_view_overwrites_never_serve_stale_page_cache() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    let (a, b, c) = (
        blob(b'a', 64 * 1024),
        blob(b'b', 64 * 1024),
        blob(b'c', 64 * 1024),
    );
    for (ttl, policy) in POLICIES {
        let env = Env::start(&[("f.bin", &a)], ttl, policy, false);
        let r = env.view("rd");
        let w = env.view("wr");
        let f = r.join("f.bin");
        assert_eq!(read_all(&f), a);
        assert_eq!(
            resident_pages(&f).0,
            16,
            "{policy:?}/{ttl}: A must be page-cached"
        );

        // Same view: same-size overwrite immediately followed by a re-read.
        overwrite(&f, &b);
        assert_eq!(
            read_all(&f),
            b,
            "{policy:?}/{ttl}: same-view stale page cache"
        );
        assert_eq!(
            read_all(&env.mnt.join("f.bin")),
            b,
            "{policy:?}/{ttl}: primary stale"
        );

        // Cross view: the sibling seal must evict the reader view's pages.
        overwrite(&w.join("f.bin"), &c);
        assert_eq!(
            read_all(&f),
            c,
            "{policy:?}/{ttl}: cross-view stale page cache"
        );
        assert_eq!(read_all(&env.mnt.join("f.bin")), c);
        assert_eq!(fs::read(env.lower.join("f.bin")).unwrap(), c);
    }
}

#[test]
fn retained_rdonly_fd_keeps_snapshot_across_a_b_a_and_rebinds_readset() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    let (a, b) = (blob(b'a', 32 * 1024), blob(b'b', 32 * 1024));
    for (ttl, policy) in POLICIES {
        let env = Env::start(&[("limit.conf", &a)], ttl, policy, false);
        let r = env.view("rd");
        let w = env.view("wr");
        let path = r.join("limit.conf");
        let mut buf = vec![0u8; a.len()];

        let fd_a = File::open(&path).unwrap();
        fd_a.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf, a);

        // Cross-view A -> B: a fresh fdB sees B, retained fdA keeps snapshot A even after fdB
        // pulled B through the same mount.
        overwrite(&w.join("limit.conf"), &b);
        assert_eq!(read_all(&path), b, "{policy:?}/{ttl}: fdB must observe B");
        fd_a.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(
            buf, a,
            "{policy:?}/{ttl}: fdA snapshot polluted by fdB page cache"
        );
        assert_eq!(
            read_all(&path),
            b,
            "{policy:?}/{ttl}: fdA pages polluted fdB"
        );

        // Cross-view B -> A: re-reading retained fdA rebinds the ReadSet to Fresh A.
        overwrite(&w.join("limit.conf"), &a);
        fd_a.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf, a);
        drop(fd_a);
        let rs = env.readset("rd");
        let e = rs
            .iter()
            .find(|e| e.rel_path.as_str() == "limit.conf")
            .expect("ReadSet entry");
        assert_eq!(e.content_hash, ContentHash::of(&a), "{policy:?}/{ttl}");
        assert_eq!(e.status, ClaimStatus::Fresh, "{policy:?}/{ttl}");

        // Same view A -> B while fdA2 is retained: fdA2 keeps A, new opens see B; even after fdA2
        // re-reads A and closes, a fresh fdC must still observe B (never stale A from page cache).
        let fd_a2 = File::open(&path).unwrap();
        fd_a2.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf, a);
        overwrite(&path, &b);
        assert_eq!(read_all(&path), b, "{policy:?}/{ttl}: same-view fdB stale");
        fd_a2.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf, a, "{policy:?}/{ttl}: same-view fdA2 snapshot polluted");
        drop(fd_a2);
        assert_eq!(
            read_all(&path),
            b,
            "{policy:?}/{ttl}: fdC read stale A left in page cache after closing retained fdA2"
        );
        // Also verify fsync on dirty O_WRONLY and O_RDWR handles evicts cleanly without deadlock.
        let mut wf = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        wf.write_all(&a).unwrap();
        wf.sync_all().unwrap();
        drop(wf);
        assert_eq!(
            read_all(&path),
            a,
            "{policy:?}/{ttl}: stale after O_WRONLY fsync"
        );
        let mut rwf = OpenOptions::new()
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        rwf.write_all(&b).unwrap();
        rwf.sync_all().unwrap();
        drop(rwf);
        assert_eq!(
            read_all(&path),
            b,
            "{policy:?}/{ttl}: stale after O_RDWR fsync"
        );
    }
}

#[test]
fn readdirplus_large_directory_listing_and_git_status_stay_accurate() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    let names: Vec<String> = (0..2000).map(|i| format!("big/f_{i:05}.txt")).collect();
    let bodies: Vec<Vec<u8>> = (0..2000)
        .map(|i| format!("body-{i}\n").into_bytes())
        .collect();
    let seed: Vec<(&str, &[u8])> = names
        .iter()
        .zip(&bodies)
        .map(|(n, b)| (n.as_str(), b.as_slice()))
        .collect();
    for (ttl, policy) in POLICIES {
        let env = Env::start(&seed, ttl, policy, true);
        for _round in 0..2 {
            let mut listed = 0;
            for entry in fs::read_dir(env.mnt.join("big")).unwrap() {
                let entry = entry.unwrap();
                let meta = fs::symlink_metadata(entry.path()).unwrap();
                let lower_meta =
                    fs::symlink_metadata(env.lower.join("big").join(entry.file_name())).unwrap();
                assert_eq!(meta.len(), lower_meta.len());
                assert!(meta.is_file());
                listed += 1;
            }
            assert_eq!(listed, 2000, "{policy:?}/{ttl}");
        }
        assert_eq!(
            run_git(&env.mnt, &["status", "--porcelain"]),
            "",
            "{policy:?}/{ttl}"
        );
        for name in names.iter().take(10) {
            fs::remove_file(env.mnt.join(name)).unwrap();
        }
        assert_eq!(fs::read_dir(env.mnt.join("big")).unwrap().count(), 1990);
        let status = run_git(&env.mnt, &["status", "--porcelain"]);
        assert_eq!(status.lines().count(), 10, "{policy:?}/{ttl}: {status}");
        assert!(status.lines().all(|l| l.starts_with(" D ")), "{status}");
    }
}

#[test]
fn cross_view_unlink_then_touch_under_ttl1000_and_rdwr_flush_load_never_fails() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    let env = Env::start(&[("churn.bin", b"seed")], 1000, TtlPolicy::Fixed, false);
    let view_a = env.view("agy-a");
    let view_b = env.view("agy-b");

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_bg = std::sync::Arc::clone(&stop);
    let churn_path = view_b.join("churn.bin");
    // Background `O_RDWR` write/close churn triggers continuous same-view page-cache evictions.
    let bg = thread::spawn(move || {
        let mut i = 0u64;
        while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&churn_path)
                .unwrap();
            f.write_all(&i.to_le_bytes()).unwrap();
            f.flush().unwrap();
            i += 1;
        }
    });

    for round in 0..60u32 {
        let target_a = view_a.join("git_02.txt");
        let target_b = view_b.join("git_02.txt");
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&target_b)
                .unwrap_or_else(|e| panic!("round {round} initial touch on view_b failed: {e:?}"));
            writeln!(f, "b-{round}").unwrap();
        }
        // Cache positive dentry on view_b, unlink on view_a, immediately `touch` on view_b.
        assert!(fs::metadata(&target_b).is_ok());
        fs::remove_file(&target_a).unwrap();
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&target_b)
                .unwrap_or_else(|e| {
                    panic!("round {round} post-unlink touch on view_b failed: {e:?}")
                });
            writeln!(f, "recreated-{round}").unwrap();
        }
        fs::remove_file(&target_b).unwrap();
    }

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    bg.join().unwrap();
}

#[test]
fn adaptive_git_skeleton_caching_preserves_branch_switch_and_gitfile_coexistence() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    let env = Env::start(&[("a.txt", b"main-v1\n")], 0, TtlPolicy::Adaptive, true);
    let view_a = env.view("git-a");
    let view_b = env.view("git-b");

    // Warm `.git` directory skeleton & file caches on both views.
    assert_eq!(run_git(&view_a, &["status", "--porcelain"]), "");
    assert_eq!(run_git(&view_b, &["status", "--porcelain"]), "");
    assert_eq!(read_all(&view_b.join("a.txt")), b"main-v1\n");

    // Create a feature branch, modify a.txt, commit on view_a.
    run_git(&view_a, &["checkout", "-q", "-b", "feat"]);
    overwrite(&view_a.join("a.txt"), b"feat-v2\n");
    run_git(&view_a, &["add", "a.txt"]);
    run_git(&view_a, &["commit", "-q", "-m", "feat commit"]);

    // view_b must immediately observe the new branch HEAD, status, and updated file!
    assert_eq!(
        run_git(&view_b, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(),
        "feat"
    );
    assert_eq!(run_git(&view_b, &["status", "--porcelain"]), "");
    assert_eq!(read_all(&view_b.join("a.txt")), b"feat-v2\n");

    // Switch back to initial branch on view_b -> view_a must see reversion & stale ReadSet!
    let main_branch = run_git(&view_b, &["branch", "--list", "master", "main"])
        .replace('*', "")
        .trim()
        .to_string();
    let target_branch = if main_branch.is_empty() {
        "master"
    } else {
        main_branch.lines().next().unwrap().trim()
    };
    run_git(&view_b, &["checkout", "-q", target_branch]);
    assert_eq!(
        run_git(&view_a, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(),
        target_branch
    );
    assert_eq!(read_all(&view_a.join("a.txt")), b"main-v1\n");

    // Verify ReadSet recorded on view_b for `feat-v2\n` became Stale after switching back.
    let rs = env.readset("git-b");
    let stale_feat = rs
        .iter()
        .find(|e| e.rel_path.as_str() == "a.txt" && e.content_hash == ContentHash::of(b"feat-v2\n"))
        .expect("feat-v2 ReadSet entry");
    assert_eq!(stale_feat.status, ClaimStatus::Stale);
}

#[test]
fn large_file_direct_io_sequential_readahead_and_cross_view_invalidation_live_fuse() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    if !fuse_available() {
        return;
    }
    // Use > 64 MiB default CasStore threshold (`65 MiB + 4097 B` unaligned tail) to exercise
    // the exact production `VFS_FOPEN_DIRECT_IO` double-buffered sequential readahead path.
    let len = 65 * 1024 * 1024 + 4097;
    let make_pattern = |seed: u8| -> Vec<u8> {
        let mut out = vec![0u8; len];
        for (i, chunk) in out.chunks_mut(1024 * 1024).enumerate() {
            let b = seed.wrapping_add((i % 239) as u8);
            chunk.fill(b);
            if chunk.len() >= 8 {
                chunk[..8].copy_from_slice(&(i as u64).to_le_bytes());
            }
        }
        out
    };
    let data_a = make_pattern(0x21);
    let data_b = make_pattern(0x73);
    let hash_a = ContentHash::of(&data_a);

    let env = Env::start(&[("huge.bin", &data_a)], 1000, TtlPolicy::Adaptive, false);
    let rd = env.view("rd");
    let wr = env.view("wr");
    let rd_path = rd.join("huge.bin");
    let wr_path = wr.join("huge.bin");

    // 1. Sequential multi-chunk read with 1 MiB buffer + unaligned tail & EOF.
    let mut fd_a = File::open(&rd_path).unwrap();
    let mut got = Vec::with_capacity(len);
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = fd_a.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        got.extend_from_slice(&buf[..n]);
    }
    assert_eq!(got.len(), len);
    assert_eq!(ContentHash::of(&got), hash_a);

    // 2. Cross-view overwrite A -> B while `fd_a` is retained.
    overwrite(&wr_path, &data_b);

    // Fresh fd on `rd` must see 100% B (cross-view invalidation cleared stale readahead).
    let got_b = read_all(&rd_path);
    assert_eq!(got_b.len(), len);
    assert_eq!(ContentHash::of(&got_b), ContentHash::of(&data_b));

    // Retained `fd_a` must STILL read exact snapshot A (head & unaligned tail)!
    let mut head_a = vec![0u8; 1024 * 1024];
    fd_a.read_exact_at(&mut head_a, 0).unwrap();
    assert_eq!(head_a, &data_a[..1024 * 1024]);
    let mut tail_a = vec![0u8; 4097];
    fd_a.read_exact_at(&mut tail_a, (len - 4097) as u64)
        .unwrap();
    assert_eq!(tail_a, &data_a[len - 4097..]);

    // 3. Cross-view B -> A and re-read retained `fd_a` -> ReadSet rebinds to Fresh A!
    overwrite(&wr_path, &data_a);
    fd_a.read_exact_at(&mut head_a, 0).unwrap();
    assert_eq!(head_a, &data_a[..1024 * 1024]);
    drop(fd_a);

    let rs = env.readset("rd");
    let e = rs
        .iter()
        .find(|e| e.rel_path.as_str() == "huge.bin")
        .expect("ReadSet entry for huge.bin");
    assert_eq!(e.content_hash, hash_a);
    assert_eq!(e.status, ClaimStatus::Fresh);
}
