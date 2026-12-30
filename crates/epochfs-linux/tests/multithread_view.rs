//! Several request threads serving one view: a slow request must not hold up unrelated ones, while
//! operations on one handle stay in order and no stale content is served.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::intercept::SharedInterceptRuntime;
use epochfs_core::model::{
    BranchId, ConflictMode, ContentHash, EpochError, FileKind, Result as CoreResult,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::wal_meta::Journal;
use epochfs_linux::fuse_fs::{
    DefaultProcProbe, EpochFuseFs, InterceptConfig, fuse_threads, spawn_view,
};
use epochfs_linux::mount::{
    TtlPolicy, build_multiview_probe, run_mount_multiview_with_ttl_policy, unmount,
};
use fuser::BackgroundSession;
use tempfile::TempDir;

/// Rounds of each stress test; the acceptance run sets 100.
fn rounds() -> usize {
    std::env::var("EPOCHFS_STRESS_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3)
}

/// Aborts the process if a test hangs: a deadlocked mount would otherwise block even the unmount.
struct Watchdog(#[allow(dead_code)] mpsc::Sender<()>);

impl Watchdog {
    fn start(name: &'static str, limit: Duration) -> Self {
        let (tx, rx) = mpsc::channel::<()>();
        thread::spawn(move || {
            if rx.recv_timeout(limit) == Err(mpsc::RecvTimeoutError::Timeout) {
                eprintln!("{name}: no progress for {limit:?}, assuming a deadlock");
                std::process::abort();
            }
        });
        Self(tx)
    }
}

/// Holds up attribution, and with it any seal, while closed.
#[derive(Default)]
struct Gate {
    closed: Mutex<bool>,
    changed: Condvar,
    waiting: AtomicU64,
}

impl Gate {
    fn set_closed(&self, closed: bool) {
        *self.closed.lock().unwrap() = closed;
        self.changed.notify_all();
    }

    fn pass(&self) {
        let mut closed = self.closed.lock().unwrap();
        self.waiting.fetch_add(1, Ordering::SeqCst);
        while *closed {
            closed = self.changed.wait(closed).unwrap();
        }
        self.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

struct GatedProbe(Arc<Gate>);

impl AttributionProbe for GatedProbe {
    fn resolve(&self, view_id: &str, pid: u32, uid: u32) -> CoreResult<AttributedIdentity> {
        self.0.pass();
        DefaultProcProbe.resolve(view_id, pid, uid)
    }
}

struct GatedMount {
    _dir: TempDir,
    mnt: PathBuf,
    gate: Arc<Gate>,
    session: Option<BackgroundSession>,
}

impl GatedMount {
    fn new() -> Option<Self> {
        let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let [lower, state_dir, mnt] = ["lower", "state", "mnt"].map(|n| dir.path().join(n));
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt).unwrap();
        fs::write(lower.join("other.txt"), b"other").unwrap();
        fs::write(lower.join("big.txt"), b"old").unwrap();
        let gate = Arc::new(Gate::default());
        let (journal, _) = Journal::open(&state_dir).unwrap();
        let shared = SharedInterceptRuntime::new(
            lower,
            journal,
            CasStore::open(&state_dir, CasConfig::default()).unwrap(),
            InterceptConfig {
                state_dir,
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::ZERO,
            },
            Arc::new(GatedProbe(Arc::clone(&gate))),
        )
        .unwrap();
        let view = EpochFuseFs::with_shared_runtime(shared, "primary");
        match spawn_view(view, &mnt, "multithread") {
            Ok(session) => Some(Self {
                _dir: dir,
                mnt,
                gate,
                session: Some(session),
            }),
            Err(e) => {
                eprintln!("FUSE unavailable, skipping: {e}");
                None
            }
        }
    }
}

impl Drop for GatedMount {
    fn drop(&mut self) {
        self.gate.set_closed(false);
        if let Some(session) = self.session.take() {
            let _ = session.umount_and_join();
        }
    }
}

#[test]
fn a_seal_in_progress_blocks_neither_other_files_nor_stat_of_the_same_file() {
    if fuse_threads() < 2 {
        eprintln!("needs at least two request threads, skipping");
        return;
    }
    let Some(m) = GatedMount::new() else { return };
    let _dog = Watchdog::start("seal_in_progress", Duration::from_secs(60));

    let big = m.mnt.join("big.txt");
    let mut file = OpenOptions::new().write(true).open(&big).unwrap();
    file.write_all(b"new content").unwrap();
    m.gate.set_closed(true);
    let closer = {
        // From this thread `close()` would not seal (it neither opened nor wrote the file).
        thread::spawn(move || {
            file.sync_all().unwrap();
            drop(file);
        })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while m.gate.waiting.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "the seal never started");
        thread::sleep(Duration::from_millis(1));
    }

    let (tx, rx) = mpsc::channel();
    let mnt = m.mnt.clone();
    thread::spawn(move || {
        let other = fs::metadata(mnt.join("other.txt")).unwrap().len();
        let same = fs::metadata(mnt.join("big.txt")).unwrap().len();
        let entries = fs::read_dir(&mnt).unwrap().count();
        let _ = tx.send((other, same, entries));
    });
    let seen = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("stat waited for an unrelated seal");
    assert_eq!(seen, (5, 3, 2), "the sealed content is not visible yet");
    assert!(!closer.is_finished());

    m.gate.set_closed(false);
    closer.join().unwrap();
    assert_eq!(fs::read(&big).unwrap(), b"new content");
}

struct Env {
    root: TempDir,
    lower: PathBuf,
    mnt: PathBuf,
    daemon: Option<JoinHandle<CoreResult<()>>>,
}

impl Env {
    fn start(ttl_ms: u64, policy: TtlPolicy) -> Option<Self> {
        if OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_err()
        {
            eprintln!("/dev/fuse unavailable, skipping");
            return None;
        }
        let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let [lower, mnt, state_dir, runtime_dir] =
            ["lower", "mnt", "state", "runtime"].map(|n| root.path().join(n));
        for d in [&lower, &mnt, &state_dir, &runtime_dir] {
            fs::create_dir_all(d).unwrap();
        }
        let ready = root.path().join("ready");
        let main = BranchId::new("main");
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &main)
            .unwrap();
        let (probe, callbacks) = build_multiview_probe(&mnt, Some(runtime_dir), None).unwrap();
        let daemon = {
            let (lower, mnt, ready) = (lower.clone(), mnt.clone(), ready.clone());
            thread::spawn(move || {
                run_mount_multiview_with_ttl_policy(
                    &lower,
                    &mnt,
                    "multithread",
                    Some(&ready),
                    journal,
                    cas,
                    InterceptConfig {
                        state_dir,
                        branch_id: main,
                        coalesce_window: Duration::from_millis(50),
                    },
                    probe,
                    callbacks,
                    ConflictMode::Sidecar,
                    true,
                    Duration::from_millis(ttl_ms),
                    policy,
                )
            })
        };
        let start = Instant::now();
        while !ready.exists() {
            assert!(!daemon.is_finished(), "daemon exited before ready");
            assert!(start.elapsed() < Duration::from_secs(10), "mount timeout");
            thread::sleep(Duration::from_millis(5));
        }
        Some(Self {
            lower,
            mnt,
            root,
            daemon: Some(daemon),
        })
    }

    /// Unmounts, then checks that `lower` holds exactly what the committed history says.
    fn finish(mut self) {
        unmount(&self.mnt).unwrap();
        self.daemon
            .take()
            .unwrap()
            .join()
            .expect("daemon panicked")
            .expect("daemon returned error");
        let state_dir = self.root.path().join("state");
        let main = BranchId::new("main");
        // A child forked by a test running in parallel may hold a copy of the lock for a moment.
        let deadline = Instant::now() + Duration::from_secs(10);
        let journal = loop {
            match Journal::open(&state_dir) {
                Ok((journal, _)) => break journal,
                Err(EpochError::Conflict(_)) if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(e) => panic!("reopen: {e}"),
            }
        };
        let recorded: BTreeMap<String, ContentHash> = journal
            .db()
            .list_tree_entries(&main)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == FileKind::File)
            .map(|e| (e.rel_path.to_string(), e.content_hash.unwrap()))
            .collect();
        let mut actual = BTreeMap::new();
        hash_files(&self.lower, &self.lower, &mut actual);
        assert_eq!(recorded, actual, "history and lower_dir disagree");
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        // A failed test may still have files open for a moment. Joining a daemon that is still
        // mounted would hang and hide the failure.
        if let Some(d) = self.daemon.take() {
            let deadline = Instant::now() + Duration::from_secs(10);
            while unmount(&self.mnt).is_err() {
                if Instant::now() > deadline {
                    return;
                }
                thread::sleep(Duration::from_millis(20));
            }
            let _ = d.join();
        }
    }
}

fn hash_files(root: &Path, dir: &Path, out: &mut BTreeMap<String, ContentHash>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            hash_files(root, &path, out);
        } else {
            let rel = path.strip_prefix(root).unwrap().to_str().unwrap();
            out.insert(rel.to_string(), ContentHash::of(&fs::read(&path).unwrap()));
        }
    }
}

const POLICIES: [(u64, TtlPolicy); 3] = [
    (0, TtlPolicy::Fixed),
    (1000, TtlPolicy::Fixed),
    (0, TtlPolicy::Adaptive),
];

#[test]
fn mixed_operations_from_many_threads_stay_correct_and_recorded() {
    let _dog = Watchdog::start(
        "mixed_operations",
        Duration::from_secs(60 + 5 * rounds() as u64),
    );
    for (ttl, policy) in POLICIES {
        let Some(env) = Env::start(ttl, policy) else {
            return;
        };
        fs::create_dir(env.mnt.join("shared")).unwrap();
        let workers: Vec<_> = (0..8)
            .map(|id| {
                let mnt = env.mnt.clone();
                thread::spawn(move || {
                    let own = mnt.join(format!("own{id}"));
                    fs::create_dir(&own).unwrap();
                    for round in 0..rounds() * 4 {
                        private_files(&own, round);
                        contended_files(&mnt.join("shared"), id, round);
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
        env.finish();
    }
}

fn private_files(dir: &Path, round: usize) {
    let body = format!("{}-{round}\n", dir.display()).repeat(1 + round % 700);
    let (tmp, dst) = (dir.join("tmp"), dir.join(format!("f{}", round % 3)));
    let mut file = File::create(&tmp).unwrap();
    file.write_all(body.as_bytes()).unwrap();
    if round.is_multiple_of(3) {
        file.sync_all().unwrap();
    }
    drop(file);
    fs::rename(&tmp, &dst).unwrap();
    assert_eq!(fs::read(&dst).unwrap(), body.as_bytes());
    assert_eq!(fs::metadata(&dst).unwrap().len(), body.len() as u64);

    let mut file = OpenOptions::new().append(true).open(&dst).unwrap();
    file.write_all(b"tail").unwrap();
    drop(file);
    assert!(fs::read(&dst).unwrap().ends_with(b"\ntail"));

    let sub = dir.join("sub");
    fs::create_dir(&sub).unwrap();
    fs::write(sub.join("x"), b"x").unwrap();
    assert_eq!(fs::read_dir(&sub).unwrap().count(), 1);
    fs::remove_file(sub.join("x")).unwrap();
    fs::remove_dir(&sub).unwrap();
    assert_eq!(fs::metadata(&sub).unwrap_err().kind(), ErrorKind::NotFound);
}

/// Every thread fights over the same few names, so any step may lose a race; none may hang or
/// fail in another way.
fn contended_files(dir: &Path, id: usize, round: usize) {
    fn lost_race<T>(res: std::io::Result<T>) -> Option<T> {
        match res {
            Ok(v) => Some(v),
            Err(e)
                if e.kind() == ErrorKind::NotFound
                    || matches!(e.raw_os_error(), Some(libc::ESTALE | libc::EAGAIN)) =>
            {
                None
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    let name = |n: usize| dir.join(format!("s{}", n % 3));
    lost_race(fs::write(name(round), format!("{id}-{round}")));
    for entry in fs::read_dir(dir).unwrap() {
        lost_race(entry.unwrap().metadata());
    }
    lost_race(fs::read(name(round + 1)));
    lost_race(fs::rename(name(round), name(round + 1)));
    if round % 2 == id % 2 {
        lost_race(fs::remove_file(name(round + 2)));
    }
}

#[test]
fn operations_on_one_handle_stay_in_order() {
    let _dog = Watchdog::start("one_handle", Duration::from_secs(60 + 2 * rounds() as u64));
    let Some(env) = Env::start(0, TtlPolicy::Fixed) else {
        return;
    };
    for round in 0..rounds() {
        let path = env.mnt.join(format!("counter{}", round % 4));
        let file = Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .unwrap(),
        );
        file.write_all_at(&0u64.to_le_bytes(), 0).unwrap();
        let written = Arc::new(AtomicU64::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let stop_observers = SetOnDrop(Arc::clone(&done));
        let observers: Vec<_> = (0..3)
            .map(|n| {
                let (file, written, done) =
                    (Arc::clone(&file), Arc::clone(&written), Arc::clone(&done));
                thread::spawn(move || {
                    while !done.load(Ordering::Acquire) {
                        let floor = written.load(Ordering::Acquire);
                        if n == 0 {
                            file.sync_data().unwrap();
                        }
                        let mut buf = [0u8; 8];
                        file.read_exact_at(&mut buf, 0).unwrap();
                        let seen = u64::from_le_bytes(buf);
                        assert!(seen >= floor, "read {seen} after {floor} was written");
                    }
                })
            })
            .collect();
        for i in 1..=100u64 {
            file.write_all_at(&i.to_le_bytes(), 0).unwrap();
            file.write_all_at(&i.to_le_bytes(), 8 * i).unwrap();
            written.store(i, Ordering::Release);
        }
        drop(stop_observers);
        for o in observers {
            o.join().unwrap();
        }
        drop(file);
        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len(), 808);
        assert_eq!(bytes[..8], 100u64.to_le_bytes());
        for i in 1..=100u64 {
            assert_eq!(bytes[8 * i as usize..][..8], i.to_le_bytes());
        }
    }
    env.finish();
}

/// The first open after a change is told to drop the old cached pages, but an open answered right
/// after it may read before that has happened.
#[test]
fn simultaneous_opens_after_a_change_never_read_old_pages() {
    const READERS: usize = 8;
    const LEN: usize = 8192;
    let _dog = Watchdog::start("old pages", Duration::from_secs(60 + 5 * rounds() as u64));
    let Some(env) = Env::start(0, TtlPolicy::Fixed) else {
        return;
    };
    let path = env.mnt.join("file.txt");
    fs::write(&path, [0u8; LEN]).unwrap();
    for v in 1..=rounds() * 200 {
        let byte = (v % 251) as u8;
        // Reading through a handle that is older than the change caches old pages after it.
        let old = File::open(&path).unwrap();
        fs::write(&path, [byte; LEN]).unwrap();
        old.read_at(&mut [0u8; LEN], 0).unwrap();
        drop(old);
        let start = Barrier::new(READERS);
        thread::scope(|s| {
            for _ in 0..READERS {
                s.spawn(|| {
                    start.wait();
                    let bytes = fs::read(&path).unwrap();
                    assert!(
                        bytes.len() == LEN && bytes.iter().all(|&b| b == byte),
                        "version {v}: read {} bytes starting with {}, want {byte}",
                        bytes.len(),
                        bytes[0],
                    );
                });
            }
        });
    }
    env.finish();
}

/// Raises a stop flag when dropped, including while a failed assertion unwinds.
struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn a_finished_write_is_seen_by_every_thread_of_the_view() {
    const READERS: usize = 4;
    let _dog = Watchdog::start("freshness", Duration::from_secs(60 + 2 * rounds() as u64));
    for (ttl, policy) in POLICIES {
        let Some(env) = Env::start(ttl, policy) else {
            return;
        };
        let path = env.mnt.join("file.txt");
        let body = |v: usize| format!("{v:08}").repeat(1024 + v % 7);
        fs::write(&path, body(0)).unwrap();
        let done = Arc::new(AtomicBool::new(false));
        // A failed assertion must stop the noise too, or unmounting would wait for it forever.
        let stop_noise = SetOnDrop(Arc::clone(&done));
        // Keeps old pages and attributes flowing into the kernel caches while the file changes.
        let noise: Vec<_> = (0..2)
            .map(|_| {
                let (path, done) = (path.clone(), Arc::clone(&done));
                thread::spawn(move || {
                    let mut buf = Vec::new();
                    while !done.load(Ordering::Acquire) {
                        if let Ok(mut f) = File::open(&path) {
                            let _ = f.read_to_end(&mut buf);
                        }
                        let _ = fs::metadata(&path).map(|m| m.size());
                        buf.clear();
                    }
                })
            })
            .collect();
        for v in 1..=rounds() * 10 {
            if v % 2 == 0 {
                fs::write(&path, body(v)).unwrap();
            } else {
                let tmp = env.mnt.join("file.tmp");
                fs::write(&tmp, body(v)).unwrap();
                fs::rename(&tmp, &path).unwrap();
            }
            let want = body(v);
            let want_len = want.len() as u64;
            let start = Arc::new(Barrier::new(READERS));
            let readers: Vec<_> = (0..READERS)
                .map(|_| {
                    let (path, start) = (path.clone(), Arc::clone(&start));
                    thread::spawn(move || {
                        start.wait();
                        let mut len = fs::metadata(&path).unwrap().len();
                        if len != want_len && (ttl, policy) != (0, TtlPolicy::Fixed) {
                            // With cached attributes, a short read through a handle still open on
                            // the previous version makes the kernel shrink its cached size for a
                            // moment, with any number of threads. It must not outlast that read.
                            thread::sleep(Duration::from_millis(5));
                            len = fs::metadata(&path).unwrap().len();
                        }
                        (len, fs::read(&path).unwrap())
                    })
                })
                .collect();
            for r in readers {
                let (len, bytes) = r.join().unwrap();
                assert!(
                    bytes == want.as_bytes() && len == want_len,
                    "{policy:?}/{ttl} version {v}: stale read (stat {len}, read {} bytes of {:?}, \
                     want {})",
                    bytes.len(),
                    String::from_utf8_lossy(&bytes[..8.min(bytes.len())]),
                    want.len(),
                );
            }
        }
        drop(stop_noise);
        for n in noise {
            n.join().unwrap();
        }
        env.finish();
    }
}

/// Linux errno of an open or stat that met a replaced file twice in a row.
const ESTALE: i32 = 116;

#[test]
fn a_file_replaced_by_rename_is_never_missing() {
    let Some(env) = Env::start(0, TtlPolicy::Fixed) else {
        return;
    };
    let _dog = Watchdog::start("replaced_by_rename", Duration::from_secs(120));
    let (file, tmp) = (env.mnt.join("f"), env.mnt.join("f.tmp"));
    fs::write(&file, b"0").unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                while !done.load(Ordering::SeqCst) {
                    for seen in [fs::read(&file).map(|_| ()), fs::metadata(&file).map(|_| ())] {
                        if let Err(e) = seen {
                            assert_eq!(e.raw_os_error(), Some(ESTALE), "{e}");
                        }
                    }
                }
            });
        }
        for i in 0..400 * rounds() {
            fs::write(&tmp, i.to_string()).unwrap();
            fs::rename(&tmp, &file).unwrap();
        }
        done.store(true, Ordering::SeqCst);
    });
    env.finish();
}
