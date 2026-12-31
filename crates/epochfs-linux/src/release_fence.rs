//! Waits until a view has finished the requests the kernel queued before a point in time.

use std::collections::HashSet;
use std::ffi::{CStr, CString};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::{Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use crate::request_turns::RequestTurns;

/// Makes all request threads of one view meet.
///
/// The kernel hands requests out in queue order, but with several threads an earlier request may
/// still be running, or be read and not yet dispatched, when a later one is answered. So one probe
/// request proves nothing. [`Self::wait`] sends one probe per request thread and holds each thread
/// that picks one up in [`Self::meet`] until all of them are there. A thread is there only once it
/// is done with whatever it read before, and it read everything queued ahead of the probes before
/// the last probe was picked up. With one thread this is a single synchronous request.
///
/// Threads parked by [`RequestTurns`] have finished what they read, and are brought back for the
/// whole round so that every thread can pick up a probe.
#[derive(Debug)]
pub(crate) struct ReleaseFence {
    threads: usize,
    turns: RequestTurns,
    /// Serializes rounds. Taken before `round`.
    waiter: Mutex<()>,
    /// Leaf lock.
    round: Mutex<Round>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct Round {
    id: u64,
    /// Process ids of the probes that have not been picked up yet.
    probes: HashSet<u32>,
    arrived: usize,
    over: bool,
}

impl ReleaseFence {
    pub(crate) fn new(threads: usize) -> Self {
        Self {
            threads,
            turns: RequestTurns::new(threads),
            waiter: Mutex::default(),
            round: Mutex::new(Round {
                over: true,
                ..Round::default()
            }),
            changed: Condvar::new(),
        }
    }

    pub(crate) fn threads(&self) -> usize {
        self.threads
    }

    pub(crate) fn turns(&self) -> &RequestTurns {
        &self.turns
    }

    fn lock(&self) -> MutexGuard<'_, Round> {
        self.round.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Called by a request thread for each `FUSE_OPENDIR` on the view's root, holding no lock.
    /// Returns `false` at once unless `pid` is a probe of the current round.
    pub(crate) fn meet(&self, pid: u32) -> bool {
        let mut round = self.lock();
        if !round.probes.remove(&pid) {
            return false;
        }
        round.arrived += 1;
        if round.arrived == self.threads {
            round.over = true;
            self.changed.notify_all();
            return true;
        }
        let id = round.id;
        while round.id == id && !round.over {
            round = self.changed.wait(round).unwrap_or_else(|e| e.into_inner());
        }
        true
    }

    /// Returns `true` once the view at `mountpoint` has finished every request queued before this
    /// call, or `false` if `deadline` passes first. Must be called without core locks, because the
    /// request threads need them to finish.
    pub(crate) fn wait(&self, mountpoint: &Path, deadline: Instant) -> bool {
        let Ok(root) = CString::new(mountpoint.as_os_str().as_bytes()) else {
            return false;
        };
        let _turn = self.waiter.lock().unwrap_or_else(|e| e.into_inner());
        let _all = self.turns.serve_with_all();
        // Held until all probes are registered: a probe that is already picked up waits in `meet`.
        let mut round = self.lock();
        *round = Round {
            id: round.id + 1,
            ..Round::default()
        };
        let mut children = Vec::with_capacity(self.threads);
        for _ in 0..self.threads {
            let Some(pid) = fork_probe(&root) else {
                round.over = true;
                break;
            };
            round.probes.insert(pid as u32);
            children.push(pid);
        }
        while !round.over {
            let left = deadline.saturating_duration_since(Instant::now());
            // A probe ends before the round does only if it could not open the root.
            if left.is_zero() || reap_finished(&mut children) {
                break;
            }
            round = self
                .changed
                .wait_timeout(round, left.min(PROBE_CHECK_INTERVAL))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        let met = round.arrived == self.threads;
        // Lets the threads that did arrive go on; probes still on their way pass through `meet`.
        round.over = true;
        round.probes.clear();
        self.changed.notify_all();
        drop(round);
        reap(children, if met { deadline } else { Instant::now() });
        met
    }
}

/// How often [`ReleaseFence::wait`] looks for probes that failed.
const PROBE_CHECK_INTERVAL: Duration = Duration::from_millis(5);

/// Forks a child that opens `root` once and exits.
///
/// The daemon must not make such a request itself. If it is killed after reading its own request,
/// the requesting thread waits for an answer uninterruptibly, keeps the process and thereby
/// `/dev/fuse` open, and the kernel never aborts the connection: the daemon cannot die and keeps
/// the workspace locked. The child holds none of the daemon's descriptors, so the connection is
/// aborted as soon as the daemon dies, which ends the child's request too.
fn fork_probe(root: &CStr) -> Option<libc::pid_t> {
    // SAFETY: `sysconf` has no preconditions.
    let max_fd = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) }.clamp(1024, 1 << 20) as libc::c_int;
    // SAFETY: this process has several threads, so until `_exit` the child makes only
    // async-signal-safe calls, does not allocate and takes no lock.
    let pid = unsafe { libc::fork() };
    if pid == 0 {
        // SAFETY: as above; `root` is a valid C string in the child's copy of the memory.
        unsafe {
            if libc::syscall(libc::SYS_close_range, 0, libc::c_uint::MAX, 0) != 0 {
                for fd in 0..max_fd {
                    libc::close(fd);
                }
            }
            libc::open(root.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY);
            libc::_exit(0);
        }
    }
    (pid > 0).then_some(pid)
}

/// Reaps the children that have exited and returns whether there were any.
fn reap_finished(children: &mut Vec<libc::pid_t>) -> bool {
    let before = children.len();
    // SAFETY: each pid is our own child, not reaped yet; a null status is allowed.
    children.retain(|&pid| unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) } == 0);
    children.len() < before
}

/// Reaps `children`, in the background once `deadline` has passed: on a view that no longer
/// answers, a probe hangs until the view is unmounted.
fn reap(mut children: Vec<libc::pid_t>, deadline: Instant) {
    loop {
        reap_finished(&mut children);
        if children.is_empty() {
            return;
        }
        if Instant::now() >= deadline {
            break;
        }
        thread::sleep(Duration::from_micros(100));
    }
    let _ = thread::Builder::new()
        .name("epochfs-fence-reap".to_string())
        .spawn(move || {
            for pid in children {
                // SAFETY: as in `reap_finished`; nothing else waits for these children.
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                    libc::waitpid(pid, std::ptr::null_mut(), 0);
                }
            }
        });
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::{Arc, mpsc};

    use epochfs_core::cas::CasStore;
    use epochfs_core::intercept::{InterceptConfig, SharedInterceptRuntime};
    use epochfs_core::model::{BranchId, Result as CoreResult};
    use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
    use epochfs_core::wal_meta::Journal;
    use fuser::BackgroundSession;

    use super::*;
    use crate::fuse_fs::{DefaultProcProbe, EpochFuseFs, spawn_view};

    /// Holds up attribution, and with it any seal, while closed.
    #[derive(Default)]
    struct Gate {
        closed: Mutex<bool>,
        opened: Condvar,
    }

    impl Gate {
        fn set_closed(&self, closed: bool) {
            *self.closed.lock().unwrap() = closed;
            self.opened.notify_all();
        }
    }

    struct GatedProbe(Arc<Gate>);

    impl AttributionProbe for GatedProbe {
        fn resolve(&self, view_id: &str, pid: u32, uid: u32) -> CoreResult<AttributedIdentity> {
            let mut closed = self.0.closed.lock().unwrap();
            while *closed {
                closed = self.0.opened.wait(closed).unwrap();
            }
            drop(closed);
            DefaultProcProbe.resolve(view_id, pid, uid)
        }
    }

    /// Runs the named test again in a process of its own and returns `true`, or returns `false` in
    /// that process. Other tests of this binary fork children, which hold copies of all open files
    /// for a moment. A file closed here would then be released later than the test assumes, and the
    /// probes forked here would do the same to other tests. The daemon itself never has files open
    /// on its own mounts.
    fn runs_in_own_process(name: &str) -> bool {
        const MARK: &str = "EPOCHFS_TEST_OWN_PROCESS";
        if std::env::var_os(MARK).is_some() {
            return false;
        }
        let name = format!("release_fence::tests::{name}");
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--show-output"])
            .env(MARK, "1")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        println!("{text}{}", String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success(), "{name} failed in its own process");
        assert!(text.contains("1 passed"), "{name} did not run");
        true
    }

    struct Mounted {
        _dir: tempfile::TempDir,
        mnt: PathBuf,
        gate: Arc<Gate>,
        shared: Arc<SharedInterceptRuntime>,
        fence: Arc<ReleaseFence>,
        session: Option<BackgroundSession>,
    }

    impl Mounted {
        fn new() -> Option<Self> {
            let dir = tempfile::TempDir::new().unwrap();
            let [lower, state_dir, mnt] = ["lower", "state", "mnt"].map(|n| dir.path().join(n));
            fs::create_dir_all(&lower).unwrap();
            fs::create_dir_all(&mnt).unwrap();
            let gate = Arc::new(Gate::default());
            let (journal, _) = Journal::open(&state_dir).unwrap();
            let shared = SharedInterceptRuntime::new(
                lower,
                journal,
                CasStore::open(&state_dir, Default::default()).unwrap(),
                InterceptConfig {
                    state_dir: state_dir.clone(),
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::ZERO,
                },
                Arc::new(GatedProbe(Arc::clone(&gate))),
            )
            .unwrap();
            let view = EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "primary");
            let fence = view.release_fence();
            let session = match spawn_view(view, &mnt, "fence") {
                Ok(session) => session,
                Err(e) => {
                    eprintln!("FUSE unavailable, skipping: {e}");
                    return None;
                }
            };
            Some(Self {
                _dir: dir,
                mnt,
                gate,
                shared,
                fence,
                session: Some(session),
            })
        }

        /// Writes `name` here and closes it from another thread. `FUSE_FLUSH` then comes from a
        /// thread that never wrote, so only the asynchronous `FUSE_RELEASE` seals the file.
        fn write_and_close_elsewhere(&self, name: &str, before_close: impl FnOnce()) {
            let mut file = File::create(self.mnt.join(name)).unwrap();
            file.write_all(name.as_bytes()).unwrap();
            before_close();
            thread::spawn(move || drop(file)).join().unwrap();
        }

        fn deadline() -> Instant {
            Instant::now() + Duration::from_secs(20)
        }
    }

    impl Drop for Mounted {
        fn drop(&mut self) {
            self.gate.set_closed(false);
            if let Some(session) = self.session.take() {
                let _ = session.umount_and_join();
            }
        }
    }

    #[test]
    fn waits_for_a_release_that_is_still_running() {
        if runs_in_own_process("waits_for_a_release_that_is_still_running") {
            return;
        }
        let Some(m) = Mounted::new() else { return };
        m.write_and_close_elsewhere("slow.txt", || m.gate.set_closed(true));

        let (fence, mnt) = (Arc::clone(&m.fence), m.mnt.clone());
        let waiter = thread::spawn(move || fence.wait(&mnt, Mounted::deadline()));
        thread::sleep(Duration::from_millis(300));
        assert!(!waiter.is_finished(), "fence passed a running release");
        assert_eq!(m.shared.active_handles().len(), 1);

        m.gate.set_closed(false);
        assert!(waiter.join().unwrap());
        assert!(m.shared.active_handles().is_empty());
    }

    #[test]
    fn no_handle_survives_a_fence_that_follows_its_close() {
        if runs_in_own_process("no_handle_survives_a_fence_that_follows_its_close") {
            return;
        }
        let Some(m) = Mounted::new() else { return };
        for i in 0..100 {
            m.write_and_close_elsewhere(&format!("f{i}.txt"), || {});
            assert!(m.fence.wait(&m.mnt, Mounted::deadline()));
            assert!(m.shared.active_handles().is_empty(), "round {i}");
        }
    }

    #[test]
    fn gives_up_at_the_deadline_and_works_again_afterwards() {
        if runs_in_own_process("gives_up_at_the_deadline_and_works_again_afterwards") {
            return;
        }
        let Some(m) = Mounted::new() else { return };
        m.write_and_close_elsewhere("stuck.txt", || m.gate.set_closed(true));
        let start = Instant::now();
        assert!(!m.fence.wait(&m.mnt, start + Duration::from_millis(200)));
        assert!(start.elapsed() < Duration::from_secs(5));

        m.gate.set_closed(false);
        assert!(m.fence.wait(&m.mnt, Mounted::deadline()));
        assert!(m.shared.active_handles().is_empty());
    }

    /// A daemon that waits on its own mount cannot be killed, so the requests must come from other
    /// processes, and those must not keep the daemon's `/dev/fuse` or lock files open.
    #[test]
    fn probes_are_children_without_inherited_descriptors() {
        if runs_in_own_process("probes_are_children_without_inherited_descriptors") {
            return;
        }
        struct Recorder(Arc<ReleaseFence>, mpsc::Sender<(u32, usize)>);
        impl fuser::Filesystem for Recorder {
            fn getattr(
                &self,
                req: &fuser::Request,
                ino: fuser::INodeNo,
                _fh: Option<fuser::FileHandle>,
                reply: fuser::ReplyAttr,
            ) {
                let epoch = std::time::UNIX_EPOCH;
                let attr = fuser::FileAttr {
                    ino,
                    size: 0,
                    blocks: 0,
                    atime: epoch,
                    mtime: epoch,
                    ctime: epoch,
                    crtime: epoch,
                    kind: fuser::FileType::Directory,
                    perm: 0o755,
                    nlink: 2,
                    uid: req.uid(),
                    gid: req.gid(),
                    rdev: 0,
                    blksize: 4096,
                    flags: 0,
                };
                reply.attr(&Duration::ZERO, &attr);
            }

            fn opendir(
                &self,
                req: &fuser::Request,
                _ino: fuser::INodeNo,
                _flags: fuser::OpenFlags,
                reply: fuser::ReplyOpen,
            ) {
                let fds = fs::read_dir(format!("/proc/{}/fd", req.pid())).map_or(0, |d| d.count());
                let _ = self.1.send((req.pid(), fds));
                self.0.meet(req.pid());
                reply.opened(fuser::FileHandle(1), fuser::FopenFlags::empty());
            }
        }

        for threads in [1, 4] {
            let mnt = tempfile::TempDir::new().unwrap();
            let fence = Arc::new(ReleaseFence::new(threads));
            let (tx, rx) = mpsc::channel();
            let session = match fuser::spawn_mount(
                Recorder(Arc::clone(&fence), tx),
                mnt.path(),
                &crate::fuse_fs::mount_options("fence", threads),
            ) {
                Ok(session) => session,
                Err(e) => {
                    eprintln!("FUSE unavailable, skipping: {e}");
                    return;
                }
            };
            assert!(fence.wait(mnt.path(), Mounted::deadline()));
            let seen: Vec<_> = rx.try_iter().collect();
            assert_eq!(seen.len(), threads);
            for (pid, fds) in seen {
                assert_ne!(pid, std::process::id());
                assert!(
                    !Path::new(&format!("/proc/self/task/{pid}")).exists(),
                    "requested by a thread of the serving process"
                );
                assert_eq!(fds, 0, "inherited descriptors");
            }
            let _ = session.umount_and_join();
        }
    }

    #[test]
    fn gives_up_at_once_when_the_root_cannot_be_opened() {
        if runs_in_own_process("gives_up_at_once_when_the_root_cannot_be_opened") {
            return;
        }
        let dir = tempfile::TempDir::new().unwrap();
        let start = Instant::now();
        assert!(!ReleaseFence::new(4).wait(&dir.path().join("gone"), Mounted::deadline()));
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}
