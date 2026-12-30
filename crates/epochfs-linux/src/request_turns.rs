//! Decides how many request threads of one view wait for the next request.
//!
//! The kernel wakes the thread that has waited longest. With several waiting threads, a program
//! that does one thing after another has each request served by another thread on a CPU that went
//! idle a while ago, which about doubles the time per small request. So normally one thread serves
//! all requests and the others are parked. They come back when requests really overlap:
//!
//! - Two callers wait at the same time: all threads serve for [`OVERLAP_HOLD`].
//! - A request waits in the kernel, no thread is left to read it and none has started for a
//!   [`TICK`]: one more thread serves, so a slow request (sealing a large file, waiting for a lock)
//!   delays others by about two ticks. While nobody waits, a slow request such as an `fsync` does
//!   not bring in another thread.
//!
//! A thread parks only between requests: it has replied and holds no lock and no request.

use std::cell::RefCell;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How often a parked thread checks for a stuck request while requests keep coming.
const TICK: Duration = Duration::from_millis(1);
/// Ticks without any request after which the check stops until the next request.
const QUIET_TICKS: u32 = 20;
/// How long all threads serve after two callers were seen waiting at the same time. Long enough to
/// span the `fsync`s that several writers wait for together.
const OVERLAP_HOLD: Duration = Duration::from_millis(20);
/// A request of another caller that starts this soon after the previous one ended was already
/// queued: a caller that reacts to that reply has to be woken first, which takes longer.
const QUEUED_GAP: Duration = Duration::from_micros(10);

/// Shared by all request threads of one view.
#[derive(Debug, Clone)]
pub(crate) struct RequestTurns(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    threads: usize,
    /// Leaf lock.
    state: Mutex<State>,
    /// Parked threads other than the watcher wait here.
    parked: Condvar,
    /// The watcher, one of the parked threads, waits here.
    watch: Condvar,
}

#[derive(Debug, Default)]
struct State {
    /// Threads that are reading the next request or about to. A thread counts from the end of its
    /// first request on.
    reading: usize,
    /// Requests being served.
    serving: usize,
    /// Number of requests started so far.
    started: u64,
    has_watcher: bool,
    /// The watcher waits without a timeout and must be woken by the next request.
    watcher_asleep: bool,
    /// Last caller with a process id; the kernel sends 0 for requests nobody waits for.
    last_pid: u32,
    last_end: Option<Instant>,
    overlap_until: Option<Instant>,
    /// Number of [`AllServing`] guards.
    all_serving: usize,
    /// The view's `/dev/fuse`, to see whether requests wait. Given up as soon as a request thread
    /// ends, because the kernel keeps the connection while a descriptor is open.
    device: Option<OwnedFd>,
    /// A request thread has ended, so the mount is gone.
    closed: bool,
}

impl State {
    /// Every thread should be reading requests.
    fn all_wanted(&self, now: Instant) -> bool {
        self.closed || self.all_serving > 0 || self.overlap_until.is_some_and(|until| now < until)
    }

    fn may_park(&self, now: Instant) -> bool {
        self.reading > 0 && !self.all_wanted(now)
    }

    /// The kernel has a request that no thread has read yet. `true` if that cannot be told.
    fn request_waits(&self) -> bool {
        let Some(device) = &self.device else {
            return true;
        };
        let mut poll = libc::pollfd {
            fd: device.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `poll` is one valid entry; with a timeout of 0 the call does not wait.
        unsafe { libc::poll(&raw mut poll, 1, 0) != 0 }
    }
}

thread_local! {
    /// The turns this request thread takes part in.
    static MEMBER: RefCell<Option<Member>> = const { RefCell::new(None) };
}

/// Dropped when the request thread ends. `fuser` ends a thread without telling the filesystem and
/// waits for all of them, so the parked ones must be let go here.
struct Member(Arc<Inner>);

impl Drop for Member {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.closed = true;
        state.device = None;
        drop(state);
        self.0.release_all();
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn release_all(&self) {
        self.parked.notify_all();
        self.watch.notify_all();
    }

    /// Joins the calling thread on its first request; returns whether it had joined before.
    fn join(self: &Arc<Self>) -> bool {
        MEMBER.with_borrow_mut(|member| {
            if member.as_ref().is_some_and(|m| Arc::ptr_eq(&m.0, self)) {
                return true;
            }
            *member = Some(Member(Arc::clone(self)));
            false
        })
    }

    /// Keeps the calling thread here until it is needed.
    fn park<'a>(&'a self, mut state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        while state.has_watcher {
            state = self.parked.wait(state).unwrap_or_else(|e| e.into_inner());
            if state.all_wanted(Instant::now()) {
                return state;
            }
        }
        state.has_watcher = true;
        state = self.keep_watch(state);
        state.has_watcher = false;
        self.parked.notify_one();
        state
    }

    fn keep_watch<'a>(&'a self, mut state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        let mut seen = state.started;
        let mut quiet = 0;
        loop {
            if quiet >= QUIET_TICKS {
                state.watcher_asleep = true;
                state = self.watch.wait(state).unwrap_or_else(|e| e.into_inner());
                state.watcher_asleep = false;
                quiet = 0;
            } else {
                state = self
                    .watch
                    .wait_timeout(state, TICK)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
            let progress = state.started != seen;
            seen = state.started;
            if state.all_wanted(Instant::now())
                || (state.reading == 0 && !progress && state.request_waits())
            {
                return state;
            }
            quiet = if progress || state.reading == 0 {
                0
            } else {
                quiet + 1
            };
        }
    }
}

impl RequestTurns {
    pub(crate) fn new(threads: usize) -> Self {
        Self(Arc::new(Inner {
            threads,
            state: Mutex::default(),
            parked: Condvar::new(),
            watch: Condvar::new(),
        }))
    }

    /// Lets the parked threads see whether requests wait at `device`, the view's `/dev/fuse`.
    /// Without it they assume so whenever no thread is reading.
    pub(crate) fn watch_device(&self, device: BorrowedFd<'_>) -> io::Result<()> {
        self.0.lock().device = Some(device.try_clone_to_owned()?);
        Ok(())
    }

    /// Called by a request thread first thing for each request. The returned guard must be dropped
    /// after the reply and after every lock, because dropping it may park the thread.
    pub(crate) fn begin(&self, pid: u32) -> Option<Turn<'_>> {
        let inner = &self.0;
        if inner.threads == 1 {
            return None;
        }
        let joined = inner.join();
        let now = Instant::now();
        let mut state = inner.lock();
        if joined {
            state.reading -= 1;
        }
        if pid != 0 && pid != state.last_pid {
            let queued = state.serving > 0
                || state
                    .last_end
                    .is_some_and(|end| now.saturating_duration_since(end) < QUEUED_GAP);
            if queued && state.last_pid != 0 {
                let all_serve_already = state.all_wanted(now);
                state.overlap_until = Some(now + OVERLAP_HOLD);
                if !all_serve_already {
                    inner.release_all();
                }
            }
            state.last_pid = pid;
        }
        state.serving += 1;
        state.started += 1;
        if state.watcher_asleep {
            state.watcher_asleep = false;
            inner.watch.notify_one();
        }
        Some(Turn(inner))
    }

    /// Makes every thread read requests until the guard is dropped.
    pub(crate) fn serve_with_all(&self) -> AllServing<'_> {
        self.0.lock().all_serving += 1;
        self.0.release_all();
        AllServing(&self.0)
    }
}

/// One request being served.
pub(crate) struct Turn<'a>(&'a Arc<Inner>);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let now = Instant::now();
        let mut state = self.0.lock();
        state.serving -= 1;
        state.last_end = Some(now);
        if std::thread::panicking() {
            return;
        }
        if state.may_park(now) {
            state = self.0.park(state);
        }
        state.reading += 1;
    }
}

pub(crate) struct AllServing<'a>(&'a Inner);

impl Drop for AllServing<'_> {
    fn drop(&mut self) {
        self.0.lock().all_serving -= 1;
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::os::fd::AsFd;
    use std::sync::Barrier;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::thread::{self, JoinHandle, ThreadId};

    use super::*;

    const THREADS: usize = 4;
    const LONG: Duration = Duration::from_secs(20);

    type Job = Box<dyn FnOnce() + Send>;

    /// Stands in for `/dev/fuse` and the `fuser` loop: requests are handed to waiting threads, and
    /// closing the queue ends the threads without a word to [`RequestTurns`].
    struct Served {
        turns: RequestTurns,
        queue: Sender<(u32, Job)>,
        threads: Vec<JoinHandle<()>>,
    }

    impl Served {
        fn new() -> Self {
            let turns = RequestTurns::new(THREADS);
            let (queue, requests) = channel::<(u32, Job)>();
            let requests: Arc<Mutex<Receiver<_>>> = Arc::new(Mutex::new(requests));
            let threads = (0..THREADS)
                .map(|_| {
                    let (turns, requests) = (turns.clone(), Arc::clone(&requests));
                    thread::spawn(move || {
                        loop {
                            let request = requests.lock().unwrap().recv();
                            let Ok((pid, job)) = request else { return };
                            let _turn = turns.begin(pid);
                            job();
                        }
                    })
                })
                .collect();
            Self {
                turns,
                queue,
                threads,
            }
        }

        fn send(&self, pid: u32, job: impl FnOnce() + Send + 'static) {
            self.queue.send((pid, Box::new(job))).unwrap();
        }

        /// Sends a request, waits for the reply and returns the thread that served it.
        fn call(&self, pid: u32) -> ThreadId {
            let (reply, answer) = channel();
            self.send(pid, move || reply.send(thread::current().id()).unwrap());
            answer.recv_timeout(LONG).expect("request not served")
        }

        /// Lets every thread serve one request at the same time.
        fn meet(&self) {
            let _all = self.turns.serve_with_all();
            let meeting = Arc::new(Barrier::new(THREADS));
            let (done, met) = channel();
            for _ in 0..THREADS {
                let (meeting, done) = (Arc::clone(&meeting), done.clone());
                self.send(0, move || {
                    meeting.wait();
                    done.send(()).unwrap();
                });
            }
            for _ in 0..THREADS {
                met.recv_timeout(LONG).expect("not every thread came");
            }
        }

        /// Lets one caller work alone until the other threads are parked.
        fn settle(&self) {
            // Threads that have not served yet would wait unseen.
            self.meet();
            let start = Instant::now();
            loop {
                self.call(1);
                thread::sleep(Duration::from_millis(1));
                let state = self.turns.0.lock();
                if state.reading == 1 && state.serving == 0 && state.has_watcher {
                    return;
                }
                assert!(start.elapsed() < LONG, "threads did not park: {state:?}");
            }
        }

        fn close(self) {
            drop(self.queue);
            let start = Instant::now();
            for thread in self.threads {
                while !thread.is_finished() {
                    assert!(start.elapsed() < LONG, "a parked thread was left behind");
                    thread::sleep(Duration::from_millis(1));
                }
                thread.join().unwrap();
            }
        }
    }

    #[test]
    fn one_thread_serves_a_caller_that_works_alone() {
        let view = Served::new();
        view.settle();
        // A slow machine may bring in another thread now and then.
        let served: Vec<_> = (0..500).map(|_| view.call(1)).collect();
        let switches = served.windows(2).filter(|w| w[0] != w[1]).count();
        assert!(switches < 50, "{switches} switches in 500 requests");
        view.close();
    }

    #[test]
    fn stuck_requests_do_not_block_others() {
        for quiet in [Duration::ZERO, TICK * (QUIET_TICKS * 3)] {
            let view = Served::new();
            view.settle();
            // Long enough for the watcher to stop its checks.
            thread::sleep(quiet);
            let mut stuck = Vec::new();
            for _ in 1..THREADS {
                let (free, blocked) = channel::<()>();
                // Without a caller id, so that only the watcher can notice.
                view.send(0, move || {
                    let _ = blocked.recv();
                });
                stuck.push(free);
                view.call(0);
            }
            drop(stuck);
            view.settle();
            view.close();
        }
    }

    #[test]
    fn a_slow_request_brings_in_another_thread_only_if_one_waits() {
        let view = Served::new();
        view.settle();
        let (device, mut kernel) = io::pipe().unwrap();
        view.turns.watch_device(device.as_fd()).unwrap();
        let (free, blocked) = channel::<()>();
        view.send(0, move || {
            let _ = blocked.recv();
        });
        thread::sleep(TICK * (QUIET_TICKS * 3));
        assert_eq!(view.turns.0.lock().reading, 0);
        kernel.write_all(b"request").unwrap();
        view.call(0);
        drop(free);
        view.settle();
        view.close();
        drop(device);
        assert!(kernel.write_all(b"x").is_err(), "descriptor kept open");
    }

    #[test]
    fn overlapping_callers_bring_all_threads_back() {
        let view = Served::new();
        view.settle();
        let (free, blocked) = channel::<()>();
        let (started, running) = channel();
        view.send(1, move || {
            started.send(()).unwrap();
            let _ = blocked.recv();
        });
        running.recv_timeout(LONG).unwrap();
        view.call(2);
        assert!(view.turns.0.lock().overlap_until.is_some());
        drop(free);
        view.settle();
        view.close();
    }

    #[test]
    fn every_thread_takes_part_while_all_must_serve() {
        let view = Served::new();
        for _ in 0..50 {
            view.settle();
            view.meet();
        }
        view.close();
    }

    #[test]
    fn threads_end_with_the_mount_whether_or_not_they_served() {
        for calls in 0..=2 * THREADS {
            let view = Served::new();
            for _ in 0..calls {
                view.call(1);
            }
            view.close();
        }
        let view = Served::new();
        view.settle();
        thread::sleep(TICK * (QUIET_TICKS * 3));
        view.close();
    }
}
