//! Concurrency fences, burst coalescing, and generation gating (`zone_a`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

use crate::types::{EpochError, EpochResult, MountGen};

#[derive(Debug, Default)]
struct GateState {
    active_ops: usize,
    draining: bool,
}

/// Coordinates active VFS operations with exclusive checkpoint/restore drain barriers.
#[derive(Debug, Default)]
pub struct VfsOpGate {
    state: Mutex<GateState>,
    cvar: Condvar,
}

impl VfsOpGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Enters an active VFS operation, blocking if a drain barrier is currently active.
    pub fn enter(&self) -> VfsOpGuard<'_> {
        let mut guard = self.state.lock().expect("VfsOpGate mutex poisoned");
        while guard.draining {
            guard = self.cvar.wait(guard).expect("VfsOpGate mutex poisoned");
        }
        guard.active_ops += 1;
        VfsOpGuard { gate: self }
    }

    /// Attempts to enter a VFS operation without blocking if a drain barrier is active.
    pub fn try_enter(&self) -> Option<VfsOpGuard<'_>> {
        let mut guard = self.state.lock().expect("VfsOpGate mutex poisoned");
        if guard.draining {
            return None;
        }
        guard.active_ops += 1;
        Some(VfsOpGuard { gate: self })
    }

    /// Activates the drain barrier, blocking until all in-flight VFS operations finish.
    ///
    /// While the returned `DrainGuard` is alive, new `enter()` calls block and `try_enter()`
    /// returns `None`.
    pub fn drain(&self) -> DrainGuard<'_> {
        let mut guard = self.state.lock().expect("VfsOpGate mutex poisoned");
        while guard.draining {
            guard = self.cvar.wait(guard).expect("VfsOpGate mutex poisoned");
        }
        guard.draining = true;
        while guard.active_ops > 0 {
            guard = self.cvar.wait(guard).expect("VfsOpGate mutex poisoned");
        }
        DrainGuard { gate: self }
    }

    /// Returns the number of currently active VFS operations.
    pub fn active_count(&self) -> usize {
        self.state
            .lock()
            .expect("VfsOpGate mutex poisoned")
            .active_ops
    }

    /// Returns `true` if a drain barrier is currently active.
    pub fn is_draining(&self) -> bool {
        self.state
            .lock()
            .expect("VfsOpGate mutex poisoned")
            .draining
    }

    fn exit_op(&self) {
        let mut guard = self.state.lock().expect("VfsOpGate mutex poisoned");
        guard.active_ops = guard.active_ops.saturating_sub(1);
        if guard.active_ops == 0 {
            self.cvar.notify_all();
        }
    }

    fn end_drain(&self) {
        let mut guard = self.state.lock().expect("VfsOpGate mutex poisoned");
        guard.draining = false;
        self.cvar.notify_all();
    }
}

/// RAII token representing an in-flight VFS operation tracked by [`VfsOpGate`].
#[derive(Debug)]
pub struct VfsOpGuard<'a> {
    gate: &'a VfsOpGate,
}

impl Drop for VfsOpGuard<'_> {
    fn drop(&mut self) {
        self.gate.exit_op();
    }
}

/// RAII token holding the [`VfsOpGate`] drain barrier until dropped.
#[derive(Debug)]
pub struct DrainGuard<'a> {
    gate: &'a VfsOpGate,
}

impl Drop for DrainGuard<'_> {
    fn drop(&mut self) {
        self.gate.end_drain();
    }
}

/// Atomic mount/restore generation tracker used to fence stale open handles (`-ESTALE`).
#[derive(Debug)]
pub struct MountGenTracker {
    gen_counter: AtomicU64,
}

impl Default for MountGenTracker {
    fn default() -> Self {
        Self::new(1)
    }
}

impl MountGenTracker {
    pub fn new(initial: MountGen) -> Self {
        Self {
            gen_counter: AtomicU64::new(initial),
        }
    }

    /// Returns the current mount generation.
    pub fn current(&self) -> MountGen {
        self.gen_counter.load(Ordering::SeqCst)
    }

    /// Atomically increments the mount generation and returns the new value.
    pub fn bump(&self) -> MountGen {
        self.gen_counter.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Synchronizes the in-memory tracker with a persisted generation value.
    pub fn set(&self, generation: MountGen) {
        self.gen_counter.store(generation, Ordering::SeqCst);
    }

    /// Verifies that an open handle's `mount_gen` matches the current generation.
    pub fn verify(&self, handle_gen: MountGen) -> EpochResult<()> {
        if handle_gen != self.current() {
            return Err(EpochError::StaleMountGeneration);
        }
        Ok(())
    }
}

/// Alias preserved for compatibility with M1 compile stubs.
pub type ConcurrencyGate = VfsOpGate;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn vfs_op_gate_tracks_active_ops_and_drains() {
        let gate = Arc::new(VfsOpGate::new());
        assert_eq!(gate.active_count(), 0);
        assert!(!gate.is_draining());

        let op = gate.enter();
        assert_eq!(gate.active_count(), 1);

        let gate_bg = Arc::clone(&gate);
        let handle = thread::spawn(move || {
            let drain = gate_bg.drain();
            assert!(gate_bg.is_draining());
            assert_eq!(gate_bg.active_count(), 0);
            assert!(gate_bg.try_enter().is_none());
            drop(drain);
        });

        // Give the drainer a moment to enter wait state, then release our active op.
        thread::sleep(Duration::from_millis(25));
        drop(op);
        handle.join().expect("drainer thread should finish");

        assert!(!gate.is_draining());
        assert_eq!(gate.active_count(), 0);
        assert!(gate.try_enter().is_some());
    }

    #[test]
    fn mount_gen_tracker_bumps_and_fences_stale_handles() {
        let tracker = MountGenTracker::new(1);
        assert_eq!(tracker.current(), 1);
        assert!(tracker.verify(1).is_ok());

        let next = tracker.bump();
        assert_eq!(next, 2);
        assert_eq!(tracker.current(), 2);
        assert!(matches!(
            tracker.verify(1),
            Err(EpochError::StaleMountGeneration)
        ));
        assert!(tracker.verify(2).is_ok());
    }
}
